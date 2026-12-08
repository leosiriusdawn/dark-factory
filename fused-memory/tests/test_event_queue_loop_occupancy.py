"""The event-loop thread's occupancy by EventQueue's journal and replay I/O.

The loop serves every MCP request, so a blocking write or a blocking replay on
it stalls them all (INV-8). These tests pin that the queue's durable journal
work and its dead-letter replay never run on the loop thread.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from unittest.mock import AsyncMock

import pytest
from _dead_letter_helpers import (
    held_journal_write_lock,
    journaled_events,
    make_event,
    overflowed_queue,
    parked_queue,
    seed_dead_letters,
)

from fused_memory.models.reconciliation import ReconciliationEvent
from fused_memory.recon_state import event_journal, event_queue
from fused_memory.recon_state.event_queue import EventQueue

pytestmark = pytest.mark.medium

JOURNAL_LOGGER = event_journal.__name__
QUEUE_LOGGER = event_queue.__name__
WRITER_THREAD_PREFIX = 'event-journal-writer'


async def heartbeat(ticks: int) -> int:
    """Complete ``ticks`` passes through the event loop and count them."""
    completed = 0
    for _ in range(ticks):
        await asyncio.sleep(0)
        completed += 1
    return completed


def take_journal_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """The journal's log records captured since the last take, then clear the capture."""
    records = [r for r in caplog.records if r.name == JOURNAL_LOGGER]
    caplog.clear()
    return records


# ── The durable append waits off the loop (B14) ────────────────────────────


@pytest.mark.asyncio
async def test_enqueue_leaves_the_loop_free_while_its_journal_write_waits(tmp_path):
    """While a contending writer holds the journal's write lock, the loop keeps
    turning and the enqueue stays pending; it returns once its row is durable.

    Were the append run on the loop, the loop would sit in sqlite's busy wait
    until the append failed, and the enqueue would already be done.
    """
    ej = tmp_path / 'ej.db'
    q = EventQueue(AsyncMock(), dead_letter_path=tmp_path / 'dl.jsonl', journal_path=ej)
    e = make_event()
    try:
        with held_journal_write_lock(ej):
            pending = asyncio.ensure_future(q.enqueue(e))
            assert await heartbeat(20) == 20
            assert not pending.done()

        assert await pending is True
        assert await journaled_events(ej) == {e.id: e}
        assert q.stats()['queue_depth'] == 1
    finally:
        await q.close()


@pytest.mark.asyncio
async def test_a_cancelled_enqueue_still_queues_its_journaled_event(tmp_path):
    """A caller cancelled while its append waits still gets its event onto the
    in-memory queue once the row commits, rather than leaving it only in the
    journal until the next restart's recover()."""
    ej = tmp_path / 'ej.db'
    q = EventQueue(AsyncMock(), dead_letter_path=tmp_path / 'dl.jsonl', journal_path=ej)
    e1, e2 = make_event(), make_event()
    try:
        with held_journal_write_lock(ej):
            pending = asyncio.ensure_future(q.enqueue(e1))
            assert await heartbeat(3) == 3
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending

        assert await q.enqueue(e2) is True
        assert await heartbeat(2) == 2

        assert q.stats()['queue_depth'] == 2
        assert set(await journaled_events(ej)) == {e1.id, e2.id}
    finally:
        await q.close()


@pytest.mark.asyncio
async def test_a_cancelled_enqueue_whose_append_then_fails_logs_the_lost_event(tmp_path, caplog):
    """No caller is left to receive the append error of a cancelled enqueue, so
    the queue logs it naming the event, which is neither journaled nor queued.

    The append ahead of it waits on a contending writer, which keeps the
    unserializable event's append queued on the writer thread until the caller
    has been cancelled.
    """
    caplog.set_level(logging.ERROR, logger=QUEUE_LOGGER)
    ej = tmp_path / 'ej.db'
    q = EventQueue(AsyncMock(), dead_letter_path=tmp_path / 'dl.jsonl', journal_path=ej)
    ahead, behind = make_event(), make_event()
    unserializable = make_event().model_copy(update={'payload': {'value': object()}})
    try:
        with held_journal_write_lock(ej):
            first = asyncio.ensure_future(q.enqueue(ahead))
            assert await heartbeat(3) == 3
            doomed = asyncio.ensure_future(q.enqueue(unserializable))
            assert await heartbeat(3) == 3
            doomed.cancel()
            with pytest.raises(asyncio.CancelledError):
                await doomed

        assert await first is True
        assert await q.enqueue(behind) is True
        assert await heartbeat(2) == 2

        failures = [r.getMessage() for r in caplog.records if r.name == QUEUE_LOGGER]
        assert [unserializable.id in message for message in failures] == [True], failures
        assert set(await journaled_events(ej)) == {ahead.id, behind.id}
        assert q.stats()['queue_depth'] == 2
    finally:
        await q.close()


# ── No journal operation on the loop thread (INV-8 census) ─────────────────


@pytest.mark.asyncio
async def test_no_journal_operation_runs_on_the_loop_thread(tmp_path, caplog):
    """Every queue path that touches the journal leaves its records on the
    journal's writer thread, never on the loop thread."""
    caplog.set_level(logging.DEBUG, logger=JOURNAL_LOGGER)
    loop_thread = threading.current_thread().name
    dl = tmp_path / 'dl.jsonl'
    ej = tmp_path / 'ej.db'
    by_path: dict[str, tuple[str, list[logging.LogRecord]]] = {}

    left = EventQueue(AsyncMock(), dead_letter_path=dl, journal_path=ej)
    take_journal_records(caplog)
    await left.enqueue(make_event())
    by_path['enqueue append'] = ('append', take_journal_records(caplog))
    await left.close()

    q = EventQueue(AsyncMock(), dead_letter_path=dl, journal_path=ej)
    take_journal_records(caplog)
    await q.start()
    try:
        by_path['start() recover load'] = ('load_unprocessed', take_journal_records(caplog))
        await q._drain_for_test(timeout=None)
        by_path['drainer commit delete'] = ('mark_processed', take_journal_records(caplog))

        seed_dead_letters(dl, [make_event()])
        await asyncio.to_thread(q.replay_dead_letters)
        await q._drain_for_test(timeout=None)
        by_path['replay append'] = ('append', take_journal_records(caplog))
    finally:
        await q.close()

    take_journal_records(caplog)
    async with overflowed_queue(
        tmp_path / 'overflow-dl.jsonl', make_event(), make_event(),
        journal_path=tmp_path / 'overflow-ej.db',
    ) as overflowed:
        await overflowed.flush_dead_letters()
        by_path['overflow dead-letter row release'] = (
            'mark_processed', take_journal_records(caplog),
        )

    for path, (operation, records) in by_path.items():
        messages = [(r.threadName, r.getMessage()) for r in records]
        assert any(operation in r.getMessage().split() for r in records), (path, messages)
        assert all((r.threadName or '').startswith(WRITER_THREAD_PREFIX) for r in records), (
            path, messages,
        )
        assert all(r.threadName != loop_thread for r in records), (path, messages)


# ── Replay runs off the loop only (B14b) ───────────────────────────────────


@pytest.mark.asyncio
async def test_replay_on_the_event_loop_raises_and_replays_nothing(tmp_path):
    dl = tmp_path / 'dl.jsonl'
    ej = tmp_path / 'ej.db'
    async with parked_queue(dl, ej) as q:
        seed_dead_letters(dl, [make_event() for _ in range(3)])

        with pytest.raises(RuntimeError, match='asyncio.to_thread'):
            q.replay_dead_letters()

        assert len(dl.read_text().strip().splitlines()) == 3
        assert list(tmp_path.glob('*.replaying')) == []
        assert await journaled_events(ej) == {}


@pytest.mark.asyncio
async def test_replay_off_the_loop_enqueues_each_dead_lettered_event(tmp_path):
    dl = tmp_path / 'dl.jsonl'
    ej = tmp_path / 'ej.db'
    pushed: list[ReconciliationEvent] = []
    seeded = [make_event() for _ in range(3)]
    async with parked_queue(dl, ej, pushed=pushed) as q:
        seed_dead_letters(dl, seeded)

        counts = await asyncio.to_thread(q.replay_dead_letters)

        assert counts == {'replayed': 3, 'failed': 0}
        assert await journaled_events(ej) == {e.id: e for e in seeded}

    assert [e.id for e in pushed] == [e.id for e in seeded]
