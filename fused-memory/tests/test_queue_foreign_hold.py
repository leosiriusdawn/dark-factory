"""The durable queue defers a group another process holds (task 13036, PRD γ).

A due row of a group whose identity hold another process holds is not
claimed: its worker waits a poll window holding no slot and spending no
attempt.  A write that loses the race at the identity lock
(ForeignHoldDeferred) goes back to the status it was claimed from, attempts
unchanged.  get_stats names the holder.

Part 1 drives DurableWriteQueue with fake gates and no processes.
"""

from __future__ import annotations

import contextlib
import json
import logging
import sqlite3
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from _fm_polling import poll_until
from _parked_queue_fixtures import Exhausted, RecordingParkPolicy
from _queued_write_fixtures import queued
from shared.testing_fake_clock import FakeClock

from fused_memory.backends.identity_holds import Holder
from fused_memory.backends.identity_lock import ForeignHoldDeferred
from fused_memory.services.durable_queue import DurableWriteQueue
from fused_memory.services.foreign_hold_deferrals import ForeignHoldGate
from fused_memory.services.queued_writes import QueuedWrite

pytestmark = pytest.mark.medium

_CLOCK_START = 1_800_000_000.0
_POLL_S = 0.02
_WINDOW_S = 0.25
_DEFERRALS_LOGGER = 'fused_memory.services.foreign_hold_deferrals'


def _iso(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, tz=UTC).isoformat()


def _queue(tmp_path, execute_write, **overrides) -> DurableWriteQueue:
    kwargs = {
        'data_dir': tmp_path / 'queue',
        'execute_write': execute_write,
        'workers_per_group': 1,
        'semaphore_limit': 1,
        'max_attempts': 3,
        'retry_base_seconds': 0.01,
        'retry_max_delay_seconds': 0.3,
        'write_timeout_seconds': 2.0,
    }
    kwargs.update(overrides)
    return DurableWriteQueue(**kwargs)


def _write(group_id: str) -> QueuedWrite:
    return queued(
        'add_episode', {'content': f'about {group_id}', 'group_id': group_id, 'name': 'ep'},
        group_id=group_id,
    )


def _row(tmp_path, item_id: int) -> dict:
    db_path = tmp_path / 'queue' / 'write_queue.db'
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute('SELECT * FROM write_queue WHERE id = ?', (item_id,)).fetchone()
    assert row is not None
    return dict(row)


def _status_is(tmp_path, item_id: int, status: str):
    return lambda: _row(tmp_path, item_id)['status'] == status


class _HeldGroups:
    """A dict-backed gate: the groups in ``held`` are held by pid 4242, stopped or not."""

    def __init__(self, *held: str, state: str = 'S') -> None:
        self.held = set(held)
        self.state = state
        self.asked: list[str] = []

    def claim_gate(self, group_id: str) -> bool:
        self.asked.append(group_id)
        return group_id in self.held

    def holder_of(self, group_id: str) -> Holder | None:
        return Holder(pid=4242, state=self.state) if group_id in self.held else None

    def gate(self) -> ForeignHoldGate:
        return ForeignHoldGate(
            claim_gate=self.claim_gate,
            holder_of=self.holder_of,
            poll_seconds=_POLL_S,
            alarm_after_seconds=1800.0,
        )


def _recording_execute(*side_effects: BaseException | None) -> tuple[AsyncMock, list[str]]:
    """execute_write recording each group it ran; it raises *side_effects* in turn, then succeeds."""
    ran: list[str] = []
    pending = list(side_effects)

    async def execute(value: QueuedWrite) -> None:
        ran.append(value.envelope.group_id)
        outcome = pending.pop(0) if pending else None
        if outcome is not None:
            raise outcome

    return AsyncMock(side_effect=execute), ran


def _deferral_records(caplog: pytest.LogCaptureFixture, event: str) -> list[dict[str, object]]:
    prefix = f'{event}: '
    return [
        json.loads(record.getMessage().removeprefix(prefix))
        for record in caplog.records
        if record.getMessage().startswith(prefix)
    ]


def _foreign_hold_open(q: DurableWriteQueue, group_id: str):
    async def stats_with_hold() -> dict | None:
        stats = await q.get_stats(group_id=group_id)
        return stats if stats['foreign_hold'] is not None else None

    return stats_with_hold


class TestClaimGate:
    @pytest.mark.asyncio
    async def test_a_held_groups_row_waits_unclaimed_while_another_group_takes_the_slot(
        self, tmp_path, caplog,
    ):
        caplog.set_level(logging.INFO, logger=_DEFERRALS_LOGGER)
        clock = FakeClock(_CLOCK_START)
        groups = _HeldGroups('g')
        execute, ran = _recording_execute()
        q = _queue(tmp_path, execute, foreign_hold_gate=groups.gate(), clock=clock)
        await q.initialize()
        await q.start()
        try:
            g_row = await q.enqueue(_write('g'))
            h_row = await q.enqueue(_write('h'))
            await poll_until(_status_is(tmp_path, h_row, 'completed'))
            g_stats = await poll_until(
                _foreign_hold_open(q, 'g'), message='no deferral opened for the held group',
            )

            assert _row(tmp_path, g_row)['status'] == 'pending'
            assert _row(tmp_path, g_row)['attempts'] == 0
            assert 'g' not in ran
            assert g_stats['foreign_hold'] == {
                'pid': 4242, 'state': 'S', 'since': _iso(_CLOCK_START),
            }
            assert (await q.get_stats(group_id='h'))['foreign_hold'] is None
            assert set((await q.get_stats())['foreign_holds']) == {'g'}

            groups.held.clear()
            await poll_until(_status_is(tmp_path, g_row, 'completed'))

            assert _row(tmp_path, g_row)['attempts'] == 1
            assert (await q.get_stats(group_id='g'))['foreign_hold'] is None
            assert len(_deferral_records(caplog, 'queue_foreign_hold_deferral_ended')) == 1
        finally:
            await q.close()

    @pytest.mark.asyncio
    async def test_an_idle_group_is_never_gated_and_never_deferred(self, tmp_path):
        groups = _HeldGroups()
        execute, _ran = _recording_execute()
        q = _queue(tmp_path, execute, foreign_hold_gate=groups.gate())
        await q.initialize()
        await q.start()
        try:
            idle_row = await q.enqueue(_write('idle'))
            await poll_until(_status_is(tmp_path, idle_row, 'completed'))
            groups.held.add('idle')
            asked_while_idle = groups.asked.count('idle')

            h_row = await q.enqueue(_write('h'))
            await poll_until(_status_is(tmp_path, h_row, 'completed'))

            assert groups.asked.count('idle') == asked_while_idle == 1
            assert (await q.get_stats(group_id='idle'))['foreign_hold'] is None
            assert (await q.get_stats())['foreign_holds'] == {}
        finally:
            await q.close()

    @pytest.mark.asyncio
    async def test_with_no_gate_no_group_is_deferred(self, tmp_path):
        execute, _ran = _recording_execute()
        q = _queue(tmp_path, execute)
        await q.initialize()
        await q.start()
        try:
            g_row = await q.enqueue(_write('g'))
            await poll_until(_status_is(tmp_path, g_row, 'completed'))

            assert (await q.get_stats(group_id='g'))['foreign_hold'] is None
            assert (await q.get_stats())['foreign_holds'] == {}
        finally:
            await q.close()


class TestLostRace:
    @pytest.mark.asyncio
    async def test_a_deferred_write_returns_to_pending_with_no_attempt_spent(
        self, tmp_path, caplog,
    ):
        caplog.set_level(logging.INFO, logger='fused_memory.services.durable_queue')
        clock = FakeClock(_CLOCK_START)
        policy = RecordingParkPolicy()
        on_terminal, on_dead_letter = AsyncMock(), AsyncMock()
        execute, ran = _recording_execute(ForeignHoldDeferred('g', window_s=_WINDOW_S))
        q = _queue(
            tmp_path, execute, clock=clock, park_policy=policy,
            on_terminal=on_terminal, on_dead_letter=on_dead_letter,
        )
        await q.initialize()
        await q.start()
        try:
            g_row = await q.enqueue(_write('g'))
            await poll_until(lambda: ran == ['g'] and _row(tmp_path, g_row)['status'] == 'pending')

            row = _row(tmp_path, g_row)
            assert row['attempts'] == 0
            assert row['next_retry_at'] == clock.now + _WINDOW_S
            assert row['error'] is None
            on_terminal.assert_not_awaited()
            on_dead_letter.assert_not_awaited()
            assert policy.parked == []
            assert any(
                f'Item {g_row} ' in message and 'group_id=g' in message and 'deferred' in message
                for message in (record.getMessage() for record in caplog.records)
            )

            h_row = await q.enqueue(_write('h'))
            await poll_until(_status_is(tmp_path, h_row, 'completed'))

            clock.advance(_WINDOW_S)
            await poll_until(_status_is(tmp_path, g_row, 'completed'))
            assert _row(tmp_path, g_row)['attempts'] == 1
        finally:
            await q.close()

    @pytest.mark.asyncio
    async def test_a_deferred_parked_re_probe_stays_parked(self, tmp_path):
        clock = FakeClock(_CLOCK_START)
        policy = RecordingParkPolicy(retry_at=clock)
        execute, ran = _recording_execute(
            Exhausted('no credits remaining'), ForeignHoldDeferred('g', window_s=_WINDOW_S),
        )
        q = _queue(tmp_path, execute, clock=clock, park_policy=policy)
        await q.initialize()
        await q.start()
        try:
            g_row = await q.enqueue(_write('g'))
            await poll_until(lambda: len(ran) == 2 and _row(tmp_path, g_row)['status'] == 'parked')

            row = _row(tmp_path, g_row)
            assert row['attempts'] == 0
            assert row['next_retry_at'] == clock.now + _WINDOW_S
            assert row['error'].startswith('parked (test-park)')
            assert len(policy.parked) == 1
        finally:
            await q.close()
