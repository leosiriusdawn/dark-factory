"""DurableWriteQueue's escalating attempt budget (task 12974).

An attempt the queue's own budget cancels counts as an overrun on the row,
and each overrun doubles the next attempt's budget up to
``write_timeout_max_seconds``. A write whose pipeline needs more than the base
budget therefore lands instead of dying after every retry overran the same
budget, as reify item 55091 did.
"""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
import time

import aiosqlite
import pytest
from _fm_polling import poll_until
from _queued_write_fixtures import queued

from fused_memory.services.durable_queue import DurableWriteQueue, QueueItem
from fused_memory.services.queued_writes import QueuedWrite

pytestmark = pytest.mark.medium

_BUDGET_S = 0.2
_GROUP = 'proj1'

# write_queue as production created it before budget_overruns existed.
_PRE_OVERRUNS_CREATE_TABLE = """\
CREATE TABLE IF NOT EXISTS write_queue (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    group_id    TEXT    NOT NULL,
    operation   TEXT    NOT NULL,
    payload     TEXT    NOT NULL,
    callback_type TEXT,
    status      TEXT    NOT NULL DEFAULT 'pending',
    attempts    INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    next_retry_at REAL  NOT NULL DEFAULT 0,
    created_at  REAL    NOT NULL,
    completed_at REAL,
    error       TEXT,
    executed    INTEGER
);
"""


def _queue(tmp_path, execute_write, **overrides) -> DurableWriteQueue:
    kwargs = {
        'data_dir': tmp_path / 'queue',
        'execute_write': execute_write,
        'workers_per_group': 1,
        'semaphore_limit': 5,
        'retry_base_seconds': 0.01,
        'retry_max_delay_seconds': 0.05,
        'write_timeout_seconds': _BUDGET_S,
    }
    kwargs.update(overrides)
    return DurableWriteQueue(**kwargs)


def _write() -> QueuedWrite:
    return queued(
        'add_episode',
        {'content': 'slow', 'group_id': _GROUP, 'name': 'ep', '_write_op_id': 'W1'},
        group_id=_GROUP,
    )


def _row(tmp_path, item_id: int) -> dict:
    db_path = tmp_path / 'queue' / 'write_queue.db'
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute('SELECT * FROM write_queue WHERE id = ?', (item_id,)).fetchone()
    assert row is not None
    return dict(row)


@pytest.mark.timing(
    reason='the queue attempt budget is the behaviour under test: an attempt '
    'slower than the base budget must overrun it',
)
class _SlowerThanTheBase:
    """An executor whose every attempt needs 1.5x the base budget.

    Its wake is a timer due after the base budget's, so under the base budget
    every attempt overruns, stall or not: why _kill_without_escalation keeps it.
    """

    def __init__(self) -> None:
        self.calls = 0

    async def __call__(self, value: QueuedWrite) -> dict:
        self.calls += 1
        await asyncio.sleep(1.5 * _BUDGET_S)
        return {'ok': True}


@pytest.mark.timing(
    reason='the queue attempt budget is the behaviour under test: an attempt '
    'slower than the base budget must overrun it',
)
class _SlowerThanTheBaseWithoutATimer:
    """Needs 1.5x the base budget, spent yielding rather than waiting on a timer.

    After a host stall a timer wake queues behind the budget's equally overdue
    expiry and loses; an already-queued step runs first, so it lands under any budget it fits.
    """

    def __init__(self) -> None:
        self.calls = 0

    async def __call__(self, value: QueuedWrite) -> dict:
        self.calls += 1
        loop = asyncio.get_running_loop()
        started = loop.time()
        while loop.time() - started < 1.5 * _BUDGET_S:
            await asyncio.sleep(0)
        return {'ok': True}


async def _completed(q: DurableWriteQueue):
    stats = await q.get_stats()
    return stats if stats['counts'].get('completed') else None


@pytest.mark.timing(
    reason='the queue attempt budget is the behaviour under test: an attempt '
    'slower than the base budget must overrun it',
)
async def _kill_without_escalation(tmp_path) -> tuple[int, list]:
    """Run a slower-than-base write through a non-escalating queue until it dies."""
    outcomes: list[tuple[str, str, str | None]] = []

    async def on_terminal(write_op_id, status, error):
        outcomes.append((write_op_id, status, error))

    q = _queue(
        tmp_path, _SlowerThanTheBase(),
        max_attempts=2, transient_max_attempts=2, on_terminal=on_terminal,
    )
    await q.initialize()
    await q.start()
    try:
        item_id = await q.enqueue(_write())
        await poll_until(lambda: outcomes, timeout=20.0)
    finally:
        await q.close()
    return item_id, outcomes


@pytest.mark.timing(
    reason='the queue attempt budget is the behaviour under test: an attempt '
    'slower than the base budget must overrun it',
)
class TestEscalatingAttemptBudget:
    @pytest.mark.asyncio
    async def test_a_write_slower_than_the_base_budget_lands_once_its_budget_escalates(
        self, tmp_path
    ):
        execute = _SlowerThanTheBase()
        q = _queue(
            tmp_path, execute,
            write_timeout_max_seconds=8 * _BUDGET_S, transient_max_attempts=6,
        )
        await q.initialize()
        await q.start()
        try:
            item_id = await q.enqueue(_write())
            stats = await poll_until(lambda: _completed(q), timeout=20.0)
        finally:
            await q.close()

        assert stats['counts'] == {'completed': 1}
        assert execute.calls >= 2
        assert _row(tmp_path, item_id)['budget_overruns'] >= 1

    @pytest.mark.asyncio
    async def test_without_escalation_the_same_write_dies_overrunning_the_same_budget(
        self, tmp_path
    ):
        item_id, outcomes = await _kill_without_escalation(tmp_path)

        [(write_op_id, status, error)] = outcomes
        assert (write_op_id, status) == ('W1', 'dead')
        assert error.startswith('AttemptBudgetOverrun: ')
        assert f'{_BUDGET_S}s' in error
        assert _row(tmp_path, item_id)['budget_overruns'] == 2

    @pytest.mark.asyncio
    async def test_replay_keeps_the_learned_budget(self, tmp_path):
        item_id, _ = await _kill_without_escalation(tmp_path)
        assert _row(tmp_path, item_id)['budget_overruns'] == 2

        # Initialized but never started, so replay only persists: no worker
        # claims the row before it is read.
        q = _queue(tmp_path, _SlowerThanTheBase())
        await q.initialize()
        try:
            assert await q.replay_dead() == 1
        finally:
            await q.close()

        row = _row(tmp_path, item_id)
        assert (row['status'], row['attempts'], row['budget_overruns']) == ('pending', 0, 2)

    @pytest.mark.asyncio
    async def test_a_replayed_write_lands_first_try_under_its_learned_budget(self, tmp_path):
        item_id, _ = await _kill_without_escalation(tmp_path)

        execute = _SlowerThanTheBaseWithoutATimer()
        q = _queue(tmp_path, execute, write_timeout_max_seconds=8 * _BUDGET_S)
        await q.initialize()
        try:
            assert await q.replay_dead() == 1
            await q.start()
            stats = await poll_until(lambda: _completed(q), timeout=20.0)
        finally:
            await q.close()

        assert stats['counts'] == {'completed': 1}
        assert execute.calls == 1
        assert _row(tmp_path, item_id)['budget_overruns'] == 2


class TestBudgetOverrunsCounter:
    @pytest.mark.asyncio
    async def test_a_failure_that_is_not_the_queue_budget_does_not_escalate(self, tmp_path):
        calls = 0

        async def backend_times_out_once(value):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise TimeoutError('backend budget')
            return {'ok': True}

        q = _queue(tmp_path, backend_times_out_once, write_timeout_max_seconds=8 * _BUDGET_S)
        await q.initialize()
        await q.start()
        try:
            item_id = await q.enqueue(_write())
            await poll_until(lambda: _completed(q))
        finally:
            await q.close()

        assert calls == 2
        assert _row(tmp_path, item_id)['budget_overruns'] == 0

    @pytest.mark.asyncio
    async def test_a_queue_db_from_before_the_column_is_migrated(self, tmp_path):
        data_dir = tmp_path / 'queue'
        data_dir.mkdir(parents=True)
        async with aiosqlite.connect(str(data_dir / 'write_queue.db')) as legacy:
            await legacy.execute(_PRE_OVERRUNS_CREATE_TABLE)
            cursor = await legacy.execute(
                'INSERT INTO write_queue '
                '(group_id, operation, payload, callback_type, status, created_at) '
                "VALUES (?, ?, ?, ?, 'pending', ?)",
                (_GROUP, 'add_episode', '{"content": "pre-migration"}', None, time.time()),
            )
            item_id = cursor.lastrowid
            assert item_id is not None
            await legacy.commit()

        async def lands(value):
            return {'ok': True}

        q = _queue(tmp_path, lands)
        await q.initialize()
        try:
            with contextlib.closing(sqlite3.connect(data_dir / 'write_queue.db')) as conn:
                columns = tuple(
                    row[1] for row in conn.execute('PRAGMA table_info(write_queue)')
                )
            assert columns == tuple(QueueItem.__slots__)
            assert columns[-1] == 'budget_overruns'
            assert _row(tmp_path, item_id)['budget_overruns'] == 0

            await q.start()
            await poll_until(lambda: _completed(q))
        finally:
            await q.close()

        assert _row(tmp_path, item_id)['status'] == 'completed'
