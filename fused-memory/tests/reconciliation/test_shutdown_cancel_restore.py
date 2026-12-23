"""A run's drain follows its journal row (task 9757), so a cancellation before the
row leaves that run's events never drained. A cancellation after the row but
before the stages ends that run failed and re-buffers its events (task 9655), and
a cancellation during a failed chunk's restore does not suppress its escalation."""
from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Coroutine
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
import pytest_asyncio
from escalation.queue import EscalationQueue

from fused_memory.models.reconciliation import (
    EventSource,
    EventType,
    ReconciliationEvent,
    RunStatus,
    StageId,
    StageReport,
)
from fused_memory.reconciliation.harness import BacklogIterator
from reconciliation.blocked_calls import block_first_call, wait_until_entered
from reconciliation.harness_fixtures import make_harness_config, open_harness, stub_stage_runs

pytestmark = pytest.mark.medium

PROJECT_ID = 'test-project'
RUN_ID = 'run-cancelled-before-its-stages'


@pytest.fixture
def escalation_queue(tmp_path):
    return EscalationQueue(tmp_path / 'esc')


@pytest_asyncio.fixture
async def harness(tmp_path, escalation_queue):
    async with open_harness(
        tmp_path,
        taskmaster=AsyncMock(),
        config=make_harness_config(judge_enabled=False),
        known_projects={PROJECT_ID: '/tmp/test-project'},
        escalation_queue=escalation_queue,
    ) as h:
        yield h


async def _push_events(harness, count: int) -> None:
    for _ in range(count):
        await harness.buffer.push(ReconciliationEvent(
            id=str(uuid4()),
            type=EventType.episode_added,
            source=EventSource.agent,
            project_id=PROJECT_ID,
            timestamp=datetime.now(UTC),
            payload={},
        ))


async def _cancel_once_entered(
    coro: Coroutine[Any, Any, None], entered: asyncio.Event,
) -> asyncio.Task[None]:
    task = asyncio.create_task(coro)
    await wait_until_entered(entered, task)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    return task


@pytest.mark.asyncio
async def test_project_loop_shutdown_cancel_before_the_run_row_leaves_the_events_buffered(
    harness, monkeypatch,
):
    await _push_events(harness, 2)
    entered = block_first_call(monkeypatch, harness.journal, 'start_run')

    task = await _cancel_once_entered(harness._project_loop(PROJECT_ID), entered)

    assert task.cancelled()
    assert await harness.buffer.count_buffered(PROJECT_ID) == 2
    assert await harness.journal.get_recent_runs(PROJECT_ID) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('blocked', ['record_chunk_boundary', 'start_run'])
async def test_backlog_iterator_shutdown_cancel_before_the_run_row_leaves_the_in_flight_chunk_buffered(
    harness, monkeypatch, blocked,
):
    await _push_events(harness, 3)
    entered = block_first_call(monkeypatch, harness.journal, blocked)
    iterator = BacklogIterator(harness.config, harness.journal, harness.buffer, harness)

    task = await _cancel_once_entered(iterator.run(PROJECT_ID), entered)

    assert task.cancelled()
    assert await harness.buffer.count_buffered(PROJECT_ID) == 3
    assert await harness.journal.get_recent_runs(PROJECT_ID) == []


@pytest.mark.asyncio
async def test_backlog_chunk_failure_escalates_even_when_a_cancel_lands_during_its_restore(
    harness, escalation_queue, monkeypatch,
):
    """The cancel stands in for the iteration deadline expiring mid-restore. The
    chunk run's recon_failure is filed before its bookkeeping (task 5545), so the
    cancel cannot suppress it, and the restore still lands."""
    await _push_events(harness, 1)

    async def stage_1_raises(self, events, watermark, prior_reports, run_id, model=None):
        if self.stage_id is StageId.memory_consolidator:
            raise RuntimeError('chunk exploded')
        now = datetime.now(UTC)
        return StageReport(stage=self.stage_id, started_at=now, completed_at=now)

    stub_stage_runs(monkeypatch, stage_1_raises)
    original_restore = harness.buffer.restore_drained
    iterator_task_ref: list[asyncio.Task[None]] = []
    restores_entered: list[str] = []

    async def restore_cancelling_the_iterator(*args, **kwargs):
        restores_entered.append(kwargs['run_id'])
        iterator_task_ref[0].cancel()
        return await original_restore(*args, **kwargs)

    monkeypatch.setattr(harness.buffer, 'restore_drained', restore_cancelling_the_iterator)
    iterator = BacklogIterator(harness.config, harness.journal, harness.buffer, harness)

    tasks_before = asyncio.all_tasks()
    task = asyncio.create_task(iterator.run(PROJECT_ID))
    iterator_task_ref.append(task)
    with contextlib.suppress(asyncio.CancelledError):
        await task
    await asyncio.gather(*(asyncio.all_tasks() - tasks_before))

    assert task.cancelled()
    assert [e for e in escalation_queue.get_pending() if e.category == 'recon_failure']
    [run] = await harness.journal.get_recent_runs(PROJECT_ID)
    assert restores_entered == [run.id]
    assert run.status == RunStatus.failed
    assert await harness.buffer.count_buffered(PROJECT_ID) == 1


@pytest.mark.asyncio
async def test_backlog_chunk_boundary_failure_escalates_and_drains_nothing(
    harness, escalation_queue, monkeypatch,
):
    await _push_events(harness, 1)
    monkeypatch.setattr(
        harness.journal, 'record_chunk_boundary',
        AsyncMock(side_effect=RuntimeError('disk I/O error')),
    )
    iterator = BacklogIterator(harness.config, harness.journal, harness.buffer, harness)

    await iterator.run(PROJECT_ID)

    assert [e for e in escalation_queue.get_pending() if e.category == 'recon_backlog_overflow']
    assert await harness.buffer.count_buffered(PROJECT_ID) == 1
    assert await harness.journal.get_recent_runs(PROJECT_ID) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(('owner', 'blocked'), [
    ('journal', 'get_recent_runs'),
    ('taskmaster', 'get_tasks'),
    ('taskmaster', 'get_statuses_fresh'),
])
async def test_run_full_cycle_cancel_during_the_pre_stage_reads_ends_the_run_failed_and_rebuffers_its_events(
    harness, monkeypatch, owner, blocked,
):
    await _push_events(harness, 2)
    entered = block_first_call(monkeypatch, getattr(harness, owner), blocked)

    task = await _cancel_once_entered(
        harness.run_full_cycle(PROJECT_ID, 'unit-test', run_id=RUN_ID), entered,
    )

    assert task.cancelled()
    run = await harness.journal.get_run(RUN_ID)
    assert run is not None
    assert run.status == RunStatus.failed
    assert run.error is not None
    assert run.error.error_type == 'CancelledError'
    assert run.error.failed_stage is None
    assert await harness.buffer.count_buffered(PROJECT_ID) == 2
    assert harness.recon_busy_snapshot() == []


@pytest.mark.asyncio
async def test_a_run_in_its_pre_stage_reads_is_reported_busy_with_no_stage(harness, monkeypatch):
    entered = block_first_call(monkeypatch, harness.taskmaster, 'get_tasks')
    task = asyncio.create_task(harness.run_full_cycle(PROJECT_ID, 'unit-test', run_id=RUN_ID))
    try:
        await wait_until_entered(entered, task)

        assert [(e['run_id'], e['stage']) for e in harness.recon_busy_snapshot()] == [
            (RUN_ID, None),
        ]
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
