"""ReconciliationHarness.drive: one lifecycle for full and backlog-chunk runs (task 9757).

The run row is written before any event is drained under it, and every way a
run ends either completes the row or ends it failed with its own drained
events buffered again. Each case runs for both kinds: a FULL run drains every
buffered event, a BACKLOG_CHUNK run drains exactly its request's ids.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
import pytest_asyncio
from escalation.queue import EscalationQueue
from shared.cli_invoke import AllAccountsCappedException

from fused_memory.models.reconciliation import EventSource as EventOrigin
from fused_memory.models.reconciliation import (
    EventType,
    ReconciliationEvent,
    ReconciliationRun,
    RunStatus,
    StageId,
    StageReport,
)
from fused_memory.recon_state import event_buffer as event_buffer_module
from fused_memory.recon_state import journal as journal_module
from fused_memory.reconciliation.harness import ReconciliationHarness
from fused_memory.reconciliation.run_context import RunKind, RunRequest
from reconciliation.blocked_calls import block_first_call, wait_until_entered
from reconciliation.harness_fixtures import make_harness_config, open_harness, stub_stage_runs

pytestmark = pytest.mark.medium

PROJECT_ID = 'test-project'
KINDS = [RunKind.FULL, RunKind.BACKLOG_CHUNK]
DRAIN_METHOD = {RunKind.FULL: 'drain', RunKind.BACKLOG_CHUNK: 'drain_by_ids'}

FakeRun = Callable[..., Awaitable[StageReport]]


@pytest.fixture
def escalation_queue(tmp_path):
    return EscalationQueue(tmp_path / 'esc')


@asynccontextmanager
async def _open_driver_harness(
    tmp_path: Path, escalation_queue: EscalationQueue, **config_overrides: Any,
) -> AsyncIterator[ReconciliationHarness]:
    async with open_harness(
        tmp_path,
        taskmaster=AsyncMock(),
        config=make_harness_config(judge_enabled=False, **config_overrides),
        known_projects={PROJECT_ID: '/tmp/test-project'},
        escalation_queue=escalation_queue,
    ) as h:
        yield h


@pytest_asyncio.fixture
async def harness(tmp_path, escalation_queue):
    async with _open_driver_harness(tmp_path, escalation_queue) as h:
        yield h


def _report(stage_id: StageId) -> StageReport:
    now = datetime.now(UTC)
    return StageReport(stage=stage_id, started_at=now, completed_at=now)


async def _completing_stage(self, events, watermark, prior_reports, run_id, model=None):
    return _report(self.stage_id)


def _parking_at(stage_id: StageId, entered: asyncio.Event) -> FakeRun:
    async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
        if self.stage_id is stage_id:
            entered.set()
            await asyncio.Event().wait()
        return _report(self.stage_id)

    return fake_run


async def _push_events(harness: ReconciliationHarness, count: int) -> None:
    for _ in range(count):
        await harness.buffer.push(ReconciliationEvent(
            id=str(uuid4()),
            type=EventType.episode_added,
            source=EventOrigin.agent,
            project_id=PROJECT_ID,
            timestamp=datetime.now(UTC),
            payload={},
        ))


async def request_for(kind: RunKind, harness: ReconciliationHarness) -> tuple[RunRequest, set[str]]:
    """Buffer 3 events and build *kind*'s request; return it with the ids it owns."""
    await _push_events(harness, 3)
    buffered = await harness.buffer.peek_buffered(PROJECT_ID, limit=3)
    if kind is RunKind.FULL:
        return RunRequest.full(PROJECT_ID, 'unit-test'), {e.id for e in buffered}
    chunk = buffered[:2]
    request = RunRequest.backlog_chunk(PROJECT_ID, 'backlog_chunk:1:2', events=chunk)
    return request, {e.id for e in chunk}


async def _buffered_ids(harness: ReconciliationHarness) -> set[str]:
    return {e.id for e in await harness.buffer.peek_buffered(PROJECT_ID, limit=100)}


async def _drained_ids(harness: ReconciliationHarness, run_id: str) -> set[str]:
    return {e.id for e in await harness.buffer.get_drained_events(PROJECT_ID, run_id)}


async def _cancel_once_entered(
    coro: Awaitable[ReconciliationRun], entered: asyncio.Event,
) -> asyncio.Task[ReconciliationRun]:
    task = asyncio.ensure_future(coro)
    await wait_until_entered(entered, task)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    return task


async def _failed_row(harness: ReconciliationHarness, run_id: str) -> ReconciliationRun:
    row = await harness.journal.get_run(run_id)
    assert row is not None
    assert row.status == RunStatus.failed
    assert row.error is not None
    return row


# --- Row 1 and invariant 10 -------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_a_completed_run_drains_its_own_events_and_counts_them_before_stage_1(
    harness, monkeypatch, kind,
):
    request, own = await request_for(kind, harness)
    count_at_stage_1: list[int] = []

    async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
        if self.stage_id is StageId.memory_consolidator:
            row = await harness.journal.get_run(run_id)
            assert row is not None
            count_at_stage_1.append(row.events_processed)
        return _report(self.stage_id)

    stub_stage_runs(monkeypatch, fake_run)

    run = await harness.drive(request)

    assert run.status == RunStatus.completed
    row = await harness.journal.get_run(request.run_id)
    assert row is not None
    assert row.status == RunStatus.completed
    assert set(row.stage_reports) == set(StageId)
    assert (await harness.journal.get_watermark(PROJECT_ID)).last_full_run_id == request.run_id
    assert await _drained_ids(harness, request.run_id) == own
    assert len(await _buffered_ids(harness)) == 3 - len(own)
    assert row.events_processed == len(own)
    assert count_at_stage_1 == [len(own)]


# --- Invariant 1 ------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_the_run_row_is_running_when_its_drain_is_called(harness, monkeypatch, kind):
    request, _ = await request_for(kind, harness)
    stub_stage_runs(monkeypatch, _completing_stage)
    name = DRAIN_METHOD[kind]
    original = getattr(harness.buffer, name)
    seen: list[tuple[str | None, RunStatus | None]] = []

    async def spy(*args, **kwargs):
        row = await harness.journal.get_run(request.run_id)
        seen.append((kwargs.get('run_id'), None if row is None else row.status))
        return await original(*args, **kwargs)

    monkeypatch.setattr(harness.buffer, name, spy)

    await harness.drive(request)

    assert seen == [(request.run_id, RunStatus.running)]


# --- Row 2 ------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_a_cancel_in_a_stage_ends_the_run_failed_and_rebuffers_its_events(
    harness, monkeypatch, kind,
):
    request, _ = await request_for(kind, harness)
    entered = asyncio.Event()
    stub_stage_runs(monkeypatch, _parking_at(StageId.task_knowledge_sync, entered))

    await _cancel_once_entered(harness.drive(request), entered)

    row = await _failed_row(harness, request.run_id)
    assert row.error is not None
    assert row.error.error_type == 'CancelledError'
    assert row.error.failed_stage == StageId.task_knowledge_sync
    assert len(await _buffered_ids(harness)) == 3
    assert harness.recon_busy_snapshot() == []


# --- Row 3 ------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_a_cancel_after_the_completion_commit_keeps_the_run_completed(
    harness, monkeypatch, caplog, kind,
):
    request, own = await request_for(kind, harness)
    stub_stage_runs(monkeypatch, _completing_stage)
    entered = asyncio.Event()
    original_complete_run = harness.journal.complete_run

    async def complete_run_then_stall(run_id, status):
        await original_complete_run(run_id, status)
        if status == 'completed':
            entered.set()
            await asyncio.Event().wait()

    monkeypatch.setattr(harness.journal, 'complete_run', complete_run_then_stall)

    with caplog.at_level(logging.WARNING):
        await _cancel_once_entered(harness.drive(request), entered)

    row = await harness.journal.get_run(request.run_id)
    assert row is not None
    assert row.status == RunStatus.completed
    assert row.error is None
    assert await _drained_ids(harness, request.run_id) == own
    assert len(await _buffered_ids(harness)) == 3 - len(own)
    assert any(
        r.getMessage() == 'reconciliation.run_end_skipped_after_durable_completion'
        for r in caplog.records
    )


# --- Row 4, in-process cancel before the first stage ------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
@pytest.mark.parametrize('where', ['drain', 'pre_stage_read'])
async def test_a_cancel_before_the_first_stage_ends_the_row_failed_with_its_events_buffered(
    harness, monkeypatch, kind, where,
):
    request, _ = await request_for(kind, harness)
    stub_stage_runs(monkeypatch, _completing_stage)
    if where == 'drain':
        entered = block_first_call(monkeypatch, harness.buffer, DRAIN_METHOD[kind])
    else:
        entered = block_first_call(monkeypatch, harness.taskmaster, 'get_tasks')

    await _cancel_once_entered(harness.drive(request), entered)

    row = await _failed_row(harness, request.run_id)
    assert row.error is not None
    assert row.error.error_type == 'CancelledError'
    assert row.error.failed_stage is None
    assert len(await _buffered_ids(harness)) == 3
    assert await _drained_ids(harness, request.run_id) == set()


# --- Row 4, hard-kill stand-in ----------------------------------------------


def _advance_store_clocks(monkeypatch: pytest.MonkeyPatch, seconds: float) -> None:
    """Move the journal's and the buffer's wall clock forward by ``seconds``.

    Ages the run row and its lock heartbeat past the reaper's cutoff without
    sleeping in real time.
    """
    real = datetime

    class _Shifted(datetime):
        @classmethod
        def now(cls, tz=None):
            return real.now(tz) + timedelta(seconds=seconds)

    for module in (journal_module, event_buffer_module):
        monkeypatch.setattr(module, 'datetime', _Shifted)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_a_run_killed_after_its_drain_is_recovered_by_the_stale_run_reaper(
    tmp_path, escalation_queue, monkeypatch, kind,
):
    # stale_run_recovery_seconds is gt=0, so the row must age past 1s.
    async with _open_driver_harness(
        tmp_path, escalation_queue, stale_run_recovery_seconds=1,
    ) as harness:
        request, own = await request_for(kind, harness)
        entered = asyncio.Event()
        stub_stage_runs(monkeypatch, _parking_at(StageId.memory_consolidator, entered))
        parked = asyncio.ensure_future(harness.drive(request))
        try:
            await wait_until_entered(entered, parked)
            assert await _drained_ids(harness, request.run_id) == own
            _advance_store_clocks(monkeypatch, 2)

            await harness._recover_stale_runs()

            await _failed_row(harness, request.run_id)
            assert len(await _buffered_ids(harness)) == 3
        finally:
            parked.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await parked
        assert len(await _buffered_ids(harness)) == 3


# --- Row 7 ------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_a_capped_stage_defers_the_run_and_rebuffers_its_events(
    harness, escalation_queue, monkeypatch, kind,
):
    request, _ = await request_for(kind, harness)

    async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
        if self.stage_id is StageId.memory_consolidator:
            raise AllAccountsCappedException(retries=3, elapsed_secs=1.0, label='stage')
        return _report(self.stage_id)

    stub_stage_runs(monkeypatch, fake_run)

    run = await harness.drive(request)

    assert run.status == RunStatus.failed
    row = await _failed_row(harness, request.run_id)
    assert row.error is not None
    assert row.error.deferred is True
    assert len(await _buffered_ids(harness)) == 3
    assert [e for e in escalation_queue.get_pending() if e.category == 'recon_failure'] == []
