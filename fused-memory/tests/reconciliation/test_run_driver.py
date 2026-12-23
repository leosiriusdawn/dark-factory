"""ReconciliationHarness.drive: one lifecycle for every run kind (tasks 9757, 9762).

The run row is written before any event is drained under it, and every way a
run ends either completes the row or ends it failed with its own drained
events buffered again. A FULL run drains every buffered event, a
BACKLOG_CHUNK run drains exactly its request's ids, and a REMEDIATION pass
drains none, so the events buffered beside it stay buffered.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
import pytest_asyncio
from escalation.queue import EscalationQueue
from shared.cli_invoke import AllAccountsCappedException

from fused_memory.models.reconciliation import (
    AssembledPayload,
    EventType,
    ReconciliationEvent,
    ReconciliationRun,
    RunStatus,
    RunType,
    StageAgentOutcome,
    StageId,
    StageReport,
)
from fused_memory.models.reconciliation import EventSource as EventOrigin
from fused_memory.reconciliation.active_runs import ActiveRunRegistry
from fused_memory.reconciliation.harness import ReconciliationHarness
from fused_memory.reconciliation.run_context import (
    RunContext,
    RunKind,
    RunRequest,
    TreeSnapshot,
)
from fused_memory.reconciliation.scope_freshness import (
    build_scope_snapshot_metadata,
    compute_scope_signature,
)
from fused_memory.reconciliation.stages.integrity_check import IntegrityCheck
from fused_memory.reconciliation.stages.memory_consolidator import MemoryConsolidator
from fused_memory.reconciliation.stages.task_knowledge_sync import TaskKnowledgeSync
from fused_memory.reconciliation.task_filter import FilteredTaskTree
from fused_memory.services.memory_service import MemoryService
from fused_memory.services.overreach_shadow import OverreachFlagPage
from reconciliation._cycle_progress_fixtures import FakeClock
from reconciliation.blocked_calls import block_first_call, wait_until_entered
from reconciliation.consolidator_fixtures import make_scope
from reconciliation.harness_fixtures import (
    make_harness,
    make_harness_config,
    make_memory_service,
    open_event_buffer,
    open_harness,
    open_journal,
    stub_stage_runs,
)
from reconciliation.remediation_pass_fixtures import (
    finding_citing,
    in_progress_task,
    seed_persistence,
)

pytestmark = pytest.mark.medium

PROJECT_ID = 'test-project'
TEST_PROJECT_ROOT = '/tmp/test-project'
FOREIGN_PROJECT_ID = 'other-project'
FOREIGN_PROJECT_ROOT = '/tmp/other-project'
PARENT_RUN_ID = 'parent-run-id'
CITED_TASK_ID = '901'
KINDS = [RunKind.FULL, RunKind.BACKLOG_CHUNK]
ALL_KINDS = [*KINDS, RunKind.REMEDIATION]
DRAIN_METHOD = {RunKind.FULL: 'drain', RunKind.BACKLOG_CHUNK: 'drain_by_ids'}

FakeRun = Callable[..., Awaitable[StageReport]]


@pytest.fixture
def escalation_queue(tmp_path):
    return EscalationQueue(tmp_path / 'esc')


@asynccontextmanager
async def _open_driver_harness(
    tmp_path: Path,
    escalation_queue: EscalationQueue,
    *,
    known_projects: dict[str, str] | None = None,
    active_runs: ActiveRunRegistry | None = None,
    memory_service: MemoryService | None = None,
    taskmaster: AsyncMock | None = None,
    **config_overrides: Any,
) -> AsyncIterator[ReconciliationHarness]:
    async with open_harness(
        tmp_path,
        taskmaster=AsyncMock() if taskmaster is None else taskmaster,
        config=make_harness_config(**{'judge_enabled': False, **config_overrides}),
        known_projects=known_projects or {PROJECT_ID: TEST_PROJECT_ROOT},
        escalation_queue=escalation_queue,
        active_runs=active_runs,
        memory_service=memory_service,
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


def remediation_request(
    *,
    findings: list[dict] | None = None,
    tree: TreeSnapshot | None = None,
    project_root: str = TEST_PROJECT_ROOT,
) -> RunRequest:
    """A remediation request for ``PROJECT_ID`` rooted at *project_root*.

    By default it carries one referenceable actionable finding citing
    ``CITED_TASK_ID`` and a tree holding that task, read now.
    """
    if findings is None:
        findings = [finding_citing(CITED_TASK_ID)]
    if tree is None:
        tree = TreeSnapshot(
            tree=FilteredTaskTree(active_tasks=[in_progress_task(CITED_TASK_ID)], total_count=1),
            read_at=datetime.now(UTC),
        )
    return RunRequest.remediation(
        make_scope(PROJECT_ID, project_root),
        parent_run_id=PARENT_RUN_ID, findings=findings, tree=tree,
    )


async def request_for(kind: RunKind, harness: ReconciliationHarness) -> tuple[RunRequest, set[str]]:
    """Buffer 3 events and build *kind*'s request; return it with the ids it owns.

    A remediation request owns none of them.
    """
    await _push_events(harness, 3)
    buffered = await harness.buffer.peek_buffered(PROJECT_ID, limit=3)
    if kind is RunKind.FULL:
        return RunRequest.full(PROJECT_ID, 'unit-test'), {e.id for e in buffered}
    if kind is RunKind.REMEDIATION:
        return remediation_request(), set()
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


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_each_stage_runs_under_a_context_carrying_the_runs_own_values(
    harness, monkeypatch, kind,
):
    request, _ = await request_for(kind, harness)
    contexts: list[RunContext] = []
    stage_2_tree_read_at: list[datetime | None] = []
    original_for_stage = RunContext.for_stage

    def spy_for_stage(self, stage):
        ctx = original_for_stage(self, stage)
        contexts.append(ctx)
        return ctx

    async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
        if isinstance(self, TaskKnowledgeSync):
            stage_2_tree_read_at.append(self.filtered_task_tree_fetched_at)
        return _report(self.stage_id)

    monkeypatch.setattr(RunContext, 'for_stage', spy_for_stage)
    stub_stage_runs(monkeypatch, fake_run)

    await harness.drive(request)

    row = await harness.journal.get_run(request.run_id)
    assert row is not None
    assert [ctx.stage for ctx in contexts] == list(StageId)
    assert {ctx.run_id for ctx in contexts} == {request.run_id}
    assert {ctx.kind for ctx in contexts} == {kind}
    assert {ctx.scope.project_id for ctx in contexts} == {PROJECT_ID}
    assert {ctx.model for ctx in contexts} == {request.tier.model}
    assert {ctx.window_start for ctx in contexts} == {row.started_at}
    assert {ctx.tree_read_at for ctx in contexts} == set(stage_2_tree_read_at)
    (fence,) = {ctx.cycle_fence for ctx in contexts}
    (tree_read_at,) = stage_2_tree_read_at
    assert tree_read_at is not None
    assert row.started_at <= tree_read_at <= fence


@pytest.mark.asyncio
async def test_run_full_cycle_refuses_an_assembled_payload_without_its_events(harness):
    await _push_events(harness, 1)

    with pytest.raises(ValueError, match='assembled_payload'):
        await harness.run_full_cycle(
            PROJECT_ID, 'unit-test', assembled_payload=AssembledPayload(events=[]),
        )

    assert await harness.journal.get_recent_runs(PROJECT_ID) == []
    assert len(await _buffered_ids(harness)) == 1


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
@pytest.mark.parametrize('kind', ALL_KINDS)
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
    assert await _drained_ids(harness, request.run_id) == set()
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


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_a_cancel_after_the_drain_commits_ends_the_row_failed_with_its_events_buffered(
    harness, monkeypatch, kind,
):
    """The drain commits, then the cancel lands before it returns: the
    cancellation arm still finds the rows and buffers them again (the
    unshielded-drain rationale on ReconciliationHarness._take_run_events)."""
    request, own = await request_for(kind, harness)
    stub_stage_runs(monkeypatch, _completing_stage)
    name = DRAIN_METHOD[kind]
    original = getattr(harness.buffer, name)
    entered = asyncio.Event()

    async def drain_then_park(*args, **kwargs):
        await original(*args, **kwargs)
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(harness.buffer, name, drain_then_park)

    task = asyncio.ensure_future(harness.drive(request))
    await wait_until_entered(entered, task)
    assert await _drained_ids(harness, request.run_id) == own
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    row = await _failed_row(harness, request.run_id)
    assert row.error is not None
    assert row.error.error_type == 'CancelledError'
    assert len(await _buffered_ids(harness)) == 3
    assert await _drained_ids(harness, request.run_id) == set()


# --- Row 4, hard-kill stand-in ----------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_a_run_killed_after_its_drain_is_recovered_by_its_successors_startup(
    tmp_path, escalation_queue, monkeypatch, kind,
):
    """The production store layout of task 9655: a dead instance's run parks
    after its drain, still holding the lock, and a live instance on the same
    stores recovers it at startup, whatever its age."""
    config = make_harness_config(judge_enabled=False)
    known_projects = {PROJECT_ID: '/tmp/test-project'}
    async with (
        open_journal(tmp_path / 'journal') as journal,
        open_event_buffer(tmp_path / 'events.db', instance_id='dead-predecessor') as dead_buffer,
        open_event_buffer(tmp_path / 'events.db', instance_id='live') as live_buffer,
    ):
        dead = make_harness(
            journal=journal, event_buffer=dead_buffer, taskmaster=AsyncMock(),
            config=config, known_projects=known_projects, escalation_queue=escalation_queue,
        )
        live = make_harness(
            journal=journal, event_buffer=live_buffer, taskmaster=AsyncMock(),
            config=config, known_projects=known_projects, escalation_queue=escalation_queue,
        )
        request, own = await request_for(kind, dead)
        assert await dead_buffer.mark_run_active(PROJECT_ID)
        entered = asyncio.Event()
        stub_stage_runs(monkeypatch, _parking_at(StageId.memory_consolidator, entered))
        parked = asyncio.ensure_future(dead.drive(request))
        try:
            await wait_until_entered(entered, parked)
            assert await _drained_ids(dead, request.run_id) == own

            await live._recover_predecessor_runs()

            await _failed_row(live, request.run_id)
            assert len(await _buffered_ids(live)) == 3
        finally:
            parked.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await parked
        assert len(await _buffered_ids(live)) == 3


# --- Row 7 ------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ALL_KINDS)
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
    assert await _drained_ids(harness, request.run_id) == set()
    assert [
        e for e in escalation_queue.get_pending()
        if e.category in ('recon_failure', 'recon_integrity_issue')
    ] == []


# --- Remediation (task 9762) ------------------------------------------------


def _records_named(caplog, message: str) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.getMessage() == message]


def _pending_in(escalation_queue: EscalationQueue, category: str) -> list:
    return [e for e in escalation_queue.get_pending() if e.category == category]


@pytest.mark.asyncio
async def test_a_completed_remediation_pass_records_its_parent_and_drains_nothing(
    harness, monkeypatch, caplog,
):
    request, _ = await request_for(RunKind.REMEDIATION, harness)
    last_full_run_before = (await harness.journal.get_watermark(PROJECT_ID)).last_full_run_id
    stage_1_findings: list[list[dict] | None] = []
    stage_2_remediation_mode: list[bool] = []

    async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
        if isinstance(self, MemoryConsolidator):
            stage_1_findings.append(self.remediation_findings)
        if isinstance(self, TaskKnowledgeSync):
            stage_2_remediation_mode.append(self.remediation_mode)
        return _report(self.stage_id)

    stub_stage_runs(monkeypatch, fake_run)

    with caplog.at_level(logging.INFO):
        run = await harness.drive(request)

    assert run.status == RunStatus.completed
    row = await harness.journal.get_run(request.run_id)
    assert row is not None
    assert row.status == RunStatus.completed
    assert row.run_type == RunType.remediation
    assert row.triggered_by == PARENT_RUN_ID
    assert row.events_processed == 0
    assert set(row.stage_reports) == set(StageId)
    watermark = await harness.journal.get_watermark(PROJECT_ID)
    assert watermark.last_full_run_id == last_full_run_before
    assert len(await _buffered_ids(harness)) == 3
    assert await _drained_ids(harness, request.run_id) == set()
    for message in ('reconciliation.remediation_started', 'reconciliation.remediation_completed'):
        (record,) = _records_named(caplog, message)
        assert getattr(record, 'run_id', None) == request.run_id
        assert getattr(record, 'parent_run_id', None) == PARENT_RUN_ID
    assert stage_1_findings == [list(request.findings)]
    assert stage_2_remediation_mode == [True]


@pytest.mark.asyncio
async def test_a_remediation_pass_shows_stage_1_no_overreach_flags_and_stage_3_no_tree(
    tmp_path, escalation_queue, monkeypatch,
):
    """A remediation pass's Stage 1 payload renders no overreach flags, so the
    pass neither fetches a page nor acknowledges one; its Stage 3 does no
    task-dump spot-check (task 1661), so it is handed no tree."""
    memory_service = make_memory_service()
    shadow = AsyncMock()
    shadow.overreach_flag_page = AsyncMock(
        return_value=OverreachFlagPage(graph=PROJECT_ID, flags=(), omitted=0),
    )
    memory_service.overreach_shadow = shadow
    async with _open_driver_harness(
        tmp_path, escalation_queue, memory_service=memory_service,
    ) as harness:
        request = remediation_request()
        stage_1_flags: list[OverreachFlagPage | None] = []
        stage_3_trees: list[FilteredTaskTree | None] = []

        async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
            if isinstance(self, MemoryConsolidator):
                stage_1_flags.append(self.overreach_flags)
            if isinstance(self, IntegrityCheck):
                stage_3_trees.append(self.filtered_task_tree)
            return _report(self.stage_id)

        stub_stage_runs(monkeypatch, fake_run)

        run = await harness.drive(request)

    assert run.status == RunStatus.completed
    assert stage_1_flags == [None]
    assert stage_3_trees == [None]
    shadow.overreach_flag_page.assert_not_awaited()
    shadow.acknowledge.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failing_remediation_tail_keeps_the_pass_completed(
    tmp_path, escalation_queue, monkeypatch, caplog,
):
    async with _open_driver_harness(tmp_path, escalation_queue, judge_enabled=True) as harness:
        request = remediation_request()
        stub_stage_runs(monkeypatch, _completing_stage)
        monkeypatch.setattr(
            harness.journal, 'mark_judge_pending',
            AsyncMock(side_effect=RuntimeError('judge marker write failed')),
        )

        with caplog.at_level(logging.WARNING):
            run = await harness.drive(request)

        assert run.status == RunStatus.completed
        row = await harness.journal.get_run(request.run_id)
        assert row is not None
        assert row.status == RunStatus.completed
        assert row.error is None
    assert _pending_in(escalation_queue, 'recon_integrity_issue') == []
    tail_failures = [
        r for r in caplog.records
        if r.levelno == logging.WARNING
        and r.getMessage().startswith('reconciliation.post_completion_tail_failed')
    ]
    assert len(tail_failures) == 1


@pytest.mark.asyncio
async def test_a_failing_judge_spawn_still_escalates_a_persistent_finding(
    tmp_path, escalation_queue, monkeypatch, caplog,
):
    """The judge is fire-and-forget and the persistence-gated escalation does
    not read its marker, so a judge spawn failure is logged and the pass still
    escalates a finding that has persisted past the threshold."""
    finding = {
        'description': 'Stale edge: uses_framework->React on project_alpha',
        'severity': 'moderate',
        'actionable': True,
        'category': 'memory_stale',
        'affected_ids': ['edge-abc123'],
        'suggested_action': 'Delete stale edge',
    }
    async with _open_driver_harness(tmp_path, escalation_queue, judge_enabled=True) as harness:
        await seed_persistence(harness.journal, [finding])
        request = remediation_request(findings=[finding])

        async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
            now = datetime.now(UTC)
            flagged = [finding] if isinstance(self, IntegrityCheck) else []
            return StageReport(
                stage=self.stage_id, started_at=now, completed_at=now, items_flagged=flagged,
            )

        stub_stage_runs(monkeypatch, fake_run)
        monkeypatch.setattr(
            harness.journal, 'mark_judge_pending',
            AsyncMock(side_effect=RuntimeError('judge marker write failed')),
        )

        with caplog.at_level(logging.WARNING):
            run = await harness.drive(request)

    assert run.status == RunStatus.completed
    (issue,) = [
        e for e in _pending_in(escalation_queue, 'recon_integrity_issue')
        if e.summary.startswith('Persistently unresolved after remediation')
    ]
    assert finding['description'] in issue.summary
    (judge_failure,) = [
        r for r in caplog.records
        if r.levelno == logging.WARNING
        and r.getMessage().startswith('reconciliation.post_completion_tail_failed')
    ]
    assert 'judge marker write failed' in judge_failure.getMessage()


def _scope_correction_finding() -> dict:
    """An actionable cross-project scope-correction finding about a foreign task."""
    return {
        'description': f'Thread on {FOREIGN_PROJECT_ID}:77 is filed under {PROJECT_ID}',
        'severity': 'moderate',
        'actionable': True,
        'category': 'cross_project_routing',
        'cited_tasks': [{'project_id': FOREIGN_PROJECT_ID, 'task_id': '77'}],
        'suggested_action': 'Re-scope the thread',
    }


def _unchanged_since_its_snapshot(finding: dict) -> tuple[AsyncMock, MemoryService]:
    """A taskmaster and a memory service under which *finding*'s subject task is
    unchanged since the freshness snapshot the memory service holds for it."""
    signature = compute_scope_signature(finding, PROJECT_ID)
    assert signature is not None
    task_ref, flag_key = signature
    subject = {
        'id': 77, 'status': 'pending',
        'updatedAt': '2026-12-01T00:00:00+00:00', 'description': 'A foreign task',
    }
    snapshot = build_scope_snapshot_metadata(
        task_ref=task_ref, flag_key=flag_key,
        subject_project_id=FOREIGN_PROJECT_ID, subject_task_id='77',
        status=subject['status'], updated_at=subject['updatedAt'],
        description=subject['description'],
        run_id='an-earlier-run', snapshot_at='2026-12-01T00:00:00+00:00',
    )
    memory_service = make_memory_service()
    memory_service.get_memories_by_metadata = AsyncMock(return_value=[
        {'id': 'snapshot-1', 'created_at': '2026-12-01T00:00:00+00:00', 'metadata': snapshot},
    ])
    taskmaster = AsyncMock()
    taskmaster.get_task = AsyncMock(return_value=subject)
    return taskmaster, memory_service


@pytest.mark.asyncio
async def test_an_all_fresh_remediation_pass_completes_without_running_a_stage(
    tmp_path, escalation_queue, monkeypatch, caplog,
):
    finding = _scope_correction_finding()
    taskmaster, memory_service = _unchanged_since_its_snapshot(finding)
    async with _open_driver_harness(
        tmp_path, escalation_queue,
        known_projects={PROJECT_ID: TEST_PROJECT_ROOT, FOREIGN_PROJECT_ID: FOREIGN_PROJECT_ROOT},
        taskmaster=taskmaster, memory_service=memory_service,
    ) as harness:
        request = remediation_request(findings=[finding])
        ran: list[StageId] = []

        async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
            ran.append(self.stage_id)
            return _report(self.stage_id)

        stub_stage_runs(monkeypatch, fake_run)

        with caplog.at_level(logging.INFO):
            run = await harness.drive(request)

        row = await harness.journal.get_run(request.run_id)

    assert run.status == RunStatus.completed
    assert row is not None
    assert row.status == RunStatus.completed
    report = row.stage_reports[StageId.integrity_check]
    assert isinstance(report, StageReport)
    assert report.agent_outcome is StageAgentOutcome.not_launched
    assert report.items_flagged == [finding]
    assert report.started_at == run.started_at
    assert report.completed_at == run.completed_at
    assert ran == []
    assert escalation_queue.get_pending() == []
    assert _records_named(caplog, 'reconciliation.remediation_completed') == []
    taskmaster.get_task.assert_awaited_once_with(task_id='77', project_root=FOREIGN_PROJECT_ROOT)


@pytest.mark.asyncio
async def test_a_failed_remediation_stage_reraises_and_files_one_integrity_issue(
    harness, escalation_queue, monkeypatch,
):
    request = remediation_request()

    async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
        if self.stage_id is StageId.task_knowledge_sync:
            raise RuntimeError('stage 2 broke')
        return _report(self.stage_id)

    stub_stage_runs(monkeypatch, fake_run)

    with pytest.raises(RuntimeError, match='stage 2 broke'):
        await harness.drive(request)

    row = await _failed_row(harness, request.run_id)
    assert row.error is not None
    assert row.error.failed_stage == StageId.task_knowledge_sync
    (issue,) = _pending_in(escalation_queue, 'recon_integrity_issue')
    assert issue.task_id == f'recon-{request.run_id[:8]}'
    assert _pending_in(escalation_queue, 'recon_failure') == []


@pytest.mark.asyncio
async def test_a_remediation_pass_reports_its_stages_on_its_parents_entry(
    tmp_path, escalation_queue, monkeypatch,
):
    registry = ActiveRunRegistry(clock=FakeClock())
    async with _open_driver_harness(
        tmp_path, escalation_queue, active_runs=registry,
    ) as harness:
        request = remediation_request()
        seen: list[tuple[str, str, tuple, list[dict]]] = []

        async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
            seen.append((
                self.stage_id.value, run_id,
                registry.progress_snapshot(), harness.recon_busy_snapshot(),
            ))
            return _report(self.stage_id)

        stub_stage_runs(monkeypatch, fake_run)

        with registry.track(PARENT_RUN_ID, PROJECT_ID, '2026-12-23T06:00:00+00:00'):
            await harness.drive(request)
            (after,) = registry.progress_snapshot()
            busy_after = harness.recon_busy_snapshot()

    assert [stage for stage, *_ in seen] == [stage.value for stage in StageId]
    for stage_name, run_id, snapshot, busy in seen:
        (entry,) = snapshot
        assert entry.run_id == PARENT_RUN_ID
        assert entry.stage == stage_name
        assert entry.stage_run_id == run_id == request.run_id
        assert [e['run_id'] for e in busy] == [PARENT_RUN_ID]
    assert after.run_id == PARENT_RUN_ID
    assert after.stage_run_id == PARENT_RUN_ID
    assert [e['run_id'] for e in busy_after] == [PARENT_RUN_ID]


@pytest.mark.asyncio
async def test_a_remediation_requests_scope_wins_over_the_registry(
    tmp_path, escalation_queue, monkeypatch,
):
    async with _open_driver_harness(
        tmp_path, escalation_queue, known_projects={PROJECT_ID: '/tmp/registry-root'},
    ) as harness:
        request = remediation_request(project_root=TEST_PROJECT_ROOT)
        roots: list[str] = []

        async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
            roots.append(self.project_root)
            return _report(self.stage_id)

        stub_stage_runs(monkeypatch, fake_run)

        run = await harness.drive(request)

    assert run.status == RunStatus.completed
    assert roots == [TEST_PROJECT_ROOT] * len(StageId)


# --- Row 17 / invariant 11 (task 9762) --------------------------------------


async def _remediation_rows(harness: ReconciliationHarness) -> list[ReconciliationRun]:
    runs = await harness.journal.get_recent_runs(PROJECT_ID, limit=10)
    return [r for r in runs if r.run_type == RunType.remediation]


def _orchestration_failures(escalation_queue: EscalationQueue) -> list:
    return [
        e for e in _pending_in(escalation_queue, 'recon_integrity_issue')
        if e.summary.startswith('Remediation orchestration failed')
    ]


@pytest.mark.asyncio
async def test_a_failed_remediation_pass_is_filed_once_and_reaches_the_parents_tail_log(
    harness, escalation_queue, monkeypatch, caplog,
):
    request, _ = await request_for(RunKind.FULL, harness)
    stage_1_calls: list[str] = []

    async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
        if self.stage_id is StageId.memory_consolidator:
            stage_1_calls.append(run_id)
            if len(stage_1_calls) == 2:
                raise RuntimeError('remediation stage 1 broke')
        if self.stage_id is StageId.integrity_check:
            now = datetime.now(UTC)
            return StageReport(
                stage=self.stage_id, started_at=now, completed_at=now,
                items_flagged=[finding_citing(CITED_TASK_ID)],
            )
        return _report(self.stage_id)

    stub_stage_runs(monkeypatch, fake_run)

    with caplog.at_level(logging.WARNING):
        run = await harness.drive(request)

    assert run.status == RunStatus.completed
    parent = await harness.journal.get_run(request.run_id)
    assert parent is not None
    assert parent.status == RunStatus.completed
    (remediation,) = await _remediation_rows(harness)
    assert remediation.status == RunStatus.failed
    assert remediation.triggered_by == request.run_id
    assert stage_1_calls == [request.run_id, remediation.id]
    (issue,) = _pending_in(escalation_queue, 'recon_integrity_issue')
    assert issue.task_id == f'recon-{remediation.id[:8]}'
    assert _orchestration_failures(escalation_queue) == []
    tail_failures = [
        r.getMessage() for r in caplog.records
        if r.levelno == logging.WARNING
        and r.getMessage().startswith('reconciliation.post_completion_tail_failed')
    ]
    assert len(tail_failures) == 1
    assert f'run_id={request.run_id}' in tail_failures[0]


@pytest.mark.asyncio
async def test_a_failed_remediation_orchestration_files_once_for_the_parent(
    tmp_path, escalation_queue, monkeypatch,
):
    async with _open_driver_harness(
        tmp_path, escalation_queue, max_backlog_remediation_deferrals=1,
    ) as harness:
        request, _ = await request_for(RunKind.FULL, harness)

        async def fake_run(self, events, watermark, prior_reports, run_id, model=None):
            now = datetime.now(UTC)
            flagged = (
                [finding_citing(CITED_TASK_ID)]
                if self.stage_id is StageId.integrity_check else []
            )
            return StageReport(
                stage=self.stage_id, started_at=now, completed_at=now, items_flagged=flagged,
            )

        stub_stage_runs(monkeypatch, fake_run)
        monkeypatch.setattr(
            harness.buffer, 'get_buffer_stats',
            AsyncMock(side_effect=RuntimeError('buffer stats unreadable')),
        )

        run = await harness.drive(request)

        assert run.status == RunStatus.completed
        assert await _remediation_rows(harness) == []
    (issue,) = _orchestration_failures(escalation_queue)
    assert issue.task_id == f'recon-{request.run_id[:8]}'
    assert _pending_in(escalation_queue, 'recon_integrity_issue') == [issue]
