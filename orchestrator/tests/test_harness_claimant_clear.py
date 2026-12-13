"""The claimant lease's writes around ``_run_slot``: the stamp at slot start, and the clear after release.

PRD plans/task-status-authority-prd.md contract C4/D4 (task 2188, omega1),
reworked by task 10941: the slot no longer clears the claimant itself. Its
start and its release each reconcile the harness's claimant lease, which
stamps a held task no workflow owns and clears a task nothing holds any more.
The clear therefore lands AFTER ``SlotLease.release``, and a task whose merge
request is still in flight keeps a lease claim instead. Every reconcile is
best-effort: a raising ``set_task_claimant`` must not block slot release.
The harness hands its lease each built workflow's identity, so a lease stamp
that lands late on top of the running workflow's own stamp is followed by a
re-assertion of the workflow's identity (task 13491).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _cancel_immune import ignore_cancels_until
from _orch_helpers import HermeticMcpSession, _init_harness_state_for_test
from shared.testing_virtual_clock import virtual_clock_test

import orchestrator.harness as harness_module
from orchestrator.claimant_lease import lease_claimant_run_id
from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness
from orchestrator.merge_lane.worker import InFlightMergeRegistry
from orchestrator.scheduler import Scheduler, TaskAssignment
from orchestrator.slot_lease import SlotLease
from orchestrator.workflow import TerminalReport, WorkflowOutcome, WorkflowState


@pytest.fixture
def config(tmp_path: Path) -> OrchestratorConfig:
    return OrchestratorConfig(project_root=tmp_path)


def _make_harness(
    config: OrchestratorConfig, scheduler: Scheduler, merge_requests: InFlightMergeRegistry | None = None,
) -> Harness:
    """Build a minimal Harness for driving _run_slot directly.

    Mirrors test_harness_reblock_guard.py's ``_make_harness`` (Harness.__new__
    + _init_harness_state_for_test, wired to a real Scheduler).
    """
    harness = Harness.__new__(Harness)
    _init_harness_state_for_test(harness)
    harness.config = config
    harness.scheduler = scheduler
    harness._escalation_queue = None
    harness._escalation_events = {}
    harness._workflow_cancel_events = {}
    harness._workflow_cancel_at = {}
    harness._workflow_slot_tasks = {}
    harness._recovered_plans = {}
    harness._recovered_sessions = {}
    harness._recovered_session_config_dirs = {}
    harness._preserved_worktrees = set()
    harness._terminal_cancel_counts = {}
    harness.git_ops = MagicMock()
    harness.git_ops.release_lane_for_terminal_task = AsyncMock()
    harness.briefing = MagicMock()
    harness.mcp = MagicMock()
    harness.usage_gate = MagicMock()
    harness._merge_queue = asyncio.Queue()
    harness._merge_worker = None
    harness._merge_inflight_registry = merge_requests or InFlightMergeRegistry()
    harness._task_verify_dispatcher = MagicMock()
    harness._verify_cache = MagicMock()
    harness.event_store = None
    harness.cost_store = None
    harness._run_id = 'run-test'
    return harness


_OUTCOME_TO_PHASE = {
    WorkflowOutcome.DONE: WorkflowState.DONE,
    WorkflowOutcome.CANCELLED: WorkflowState.CANCELLED,
    WorkflowOutcome.BLOCKED: WorkflowState.BLOCKED,
    WorkflowOutcome.REQUEUED: WorkflowState.PLAN,
}


def _make_stub_workflow_class(
    outcome: WorkflowOutcome,
    on_run: Callable[[], Awaitable[None]] | None = None,
    claimant_run_id: str | None = None,
) -> type:
    """Build a stub TaskWorkflow replacement whose run() awaits *on_run*, then returns ``outcome``.

    Stands in for the real TaskWorkflow (patched onto orchestrator.harness)
    so this file exercises only the harness-level lease writes, independent of
    the workflow-level dispatch stamp covered by test_workflow_claimant.py.
    *claimant_run_id* is the identity the stub reports as its own.
    """
    workflow_identity = claimant_run_id

    class _StubWorkflow:
        def __init__(self, **kwargs):
            pass

        async def run(self) -> TerminalReport:
            if on_run is not None:
                await on_run()
            return TerminalReport(
                outcome=outcome, reason='',
                phase=_OUTCOME_TO_PHASE.get(outcome, WorkflowState.PLAN),
                detail='', category=None,
            )

        _steward = None
        artifacts = None
        claimant_run_id = workflow_identity
        metrics = MagicMock(
            total_cost_usd=0.0,
            total_duration_ms=0,
            agent_invocations=0,
            execute_iterations=0,
            verify_attempts=0,
            review_cycles=0,
        )

    return _StubWorkflow


def _pending_task(task_id: str) -> dict:
    return {'id': task_id, 'title': 'test-task', 'status': 'pending', 'dependencies': []}


def _make_scheduler(config: OrchestratorConfig) -> Scheduler:
    """A real Scheduler (like test_harness_reblock_guard.py) so the retry-cap
    / release bookkeeping _run_slot's finally exercises works without hand
    -stubbing every internal method."""
    return Scheduler(config, time_source=lambda: 1000.0, mcp_session=HermeticMcpSession())


_Entry = tuple[str, str, dict[str, Any]]


def _record_row_writes(scheduler: Scheduler, monkeypatch: pytest.MonkeyPatch) -> list[_Entry]:
    """Log every claimant write and every scheduler release, in order, on a pending row."""
    log: list[_Entry] = []

    async def _set_task_claimant(task_id: str, **columns: Any) -> bool:
        log.append(('claimant', task_id, columns))
        return True

    real_release = scheduler.release

    def _release(task_id: str, *, requeued: bool = False) -> None:
        log.append(('release', task_id, {}))
        real_release(task_id, requeued=requeued)

    monkeypatch.setattr(scheduler, 'get_status', AsyncMock(return_value='pending'))
    monkeypatch.setattr(scheduler, 'set_task_claimant', _set_task_claimant)
    monkeypatch.setattr(scheduler, 'release', _release)
    return log


def _dispatched(scheduler: Scheduler, task_id: str) -> TaskAssignment:
    """An assignment whose module lock the scheduler already holds, as a dispatch leaves it."""
    assert scheduler.lock_table.try_acquire(task_id, ['backend'])
    return TaskAssignment(task_id=task_id, task=_pending_task(task_id), modules=['backend'])


def _claimant_writes(log: list[_Entry], task_id: str) -> list[dict[str, Any]]:
    return [columns for kind, tid, columns in log if kind == 'claimant' and tid == task_id]


_LEASE_IDENTITY = lease_claimant_run_id('run-test')
_CLEAR = {'claimant_run_id': None, 'heartbeat_at': None}


def _is_lease_stamp(columns: dict[str, Any]) -> bool:
    return columns.get('claimant_run_id') == _LEASE_IDENTITY and bool(columns.get('heartbeat_at'))


class TestSlotStartStamp:
    """The lease stamps a dispatched task before its workflow is built."""

    @pytest.mark.asyncio
    async def test_the_workflow_runs_after_the_lease_stamped_its_dispatch(
        self, config: OrchestratorConfig, monkeypatch,
    ):
        scheduler = _make_scheduler(config)
        log = _record_row_writes(scheduler, monkeypatch)
        harness = _make_harness(config, scheduler)
        task_id = 'claimant-slot-start'
        seen_at_run: list[dict[str, Any]] = []

        async def _record_writes_so_far() -> None:
            seen_at_run.extend(_claimant_writes(log, task_id))

        monkeypatch.setattr(
            harness_module, 'build_workflow',
            _make_stub_workflow_class(WorkflowOutcome.DONE, _record_writes_so_far),
        )
        assignment = _dispatched(scheduler, task_id)

        await harness._run_slot(assignment, SlotLease(task_id, harness.scheduler, asyncio.Semaphore(1)))

        assert len(seen_at_run) == 1
        assert _is_lease_stamp(seen_at_run[0])


class TestClaimantClearedOnEveryOutcome:
    """The last claimant write of a slot nothing holds any more is the clear, after release."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'outcome',
        [
            WorkflowOutcome.DONE,
            WorkflowOutcome.CANCELLED,
            WorkflowOutcome.BLOCKED,
            WorkflowOutcome.REQUEUED,
        ],
        ids=['done', 'cancelled', 'blocked', 'requeued'],
    )
    async def test_claimant_cleared_after_release_regardless_of_outcome(
        self, config: OrchestratorConfig, monkeypatch, outcome: WorkflowOutcome,
    ):
        scheduler = _make_scheduler(config)
        log = _record_row_writes(scheduler, monkeypatch)
        harness = _make_harness(config, scheduler)

        monkeypatch.setattr(
            harness_module, 'build_workflow', _make_stub_workflow_class(outcome),
        )

        task_id = f'claimant-clear-{outcome.value}'
        assignment = _dispatched(scheduler, task_id)
        sem = asyncio.Semaphore(1)

        report = await harness._run_slot(assignment, SlotLease(assignment.task_id, harness.scheduler, sem))

        assert report is not None
        assert report.outcome == outcome
        assert _claimant_writes(log, task_id)[-1] == _CLEAR
        release_at = log.index(('release', task_id, {}))
        assert log.index(('claimant', task_id, _CLEAR)) > release_at


class TestQueuedMergeKeepsItsClaim:
    """A slot that drains while its merge request is still in flight leaves a lease claim, not a clear."""

    @pytest.mark.asyncio
    async def test_a_task_with_a_merge_in_flight_is_restamped_not_cleared(
        self, config: OrchestratorConfig, monkeypatch,
    ):
        scheduler = _make_scheduler(config)
        log = _record_row_writes(scheduler, monkeypatch)
        merge_requests = InFlightMergeRegistry()
        harness = _make_harness(config, scheduler, merge_requests)
        task_id = 'claimant-merge-queued'

        async def _workflow_stamps_its_own_identity() -> None:
            await scheduler.set_task_claimant(
                task_id, claimant_run_id='run-test/workflow-session/pid=1', heartbeat_at='now',
            )

        monkeypatch.setattr(
            harness_module, 'build_workflow',
            _make_stub_workflow_class(WorkflowOutcome.CANCELLED, _workflow_stamps_its_own_identity),
        )
        assignment = _dispatched(scheduler, task_id)
        request = asyncio.get_running_loop().create_future()
        assert merge_requests.acquire(task_id, task_id, request, request_id='req-1')

        try:
            await harness._run_slot(assignment, SlotLease(task_id, harness.scheduler, asyncio.Semaphore(1)))
        finally:
            request.cancel()

        writes = _claimant_writes(log, task_id)
        assert _CLEAR not in writes
        assert _is_lease_stamp(writes[-1])


class TestClaimantClearIsBestEffort:
    """A raise from set_task_claimant must not break slot teardown."""

    @pytest.mark.asyncio
    async def test_claimant_write_failure_does_not_block_release(
        self, config: OrchestratorConfig, monkeypatch,
    ):
        scheduler = _make_scheduler(config)
        monkeypatch.setattr(scheduler, 'get_status', AsyncMock(return_value='pending'))
        failing_writes = AsyncMock(side_effect=RuntimeError('fused-memory unreachable'))
        monkeypatch.setattr(scheduler, 'set_task_claimant', failing_writes)
        # Spy (not replace) so the real release bookkeeping still runs while
        # we can assert it was actually invoked.
        release = MagicMock(wraps=scheduler.release)
        monkeypatch.setattr(scheduler, 'release', release)
        harness = _make_harness(config, scheduler)

        monkeypatch.setattr(
            harness_module, 'build_workflow',
            _make_stub_workflow_class(WorkflowOutcome.DONE),
        )

        task_id = 'claimant-clear-raises'
        assignment = _dispatched(scheduler, task_id)
        sem = MagicMock()
        sem.release = MagicMock()

        # Must not raise — the lease swallows a failed row call.
        report = await harness._run_slot(assignment, SlotLease(assignment.task_id, harness.scheduler, sem))

        assert report is not None
        assert report.outcome == WorkflowOutcome.DONE
        failing_writes.assert_awaited()
        release.assert_called_once()
        sem.release.assert_called_once()

    @pytest.mark.asyncio
    async def test_a_failing_ownership_snapshot_is_logged_at_every_reconcile_and_never_blocks_the_slot(
        self, config: OrchestratorConfig, monkeypatch, caplog,
    ):
        scheduler = _make_scheduler(config)
        monkeypatch.setattr(scheduler, 'held_task_ids', MagicMock(side_effect=RuntimeError('snapshot broke')))
        harness = _make_harness(config, scheduler)
        monkeypatch.setattr(harness_module, 'build_workflow', _make_stub_workflow_class(WorkflowOutcome.DONE))
        task_id = 'snapshot-raises'
        assignment = _dispatched(scheduler, task_id)
        sem = MagicMock()

        with caplog.at_level(logging.WARNING, logger='orchestrator.harness'):
            report = await harness._run_slot(assignment, SlotLease(task_id, harness.scheduler, sem))

        assert report is not None
        assert report.outcome == WorkflowOutcome.DONE
        sem.release.assert_called_once()
        failed_points = [
            record.getMessage() for record in caplog.records
            if record.getMessage().startswith('claimant lease reconcile at') and record.exc_info
        ]
        assert failed_points == [
            f'claimant lease reconcile at slot start of task {task_id} failed (non-fatal)',
            f'claimant lease reconcile at workflow registration of task {task_id} failed (non-fatal)',
            f'claimant lease reconcile at slot release of task {task_id} failed (non-fatal)',
        ]


class TestALateLeaseStampOnTheRunningWorkflow:
    """A slot-start lease stamp that lands on top of the running workflow's own stamp is followed by its re-assertion."""

    @pytest.mark.defect('followup:10941:767341d8e8fdc629')
    @virtual_clock_test
    async def test_the_running_workflows_identity_is_reasserted_over_a_late_lease_stamp(
        self, config: OrchestratorConfig, monkeypatch,
    ):
        scheduler = _make_scheduler(config)
        harness = _make_harness(config, scheduler)
        task_id = 'claimant-late-stamp'
        workflow_identity = 'run-test/wf-session/pid=1'
        row: dict[str, Any] = {}
        release = asyncio.Event()
        claimant_calls: list[dict[str, Any]] = []

        async def _set_task_claimant(written: str, **columns: Any) -> bool:
            claimant_calls.append(columns)
            if len(claimant_calls) == 1:
                await ignore_cancels_until(release)
            row.update(columns)
            return True

        monkeypatch.setattr(scheduler, 'get_status', AsyncMock(return_value='pending'))
        monkeypatch.setattr(scheduler, 'set_task_claimant', _set_task_claimant)
        claimant_seen_by_the_workflow: list[str | None] = []

        async def _stamp_then_let_the_lease_stamp_land_late() -> None:
            row['claimant_run_id'] = workflow_identity
            release.set()
            for _ in range(200):
                if row['claimant_run_id'] == _LEASE_IDENTITY:
                    break
                await asyncio.sleep(0)
            assert row['claimant_run_id'] == _LEASE_IDENTITY, 'premise: the stranded lease stamp landed late'
            await harness._claimant_lease().reconcile()
            claimant_seen_by_the_workflow.append(row['claimant_run_id'])

        monkeypatch.setattr(
            harness_module, 'build_workflow',
            _make_stub_workflow_class(
                WorkflowOutcome.DONE, _stamp_then_let_the_lease_stamp_land_late, claimant_run_id=workflow_identity,
            ),
        )

        await harness._run_slot(
            _dispatched(scheduler, task_id), SlotLease(task_id, harness.scheduler, asyncio.Semaphore(1)),
        )

        assert claimant_seen_by_the_workflow == [workflow_identity]
        assert row['claimant_run_id'] is None
