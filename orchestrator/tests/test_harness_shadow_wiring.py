"""The harness hosts one shadow coordinator per run (task 5388).

Driven through the harness's lifecycle services and its slot path:
- 'shadow-eval' builds the coordinator from the run's own stores and usage
  gate before the merge worker, reconciles a previous run's held cells, and
  closes it on stop;
- 'shadow-settle' settles a cancelled task's awaiting cells unreferenced,
  then expires overdue ones;
- each slot hands the coordinator to its workflow, and a run's end, however
  it ends, settles no cell: a landing or the task's cancellation does.

The merge worker's sink is pinned in test_harness_shadow_merge_sink.py, the
one file here that touches the merge lane.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from _named_project_root import named_project_root
from _run_slot_driver import build_slot_harness
from escalation.queue import EscalationQueue
from shared.cost_store import CostStore
from shared.task_read import TaskFound
from shared.usage_gate import UsageGate

from orchestrator import harness as harness_mod
from orchestrator.background_service import BackgroundService, LifecycleService, ManagedService
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness, task_report_from_run
from orchestrator.requeue_cause import RequeueCause
from orchestrator.run_reports import TaskReport
from orchestrator.run_store import RunStore, ShadowCell
from orchestrator.scheduler import TaskAssignment
from orchestrator.shadow_eval import ShadowCoordinator
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
)
from orchestrator.shadow_wiring import SHADOW_SETTLE_INTERVAL_SECS
from orchestrator.slot_lease import SlotLease
from orchestrator.verify_categories import FailureCategory
from orchestrator.workflow import WorkflowMetrics
from orchestrator.workflow_types import TerminalReport, WorkflowOutcome, WorkflowState

pytestmark = pytest.mark.medium

_PROJECT = 'dark_factory'
_RUN_ID = 'run-shadow-harness'
_TASK = '5388'
_COMPLETED_AT = '2026-12-08T13:00:00+00:00'


@pytest.fixture
def project_root(tmp_path: Path) -> Path:
    return named_project_root(tmp_path, _PROJECT)


def _config(project_root: Path) -> OrchestratorConfig:
    return OrchestratorConfig(project_root=project_root)


def _assignment() -> TaskAssignment:
    return TaskAssignment(task_id=_TASK, task={'title': 'Wire the shadow coordinator'}, modules=[])


def _service(harness: Harness, name: str) -> LifecycleService:
    harness._build_lifecycle_registry()
    assert harness._lifecycle is not None
    [service] = [s for s in harness._lifecycle.services if s.name == name]
    return service


def _managed(harness: Harness, name: str) -> ManagedService:
    service = _service(harness, name)
    assert isinstance(service, ManagedService)
    return service


def _cell(
    index: int, *, state: ShadowCellState, run_id: str, opened_at: datetime,
    task_id: str | None = None,
) -> ShadowCell:
    return ShadowCell(
        cell_id=f'01JHARNESS{index:03d}',
        project_id=_PROJECT,
        task_id=task_id or f'task-{index:03d}',
        shape=ShadowShape.IMPLEMENTER,
        candidate='claude-sonnet-max',
        incumbent='opus',
        stratum=('df', 'feature', 'full'),
        base_sha='a' * 40,
        state=state,
        cost_basis=CostBasis.METERED,
        configured_model='sonnet',
        plan_source=PlanSource.PRODUCTION,
        run_id=run_id,
        opened_at=opened_at,
        settle_deadline=opened_at + timedelta(hours=168),
    )


@pytest_asyncio.fixture
async def costs(tmp_path: Path):
    async with CostStore(tmp_path / 'runs.db') as store:
        yield store


@pytest.fixture
def run_harness(tmp_path: Path, project_root: Path, costs: CostStore) -> Harness:
    """A slot harness holding this run's real stores, as run() leaves them before 1b."""
    harness = build_slot_harness(_config(project_root), task_id=_TASK)
    harness._run_id = _RUN_ID
    harness._run_store = RunStore(tmp_path / 'runs.db')
    harness.event_store = EventStore(tmp_path / 'runs.db', _RUN_ID)
    harness.cost_store = costs
    harness.usage_gate = MagicMock(spec=UsageGate)
    return harness


def _substitute(monkeypatch: pytest.MonkeyPatch, coordinator: Any) -> list[dict[str, Any]]:
    """Make 'shadow-eval' build *coordinator*; returns each build's keyword arguments."""
    builds: list[dict[str, Any]] = []

    def build(*args: Any, **kwargs: Any) -> Any:
        builds.append(kwargs)
        return coordinator

    monkeypatch.setattr(harness_mod, 'build_shadow_coordinator', build)
    return builds


def _run_store(harness: Harness) -> RunStore:
    assert harness._run_store is not None
    return harness._run_store


def _recording_coordinator() -> MagicMock:
    return MagicMock(spec=ShadowCoordinator)


class TestTaskReportFromRun:
    def _metrics(self) -> WorkflowMetrics:
        return WorkflowMetrics(
            total_cost_usd=1.25, total_duration_ms=4321, agent_invocations=6,
            execute_iterations=3, verify_attempts=2,
        )

    def test_a_done_run(self):
        terminal = TerminalReport(
            outcome=WorkflowOutcome.DONE, reason='', phase=WorkflowState.DONE, detail='',
            category=None, merge_sha='m' * 40,
        )

        report = task_report_from_run(
            _assignment(), terminal, self._metrics(), 2, 0.5, 1,
            block_reason='', completed_at=_COMPLETED_AT,
        )

        assert report == TaskReport(
            task_id=_TASK, title='Wire the shadow coordinator', outcome=WorkflowOutcome.DONE,
            cost_usd=1.25, duration_ms=4321, agent_invocations=6, execute_iterations=3,
            verify_attempts=2, review_cycles=2, steward_cost_usd=0.5, steward_invocations=1,
            completed_at=_COMPLETED_AT, block_reason='', block_detail='', block_phase='',
            block_category='', counts_against_requeue_cap=True, api_error_status=None,
            requeue_cause=RequeueCause.UNCLASSIFIED, charter_class=None, merge_sha='m' * 40,
        )

    def test_a_blocked_run_names_the_phase_it_blocked_from(self):
        terminal = TerminalReport(
            outcome=WorkflowOutcome.BLOCKED, reason='verify failed', phase=WorkflowState.BLOCKED,
            detail='3 tests failed', category=FailureCategory.NONE,
            blocked_from_phase=WorkflowState.VERIFY, block_category='task_failure',
            counts_against_requeue_cap=False, api_error_status=429,
        )

        report = task_report_from_run(
            _assignment(), terminal, self._metrics(), 0, 0.0, 0,
            block_reason='hard_cancel: drain', completed_at=_COMPLETED_AT,
        )

        assert report == TaskReport(
            task_id=_TASK, title='Wire the shadow coordinator', outcome=WorkflowOutcome.BLOCKED,
            cost_usd=1.25, duration_ms=4321, agent_invocations=6, execute_iterations=3,
            verify_attempts=2, review_cycles=0, steward_cost_usd=0.0, steward_invocations=0,
            completed_at=_COMPLETED_AT, block_reason='hard_cancel: drain',
            block_detail='3 tests failed', block_phase='verify', block_category='task_failure',
            counts_against_requeue_cap=False, api_error_status=429,
            requeue_cause=RequeueCause.UNCLASSIFIED, charter_class=None, merge_sha=None,
        )


class TestRegistration:
    def test_shadow_eval_starts_before_the_merge_worker_and_settle_sweeps(self, project_root):
        harness = build_slot_harness(_config(project_root), task_id=_TASK)
        harness._build_lifecycle_registry()
        assert harness._lifecycle is not None

        names = [s.name for s in harness._lifecycle.services]

        assert names.index('shadow-eval') == names.index('merge-worker') - 1
        assert 'shadow-expire' not in names
        settle = _service(harness, 'shadow-settle')
        assert isinstance(settle, BackgroundService)
        assert settle.interval_secs == SHADOW_SETTLE_INTERVAL_SECS


@pytest.mark.asyncio
class TestShadowEvalService:
    async def test_start_builds_from_the_runs_own_stores_and_gate_and_fails_orphans(
        self, run_harness, monkeypatch,
    ):
        real_build = harness_mod.build_shadow_coordinator
        builds: list[dict[str, Any]] = []

        def recording_build(*args: Any, **kwargs: Any) -> ShadowCoordinator | None:
            builds.append(kwargs)
            return real_build(*args, **kwargs)

        monkeypatch.setattr(harness_mod, 'build_shadow_coordinator', recording_build)
        store = _run_store(run_harness)
        orphan = _cell(1, state=ShadowCellState.RUNNING, run_id='run-dead',
                       opened_at=datetime.now(UTC) - timedelta(hours=1))
        store.insert_shadow_cell(orphan)

        await _managed(run_harness, 'shadow-eval').start()

        [kwargs] = builds
        assert kwargs['usage_gate'] is run_harness.usage_gate
        assert kwargs['run_store'] is store
        assert kwargs['event_store'] is run_harness.event_store
        assert kwargs['cost_store'] is run_harness.cost_store
        assert kwargs['run_id'] == _RUN_ID
        row = store.get_shadow_cell(orphan.cell_id)
        assert row is not None
        assert (row.state, row.reason) == (ShadowCellState.FAILED, 'orphaned_by_restart')

    async def test_stop_closes_the_coordinator(self, run_harness):
        service = _managed(run_harness, 'shadow-eval')
        await service.start()
        store = _run_store(run_harness)
        own = _cell(2, state=ShadowCellState.RUNNING, run_id=_RUN_ID,
                    opened_at=datetime.now(UTC) - timedelta(minutes=5))
        store.insert_shadow_cell(own)

        await service.stop()

        row = store.get_shadow_cell(own.cell_id)
        assert row is not None
        assert (row.state, row.reason) == (ShadowCellState.FAILED, 'cancelled_at_shutdown')

    async def test_a_failed_start_hosts_no_coordinator_and_does_not_raise(
        self, run_harness, monkeypatch,
    ):
        coordinator = _recording_coordinator()
        coordinator.reconcile_on_start = AsyncMock(side_effect=RuntimeError('runs.db locked'))
        _substitute(monkeypatch, coordinator)
        captured = _WorkflowBuilds(AsyncMock(return_value=_done()))

        await _managed(run_harness, 'shadow-eval').start()
        with captured.patching:
            await run_harness._run_slot(_assignment(), _lease(run_harness))

        assert captured.kwargs['shadow_coordinator'] is None


def _settle_pass(harness: Harness) -> BackgroundService:
    settle = _service(harness, 'shadow-settle')
    assert isinstance(settle, BackgroundService)
    return settle


@pytest.mark.asyncio
class TestShadowSettleService:
    async def _awaiting(self, harness: Harness, *, age: timedelta, status: str) -> ShadowCell:
        """An awaiting cell of _TASK, whose live record the coordinator reads as *status*."""
        harness.scheduler.read_task = AsyncMock(
            return_value=TaskFound({'id': _TASK, 'status': status, 'metadata': {}}),
        )
        await _managed(harness, 'shadow-eval').start()
        cell = _cell(5, state=ShadowCellState.AWAITING_REFERENCE, run_id='run-old',
                     opened_at=datetime.now(UTC) - age, task_id=_TASK)
        _run_store(harness).insert_shadow_cell(cell)
        return cell

    async def test_a_pass_settles_a_cancelled_tasks_cell_none(self, run_harness):
        cell = await self._awaiting(run_harness, age=timedelta(minutes=30), status='cancelled')

        await _settle_pass(run_harness).pass_fn()

        row = _run_store(run_harness).get_shadow_cell(cell.cell_id)
        assert row is not None
        assert (row.state, row.reference_kind) == (ShadowCellState.SETTLED, ReferenceKind.NONE)

    async def test_a_pass_leaves_a_blocked_tasks_cell_awaiting(self, run_harness):
        cell = await self._awaiting(run_harness, age=timedelta(minutes=30), status='blocked')

        await _settle_pass(run_harness).pass_fn()

        row = _run_store(run_harness).get_shadow_cell(cell.cell_id)
        assert row is not None
        assert row.state is ShadowCellState.AWAITING_REFERENCE

    async def test_a_pass_expires_an_overdue_awaiting_cell(self, run_harness):
        overdue = await self._awaiting(run_harness, age=timedelta(hours=200), status='in-progress')

        await _settle_pass(run_harness).pass_fn()

        row = _run_store(run_harness).get_shadow_cell(overdue.cell_id)
        assert row is not None
        assert (row.state, row.reason) == (ShadowCellState.EXPIRED, 'settle_deadline')

    async def test_a_cancelled_tasks_overdue_cell_settles_none_rather_than_expiring(
        self, run_harness,
    ):
        overdue = await self._awaiting(run_harness, age=timedelta(hours=200), status='cancelled')

        await _settle_pass(run_harness).pass_fn()

        row = _run_store(run_harness).get_shadow_cell(overdue.cell_id)
        assert row is not None
        assert (row.state, row.reference_kind) == (ShadowCellState.SETTLED, ReferenceKind.NONE)

    async def test_a_pass_without_a_coordinator_does_nothing(self, project_root):
        harness = build_slot_harness(_config(project_root), task_id=_TASK)

        await _settle_pass(harness).pass_fn()


def _done() -> TerminalReport:
    return TerminalReport(
        outcome=WorkflowOutcome.DONE, reason='', phase=WorkflowState.DONE, detail='', category=None,
    )


def _lease(harness: Harness) -> SlotLease:
    return SlotLease(_TASK, harness.scheduler, MagicMock())


class _WorkflowBuilds:
    """``build_workflow`` patched to a stub whose ``run`` is *run*; records the build's kwargs."""

    def __init__(self, run: AsyncMock) -> None:
        workflow = AsyncMock()
        workflow.artifacts = None
        workflow.run = run
        workflow.state = WorkflowState.DONE
        workflow.metrics = WorkflowMetrics()
        workflow._steward = None
        self._build = MagicMock(return_value=workflow)
        self.patching = patch('orchestrator.harness.build_workflow', self._build)

    @property
    def kwargs(self) -> dict[str, Any]:
        return dict(self._build.call_args.kwargs)


@pytest.mark.asyncio
class TestSlotWiring:
    async def _slot(
        self, harness: Harness, monkeypatch: pytest.MonkeyPatch, run: AsyncMock,
    ) -> tuple[MagicMock, _WorkflowBuilds, TaskReport | None]:
        coordinator = _recording_coordinator()
        _substitute(monkeypatch, coordinator)
        await _managed(harness, 'shadow-eval').start()
        builds = _WorkflowBuilds(run)
        with builds.patching:
            report = await harness._run_slot(_assignment(), _lease(harness))
        return coordinator, builds, report

    async def test_the_workflow_gets_the_coordinator(self, run_harness, monkeypatch):
        coordinator, builds, report = await self._slot(
            run_harness, monkeypatch, AsyncMock(return_value=_done()),
        )

        assert builds.kwargs['shadow_coordinator'] is coordinator
        assert report is not None and report.outcome is WorkflowOutcome.DONE

    async def test_a_hard_cancelled_slot_reports_cancelled(self, run_harness, monkeypatch):
        _coordinator, _builds, report = await self._slot(
            run_harness, monkeypatch, AsyncMock(side_effect=asyncio.CancelledError()),
        )

        assert report is not None and report.outcome is WorkflowOutcome.CANCELLED

    async def test_without_a_coordinator_the_workflow_gets_none(self, project_root):
        harness = build_slot_harness(_config(project_root), task_id=_TASK)
        builds = _WorkflowBuilds(AsyncMock(return_value=_done()))

        with builds.patching:
            await harness._run_slot(_assignment(), _lease(harness))

        assert builds.kwargs['shadow_coordinator'] is None


@pytest.mark.asyncio
class TestStewardFactory:
    """The steward a slot's workflow starts reports its L0s to the run's shadow coordinator."""

    async def _factory(
        self, harness: Harness, tmp_path: Path,
    ) -> Callable[..., Any]:
        harness._escalation_queue = EscalationQueue(tmp_path / 'escalations')
        builds = _WorkflowBuilds(AsyncMock(return_value=_done()))
        with builds.patching:
            await harness._run_slot(_assignment(), _lease(harness))
        factory = builds.kwargs['steward_factory']
        assert factory is not None
        return factory

    async def test_the_steward_reports_to_the_runs_coordinator(
        self, run_harness, tmp_path, monkeypatch,
    ):
        coordinator = _recording_coordinator()
        _substitute(monkeypatch, coordinator)
        await _managed(run_harness, 'shadow-eval').start()
        factory = await self._factory(run_harness, tmp_path)

        steward = factory(tmp_path / 'worktree')
        await steward.stop()

        coordinator.notify_steward_ended.assert_called_once()

    async def test_without_a_coordinator_the_steward_has_no_shadow_sink(
        self, tmp_path, project_root, monkeypatch,
    ):
        harness = build_slot_harness(_config(project_root), task_id=_TASK)
        steward_class = MagicMock()
        monkeypatch.setattr(harness_mod, 'TaskSteward', steward_class)
        factory = await self._factory(harness, tmp_path)

        factory(tmp_path / 'worktree')

        assert steward_class.call_args.kwargs['shadow'] is None


_LANDED_SHA = 'b' * 40


def _landing(task_id: str) -> dict[str, Any]:
    return {
        'request_id': f'req-{task_id}',
        'task_id': task_id,
        'branch': f'task/{task_id}',
        'state': 'done',
        'merge_sha': _LANDED_SHA,
        'superseded_by': None,
    }


@pytest.mark.defect('review:5388:c57dbfb63c97')
@pytest.mark.asyncio
class TestARunEndSettlesNothing:
    """A run that ends BLOCKED or CANCELLED is routinely re-dispatched and lands (PRD row 5)."""

    async def _end_a_run(self, harness: Harness, run: AsyncMock) -> ShadowCell:
        await _managed(harness, 'shadow-eval').start()
        awaiting = _cell(4, state=ShadowCellState.AWAITING_REFERENCE, run_id=_RUN_ID,
                         opened_at=datetime.now(UTC) - timedelta(minutes=30), task_id=_TASK)
        _run_store(harness).insert_shadow_cell(awaiting)
        builds = _WorkflowBuilds(run)
        with builds.patching:
            await harness._run_slot(_assignment(), _lease(harness))
        await self._coordinator(harness).join()
        return awaiting

    @staticmethod
    def _coordinator(harness: Harness) -> ShadowCoordinator:
        coordinator = harness._shadow_coordinator
        assert coordinator is not None
        return coordinator

    @staticmethod
    def _row(harness: Harness, cell: ShadowCell) -> ShadowCell:
        row = _run_store(harness).get_shadow_cell(cell.cell_id)
        assert row is not None
        return row

    async def test_a_hard_cancelled_slot_leaves_the_cell_for_the_landing(self, run_harness):
        cell = await self._end_a_run(
            run_harness, AsyncMock(side_effect=asyncio.CancelledError()),
        )

        assert self._row(run_harness, cell).state is ShadowCellState.AWAITING_REFERENCE

        coordinator = self._coordinator(run_harness)
        coordinator.notify_merge_finalized(_landing(_TASK))
        await coordinator.join()

        row = self._row(run_harness, cell)
        assert row.state is ShadowCellState.SETTLED
        assert (row.reference_kind, row.reference_sha) == (ReferenceKind.LANDED, _LANDED_SHA)

    async def test_a_drained_run_settles_nothing(self, run_harness):
        drained = TerminalReport(
            outcome=WorkflowOutcome.CANCELLED, reason='', phase=WorkflowState.EXECUTE, detail='',
            category=None, hard_cancelled=True,
        )

        cell = await self._end_a_run(run_harness, AsyncMock(return_value=drained))

        assert self._row(run_harness, cell).state is ShadowCellState.AWAITING_REFERENCE

    async def test_a_blocked_run_settles_nothing(self, run_harness):
        blocked = TerminalReport(
            outcome=WorkflowOutcome.BLOCKED, reason='verify failed', phase=WorkflowState.BLOCKED,
            detail='', category=None, blocked_from_phase=WorkflowState.VERIFY,
        )

        cell = await self._end_a_run(run_harness, AsyncMock(return_value=blocked))

        assert self._row(run_harness, cell).state is ShadowCellState.AWAITING_REFERENCE
