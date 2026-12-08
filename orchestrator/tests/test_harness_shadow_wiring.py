"""The harness hosts one shadow coordinator per run (task 5388).

Driven through the harness's lifecycle services and its slot path:
- 'shadow-eval' builds the coordinator from the run's own stores and usage
  gate before the merge worker, reconciles a previous run's held cells, and
  closes it on stop;
- 'shadow-expire' expires overdue awaiting cells;
- each slot hands the coordinator to its workflow and reports the task's
  terminal outcome to it;
- the merge worker gets the coordinator as its finalized sink.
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
from _run_slot_driver import build_slot_harness
from _startup_harness import merge_lane_harness_factory
from shared.cost_store import CostStore
from shared.usage_gate import UsageGate

from orchestrator import harness as harness_mod
from orchestrator.background_service import BackgroundService, LifecycleService
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness, TaskReport, task_report_from_run
from orchestrator.merge_lane.ports import NULL_FINALIZED_SINK
from orchestrator.requeue_cause import RequeueCause
from orchestrator.run_store import RunStore, ShadowCell
from orchestrator.scheduler import TaskAssignment
from orchestrator.shadow_eval import ShadowCoordinator
from orchestrator.shadow_types import CostBasis, PlanSource, ShadowCellState, ShadowShape
from orchestrator.shadow_wiring import SHADOW_EXPIRE_INTERVAL_SECS
from orchestrator.slot_lease import SlotLease
from orchestrator.verify_categories import FailureCategory
from orchestrator.workflow import WorkflowMetrics
from orchestrator.workflow_types import TerminalReport, WorkflowOutcome, WorkflowState

pytestmark = pytest.mark.medium

_PROJECT = 'dark_factory'
_RUN_ID = 'run-shadow-harness'
_TASK = '5388'
_COMPLETED_AT = '2026-12-08T13:00:00+00:00'


def _config(tmp_path: Path) -> OrchestratorConfig:
    return OrchestratorConfig(project_root=tmp_path, fused_memory={'project_id': _PROJECT})


def _assignment() -> TaskAssignment:
    return TaskAssignment(task_id=_TASK, task={'title': 'Wire the shadow coordinator'}, modules=[])


def _service(harness: Harness, name: str) -> LifecycleService:
    harness._build_lifecycle_registry()
    assert harness._lifecycle is not None
    [service] = [s for s in harness._lifecycle.services if s.name == name]
    return service


def _cell(index: int, *, state: ShadowCellState, run_id: str, opened_at: datetime) -> ShadowCell:
    return ShadowCell(
        cell_id=f'01JHARNESS{index:03d}',
        project_id=_PROJECT,
        task_id=f'task-{index:03d}',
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
def run_harness(tmp_path: Path, costs: CostStore) -> Harness:
    """A slot harness holding this run's real stores, as run() leaves them before 1b."""
    harness = build_slot_harness(_config(tmp_path), task_id=_TASK)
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
    def test_shadow_eval_starts_before_the_merge_worker_and_expire_sweeps(self, tmp_path):
        harness = build_slot_harness(_config(tmp_path), task_id=_TASK)
        harness._build_lifecycle_registry()
        assert harness._lifecycle is not None

        names = [s.name for s in harness._lifecycle.services]

        assert names.index('shadow-eval') == names.index('merge-worker') - 1
        expire = _service(harness, 'shadow-expire')
        assert isinstance(expire, BackgroundService)
        assert expire.interval_secs == SHADOW_EXPIRE_INTERVAL_SECS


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

        await _service(run_harness, 'shadow-eval').start()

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
        service = _service(run_harness, 'shadow-eval')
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

        await _service(run_harness, 'shadow-eval').start()
        with captured.patching:
            await run_harness._run_slot(_assignment(), _lease(run_harness))

        assert captured.kwargs['shadow_coordinator'] is None


@pytest.mark.asyncio
class TestShadowExpireService:
    async def test_a_pass_expires_an_overdue_awaiting_cell(self, run_harness):
        await _service(run_harness, 'shadow-eval').start()
        store = _run_store(run_harness)
        overdue = _cell(3, state=ShadowCellState.AWAITING_REFERENCE, run_id='run-old',
                        opened_at=datetime.now(UTC) - timedelta(hours=200))
        store.insert_shadow_cell(overdue)
        expire = _service(run_harness, 'shadow-expire')
        assert isinstance(expire, BackgroundService)

        await expire.pass_fn()

        row = store.get_shadow_cell(overdue.cell_id)
        assert row is not None
        assert (row.state, row.reason) == (ShadowCellState.EXPIRED, 'settle_deadline')

    async def test_a_pass_without_a_coordinator_does_nothing(self, tmp_path):
        harness = build_slot_harness(_config(tmp_path), task_id=_TASK)
        expire = _service(harness, 'shadow-expire')
        assert isinstance(expire, BackgroundService)

        await expire.pass_fn()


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
        return self._build.call_args.kwargs


@pytest.mark.asyncio
class TestSlotWiring:
    async def _slot(
        self, harness: Harness, monkeypatch: pytest.MonkeyPatch, run: AsyncMock,
    ) -> tuple[MagicMock, _WorkflowBuilds, TaskReport | None]:
        coordinator = _recording_coordinator()
        _substitute(monkeypatch, coordinator)
        await _service(harness, 'shadow-eval').start()
        builds = _WorkflowBuilds(run)
        with builds.patching:
            report = await harness._run_slot(_assignment(), _lease(harness))
        return coordinator, builds, report

    async def test_the_workflow_gets_the_coordinator_which_hears_the_outcome(
        self, run_harness, monkeypatch,
    ):
        coordinator, builds, report = await self._slot(
            run_harness, monkeypatch, AsyncMock(return_value=_done()),
        )

        assert builds.kwargs['shadow_coordinator'] is coordinator
        assert report is not None and report.outcome is WorkflowOutcome.DONE
        coordinator.notify_production_terminal.assert_called_once_with(_TASK, WorkflowOutcome.DONE)

    async def test_a_hard_cancelled_slot_reports_cancelled(self, run_harness, monkeypatch):
        coordinator, _builds, report = await self._slot(
            run_harness, monkeypatch, AsyncMock(side_effect=asyncio.CancelledError()),
        )

        assert report is not None and report.outcome is WorkflowOutcome.CANCELLED
        coordinator.notify_production_terminal.assert_called_once_with(
            _TASK, WorkflowOutcome.CANCELLED,
        )

    async def test_without_a_coordinator_the_workflow_gets_none(self, tmp_path):
        harness = build_slot_harness(_config(tmp_path), task_id=_TASK)
        builds = _WorkflowBuilds(AsyncMock(return_value=_done()))

        with builds.patching:
            await harness._run_slot(_assignment(), _lease(harness))

        assert builds.kwargs['shadow_coordinator'] is None


@pytest.fixture
def make_merge_lane_harness(tmp_path: Path) -> Callable[[], Harness]:
    return merge_lane_harness_factory(tmp_path)


@pytest.mark.asyncio
class TestMergeWorkerSink:
    async def _worker_kwargs(
        self, harness: Harness, monkeypatch: pytest.MonkeyPatch, coordinator: Any,
    ) -> dict[str, Any]:
        _substitute(monkeypatch, coordinator)
        worker_cls = MagicMock()
        monkeypatch.setattr(harness_mod, 'SpeculativeMergeWorker', worker_cls)

        await _service(harness, 'shadow-eval').start()
        await _service(harness, 'merge-worker').start()

        return worker_cls.call_args.kwargs

    async def test_the_worker_settles_into_the_coordinator(
        self, make_merge_lane_harness, monkeypatch,
    ):
        coordinator = _recording_coordinator()

        kwargs = await self._worker_kwargs(make_merge_lane_harness(), monkeypatch, coordinator)

        assert kwargs['shadow_coordinator'] is coordinator

    async def test_without_a_coordinator_the_worker_gets_the_null_sink(
        self, make_merge_lane_harness, monkeypatch,
    ):
        kwargs = await self._worker_kwargs(make_merge_lane_harness(), monkeypatch, None)

        assert kwargs['shadow_coordinator'] is NULL_FINALIZED_SINK
