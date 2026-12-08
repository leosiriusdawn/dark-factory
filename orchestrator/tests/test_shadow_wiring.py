"""How the harness assembles its shadow coordinator from the run's own stores (task 5388).

``orchestrator/shadow_wiring.py`` is the one place the coordinator's effect
boundaries are bound to production's: the run's stores, the scheduler's task
read, the harness's own usage gate, production's plan on disk and the
escalation queue. Real stores, a real GitOps and a real EscalationQueue on
tmp_path; only the scheduler is a stand-in.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
from escalation.queue import EscalationQueue
from shared.cost_store import CostStore
from shared.task_read import TaskAbsent, TaskFound, TaskRead
from shared.usage_gate import UsageGate

from orchestrator import shadow_wiring
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import ModelsConfig, OrchestratorConfig, ShadowEvalConfig
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.shadow_runner import ImplementerShadowRunner
from orchestrator.event_store import EventStore, ShadowSkipReason
from orchestrator.git_ops import GitOps
from orchestrator.run_store import RunStore
from orchestrator.shadow_eval import ShadowCoordinator, StormTrip
from orchestrator.shadow_types import ShadowShape, ShadowStormCause
from orchestrator.shadow_wiring import (
    build_shadow_coordinator,
    incumbent_names,
    production_plan_reader,
    storm_escalator,
)
from orchestrator.workflow_types import WorkflowState

_PROJECT = 'dark_factory'
_RUN_ID = 'run-shadow-wiring'
_TASK = '5388'
_PLAN = {'task_id': _TASK, 'title': 'Wire the shadow coordinator', 'steps': [
    {'id': 'step-1', 'description': 'do it', 'status': 'done', 'commit': 'abc123'},
]}


class _Scheduler:
    """The scheduler's task read, answering from ``tasks`` and recording each read."""

    def __init__(self) -> None:
        self.tasks: dict[str, dict] = {}
        self.reads: list[str] = []

    async def read_task(self, task_id: str) -> TaskRead:
        self.reads.append(task_id)
        task = self.tasks.get(task_id)
        return TaskAbsent() if task is None else TaskFound(task)


def _config(tmp_path: Path, **fields: Any) -> OrchestratorConfig:
    fields.setdefault('fused_memory', {'project_id': _PROJECT})
    return OrchestratorConfig(project_root=tmp_path, **fields)


@pytest_asyncio.fixture
async def costs(tmp_path: Path):
    async with CostStore(tmp_path / 'runs.db') as store:
        yield store


@pytest.fixture
def run_store(tmp_path: Path) -> Iterator[RunStore]:
    yield RunStore(tmp_path / 'runs.db')


@pytest.fixture
def event_store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', _RUN_ID)


def _build(
    config: OrchestratorConfig,
    *,
    run_store: RunStore | None,
    event_store: EventStore | None,
    cost_store: CostStore | None,
    scheduler: _Scheduler | None = None,
    usage_gate: UsageGate | None = None,
    escalation_queue: EscalationQueue | None = None,
) -> ShadowCoordinator | None:
    return build_shadow_coordinator(
        config,
        run_store=run_store,
        event_store=event_store,
        cost_store=cost_store,
        escalation_queue=escalation_queue,
        scheduler=scheduler or _Scheduler(),
        git_ops=GitOps(config.git, config.project_root),
        usage_gate=usage_gate,
        run_id=_RUN_ID,
    )


@pytest.mark.asyncio
class TestBuild:
    @pytest.mark.parametrize('missing', ['run_store', 'event_store', 'cost_store'])
    async def test_a_missing_store_builds_nothing_and_says_which(
        self, tmp_path, run_store, event_store, costs, caplog, missing,
    ):
        stores: dict[str, Any] = {
            'run_store': run_store, 'event_store': event_store, 'cost_store': costs,
        }
        stores[missing] = None

        with caplog.at_level(logging.WARNING, logger='orchestrator.shadow_wiring'):
            built = _build(_config(tmp_path), **stores)

        assert built is None
        assert any(
            missing in record.getMessage() and record.levelno == logging.WARNING
            for record in caplog.records
        )

    async def test_a_project_without_an_eval_stratum_builds_nothing(
        self, tmp_path, run_store, event_store, costs, caplog,
    ):
        config = _config(tmp_path, fused_memory={'project_id': 'unrelated_project'})

        with caplog.at_level(logging.WARNING, logger='orchestrator.shadow_wiring'):
            built = _build(config, run_store=run_store, event_store=event_store, cost_store=costs)

        assert built is None
        assert any('unrelated_project' in record.getMessage() for record in caplog.records)

    async def test_builds_a_coordinator_while_shadow_eval_is_disabled(
        self, tmp_path, run_store, event_store, costs,
    ):
        config = _config(tmp_path)
        assert config.shadow_eval.enabled is False

        built = _build(config, run_store=run_store, event_store=event_store, cost_store=costs)

        assert isinstance(built, ShadowCoordinator)
        assert built.project_id == _PROJECT
        assert built.run_id == _RUN_ID

    async def test_a_hot_reloaded_enable_reaches_the_coordinator(
        self, tmp_path, run_store, event_store, costs,
    ):
        config = _config(tmp_path, shadow_eval=ShadowEvalConfig(
            enabled=False, shapes=[ShadowShape.IMPLEMENTER], sample_rate=0.0,
        ))
        built = _build(config, run_store=run_store, event_store=event_store, cost_store=costs)
        assert built is not None
        task = {'id': _TASK, 'title': 'Wire it', 'description': 'Wire it.', 'metadata': {
            'branch_base_sha': 'a' * 40,
        }}
        candidate = EvalConfig('probe', 'claude', 'sonnet', 'high')

        before = await built.should_open(task, ShadowShape.IMPLEMENTER, candidate)
        config.shadow_eval.enabled = True
        after = await built.should_open(task, ShadowShape.IMPLEMENTER, candidate)

        assert before.reason is ShadowSkipReason.SHAPE_DISABLED
        assert after.reason is ShadowSkipReason.SAMPLED_OUT

    async def test_the_live_task_read_is_the_schedulers(
        self, tmp_path, run_store, event_store, costs,
    ):
        config = _config(tmp_path, shadow_eval=ShadowEvalConfig(
            enabled=True, shapes=[ShadowShape.IMPLEMENTER],
        ))
        scheduler = _Scheduler()
        built = _build(
            config, run_store=run_store, event_store=event_store, cost_store=costs,
            scheduler=scheduler,
        )
        assert built is not None

        built.notify_transition(_TASK, WorkflowState.PLAN, WorkflowState.EXECUTE)
        await built.join()

        assert scheduler.reads == [_TASK]

    async def test_the_runner_borrows_the_harness_usage_gate(
        self, tmp_path, run_store, event_store, costs, monkeypatch,
    ):
        built_with: list[dict[str, Any]] = []

        class RecordingRunner(ImplementerShadowRunner):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                built_with.append(kwargs)
                super().__init__(*args, **kwargs)

        monkeypatch.setattr(shadow_wiring, 'ImplementerShadowRunner', RecordingRunner)
        gate = MagicMock(spec=UsageGate)

        built = _build(
            _config(tmp_path), run_store=run_store, event_store=event_store, cost_store=costs,
            usage_gate=gate,
        )

        assert built is not None
        assert len(built_with) == 1
        assert built_with[0]['usage_gate'] is gate


class TestIncumbentNames:
    def test_each_shape_is_scored_against_the_production_role_it_replaces(self, tmp_path):
        config = _config(tmp_path, models=ModelsConfig(architect='opus', implementer='sonnet'))

        assert incumbent_names(config) == {
            ShadowShape.IMPLEMENTER: 'sonnet',
            ShadowShape.ARCHITECT: 'opus',
            ShadowShape.ARCHITECT_CONSEQUENCE: 'opus',
            ShadowShape.END_TO_END: 'opus+sonnet',
        }


class TestProductionPlanReader:
    def _plan_path(self, git_ops: GitOps, lane: str) -> Path:
        """Where production's workflow keeps the task's plan, whatever lane it ran in."""
        return TaskArtifacts.for_task(git_ops.worktree_base / lane, _TASK).artifact_path('plan.json')

    def test_reads_productions_plan_without_touching_it(self, tmp_path):
        git_ops = GitOps(_config(tmp_path).git, tmp_path)
        path = self._plan_path(git_ops, 'lane-3')
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(_PLAN))
        before = (path.read_bytes(), path.stat().st_mtime_ns)

        plan = production_plan_reader(git_ops)(_TASK)

        assert plan == _PLAN
        assert (path.read_bytes(), path.stat().st_mtime_ns) == before

    def test_no_plan_on_disk_is_none(self, tmp_path):
        git_ops = GitOps(_config(tmp_path).git, tmp_path)

        assert production_plan_reader(git_ops)(_TASK) is None


@pytest.mark.asyncio
class TestStormEscalator:
    async def test_two_trips_file_one_open_l1_under_the_project_sentinel(self, tmp_path):
        queue = EscalationQueue(tmp_path / 'escalations')
        escalate = storm_escalator(queue, _PROJECT)
        first = StormTrip(ShadowStormCause.FAILURE_STREAK, '5 consecutive failed cells')
        second = StormTrip(ShadowStormCause.DAILY_BUDGET, 'spent $51.00 of $50.00')

        await escalate(first)
        await escalate(second)

        pending = queue.get_pending()
        assert len(pending) == 1
        filed = pending[0]
        assert filed.level == 1
        assert filed.category == 'shadow_eval_storm'
        assert filed.task_id == f'shadow-eval-storm-{_PROJECT}'
        assert filed.detail == first.detail
