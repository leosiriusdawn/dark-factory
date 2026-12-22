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
import sqlite3
import subprocess
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
from _codex_login_fixture import write_chatgpt_login
from _named_project_root import named_project_root
from _shadow_all_in_seed import write_sheet_file
from _shadow_budget_seed import write_roles_result
from _shadow_coordinator_doubles import (
    METERED_CANDIDATE,
    PROJECT_ID,
    CoordinatorRig,
    FakeRunner,
    FilingEscalator,
    build_coordinator,
    make_task,
    restarted,
    seed_cell,
    shadow_config,
)
from _steward_shadow_doubles import steward_cell, steward_l0
from escalation.models import ResolutionEvent
from escalation.queue import Escalation, EscalationQueue
from shared.cost_store import CostStore
from shared.task_read import TaskAbsent, TaskFound, TaskRead
from shared.usage_gate import UsageGate

from orchestrator import shadow_wiring
from orchestrator.agents.roles import STEWARD, STEWARD_ROUTE_DEFAULTS
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import (
    ModelsConfig,
    OrchestratorConfig,
    RoutingRule,
    RuleMatch,
    RuleSet,
    ShadowEvalConfig,
)
from orchestrator.evals.configs import EvalConfig, RoleUnderTest
from orchestrator.evals.price_sheet import PRICE_SHEET_ENV
from orchestrator.evals.shadow_architect_runner import ArchitectShadowRunner
from orchestrator.evals.shadow_cell import ShapeNotWired
from orchestrator.evals.shadow_runner import (
    ConsequenceShadowRunner,
    EndToEndShadowRunner,
    ImplementerShadowRunner,
)
from orchestrator.evals.snapshots import read_worktree_head
from orchestrator.evals.steward_shadow_runner import StewardShadowRunner
from orchestrator.event_store import EventStore, EventType, ShadowSkipReason
from orchestrator.git_ops import GitOps
from orchestrator.routing import RoutingDecision
from orchestrator.routing_dispatch import resolve_and_record_route
from orchestrator.run_store import RunStore, ShadowCell
from orchestrator.sentinel_l1 import SENTINEL_L1_ROLE
from orchestrator.shadow_eval import ShadowCoordinator, ShadowCoordinatorDeps, StewardShapeDeps
from orchestrator.shadow_run_contract import CellRequest, CellRunOutcome, RunEnd, ShadowRunner
from orchestrator.shadow_steward import steward_arm_config
from orchestrator.shadow_storm_escalation import (
    STORM_LIFT_ACT,
    StormAnswerOutcome,
    answer_storm_resolution,
    is_storm_record,
    storm_escalator,
)
from orchestrator.shadow_storm_policy import StormTrip
from orchestrator.shadow_types import (
    CostBasis,
    ShadowCellState,
    ShadowShape,
    ShadowStormCause,
)
from orchestrator.shadow_wiring import (
    ShadowRunnerByShape,
    build_shadow_coordinator,
    incumbent_names,
    production_plan_reader,
    steward_shape_deps,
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


@pytest.fixture
def project_root(tmp_path: Path) -> Path:
    return named_project_root(tmp_path, _PROJECT)


def _config(project_root: Path, **fields: Any) -> OrchestratorConfig:
    return OrchestratorConfig(project_root=project_root, **fields)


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
        self, project_root, run_store, event_store, costs, caplog, missing,
    ):
        stores: dict[str, Any] = {
            'run_store': run_store, 'event_store': event_store, 'cost_store': costs,
        }
        stores[missing] = None

        with caplog.at_level(logging.WARNING, logger='orchestrator.shadow_wiring'):
            built = _build(_config(project_root), **stores)

        assert built is None
        assert any(
            missing in record.getMessage() and record.levelno == logging.WARNING
            for record in caplog.records
        )

    async def test_a_project_without_an_eval_stratum_builds_nothing(
        self, tmp_path, run_store, event_store, costs, caplog,
    ):
        unrelated_root = named_project_root(tmp_path, 'unrelated_project')
        config = _config(unrelated_root)

        with caplog.at_level(logging.WARNING, logger='orchestrator.shadow_wiring'):
            built = _build(config, run_store=run_store, event_store=event_store, cost_store=costs)

        assert built is None
        assert any('unrelated_project' in record.getMessage() for record in caplog.records)

    async def test_builds_a_coordinator_while_shadow_eval_is_disabled(
        self, project_root, run_store, event_store, costs,
    ):
        config = _config(project_root, shadow_eval=ShadowEvalConfig(enabled=False))

        built = _build(config, run_store=run_store, event_store=event_store, cost_store=costs)

        assert isinstance(built, ShadowCoordinator)
        assert built.project_id == _PROJECT
        assert built.run_id == _RUN_ID

    async def test_a_hot_reloaded_enable_reaches_the_coordinator(
        self, project_root, run_store, event_store, costs,
    ):
        config = _config(project_root, shadow_eval=ShadowEvalConfig(
            enabled=False, shapes=[ShadowShape.IMPLEMENTER], sample_rate=0.0,
        ))
        built = _build(config, run_store=run_store, event_store=event_store, cost_store=costs)
        assert built is not None
        task = {'id': _TASK, 'title': 'Wire it', 'description': 'Wire it.', 'metadata': {
            'branch_base_sha': 'a' * 40,
        }}

        before = await built.should_open(task, ShadowShape.IMPLEMENTER)
        config.shadow_eval.enabled = True
        after = await built.should_open(task, ShadowShape.IMPLEMENTER)

        assert before.reason is ShadowSkipReason.SHAPE_DISABLED
        assert after.reason is ShadowSkipReason.SAMPLED_OUT

    async def test_the_live_task_read_is_the_schedulers(
        self, project_root, run_store, event_store, costs,
    ):
        config = _config(project_root, shadow_eval=ShadowEvalConfig(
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
        self, project_root, run_store, event_store, costs, monkeypatch,
    ):
        built_with: list[dict[str, Any]] = []

        class RecordingRunner(ImplementerShadowRunner):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                built_with.append(kwargs)
                super().__init__(*args, **kwargs)

        monkeypatch.setattr(shadow_wiring, 'ImplementerShadowRunner', RecordingRunner)
        gate = MagicMock(spec=UsageGate)

        built = _build(
            _config(project_root), run_store=run_store, event_store=event_store, cost_store=costs,
            usage_gate=gate,
        )

        assert built is not None
        assert len(built_with) == 1
        assert built_with[0]['usage_gate'] is gate

    async def test_without_an_escalation_queue_a_steward_trigger_is_shape_disabled(
        self, tmp_path, project_root, run_store, event_store, costs,
    ):
        config = _config(project_root, shadow_eval=ShadowEvalConfig(
            enabled=True, shapes=[ShadowShape.STEWARD], sample_rate=0.0,
        ))
        built = _build(config, run_store=run_store, event_store=event_store, cost_store=costs)
        assert built is not None

        built.notify_steward_l0(steward_l0('esc-5820-1', worktree=tmp_path / 'production-worktree'))
        await built.join()

        assert _skip_reasons(event_store) == [ShadowSkipReason.SHAPE_DISABLED.value]

    @pytest.mark.medium
    async def test_with_an_escalation_queue_a_steward_trigger_reaches_the_open_gates(
        self, tmp_path, project_root, run_store, event_store, costs,
    ):
        config = _config(project_root, shadow_eval=ShadowEvalConfig(
            enabled=True, shapes=[ShadowShape.STEWARD], sample_rate=0.0,
        ))
        built = _build(
            config, run_store=run_store, event_store=event_store, cost_store=costs,
            escalation_queue=EscalationQueue(tmp_path / 'escalations'),
        )
        assert built is not None

        built.notify_steward_l0(steward_l0('esc-5820-1', worktree=_git_worktree(tmp_path)))
        await built.join()

        assert _skip_reasons(event_store) == [ShadowSkipReason.SAMPLED_OUT.value]

    @pytest.mark.parametrize('logged_in', [True, False], ids=['chatgpt-login', 'no-login'])
    async def test_the_codex_login_gate_reads_codex_home_from_the_env(
        self, tmp_path, project_root, run_store, event_store, costs, monkeypatch, logged_in,
    ):
        codex_home = tmp_path / 'codex-home'
        codex_home.mkdir()
        if logged_in:
            write_chatgpt_login(codex_home)
        monkeypatch.setenv('CODEX_HOME', str(codex_home))
        bound: list[ShadowCoordinatorDeps] = []

        def capture(**fields: Any) -> ShadowCoordinatorDeps:
            deps = ShadowCoordinatorDeps(**fields)
            bound.append(deps)
            return deps

        monkeypatch.setattr(shadow_wiring, 'ShadowCoordinatorDeps', capture)
        built = _build(_config(project_root), run_store=run_store, event_store=event_store, cost_store=costs)

        assert built is not None
        [deps] = bound
        assert deps.chatgpt_login() is logged_in

    @pytest.mark.parametrize('with_sheet', [True, False], ids=['sheet', 'conftest-absent-sheet'])
    async def test_the_budget_window_is_priced_from_the_sheet_the_env_names(
        self, tmp_path, project_root, run_store, event_store, costs, monkeypatch, with_sheet,
    ):
        if with_sheet:
            monkeypatch.setenv(PRICE_SHEET_ENV, str(write_sheet_file(tmp_path)))
        config = _config(project_root, shadow_eval=ShadowEvalConfig(
            enabled=True, shapes=[ShadowShape.IMPLEMENTER], daily_budget_usd=1.0,
        ))
        built = _build(config, run_store=run_store, event_store=event_store, cost_store=costs)
        assert built is not None
        run_store.insert_shadow_cell(_awaiting_seat_cell(tmp_path, list_usd=1.5))

        await built.expire(datetime.now(UTC))

        state = built.storm_state()
        if with_sheet:
            assert state.paused is False
        else:
            assert (state.paused, state.cause) == (True, ShadowStormCause.DAILY_BUDGET)


def _git_worktree(tmp_path: Path) -> Path:
    """A real checkout with one commit, standing in for production's task worktree."""
    worktree = tmp_path / 'production-worktree'
    worktree.mkdir()
    git = ['git', '-C', str(worktree), '-c', 'user.name=t', '-c', 'user.email=t@t']
    subprocess.run([*git, 'init', '-q'], check=True)
    subprocess.run([*git, 'commit', '-q', '--allow-empty', '-m', 'base'], check=True)
    return worktree


def _skip_reasons(event_store: EventStore) -> list[str]:
    return [
        event['data']['reason']
        for event in event_store.fetch_events_by_type_all_runs(EventType.shadow_cell_skipped)
    ]


async def _production_steward_route(config: OrchestratorConfig, task: dict) -> RoutingDecision:
    """The route production's steward resolves for *task*: its own call, with no stores to record into."""
    return await resolve_and_record_route(
        role_name=STEWARD.name,
        system_prompt=STEWARD.system_prompt,
        role_defaults=STEWARD_ROUTE_DEFAULTS,
        config=config,
        task_id=str(task['id']),
        task_metadata=task.get('metadata'),
    )


def _awaiting_seat_cell(tmp_path: Path, *, list_usd: float) -> ShadowCell:
    """An awaiting cell opened now whose result records *list_usd* of sonnet spend, the judge's included."""
    now = datetime.now(UTC)
    cell = ShadowCell(
        cell_id='cell-budget', project_id=_PROJECT, task_id=_TASK, shape=ShadowShape.IMPLEMENTER,
        candidate='claude-sonnet-max', incumbent='opus', stratum=('df', 'small', 'feature'),
        base_sha='a' * 40, state=ShadowCellState.AWAITING_REFERENCE, cost_basis=CostBasis.METERED,
        configured_model='sonnet', opened_at=now, running_at=now, run_ended_at=now,
        settle_deadline=now + timedelta(hours=168), cost_usd=list_usd,
    )
    result = write_roles_result(tmp_path / 'results', cell, {
        'implementer': ('sonnet', list_usd - 0.5, 'cli'), 'judge': ('sonnet', 0.5, 'cli'),
    })
    return replace(cell, result_path=result)


class TestStewardShapeDeps:
    def test_no_escalation_queue_wires_no_steward_shape_and_says_so(self, project_root, caplog):
        with caplog.at_level(logging.INFO, logger='orchestrator.shadow_wiring'):
            deps = steward_shape_deps(_config(project_root), escalation_queue=None, usage_gate=None)

        assert deps is None
        assert any('steward' in record.getMessage() for record in caplog.records)

    def test_the_escalation_read_answers_from_the_queue(self, tmp_path, project_root):
        queue = EscalationQueue(tmp_path / 'escalations')
        escalation = Escalation(
            id=queue.make_id(_TASK), task_id=_TASK, agent_role='implementer',
            severity='blocking', category='design_concern', summary='needs a ruling',
        )
        queue.submit(escalation)

        deps = steward_shape_deps(_config(project_root), escalation_queue=queue, usage_gate=None)

        assert deps is not None
        read = deps.read_escalation(escalation.id)
        assert read is not None and read.id == escalation.id
        assert read.summary == 'needs a ruling'

    def test_the_head_read_is_the_eval_worktree_head_read(self, tmp_path, project_root):
        deps = steward_shape_deps(
            _config(project_root), escalation_queue=EscalationQueue(tmp_path / 'escalations'),
            usage_gate=None,
        )

        assert deps is not None
        assert deps.read_head is read_worktree_head

    def test_the_lineage_runner_is_a_steward_shadow_runner(self, tmp_path, project_root):
        deps = steward_shape_deps(
            _config(project_root), escalation_queue=EscalationQueue(tmp_path / 'escalations'),
            usage_gate=None,
        )

        assert deps is not None
        assert isinstance(deps.runner, StewardShadowRunner)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('arm', ['fresh_per_l0', 'resume'])
    async def test_an_arm_runs_as_the_claude_steward_production_would_route(self, tmp_path, project_root, arm):
        config = _config(project_root, models=ModelsConfig(steward='sonnet'))
        task = {'id': _TASK, 'metadata': {}}
        deps = steward_shape_deps(
            config, escalation_queue=EscalationQueue(tmp_path / 'escalations'), usage_gate=None,
        )
        assert deps is not None

        candidate = deps.arm_config(arm, task)

        route = await _production_steward_route(config, task)
        assert candidate is not None
        assert candidate == EvalConfig(
            arm, 'claude', route.model, route.effort, role=RoleUnderTest.STEWARD,
            max_turns=route.max_turns,
        )
        assert candidate.model == 'sonnet'

    @pytest.mark.parametrize('arm', ['fresh_per_l0', 'resume'])
    def test_an_arm_runs_on_a_policy_rules_turn_cap(self, tmp_path, project_root, arm):
        rule = RoutingRule(
            id='steward-turns', match=RuleMatch(role=['steward']), set=RuleSet(max_turns=7),
        )
        config = _config(project_root, routing=_config(project_root).routing.model_copy(update={'rules': [rule]}))
        task = {'id': _TASK, 'metadata': {}}
        deps = steward_shape_deps(
            config, escalation_queue=EscalationQueue(tmp_path / 'escalations'), usage_gate=None,
        )
        assert deps is not None

        candidate = deps.arm_config(arm, task)

        assert candidate is not None
        assert candidate.max_turns == 7
        assert config.max_turns.steward != 7

    @pytest.mark.asyncio
    async def test_a_task_model_override_for_the_steward_is_honoured(self, tmp_path, project_root):
        config = _config(project_root)
        task = {'id': _TASK, 'metadata': {'model_overrides': {'steward': 'haiku'}}}
        deps = steward_shape_deps(
            config, escalation_queue=EscalationQueue(tmp_path / 'escalations'), usage_gate=None,
        )
        assert deps is not None

        candidate = deps.arm_config('resume', task)

        assert candidate is not None
        assert candidate.model == 'haiku' == (await _production_steward_route(config, task)).model
        assert candidate.role is RoleUnderTest.STEWARD


_OPENED_AT = datetime(2026, 12, 8, tzinfo=UTC)
_ROUTED = {
    ShadowShape.IMPLEMENTER: ImplementerShadowRunner,
    ShadowShape.ARCHITECT: ArchitectShadowRunner,
    ShadowShape.ARCHITECT_CONSEQUENCE: ConsequenceShadowRunner,
    ShadowShape.END_TO_END: EndToEndShadowRunner,
}


def _request(shape: ShadowShape) -> CellRequest:
    candidate = EvalConfig('probe', 'claude', 'sonnet', 'high')
    cell = ShadowCell(
        cell_id=f'cell-{shape.value}', project_id=_PROJECT, task_id=_TASK, shape=shape,
        candidate=candidate.name, incumbent='opus', stratum=('df', 'small', 'feature'),
        base_sha='a' * 40, state=ShadowCellState.OPENED, cost_basis=CostBasis.METERED,
        configured_model=candidate.model, opened_at=_OPENED_AT,
        settle_deadline=_OPENED_AT + timedelta(hours=48),
    )
    return CellRequest(cell=cell, task={'id': _TASK}, candidate=candidate)


def _steward_request(tmp_path: Path) -> CellRequest:
    cell = steward_cell(project_id=_PROJECT, escalation_id='esc-5820-1')
    return CellRequest(
        cell=cell,
        task={'id': cell.task_id},
        candidate=steward_arm_config('resume', model='opus', effort='high', max_turns=100),
        steward=steward_l0('esc-5820-1', worktree=tmp_path / 'production-worktree'),
    )


def _recording(runner: type, calls: list[tuple[str, str, ShadowShape]]) -> type:
    """*runner* with every effect replaced by a record of which runner was asked to do what."""

    class Recording(runner):
        async def prepare(self, request: CellRequest) -> Path:
            calls.append((runner.__name__, 'prepare', request.cell.shape))
            return Path('/eval') / request.cell.cell_id

        async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
            calls.append((runner.__name__, 'run', request.cell.shape))
            return CellRunOutcome(end=RunEnd.USAGE_CAP)

        async def release(self, request: CellRequest, worktree: Path) -> None:
            calls.append((runner.__name__, 'release', request.cell.shape))

    return Recording


@dataclass
class _Bound:
    runner: ShadowRunner
    steward: StewardShapeDeps | None


@pytest.mark.asyncio
class TestRunnerDispatch:
    @pytest.fixture
    def calls(self) -> list[tuple[str, str, ShadowShape]]:
        return []

    @pytest.fixture
    def bind(
        self, project_root, run_store, event_store, costs, monkeypatch, calls,
    ) -> Callable[..., _Bound]:
        """Build a coordinator, every shape runner recording; returns the deps it bound."""
        for runner in (*_ROUTED.values(), StewardShadowRunner):
            monkeypatch.setattr(shadow_wiring, runner.__name__, _recording(runner, calls))

        def bind(*, escalation_queue: EscalationQueue | None = None) -> _Bound:
            bound: list[_Bound] = []

            def capture(**fields: Any) -> ShadowCoordinatorDeps:
                bound.append(_Bound(fields['runner'], fields.get('steward')))
                return ShadowCoordinatorDeps(**fields)

            monkeypatch.setattr(shadow_wiring, 'ShadowCoordinatorDeps', capture)
            built = _build(
                _config(project_root), run_store=run_store, event_store=event_store, cost_store=costs,
                escalation_queue=escalation_queue,
            )
            assert built is not None
            [one] = bound
            return one

        return bind

    @pytest.mark.parametrize('with_queue', [False, True])
    @pytest.mark.parametrize('shape', list(_ROUTED))
    async def test_each_wired_shape_is_prepared_run_and_released_by_its_own_runner(
        self, tmp_path, bind, calls, shape, with_queue,
    ):
        queue = EscalationQueue(tmp_path / 'escalations') if with_queue else None
        runner = bind(escalation_queue=queue).runner
        request = _request(shape)

        worktree = await runner.prepare(request)
        await runner.run(request, worktree)
        await runner.release(request, worktree)

        name = _ROUTED[shape].__name__
        assert calls == [(name, 'prepare', shape), (name, 'run', shape), (name, 'release', shape)]

    async def test_with_an_escalation_queue_a_steward_cell_runs_on_the_lineage_runner(
        self, tmp_path, bind, calls,
    ):
        bound = bind(escalation_queue=EscalationQueue(tmp_path / 'escalations'))
        request = _steward_request(tmp_path)

        worktree = await bound.runner.prepare(request)
        await bound.runner.run(request, worktree)
        await bound.runner.release(request, worktree)

        name = StewardShadowRunner.__name__
        steward = ShadowShape.STEWARD
        assert calls == [(name, 'prepare', steward), (name, 'run', steward), (name, 'release', steward)]
        assert isinstance(bound.runner, ShadowRunnerByShape)
        assert bound.steward is not None
        assert bound.steward.runner is bound.runner.runners[ShadowShape.STEWARD]

    async def test_without_an_escalation_queue_a_steward_cell_is_refused_naming_it(
        self, tmp_path, bind, calls,
    ):
        bound = bind(escalation_queue=None)

        with pytest.raises(ShapeNotWired, match=ShadowShape.STEWARD.value):
            await bound.runner.prepare(_steward_request(tmp_path))

        assert bound.steward is None
        assert calls == []

    async def test_a_shape_with_no_runner_bound_is_refused_naming_it(self, tmp_path):
        implementer = FakeRunner(tmp_path)
        runner = ShadowRunnerByShape({ShadowShape.IMPLEMENTER: implementer})

        with pytest.raises(ShapeNotWired, match=ShadowShape.END_TO_END.value):
            await runner.prepare(_request(ShadowShape.END_TO_END))

        assert implementer.prepared == []


class TestIncumbentNames:
    def test_each_shape_is_scored_against_the_production_role_it_replaces(self, project_root):
        config = _config(project_root, models=ModelsConfig(architect='opus', implementer='sonnet'))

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

    def test_reads_productions_plan_without_touching_it(self, project_root):
        git_ops = GitOps(_config(project_root).git, project_root)
        path = self._plan_path(git_ops, 'lane-3')
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(_PLAN))
        before = (path.read_bytes(), path.stat().st_mtime_ns)

        plan = production_plan_reader(git_ops)(_TASK)

        assert plan == _PLAN
        assert (path.read_bytes(), path.stat().st_mtime_ns) == before

    def test_no_plan_on_disk_is_none(self, project_root):
        git_ops = GitOps(_config(project_root).git, project_root)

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
        assert filed.detail.startswith(first.detail)
        assert STORM_LIFT_ACT in filed.detail


def _submit(queue: EscalationQueue, *, agent_role: str, category: str, level: int) -> Escalation:
    record = Escalation(
        id=queue.make_id('not-the-storm'),
        task_id='not-the-storm',
        agent_role=agent_role,
        severity='blocking',
        category=category,
        summary='a record that is not the storm sentinel',
        level=level,
    )
    queue.submit(record)
    found = queue.get(record.id)
    assert found is not None
    return found


@pytest.mark.asyncio
class TestIsStormRecord:
    async def test_the_l1_storm_escalator_files_is_a_storm_record(self, tmp_path):
        queue = EscalationQueue(tmp_path / 'escalations')

        await storm_escalator(queue, _PROJECT)(
            StormTrip(ShadowStormCause.FAILURE_STREAK, '5 consecutive failed cells'),
        )

        [filed] = queue.get_pending()
        assert is_storm_record(filed) is True

    async def test_a_watcher_l2_with_the_storm_category_is_not(self, tmp_path):
        queue = EscalationQueue(tmp_path / 'escalations')

        record = _submit(
            queue, agent_role='escalation-watcher-auto', category='shadow_eval_storm', level=2,
        )

        assert is_storm_record(record) is False

    async def test_a_sentinel_l1_of_another_category_is_not(self, tmp_path):
        queue = EscalationQueue(tmp_path / 'escalations')

        record = _submit(queue, agent_role=SENTINEL_L1_ROLE, category='scheduler_paused', level=1)

        assert is_storm_record(record) is False


# --------------------------------------------------------------------------- #
# Answering the storm escalation's resolution (task 7528)                      #
# --------------------------------------------------------------------------- #
# The storm escalation's filing and answer live in shadow_storm_escalation.py;  #
# they are pinned here, beside the coordinator wiring that binds them.          #


@pytest.mark.asyncio
class TestStormResolution:
    """answer_storm_resolution over a real queue, coordinator and RunStore; only a failed lift patches the store."""

    @pytest.fixture
    def queue(self, tmp_path: Path) -> EscalationQueue:
        return EscalationQueue(tmp_path / 'escalations')

    @pytest.fixture
    def events(self, queue: EscalationQueue) -> list[ResolutionEvent]:
        """Every event *queue*'s resolve callback receives, in firing order."""
        received: list[ResolutionEvent] = []
        queue.set_resolve_callback(received.append)
        return received

    @staticmethod
    def _rig(tmp_path, costs, queue, **config) -> CoordinatorRig:
        return build_coordinator(
            tmp_path, costs,
            config=shadow_config(**config),
            escalator=FilingEscalator(queue),
        )

    async def _budget_trip(self, tmp_path, costs, queue) -> tuple[CoordinatorRig, Escalation]:
        rig = self._rig(tmp_path, costs, queue, daily_budget_usd=1.0)
        seed_cell(rig, ShadowCellState.AWAITING_REFERENCE, task_id='over-budget', cost_usd=1.2)
        await rig.coordinator.expire(rig.clock.now())
        [filed] = queue.get_pending()
        assert rig.store.get_shadow_storm(PROJECT_ID).cause is ShadowStormCause.DAILY_BUDGET
        return rig, filed

    @staticmethod
    def _event_of(events: list[ResolutionEvent], record: Escalation) -> ResolutionEvent:
        [event] = [e for e in events if e.record.id == record.id]
        return event

    @classmethod
    def _resolve(
        cls, queue: EscalationQueue, events: list[ResolutionEvent], record: Escalation,
        **kwargs: Any,
    ) -> ResolutionEvent:
        """Resolve *record* on *queue*; the event its resolve callback received for it."""
        resolved = queue.resolve(record.id, 'ruled on the storm', **kwargs)
        assert resolved is not None
        return cls._event_of(events, record)

    @staticmethod
    async def _opens_a_cell(rig: CoordinatorRig, task_id: str) -> list[str]:
        rig.clock.advance(timedelta(minutes=1))
        opened = await rig.coordinator.on_phase(make_task(task_id), WorkflowState.PLAN, entering=False)
        await rig.coordinator.join()
        return opened

    @staticmethod
    def _resolution(queue: EscalationQueue, record: Escalation) -> str:
        found = queue.get(record.id)
        assert found is not None
        return found.resolution or ''

    async def test_a_resume_lifts_a_budget_trip_and_the_record_names_what_it_cleared(
        self, tmp_path, costs, queue, events,
    ):
        rig, filed = await self._budget_trip(tmp_path, costs, queue)
        trip_detail = rig.escalator.trips[0].detail
        resolved = self._resolve(
            queue, events, filed, resolved_by='interactive', resolution_action='resume',
        )

        answer = await answer_storm_resolution(
            resolved, coordinator=rig.coordinator, queue=queue,
        )

        assert answer.outcome is StormAnswerOutcome.LIFTED
        assert rig.store.get_shadow_storm(PROJECT_ID).paused is False
        assert rig.coordinator.storm_state().paused is False
        resolution = self._resolution(queue, filed)
        assert answer.note in resolution
        assert ShadowStormCause.DAILY_BUDGET.value in answer.note
        assert trip_detail in answer.note
        [event] = rig.events_of(EventType.shadow_storm_resumed)
        assert (event['data']['lifted_by'], event['data']['escalation_id']) == (
            'interactive', filed.id,
        )
        assert len(await self._opens_a_cell(rig, 'after-resume')) == 1

    async def test_a_restart_between_trip_and_act_still_lifts(
        self, tmp_path, costs, queue, events,
    ):
        rig, filed = await self._budget_trip(tmp_path, costs, queue)
        after = restarted(rig, tmp_path, costs, run_id='run-after-restart')
        resolved = self._resolve(
            queue, events, filed, resolved_by='interactive', resolution_action='resume',
        )

        answer = await answer_storm_resolution(
            resolved, coordinator=after.coordinator, queue=queue,
        )

        assert answer.outcome is StormAnswerOutcome.LIFTED
        assert len(await self._opens_a_cell(after, 'after-restart')) == 1

    async def test_a_resume_while_the_condition_holds_pauses_again_with_a_new_escalation(
        self, tmp_path, costs, queue, events,
    ):
        rig = self._rig(tmp_path, costs, queue, failure_streak_pause=2)
        rig.runner.script(
            ShadowShape.IMPLEMENTER, METERED_CANDIDATE, run_raises=RuntimeError('runner broke'),
        )
        for task_id in ('fail-1', 'fail-2'):
            await self._opens_a_cell(rig, task_id)
        [first] = queue.get_pending()
        resolved = self._resolve(
            queue, events, first, resolved_by='interactive', resolution_action='resume',
        )

        answer = await answer_storm_resolution(
            resolved, coordinator=rig.coordinator, queue=queue,
        )
        for task_id in ('fail-3', 'fail-4'):
            await self._opens_a_cell(rig, task_id)

        assert answer.outcome is StormAnswerOutcome.LIFTED
        [second] = queue.get_pending()
        assert second.id != first.id
        assert is_storm_record(second)
        found_first = queue.get(first.id)
        assert found_first is not None and found_first.status == 'resolved'
        assert rig.store.get_shadow_storm(PROJECT_ID).cause is ShadowStormCause.FAILURE_STREAK

    async def test_a_resume_with_no_pause_standing_is_a_reported_no_op(
        self, tmp_path, costs, queue, events,
    ):
        rig = self._rig(tmp_path, costs, queue)
        await storm_escalator(queue, PROJECT_ID)(
            StormTrip(ShadowStormCause.FAILURE_STREAK, '5 consecutive failed cells'),
        )
        [filed] = queue.get_pending()
        resolved = self._resolve(
            queue, events, filed, resolved_by='interactive', resolution_action='resume',
        )

        answer = await answer_storm_resolution(
            resolved, coordinator=rig.coordinator, queue=queue,
        )

        assert answer.outcome is StormAnswerOutcome.NO_PAUSE
        assert answer.note in self._resolution(queue, filed)
        assert rig.events_of(EventType.shadow_storm_resumed) == []
        assert rig.store.get_shadow_storm(PROJECT_ID).resumed_at is None

    @pytest.mark.parametrize(
        'resolve_kwargs',
        [
            {'resolution_action': 'close_only', 'dismiss': True},
            {},
        ],
        ids=['close_only', 'no-recorded-action'],
    )
    async def test_any_other_resolution_keeps_the_pause_and_says_so(
        self, tmp_path, costs, queue, events, resolve_kwargs,
    ):
        rig, filed = await self._budget_trip(tmp_path, costs, queue)
        resolved = self._resolve(queue, events, filed, resolved_by='interactive', **resolve_kwargs)

        answer = await answer_storm_resolution(
            resolved, coordinator=rig.coordinator, queue=queue,
        )

        assert answer.outcome is StormAnswerOutcome.PAUSE_KEPT
        assert rig.store.get_shadow_storm(PROJECT_ID).paused is True
        assert answer.note in self._resolution(queue, filed)
        assert rig.events_of(EventType.shadow_storm_resumed) == []

    async def test_a_cascade_member_answers_with_its_parent_l2s_action(
        self, tmp_path, costs, queue, events,
    ):
        rig, filed = await self._budget_trip(tmp_path, costs, queue)
        parent = Escalation(
            id=queue.make_id('shadow-eval-storm-cluster'),
            task_id='shadow-eval-storm-cluster',
            agent_role='escalation-watcher-auto',
            severity='blocking',
            category='shadow_eval_storm',
            summary='the storm, for the human',
            level=2,
            members=[filed.id],
        )
        queue.submit(parent)
        self._resolve(
            queue, events, parent,
            resolved_by='interactive', resolution_action='resume', resolution_class='actionable',
        )
        member = self._event_of(events, filed)
        assert member.record.status == 'resolved'
        assert member.record.resolution_action is None

        answer = await answer_storm_resolution(
            member, coordinator=rig.coordinator, queue=queue,
        )

        assert answer.outcome is StormAnswerOutcome.LIFTED
        assert rig.store.get_shadow_storm(PROJECT_ID).paused is False
        [event] = rig.events_of(EventType.shadow_storm_resumed)
        assert (event['data']['lifted_by'], event['data']['escalation_id']) == (
            'interactive', filed.id,
        )

    async def test_no_coordinator_leaves_the_pause_and_says_the_resume_was_not_applied(
        self, tmp_path, costs, queue, events,
    ):
        rig, filed = await self._budget_trip(tmp_path, costs, queue)
        resolved = self._resolve(
            queue, events, filed, resolved_by='interactive', resolution_action='resume',
        )

        answer = await answer_storm_resolution(resolved, coordinator=None, queue=queue)

        assert answer.outcome is StormAnswerOutcome.NO_COORDINATOR
        assert rig.store.get_shadow_storm(PROJECT_ID).paused is True
        assert answer.note in self._resolution(queue, filed)

    async def test_a_failed_lift_keeps_the_pause_and_the_record_says_so(
        self, tmp_path, costs, queue, events, monkeypatch,
    ):
        rig, filed = await self._budget_trip(tmp_path, costs, queue)
        failure = sqlite3.OperationalError('database is locked')

        def failing_lift(*_args: Any) -> bool:
            raise failure

        monkeypatch.setattr(rig.store, 'resume_shadow_storm', failing_lift)
        resolved = self._resolve(
            queue, events, filed, resolved_by='interactive', resolution_action='resume',
        )

        answer = await answer_storm_resolution(
            resolved, coordinator=rig.coordinator, queue=queue,
        )

        assert answer.outcome is StormAnswerOutcome.LIFT_FAILED
        assert str(failure) in answer.note
        assert answer.note in self._resolution(queue, filed)
        row = rig.store.get_shadow_storm(PROJECT_ID)
        assert (row.paused, row.cause) == (True, ShadowStormCause.DAILY_BUDGET)
        assert rig.events_of(EventType.shadow_storm_resumed) == []

    async def test_a_record_still_open_is_not_answered(
        self, tmp_path, costs, queue, events,
    ):
        rig, filed = await self._budget_trip(tmp_path, costs, queue)
        queue.park(filed.id, 'parked for the human', resolved_by='interactive')
        parked = self._event_of(events, filed)
        assert parked.kind == 'parked' and parked.record.status == 'pending'

        answer = await answer_storm_resolution(
            parked, coordinator=rig.coordinator, queue=queue,
        )

        assert answer.outcome is StormAnswerOutcome.STILL_OPEN
        assert rig.store.get_shadow_storm(PROJECT_ID).paused is True
        assert self._resolution(queue, filed) == parked.record.resolution
