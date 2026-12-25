"""Test doubles for the shadow coordinator (orchestrator/shadow_eval.py::ShadowCoordinator).

Imported by bare module name (``from _shadow_coordinator_doubles import ...``),
like ``_merge_queue_doubles`` -- ``orchestrator/tests/`` has no ``__init__.py``.

Only the coordinator's effect boundaries are faked: the runner, the clock, the
escalation sink, the host sample, the isolation probe, the live task read and
the production plan read. A steward test passes its own runner (the real
``StewardShadowRunner``) and the steward shape's deps bundle.
The stores are real, on one tmp ``runs.db``, so a test observes the rows and
events production would.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from shared.cost_store import CostStore
from shared.psi import PsiSample
from shared.task_read import TaskAbsent, TaskFound, TaskRead

from orchestrator.config import PsiAdmissionConfig, ShadowEvalConfig
from orchestrator.evals.configs import (
    GLM_BASE_URL,
    GLM_MODEL,
    MINIMAX_BASE_URL,
    MINIMAX_MODEL,
    NATIVE_IMPLEMENTER_CANDIDATE_CONFIGS,
    EvalConfig,
)
from orchestrator.evals.metrics import EvalMetrics, RoleUnderTest
from orchestrator.event_store import EventStore, EventType
from orchestrator.run_store import RunStore, ShadowCell
from orchestrator.shadow_budget import BudgetPricer, BudgetSpend
from orchestrator.shadow_eval import ShadowCoordinator, ShadowCoordinatorDeps
from orchestrator.shadow_run_contract import CellRequest, CellRunOutcome, RunEnd, ShadowRunner
from orchestrator.shadow_storm_escalation import storm_escalator
from orchestrator.shadow_storm_policy import StormTrip
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
)

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.shadow_eval import StewardShapeDeps

PROJECT_ID = 'dark_factory'
RUN_ID = 'run-shadow-live'
START = datetime(2026, 10, 20, 12, 0, tzinfo=UTC)

INCUMBENTS: dict[ShadowShape, str] = {
    ShadowShape.IMPLEMENTER: 'incumbent-implementer',
    ShadowShape.ARCHITECT: 'incumbent-architect',
    ShadowShape.ARCHITECT_CONSEQUENCE: 'incumbent-consequence',
    ShadowShape.END_TO_END: 'incumbent-end-to-end',
}


class FakeClock:
    """An aware-UTC clock that moves only when told to."""

    def __init__(self, start: datetime = START) -> None:
        self._now = start

    def now(self) -> datetime:
        return self._now

    def advance(self, delta: timedelta) -> None:
        self._now += delta


def metered_native_config() -> EvalConfig:
    return EvalConfig('claude-sonnet-max', 'claude', 'sonnet', 'max')


def architect_role_config() -> EvalConfig:
    return EvalConfig('architect-opus-max', 'claude', 'opus', 'max', role=RoleUnderTest.ARCHITECT)


def glm_subscription_config(token: str = 'zai-test-token') -> EvalConfig:
    return EvalConfig(
        'glm-5.3-endpoint', 'claude', GLM_MODEL, 'high',
        env_overrides={'ANTHROPIC_BASE_URL': GLM_BASE_URL, 'ANTHROPIC_AUTH_TOKEN': token},
    )


def minimax_metered_config(token: str = 'minimax-test-token') -> EvalConfig:
    return EvalConfig(
        'minimax-m3.1-flash-endpoint', 'claude', MINIMAX_MODEL, 'high',
        env_overrides={'ANTHROPIC_BASE_URL': MINIMAX_BASE_URL, 'ANTHROPIC_AUTH_TOKEN': token},
    )


def blank_token_endpoint_config() -> EvalConfig:
    return minimax_metered_config(token='')


def completed(
    *,
    result_path: Path = Path('/tmp/shadow-results/cell.json'),
    cost_usd: float = 0.25,
    cost_credits: float = 0.0,
    plan: dict | None = None,
    served_model: str | None = None,
    **metrics: Any,
) -> CellRunOutcome:
    fields = {'tests_pass': True, 'lint_clean': True, 'typecheck_clean': True, 'plan_steps': 2}
    fields.update(metrics)
    return CellRunOutcome(
        end=RunEnd.COMPLETED,
        metrics=EvalMetrics(**fields),
        result_path=result_path,
        cost_usd=cost_usd,
        cost_credits=cost_credits,
        plan=plan,
        served_model=served_model,
    )


@dataclass
class Script:
    """What the fake runner does for one (shape, candidate)."""

    outcome: CellRunOutcome | None = None
    outcome_for: Callable[[CellRequest], CellRunOutcome] | None = None
    """Builds each run's outcome from its request, e.g. to write a result under the cell that ran."""
    prepare_raises: BaseException | None = None
    after_prepare: Callable[[CellRequest], None] | None = None
    run_raises: BaseException | None = None
    block: asyncio.Event | None = None
    before_return: Callable[[CellRequest], None] | None = None
    release_raises: BaseException | None = None


class FakeRunner:
    """Implements the ShadowRunner protocol and records every call."""

    def __init__(self, worktree_root: Path, default: CellRunOutcome | None = None) -> None:
        self.worktree_root = worktree_root
        self.default = default or completed()
        self.scripts: dict[tuple[ShadowShape, str], Script] = {}
        self.prepared: list[CellRequest] = []
        self.ran: list[CellRequest] = []
        self.released: list[tuple[CellRequest, Path]] = []
        # Every prepare, run and release in call order: (op, cell_id, worktree).
        self.ops: list[tuple[str, str, Path | None]] = []
        self.run_started = asyncio.Event()

    def script(self, shape: ShadowShape, candidate: str, **kwargs: Any) -> Script:
        script = Script(**kwargs)
        self.scripts[(shape, candidate)] = script
        return script

    def _script_for(self, request: CellRequest) -> Script:
        return self.scripts.get((request.cell.shape, request.cell.candidate), Script())

    def worktree_for(self, request: CellRequest) -> Path:
        """One worktree per attempt, so a re-run's is told apart from the one it replaced."""
        cell = request.cell
        return self.worktree_root / f'shadow_{cell.task_id}_{cell.cell_id}' / f'attempt-{cell.attempts}'

    async def prepare(self, request: CellRequest) -> Path:
        self.prepared.append(request)
        self.ops.append(('prepare', request.cell.cell_id, None))
        script = self._script_for(request)
        if script.prepare_raises is not None:
            raise script.prepare_raises
        if script.after_prepare is not None:
            script.after_prepare(request)
        return self.worktree_for(request)

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        self.ran.append(request)
        self.ops.append(('run', request.cell.cell_id, worktree))
        self.run_started.set()
        script = self._script_for(request)
        if script.block is not None:
            await script.block.wait()
        if script.before_return is not None:
            script.before_return(request)
        if script.run_raises is not None:
            raise script.run_raises
        if script.outcome_for is not None:
            return script.outcome_for(request)
        return script.outcome or self.default

    async def release(self, request: CellRequest, worktree: Path) -> None:
        self.released.append((request, worktree))
        self.ops.append(('release', request.cell.cell_id, worktree))
        script = self._script_for(request)
        if script.release_raises is not None:
            raise script.release_raises

    def released_cell_ids(self) -> list[str]:
        return [request.cell.cell_id for request, _ in self.released]


class FakeTaskReader:
    """The coordinator's live task read: answers from ``tasks``, recording every read.

    It raises ``raises`` when set, or ``raises_for[task_id]`` for that task
    alone, and waits on ``block`` first when set.
    """

    def __init__(self) -> None:
        self.tasks: dict[str, dict] = {}
        self.reads: list[str] = []
        self.raises: BaseException | None = None
        self.raises_for: dict[str, BaseException] = {}
        self.block: asyncio.Event | None = None
        self.read_started = asyncio.Event()

    async def __call__(self, task_id: str) -> TaskRead:
        self.reads.append(task_id)
        self.read_started.set()
        if self.block is not None:
            await self.block.wait()
        raises = self.raises or self.raises_for.get(task_id)
        if raises is not None:
            raise raises
        task = self.tasks.get(task_id)
        return TaskAbsent() if task is None else TaskFound(task)


class FakePlanReader:
    """The coordinator's production plan read: answers from ``plans``, recording every read.

    Synchronous, as the coordinator calls it inside the workflow's own notify.
    An unknown task has no plan (``None``); ``raises`` is raised when set.
    """

    def __init__(self) -> None:
        self.plans: dict[str, dict] = {}
        self.reads: list[str] = []
        self.raises: BaseException | None = None

    def __call__(self, task_id: str) -> dict | None:
        self.reads.append(task_id)
        if self.raises is not None:
            raise self.raises
        return self.plans.get(task_id)


class RecordingEscalator:
    """The storm escalation sink: records each trip, and raises when told to."""

    def __init__(self) -> None:
        self.trips: list[StormTrip] = []
        self.raises: BaseException | None = None

    async def __call__(self, trip: StormTrip) -> None:
        self.trips.append(trip)
        if self.raises is not None:
            raise self.raises


class FilingEscalator(RecordingEscalator):
    """A recording escalator that also files each trip through the real storm_escalator into *queue*."""

    def __init__(self, queue: EscalationQueue) -> None:
        super().__init__()
        self._file = storm_escalator(queue, PROJECT_ID)

    async def __call__(self, trip: StormTrip) -> None:
        await super().__call__(trip)
        await self._file(trip)


METERED_CANDIDATE = 'claude-sonnet-max'
"""The metered candidate ``shadow_config`` samples by default."""

SEEDED_REASONS: dict[ShadowCellState, str] = {
    ShadowCellState.FAILED: 'runner_raised:RuntimeError',
    ShadowCellState.EXPIRED: 'settle_deadline',
}
"""The reason a seeded cell in a terminal failure state carries unless a test names one."""


def seed_cell(
    rig: CoordinatorRig,
    state: ShadowCellState,
    *,
    task_id: str,
    cost_usd: float = 0.0,
    candidate: str = METERED_CANDIDATE,
    reason: str | None = None,
) -> ShadowCell:
    """Store a metered implementer cell already in *state*, opened at the rig's clock; the clock then moves a minute."""
    now = rig.clock.now()
    cell = ShadowCell(
        cell_id=f'seed-{task_id}',
        project_id=PROJECT_ID,
        task_id=task_id,
        shape=ShadowShape.IMPLEMENTER,
        candidate=candidate,
        incumbent=INCUMBENTS[ShadowShape.IMPLEMENTER],
        stratum=('df', 'feature', 'full'),
        base_sha='a' * 40,
        state=state,
        cost_basis=CostBasis.METERED,
        configured_model='sonnet',
        plan_source=PlanSource.PRODUCTION,
        reason=reason or SEEDED_REASONS.get(state),
        reference_kind=ReferenceKind.NONE if state is ShadowCellState.SETTLED else None,
        cost_usd=cost_usd,
        run_id=RUN_ID,
        opened_at=now,
        settle_deadline=now + timedelta(hours=168),
        settled_at=now if state.stamps_settled_at else None,
    )
    rig.store.insert_shadow_cell(cell)
    rig.clock.advance(timedelta(minutes=1))
    return cell


def make_task(
    task_id: str,
    *,
    base_sha: str | None = 'a' * 40,
    title: str = 'Add a shadow coordinator',
    description: str = 'Implement the coordinator core.',
) -> dict:
    metadata = {} if base_sha is None else {'branch_base_sha': base_sha}
    return {'id': task_id, 'title': title, 'description': description, 'metadata': metadata}


def shadow_config(**overrides: Any) -> ShadowEvalConfig:
    fields: dict[str, Any] = {
        'enabled': True,
        'sample_rate': 1.0,
        'shapes': [ShadowShape.IMPLEMENTER],
        'candidates': ['claude-sonnet-max'],
    }
    fields.update(overrides)
    return ShadowEvalConfig(**fields)


def calm_sample() -> PsiSample:
    return PsiSample(cpu_some10=0.0, mem_some10=0.0, mem_full10=0.0, io_some10=0.0, read_ok=True)


@dataclass
class CoordinatorRig:
    """One coordinator wired to real stores on tmp_path and the fakes above."""

    coordinator: ShadowCoordinator
    config: ShadowEvalConfig
    store: RunStore
    events: EventStore
    costs: CostStore
    runner: Any
    clock: FakeClock
    escalator: RecordingEscalator
    candidates: dict[str, EvalConfig]
    reader: FakeTaskReader
    plans: FakePlanReader
    host: list[PsiSample] = field(default_factory=list)
    isolation: list[bool] = field(default_factory=list)

    def events_of(self, event_type: EventType) -> list[dict]:
        """Every *event_type* row on the db, across runs, oldest first."""
        return self.events.fetch_events_by_type_all_runs(event_type)


INCUMBENT_IMPLEMENTER = 'implementer-opus-xhigh-control'
"""The default ``shadow_eval.consequence_implementer``, which ``default_candidates`` resolves."""


def incumbent_implementer_config() -> EvalConfig:
    [incumbent] = [c for c in NATIVE_IMPLEMENTER_CANDIDATE_CONFIGS if c.name == INCUMBENT_IMPLEMENTER]
    return incumbent


def default_candidates() -> dict[str, EvalConfig]:
    return {
        config.name: config
        for config in (
            metered_native_config(),
            glm_subscription_config(),
            minimax_metered_config(),
            architect_role_config(),
            incumbent_implementer_config(),
        )
    }


def _rig_at_list(cells: Sequence[ShadowCell]) -> BudgetSpend:
    """The rig's default budget pricer: every counted cell at list dollars, as with no price sheet."""
    return BudgetSpend.all_at_list(cells, 'coordinator rig: no price sheet')


def build_coordinator(
    tmp_path: Path,
    costs: CostStore,
    *,
    config: ShadowEvalConfig | None = None,
    candidates: dict[str, EvalConfig] | None = None,
    resolve_candidate: Callable[[str], EvalConfig | None] | None = None,
    runner: ShadowRunner | None = None,
    clock: FakeClock | None = None,
    escalator: RecordingEscalator | None = None,
    store: RunStore | None = None,
    run_id: str = RUN_ID,
    psi_config: PsiAdmissionConfig | None = None,
    isolation_probe: Callable[[], bool] | None = None,
    read_host_sample: Callable[[], PsiSample] | None = None,
    reader: FakeTaskReader | None = None,
    plan_reader: FakePlanReader | None = None,
    steward: StewardShapeDeps | None = None,
    budget_spend: BudgetPricer | None = None,
    chatgpt_login: Callable[[], bool] | None = None,
) -> CoordinatorRig:
    db_path = tmp_path / 'runs.db'
    config = config or shadow_config()
    candidates = default_candidates() if candidates is None else candidates
    runner = runner or FakeRunner(tmp_path / 'eval-worktrees')
    clock = clock or FakeClock()
    escalator = escalator or RecordingEscalator()
    reader = reader or FakeTaskReader()
    plan_reader = plan_reader or FakePlanReader()
    store = store or RunStore(db_path)
    events = EventStore(db_path, run_id)
    host = [calm_sample()]
    isolation = [True]
    deps = ShadowCoordinatorDeps(
        store=store,
        events=events,
        costs=costs,
        runner=runner,
        escalate=escalator,
        clock=clock.now,
        isolation=isolation_probe or (lambda: isolation[0]),
        read_host_sample=read_host_sample or (lambda: host[0]),
        psi_config=psi_config or PsiAdmissionConfig(),
        resolve_candidate=resolve_candidate or candidates.get,
        read_task=reader,
        read_production_plan=plan_reader,
        budget_spend=budget_spend or _rig_at_list,
        steward=steward,
        chatgpt_login=chatgpt_login or (lambda: True),
    )
    coordinator = ShadowCoordinator(
        config, deps, project_id=PROJECT_ID, run_id=run_id, incumbents=INCUMBENTS,
    )
    return CoordinatorRig(
        coordinator=coordinator,
        config=config,
        store=store,
        events=events,
        costs=costs,
        runner=runner,
        clock=clock,
        escalator=escalator,
        candidates=candidates,
        reader=reader,
        plans=plan_reader,
        host=host,
        isolation=isolation,
    )


def restarted(
    rig: CoordinatorRig,
    tmp_path: Path,
    costs: CostStore,
    *,
    run_id: str,
    runner: ShadowRunner | None = None,
    config: ShadowEvalConfig | None = None,
) -> CoordinatorRig:
    """A fresh coordinator over *rig*'s stores, clock, task and plan reads, as after a restart.

    It gets a fresh runner, so a test sees what the new process prepares.
    """
    return build_coordinator(
        tmp_path,
        costs,
        config=config or rig.config,
        candidates=rig.candidates,
        runner=runner,
        clock=rig.clock,
        store=rig.store,
        run_id=run_id,
        reader=rig.reader,
        plan_reader=rig.plans,
    )
