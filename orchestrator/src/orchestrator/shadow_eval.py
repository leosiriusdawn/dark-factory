"""The live shadow-eval coordinator: which cells open, how they run, settle and pause.

Each orchestrator process owns one coordinator. It turns production's phase
moves into shadow cells, drives each cell's run, settles the cell against
production's own outcome, and pauses itself on a storm. Synchronous callers
(the workflow, the merge lane) reach it through the ``notify_*`` methods, which
return at once and leave the work to a trigger task the coordinator owns.

The pure policy lives beside it: sampling and the block and arm gate walks
in ``shadow_open_policy.py``, the storm guards in ``shadow_storm_policy.py``, and
C4's settle reading and scoring in ``shadow_scoring.py``. What a runner is
handed and reports is ``shadow_run_contract.py``. The coordinator only gathers
those modules' snapshots and records their consequences.
Design: plans/live-shadow-eval-prd.md C2.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any, Protocol, TypeVar

from escalation.models import Escalation
from shared.cost_store import CostStore
from shared.psi import PsiSample
from shared.task_read import TaskAbsent, TaskFound, TaskRead, TaskReadFailed

from orchestrator.config import PsiAdmissionConfig, ShadowEvalConfig
from orchestrator.evals.configs import (
    EvalConfig,
    IncumbentImplementerUnresolved,
    get_config_by_name,
    resolve_incumbent_implementer,
)
from orchestrator.evals.live_fixture import live_stratum
from orchestrator.evals.task_sampler import repo_of_project
from orchestrator.event_store import EventStore, EventType, ShadowSkipReason
from orchestrator.run_store import (
    CellChange,
    RunStore,
    ShadowCell,
    ShadowCellInputs,
    ShadowCellQuery,
    ShadowStormRecord,
)
from orchestrator.shadow_budget import BudgetPricer, BudgetSpend
from orchestrator.shadow_open_policy import (
    ArmInputs,
    BlockInputs,
    HostVerdict,
    OpenDecision,
    ReopenInputs,
    candidate_has_credentials,
    cost_basis_of,
    decide_arm,
    decide_block,
    enabled_shapes_opened,
    host_verdict,
    phase_edges,
    shape_admits,
    shape_refused,
)
from orchestrator.shadow_restart_policy import RerunRefusal, RestartEnd, restart_end
from orchestrator.shadow_run_contract import (
    CellEndReason,
    CellRequest,
    CellRunOutcome,
    ShadowRunner,
    run_end_change,
    runner_raised_reason,
)
from orchestrator.shadow_scoring import (
    MergeFinalized,
    ShadowReference,
    consequence_leg_warranted,
    task_is_cancelled,
)
from orchestrator.shadow_steward import (
    ProductionL0Record,
    StewardConclusions,
    production_reference,
)
from orchestrator.shadow_storm_policy import (
    PRODUCTION_COST_BASIS,
    CostPair,
    CostRatioVerdict,
    RunEndedCell,
    StormFacts,
    StormState,
    StormTrip,
    cost_ratio_verdict,
    evaluate_storm,
    storm_window_start,
)
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
    ShadowSubject,
)
from orchestrator.steward_session_mode import StewardSessionMode, other_session_mode
from orchestrator.workflow_types import (
    StewardL0,
    StewardOutcome,
    WorkflowState,
)

logger = logging.getLogger(__name__)

_WriteT = TypeVar('_WriteT')

__all__ = [
    'CREDIT_WINDOW',
    'EXPIRE_BATCH_LIMIT',
    'ExpireSweep',
    'RestartSweep',
    'ShadowCoordinator',
    'ShadowCoordinatorDeps',
    'StewardLineages',
    'StewardShapeDeps',
]


# The Coding Plan's rolling allowance window (PRD decision 16).
CREDIT_WINDOW = timedelta(hours=5)


# --------------------------------------------------------------------------- #
# Production's outcome, as a settle reads it                                   #
# --------------------------------------------------------------------------- #

@dataclass(frozen=True)
class _Landing:
    """A task's latest recorded landing: what it landed, and when the merge finished."""

    reference: ShadowReference
    finished_at: datetime


# Awaiting cells accumulate for up to settle_deadline_hours, so one sweep's
# writes are capped here rather than by anything upstream (INV-8).
EXPIRE_BATCH_LIMIT = 50


@dataclass(frozen=True)
class ExpireSweep:
    """One bounded expiry sweep: what it expired, and what it left for the next (INV-11)."""

    expired: tuple[str, ...]
    deferred: tuple[str, ...]


@dataclass(frozen=True)
class RestartSweep:
    """One start's reconcile: the orphans re-opened as a fresh attempt, and those lost to restarts."""

    reopened: tuple[str, ...]
    lost: tuple[str, ...]


# --------------------------------------------------------------------------- #
# The coordinator                                                              #
# --------------------------------------------------------------------------- #

_UNPAUSED = StormState(paused=False, cause=None, detail=None)


_HELD_STATES = frozenset(state for state in ShadowCellState if state.held_by_run)
_LIVE_L0_STATES = _HELD_STATES | {ShadowCellState.AWAITING_REFERENCE}

# The runs a failure streak reads. A cap-excluded run and a cell lost to
# restarts say nothing about the candidate, so neither extends a streak nor
# breaks one.
_RUN_ENDED_STATES = frozenset({
    ShadowCellState.AWAITING_REFERENCE,
    ShadowCellState.SETTLED,
    ShadowCellState.FAILED,
    ShadowCellState.EXPIRED,
})
_OUTSIDE_STREAK_REASONS = frozenset({CellEndReason.LOST_TO_RESTARTS.value})

_PLAN_SOURCE_BY_SHAPE: Mapping[ShadowShape, PlanSource] = MappingProxyType({
    ShadowShape.IMPLEMENTER: PlanSource.PRODUCTION,
    ShadowShape.ARCHITECT_CONSEQUENCE: PlanSource.CANDIDATE,
})


def _runs_production_plan(shape: ShadowShape) -> bool:
    return _PLAN_SOURCE_BY_SHAPE.get(shape) is PlanSource.PRODUCTION


def _task_id_of(task: Mapping[str, Any]) -> str:
    task_id = str(task['id']).strip()
    if not task_id:
        raise ValueError(f'shadow coordinator: task record has a blank id ({task!r})')
    return task_id


def _phase_cells(cells: Sequence[ShadowCell]) -> list[ShadowCell]:
    """The cells a landing settles: those shadowing a phase, never an L0."""
    return [cell for cell in cells if cell.shape.subject is ShadowSubject.PHASE]


def _base_sha_of(task: Mapping[str, Any]) -> str | None:
    sha = (task.get('metadata') or {}).get('branch_base_sha')
    return sha.strip() if isinstance(sha, str) and sha.strip() else None


def _landing_of(payload: Mapping[str, Any]) -> tuple[str, ShadowReference] | None:
    """The task a merge_finalized payload landed and what it landed; None if it landed nothing. Never raises."""
    try:
        finalized = MergeFinalized.from_payload(payload)
        reference = finalized.reference()
    except Exception:
        logger.warning('shadow coordinator: unreadable merge_finalized payload %r', payload)
        return None
    return None if reference is None else (finalized.task_id, reference)


@dataclass(frozen=True)
class _StormSnapshot:
    """The store's view a storm evaluation reads: the pause row, the window's cells and their spend."""

    storm: ShadowStormRecord
    window: tuple[ShadowCell, ...]
    run_ends_newest_first: tuple[ShadowCell, ...]
    spend: BudgetSpend


class StewardLineages(Protocol):
    """The steward runner's lineage lifecycle, which the coordinator drives beyond ShadowRunner."""

    async def end_lineage(self, lineage_id: str) -> None: ...

    async def reclaim_orphans(self) -> None: ...

    async def aclose(self) -> None: ...


@dataclass(frozen=True)
class StewardShapeDeps:
    """The steward shape's effect boundaries.

    ``read_head`` reads production's worktree HEAD, a steward cell's base.
    ``read_escalation`` reads production's escalation record, whose status and
    level a settle reads. ``arm_config`` is the candidate a session-mode arm runs as
    for a task. ``runner`` is the steward cell runner, narrowed to its lineage
    lifecycle: its cells still run through ``ShadowCoordinatorDeps.runner``.
    """

    runner: StewardLineages
    read_head: Callable[[Path], Awaitable[str | None]]
    read_escalation: Callable[[str], Escalation | None]
    arm_config: Callable[[StewardSessionMode, Mapping], EvalConfig | None]


@dataclass(frozen=True)
class _BlockSpec:
    """One block to open: what its arms shadow, and what each arm is compared against."""

    task: dict
    task_id: str
    shape: ShadowShape
    base_sha: str | None
    incumbent: str
    escalation_id: str | None = None
    parent_cell_id: str | None = None
    plan: dict | None = None
    steward: StewardL0 | None = None
    # The config its cells run when it is not the arm's own: consequence leg 2's incumbent implementer.
    # Only the row's cost basis reads it (_sampled_cell). The arm gates (_arm_inputs: credentials,
    # credit history) and the row's candidate and configured_model keep the arm's own config, as a
    # skip and a credits-exhausted record are keyed by the arm's name.
    runs: EvalConfig | None = None


@dataclass
class _BlockOpening:
    """What one block's locked section decided, announced and driven once the lock is released.

    ``host`` is the load gate's verdict, set when the block is admitted.
    """

    host: HostVerdict | None = None
    skips: list[tuple[str, ShadowSkipReason]] = field(default_factory=list)
    inserted: list[tuple[ShadowCell, EvalConfig]] = field(default_factory=list)


@dataclass(frozen=True)
class _ResourceFacts:
    """The project and host facts both an open and a re-open read, read the same way."""

    paused: bool
    isolation_available: bool
    spent_usd: float
    host: HostVerdict


@dataclass(frozen=True)
class _Reopened:
    """An orphan re-opened as a fresh attempt: what drives it, and the worktree it left."""

    request: CellRequest
    old_worktree: Path | None
    host: HostVerdict


@dataclass(frozen=True)
class _Lost:
    """An orphan that ends lost to restarts, and why."""

    cell: ShadowCell
    end: RestartEnd


@dataclass
class _Restart:
    """What one start's locked reconcile decided, announced and driven once the lock is released."""

    reopened: list[_Reopened] = field(default_factory=list)
    lost: list[_Lost] = field(default_factory=list)


@dataclass(frozen=True)
class ShadowCoordinatorDeps:
    """Every effect boundary of the coordinator.

    ``isolation`` has no default: until the isolation probe lands, a default
    would claim an isolation nobody checked. Nor has ``read_task``, the live
    task record a transition opens cells from and a settle reads a
    cancellation from. Nor has ``read_production_plan``, production's plan
    read at the edge an implementer cell opens on: a default would claim a
    plan source nobody wired. Nor has ``budget_spend``, which counts the
    storm window's spend for the daily budget: a default would claim a
    pricing nobody wired. Nor has ``chatgpt_login``, whether codex's ChatGPT
    login is present, which a codex arm needs to open: a default would claim
    a login nobody read. ``steward`` is ``None`` where no steward shape is
    wired, and every steward trigger then skips as ``shape_disabled``.
    """

    store: RunStore
    events: EventStore
    costs: CostStore
    runner: ShadowRunner
    escalate: Callable[[StormTrip], Awaitable[None]]
    clock: Callable[[], datetime]
    isolation: Callable[[], bool]
    read_host_sample: Callable[[], PsiSample]
    psi_config: PsiAdmissionConfig
    read_task: Callable[[str], Awaitable[TaskRead]]
    read_production_plan: Callable[[str], dict | None]
    budget_spend: BudgetPricer
    chatgpt_login: Callable[[], bool]
    resolve_candidate: Callable[[str], EvalConfig | None] = get_config_by_name
    steward: StewardShapeDeps | None = None


class ShadowCoordinator:
    """Opens, drives, settles and pauses one project's shadow cells.

    Holds no cell state in memory: every question is asked of the store, and
    each cell's run is a background task the coordinator owns until it ends.
    """

    def __init__(
        self,
        config: ShadowEvalConfig,
        deps: ShadowCoordinatorDeps,
        *,
        project_id: str,
        run_id: str,
        incumbents: Mapping[ShadowShape, str],
    ) -> None:
        missing = [
            shape.value
            for shape in ShadowShape
            if shape.subject is ShadowSubject.PHASE and shape not in incumbents
        ]
        if missing:
            raise ValueError(f'ShadowCoordinator: no incumbent named for shape(s) {missing}')
        repo_of_project(project_id)
        self._config = config
        self._deps = deps
        self.project_id = project_id
        self.run_id = run_id
        self._incumbents = MappingProxyType(dict(incumbents))
        self._drives: set[asyncio.Task[None]] = set()
        self._triggers: set[asyncio.Task[None]] = set()
        self._closing = False
        self._open_lock = asyncio.Lock()
        self._storm_lock = asyncio.Lock()
        self._storm = _UNPAUSED
        self._cost_unreadable_streak = 0
        self._conclusions = StewardConclusions()

    # -- notify: the synchronous callers' doors ------------------------------

    def notify_transition(self, task_id: str, prev: WorkflowState, new: WorkflowState) -> None:
        """The workflow's hook for every raw machine move. Returns at once; never raises.

        Spawns a trigger only for a move with an edge that opens an enabled
        shape. Production's plan is read here, inside the workflow's own call,
        so a cell that runs it gets the plan as the edge left it, before
        production writes to it again.
        """
        if self._closing:
            return
        edges = phase_edges(prev, new)
        if not any(self._triggered_shapes(phase, entering) for phase, entering in edges):
            return
        production_plan = self._production_plan_at(task_id, edges)
        self._spawn_trigger(
            f'shadow-transition-{task_id}',
            lambda: self._on_transition(task_id, edges, production_plan),
        )

    def _production_plan_at(
        self, task_id: str, edges: Sequence[tuple[WorkflowState, bool]],
    ) -> dict | None:
        """Production's plan now, if *edges* open a shape that runs it. Never raises."""
        if not any(
            _runs_production_plan(shape)
            for phase, entering in edges
            for shape in self._triggered_shapes(phase, entering)
        ):
            return None
        try:
            return self._deps.read_production_plan(task_id)
        except Exception:
            logger.warning(
                'shadow coordinator: reading production plan for task %s failed',
                task_id, exc_info=True,
            )
            return None

    def notify_merge_finalized(self, payload: Mapping[str, Any]) -> None:
        """The merge lane's hook for every settled request. Returns at once; never raises.

        Spawns a trigger only for a landing. It is not gated on
        ``shadow_eval.enabled``: cells opened while shadow eval was on still
        settle after it is switched off.
        """
        landing = _landing_of(payload)
        if landing is None:
            return
        self._spawn_trigger('shadow-merge-finalized', lambda: self._settle_task(*landing))

    def notify_steward_l0(self, l0: StewardL0) -> None:
        """Production's steward is handing *l0* to its agent: pair it. Returns at once; never raises.

        Spawns a trigger only for an L0 the steward shape is configured to pair.
        """
        try:
            if self._config_refuses(ShadowShape.STEWARD):
                return
        except Exception:
            logger.exception('shadow coordinator: could not read the steward door for %r', l0.escalation_id)
            return
        self._spawn_trigger(f'shadow-steward-l0-{l0.escalation_id}', lambda: self._on_steward_l0(l0))

    def notify_steward_concluded(
        self, lineage_id: str, escalation_id: str, outcome: StewardOutcome,
    ) -> None:
        """Production's steward concluded an L0: stash it, then settle its cell. Returns at once; never raises."""
        self._conclusions.record(lineage_id, escalation_id, outcome)
        self._spawn_trigger(
            f'shadow-steward-concluded-{escalation_id}',
            lambda: self._on_steward_concluded(escalation_id),
        )

    def notify_steward_ended(self, lineage_id: str) -> None:
        """Production's steward instance stopped: end its lineage. Returns at once; never raises."""
        self._spawn_trigger(
            f'shadow-steward-ended-{lineage_id}', lambda: self._on_steward_ended(lineage_id),
        )

    def _spawn_trigger(self, name: str, work: Callable[[], Awaitable[object]]) -> None:
        """Start *work* as a trigger task the coordinator owns; none once closing."""
        if self._closing:
            return
        try:
            trigger = asyncio.create_task(self._run_trigger(name, work), name=name)
        except Exception:
            logger.exception('shadow coordinator: could not start the %s trigger', name)
            return
        self._triggers.add(trigger)
        trigger.add_done_callback(self._triggers.discard)

    @staticmethod
    async def _run_trigger(name: str, work: Callable[[], Awaitable[object]]) -> None:
        try:
            await work()
        except Exception:
            logger.exception('shadow coordinator: the %s trigger failed', name)

    async def _on_transition(
        self,
        task_id: str,
        edges: Sequence[tuple[WorkflowState, bool]],
        production_plan: dict | None,
    ) -> None:
        """Open what the move's edges trigger, from the task's live record."""
        if not any(self._triggered_shapes(phase, entering) for phase, entering in edges):
            return
        read = await self._read_live_task(task_id)
        if isinstance(read, TaskAbsent):
            logger.warning('shadow coordinator: task %s has no record', task_id)
        if not isinstance(read, TaskFound):
            return
        for phase, entering in edges:
            await self.on_phase(read.task, phase, entering, production_plan=production_plan)

    def _triggered_shapes(self, phase: WorkflowState, entering: bool) -> tuple[ShadowShape, ...]:
        """The enabled shapes an edge opens under the live config, read at each call."""
        return enabled_shapes_opened(self._config, phase, entering)

    async def _read_live_task(self, task_id: str) -> TaskRead:
        """The task's record now. Never raises; a failed read is logged here.

        Read live, not from a dispatch snapshot: branch_base_sha is written
        after dispatch began, and a cancellation at any time. What an absent
        record means is the caller's to say: a task opening cells should have
        one, while a deleted task's awaiting cells are read every settle pass
        until they expire.
        """
        try:
            read = await self._deps.read_task(task_id)
        except Exception as exc:
            logger.warning(
                'shadow coordinator: reading task %s failed', task_id, exc_info=True,
            )
            return TaskReadFailed(f'{type(exc).__name__}: {exc}')
        if isinstance(read, TaskReadFailed):
            logger.warning('shadow coordinator: reading task %s failed: %s', task_id, read.reason)
        return read

    # -- the steward shape ---------------------------------------------------

    async def _on_steward_l0(self, l0: StewardL0) -> None:
        """Open the other session-mode arm's cell for *l0*, based on production's HEAD now.

        The HEAD read is the trigger's first await, so the base is as close as
        it can be to the tree production's agent is handed. Like the phase
        shapes, the door is silent while shadow eval is off or the steward
        shape is unlisted; it skips only a configured shape with no deps bundle.
        """
        shape, steward = ShadowShape.STEWARD, self._deps.steward
        arm = other_session_mode(l0.production_mode)
        if self._config_refuses(shape):
            return
        if steward is None:
            await self._emit_skip(l0.task_id, shape, arm, ShadowSkipReason.SHAPE_DISABLED)
            return
        base_sha = await self._read_production_head(steward, l0)
        candidate = await self._resolve(
            l0.task_id, shape, arm, resolver=lambda _name: steward.arm_config(arm, l0.task),
        )
        if candidate is None:
            return
        if not shape_admits(shape, candidate.role):
            await self._emit_skip(
                l0.task_id, shape, arm, ShadowSkipReason.ROLE_NOT_ADMITTED, role=candidate.role.value,
            )
            return
        await self._open_block(_BlockSpec(
            task=dict(l0.task),
            task_id=l0.task_id,
            shape=shape,
            base_sha=base_sha,
            incumbent=l0.production_mode,
            escalation_id=l0.escalation_id,
            steward=l0,
        ), (candidate,))

    @staticmethod
    async def _read_production_head(steward: StewardShapeDeps, l0: StewardL0) -> str | None:
        try:
            return await steward.read_head(l0.worktree)
        except Exception:
            logger.warning(
                'shadow coordinator: reading HEAD of %s for L0 %s failed',
                l0.worktree, l0.escalation_id, exc_info=True,
            )
            return None

    async def _on_steward_concluded(self, escalation_id: str) -> None:
        """Settle the L0's cell if it awaits a reference already.

        A cell still running reads the stash when its run ends, through the
        same settle path.
        """
        awaiting = await asyncio.to_thread(
            self._deps.store.find_shadow_cells,
            self._query(
                escalation_id=escalation_id,
                states=frozenset({ShadowCellState.AWAITING_REFERENCE}),
            ),
        )
        if await self._settle_l0_cells(awaiting):
            await self._evaluate_storm()

    async def _on_steward_ended(self, lineage_id: str) -> None:
        try:
            live = await asyncio.to_thread(
                self._deps.store.find_shadow_cells,
                self._query(shape=ShadowShape.STEWARD, states=_LIVE_L0_STATES),
            )
        except Exception:
            logger.warning(
                'shadow coordinator: reading live steward cells for lineage %s failed; '
                'its stashed conclusions stay', lineage_id, exc_info=True,
            )
        else:
            self._conclusions.forget(
                lineage_id, keep=frozenset(cell.escalation_id for cell in live if cell.escalation_id),
            )
        steward = self._deps.steward
        if steward is not None:
            await steward.runner.end_lineage(lineage_id)

    async def _production_record(self, escalation_id: str) -> ProductionL0Record | None:
        """Production's record of the L0, or ``None`` when it cannot be read."""
        steward = self._deps.steward
        if steward is None:
            return None
        try:
            record = await asyncio.to_thread(steward.read_escalation, escalation_id)
        except Exception:
            logger.warning(
                'shadow coordinator: reading escalation %s failed', escalation_id, exc_info=True,
            )
            return None
        return None if record is None else ProductionL0Record.of(record)

    async def _settle_l0_cells(self, cells: Sequence[ShadowCell]) -> list[str]:
        """The one settle path of L0 cells: a stashed conclusion first, else production's record.

        Never raises; an unsettled cell stays awaiting for a later settle or expire.
        """
        settled: list[str] = []
        try:
            for cell in cells:
                kind = await self._l0_reference(cell)
                if kind is not None and await self._settle(cell, ShadowReference(kind)):
                    self._discard_conclusion(cell)
                    settled.append(cell.cell_id)
        except Exception:
            logger.warning(
                'shadow coordinator: settling steward cells failed; a later settle or expire '
                'still owns them', exc_info=True,
            )
        return settled

    async def _l0_reference(self, cell: ShadowCell) -> ReferenceKind | None:
        """Production's record first, the stash second: a dismissal and its outcome publish together."""
        assert cell.escalation_id is not None  # an L0 cell carries its escalation (ShadowCell)
        record = await self._production_record(cell.escalation_id)
        return production_reference(self._conclusions.outcome_of(cell.escalation_id), record)

    def _discard_conclusion(self, cell: ShadowCell) -> None:
        if cell.escalation_id is not None:
            self._conclusions.discard(cell.escalation_id)

    # -- open ---------------------------------------------------------------

    async def should_open(self, task: dict, shape: ShadowShape) -> OpenDecision:
        """Whether a *shape* block would open for *task* now; writes nothing.

        The block's arms are the shape's configured candidate names.
        """
        spec = self._phase_spec(task, shape)
        return decide_block(
            await asyncio.to_thread(self._block_inputs, spec, self._configured_names(shape)),
        )

    def _configured_names(self, shape: ShadowShape) -> tuple[str, ...]:
        """The candidate names configured for a *shape* block, in config.candidates order."""
        return tuple(name for name in self._config.candidates if self._listed_for(shape, name))

    def _listed_for(self, shape: ShadowShape, name: str) -> bool:
        """End-to-end cells open only for end_to_end_candidates; every other shape takes the whole list."""
        return shape is not ShadowShape.END_TO_END or name in self._config.end_to_end_candidates

    def _phase_spec(
        self,
        task: dict,
        shape: ShadowShape,
        *,
        parent_cell_id: str | None = None,
        plan: dict | None = None,
        runs: EvalConfig | None = None,
    ) -> _BlockSpec:
        """A phase block: based where production's branch was, against the shape's static incumbent."""
        if shape.subject is not ShadowSubject.PHASE:
            raise ValueError(f'shadow coordinator: {shape.value!r} cells do not shadow a phase')
        return _BlockSpec(
            task=task,
            task_id=_task_id_of(task),
            shape=shape,
            base_sha=_base_sha_of(task),
            incumbent=self._incumbents[shape],
            parent_cell_id=parent_cell_id,
            plan=plan,
            runs=runs,
        )

    async def on_phase(
        self,
        task: dict,
        phase: WorkflowState,
        entering: bool,
        *,
        production_plan: dict | None = None,
    ) -> list[str]:
        """The harness hook for every phase enter/exit: the cell ids it opened. Never raises.

        *production_plan* is handed to the cells that run production's plan.
        """
        try:
            return await self._open_triggered(
                task, phase, entering, production_plan=production_plan,
            )
        except Exception:
            logger.exception('shadow coordinator: on_phase failed for task %r', task.get('id'))
            return []

    async def _open_triggered(
        self,
        task: dict,
        phase: WorkflowState,
        entering: bool,
        *,
        production_plan: dict | None,
    ) -> list[str]:
        """Open one block per triggered shape; a failure in one shape's block never stops the next."""
        shapes = self._triggered_shapes(phase, entering)
        if not shapes:
            return []
        task_id = _task_id_of(task)
        opened: list[str] = []
        for shape in shapes:
            try:
                arms = await self._candidates_for(task_id, shape)
                if not arms:
                    continue
                plan = production_plan if _runs_production_plan(shape) else None
                opened.extend(await self._open_block(self._phase_spec(task, shape, plan=plan), arms))
            except Exception:
                logger.exception(
                    'shadow coordinator: opening the %s block for task %s failed', shape.value, task_id,
                )
        return opened

    async def _candidates_for(self, task_id: str, shape: ShadowShape) -> tuple[EvalConfig, ...]:
        """The arms of a phase *shape* block, in config.candidates order.

        An end-to-end name not in end_to_end_candidates is a ``shape_disabled``
        skip, an unresolvable name an ``unknown_candidate`` skip, and a name
        whose role the shape does not admit a ``role_not_admitted`` skip; none
        of them is an arm.
        """
        arms: list[EvalConfig] = []
        for name in self._config.candidates:
            if not self._listed_for(shape, name):
                await self._emit_skip(task_id, shape, name, ShadowSkipReason.SHAPE_DISABLED)
                continue
            candidate = await self._resolve(task_id, shape, name)
            if candidate is None:
                continue
            if not shape_admits(shape, candidate.role):
                await self._emit_skip(
                    task_id, shape, name, ShadowSkipReason.ROLE_NOT_ADMITTED, role=candidate.role.value,
                )
                continue
            arms.append(candidate)
        return tuple(arms)

    async def _resolve(
        self,
        task_id: str,
        shape: ShadowShape,
        name: str,
        resolver: Callable[[str], EvalConfig | None] | None = None,
    ) -> EvalConfig | None:
        """The named candidate, or ``None`` after an ``unknown_candidate`` skip.

        A raising resolver is logged at ERROR and its exception class rides on
        the skip, so a broken resolver is told apart from a misnamed candidate.
        """
        try:
            candidate = (resolver or self._deps.resolve_candidate)(name)
        except Exception as exc:
            logger.exception('shadow coordinator: resolving candidate %r raised', name)
            await self._emit_skip(
                task_id, shape, name, ShadowSkipReason.UNKNOWN_CANDIDATE,
                resolver_error=type(exc).__name__,
            )
            return None
        if candidate is None:
            await self._emit_skip(task_id, shape, name, ShadowSkipReason.UNKNOWN_CANDIDATE)
        return candidate

    async def _open_block(self, spec: _BlockSpec, arms: Sequence[EvalConfig]) -> list[str]:
        """Decide the block once, insert its surviving arms, then announce and drive them; the one open path.

        One lock acquisition covers the snapshot, the decision and every
        insert, so a block's decision and its inserts are atomic: a concurrent
        opener of the same block reads it as already open. A refused block
        skips every arm with its reason; an arm gate drops only its own arm.
        The daily cap still counts spend already incurred, so the runs in
        flight can overshoot it by their own cost until the budget storm
        guard pauses. Skips and announcements are emitted after the lock is
        released. Every inserted cell gets its drive, even when a later arm's
        insert raises or an announcement is cancelled, unless the coordinator
        is closing; the raise still reaches the caller. A shape the config
        refuses is skipped before the snapshot's store, host and isolation
        reads. Returns the ids of the cells opened.
        """
        if self._config_refuses(spec.shape):
            await self._skip_arms(spec, arms, ShadowSkipReason.SHAPE_DISABLED)
            return []
        opening = _BlockOpening()
        try:
            async with self._open_lock:
                await self._decide_and_insert(spec, arms, opening)
        finally:
            await self._announce_and_drive(spec, opening)
        return [cell.cell_id for cell, _candidate in opening.inserted]

    async def _decide_and_insert(
        self, spec: _BlockSpec, arms: Sequence[EvalConfig], opening: _BlockOpening,
    ) -> None:
        """The locked part of an open: decide the block, then each arm, inserting those that open.

        The arms' candidate facts are read only once the block is admitted.
        Each outcome is recorded on *opening* as it happens, so the cells
        inserted before a raise are still announced and driven.
        """
        block = await asyncio.to_thread(
            self._block_inputs, spec, tuple(candidate.name for candidate in arms),
        )
        decision = decide_block(block)
        if decision.reason is not None:
            opening.skips.extend((candidate.name, decision.reason) for candidate in arms)
            return
        opening.host = decision.host
        arm_inputs = await asyncio.to_thread(self._arm_inputs, arms)
        for candidate, facts in zip(arms, arm_inputs, strict=True):
            reason = decide_arm(facts)
            if reason is not None:
                opening.skips.append((candidate.name, reason))
                continue
            cell = self._sampled_cell(block, spec, candidate)
            try:
                await asyncio.to_thread(
                    self._deps.store.insert_shadow_cell, cell,
                    inputs=ShadowCellInputs(task=spec.task, plan=spec.plan),
                )
            except sqlite3.IntegrityError:
                opening.skips.append((candidate.name, ShadowSkipReason.ALREADY_OPEN))
                continue
            opening.inserted.append((cell, candidate))

    async def _announce_and_drive(self, spec: _BlockSpec, opening: _BlockOpening) -> None:
        """Emit the block's skips and opened events, then start every inserted cell's drive.

        The drives start even if an emit is cancelled.
        """
        try:
            for name, reason in opening.skips:
                await self._emit_skip(spec.task_id, spec.shape, name, reason)
            for cell, _candidate in opening.inserted:
                assert opening.host is not None  # only an admitted block inserts (_decide_and_insert)
                await self._emit(
                    EventType.shadow_cell_opened, cell,
                    host=opening.host.value, attempt=cell.attempts,
                )
        finally:
            for cell, candidate in opening.inserted:
                self._spawn(CellRequest(
                    cell=cell, task=spec.task, candidate=candidate, plan=spec.plan,
                    steward=spec.steward,
                ))

    async def _skip_arms(
        self, spec: _BlockSpec, arms: Sequence[EvalConfig], reason: ShadowSkipReason,
    ) -> None:
        """One skip per arm: a block-level reason is recorded for every candidate (INV-11)."""
        for candidate in arms:
            await self._emit_skip(spec.task_id, spec.shape, candidate.name, reason)

    def _config_refuses(self, shape: ShadowShape) -> bool:
        config = self._config
        return shape_refused(
            shape, enabled=config.enabled, enabled_shapes=frozenset(config.shapes),
        )

    def _arm_inputs(self, arms: Sequence[EvalConfig]) -> tuple[ArmInputs, ...]:
        """Each arm's candidate facts, read once its block is admitted."""
        since = self._deps.clock() - CREDIT_WINDOW
        login = self._deps.chatgpt_login()
        return tuple(
            ArmInputs(
                candidate=candidate.name,
                has_credentials=candidate_has_credentials(candidate, chatgpt_login=login),
                credits_exhausted_recently=self._credits_exhausted_since(candidate.name, since),
            )
            for candidate in arms
        )

    def _block_inputs(self, spec: _BlockSpec, arm_names: Collection[str]) -> BlockInputs:
        """The task and host facts of one block, read once.

        The block is already open when any cell for its (task, shape,
        escalation) runs a candidate among *arm_names*.
        """
        config = self._config
        resources = self._resource_facts()
        existing = self._deps.store.find_shadow_cells(self._query(
            task_id=spec.task_id, shape=spec.shape, escalation_id=spec.escalation_id,
        ))
        return BlockInputs(
            task_id=spec.task_id,
            shape=spec.shape,
            base_sha=spec.base_sha,
            seed=config.seed,
            sample_rate=config.sample_rate,
            enabled=config.enabled,
            enabled_shapes=frozenset(config.shapes),
            paused=resources.paused,
            already_open=any(cell.candidate in arm_names for cell in existing),
            isolation_available=resources.isolation_available,
            spent_usd=resources.spent_usd,
            daily_budget_usd=config.daily_budget_usd,
            host=resources.host,
            parent_cell_id=spec.parent_cell_id,
        )

    def _resource_facts(self) -> _ResourceFacts:
        """The pause, the storm window's model spend as the budget counts it, isolation and the host, read once."""
        store = self._deps.store
        storm = store.get_shadow_storm(self.project_id)
        since = storm_window_start(self._deps.clock(), storm.resumed_at)
        window = store.find_shadow_cells(self._query(opened_since=since))
        return _ResourceFacts(
            paused=storm.paused,
            isolation_available=self._deps.isolation(),
            spent_usd=self._window_spend(window).usd,
            host=self._host(),
        )

    def _window_spend(self, cells: Sequence[ShadowCell]) -> BudgetSpend:
        """The budget's figure over *cells*; a pricer that raises counts them at list dollars (INV-4)."""
        try:
            return self._deps.budget_spend(cells)
        except Exception as exc:
            logger.exception('shadow budget: the plan-basis pricer raised; counting at list dollars')
            return BudgetSpend.all_at_list(
                cells, f'the plan-basis pricer raised {type(exc).__name__}: {exc}',
            )

    def _reopen_inputs(self, cell: ShadowCell, resources: _ResourceFacts) -> ReopenInputs:
        config = self._config
        return ReopenInputs(
            shape=cell.shape,
            enabled=config.enabled,
            enabled_shapes=frozenset(config.shapes),
            paused=resources.paused,
            isolation_available=resources.isolation_available,
            spent_usd=resources.spent_usd,
            daily_budget_usd=config.daily_budget_usd,
            host=resources.host,
        )

    def _query(self, **filters: Any) -> ShadowCellQuery:
        return ShadowCellQuery(project_id=self.project_id, **filters)

    def _credits_exhausted_since(self, candidate: str, since: datetime) -> bool:
        """Whether a run of *candidate* has run out of its allowance since *since*."""
        capped = self._deps.store.find_shadow_cells(self._query(
            states=frozenset({ShadowCellState.CAP_EXCLUDED}),
            candidate=candidate,
            run_ended_since=since,
        ))
        return any(cell.reason == CellEndReason.CREDITS_EXHAUSTED.value for cell in capped)

    def _host(self) -> HostVerdict:
        cfg = self._deps.psi_config
        if not cfg.enabled:
            return HostVerdict.CLEAR
        return host_verdict(self._deps.read_host_sample(), cfg)

    def _sampled_cell(
        self, block: BlockInputs, spec: _BlockSpec, candidate: EvalConfig,
    ) -> ShadowCell:
        now = self._deps.clock()
        assert block.base_sha is not None  # decide_block opened only with a base sha
        return ShadowCell(
            cell_id=uuid.uuid4().hex,
            parent_cell_id=block.parent_cell_id,
            project_id=self.project_id,
            task_id=block.task_id,
            shape=block.shape,
            candidate=candidate.name,
            incumbent=spec.incumbent,
            stratum=live_stratum(spec.task, project=self.project_id),
            base_sha=block.base_sha,
            plan_source=_PLAN_SOURCE_BY_SHAPE.get(block.shape),
            state=ShadowCellState.SAMPLED,
            cost_basis=cost_basis_of(spec.runs or candidate),
            configured_model=candidate.model,
            run_id=self.run_id,
            opened_at=now,
            settle_deadline=now + timedelta(hours=self._config.settle_deadline_hours),
            escalation_id=spec.escalation_id,
        )

    # -- drive --------------------------------------------------------------

    def _spawn(self, request: CellRequest) -> None:
        """Start the cell's drive, the one place a drive is created; none once closing.

        A cell inserted after shutdown has begun therefore starts no work and
        stays held, for the next start's ``reconcile_on_start`` to re-run or end.
        """
        if self._closing:
            return
        drive = asyncio.create_task(
            self._drive(request), name=f'shadow-cell-{request.cell.cell_id}',
        )
        self._drives.add(drive)
        drive.add_done_callback(self._drives.discard)

    async def _drive(self, request: CellRequest) -> None:
        """Run one cell through its lifecycle; every exit but a cancel writes the cell's successor.

        A cancelled drive (shutdown) leaves its cell held for the next start's
        ``reconcile_on_start``. Every exit releases the worktree, if
        ``prepare`` returned one.
        """
        cell_id = request.cell.cell_id
        worktree: Path | None = None
        try:
            worktree = await self._deps.runner.prepare(request)
            await self._run_prepared(request, worktree)
        except Exception as exc:
            logger.warning('shadow cell %s: runner raised', cell_id, exc_info=True)
            await self._fail_held(cell_id, runner_raised_reason(exc))
        finally:
            if worktree is not None:
                await self._release(request, worktree)
        await self._evaluate_storm()

    async def _release(self, request: CellRequest, worktree: Path) -> None:
        try:
            await self._deps.runner.release(request, worktree)
        except Exception:
            logger.warning(
                'shadow cell %s: releasing worktree %s failed',
                request.cell.cell_id, worktree, exc_info=True,
            )

    async def _run_prepared(self, request: CellRequest, worktree: Path) -> None:
        runner, cell_id = self._deps.runner, request.cell.cell_id
        opened = await self._advance(
            cell_id, ShadowCellState.SAMPLED,
            CellChange(ShadowCellState.OPENED, self._deps.clock(), worktree_path=worktree),
        )
        if opened is None:
            return
        running = await self._advance(
            cell_id, ShadowCellState.OPENED, CellChange(ShadowCellState.RUNNING, self._deps.clock()),
        )
        if running is None:
            return
        outcome = await runner.run(request, worktree)
        ended = await self._advance(
            cell_id, ShadowCellState.RUNNING, run_end_change(outcome, self._deps.clock()),
        )
        if ended is None:
            return
        if ended.state is ShadowCellState.CAP_EXCLUDED:
            self._discard_conclusion(ended)
            await self._emit_ended(ended)
            return
        if ended.shape.subject is ShadowSubject.L0:
            await self._settle_l0_cells([ended])
            return
        await self._settle_observed(ended.task_id, [ended])
        if ended.shape is ShadowShape.ARCHITECT:
            await self._maybe_open_leg_two(request, outcome)

    async def _maybe_open_leg_two(self, leg_one: CellRequest, outcome: CellRunOutcome) -> None:
        """Open consequence leg 2 on the candidate's plan when leg 1 produced one to run.

        Leg 2 is opened for every architect whatever its cost basis: its row
        carries the basis of the incumbent implementer it runs
        (``shadow_eval.consequence_implementer``), and an incumbent that cannot
        run it opens no leg 2 (``_leg_two_incumbent``).
        """
        if ShadowShape.ARCHITECT_CONSEQUENCE not in self._config.shapes:
            return
        if outcome.metrics is None or not consequence_leg_warranted(outcome.metrics):
            return
        try:
            incumbent = await self._leg_two_incumbent(leg_one)
            if incumbent is None:
                return
            await self._open_block(self._phase_spec(
                leg_one.task,
                ShadowShape.ARCHITECT_CONSEQUENCE,
                parent_cell_id=leg_one.cell.cell_id,
                plan=outcome.plan,
                runs=incumbent,
            ), (leg_one.candidate,))
        except Exception:
            logger.exception('shadow cell %s: opening consequence leg 2 failed', leg_one.cell.cell_id)

    async def _leg_two_incumbent(self, leg_one: CellRequest) -> EvalConfig | None:
        """The incumbent implementer leg 2 runs, or ``None`` after a skip naming the architect's arm.

        Each skip carries detail ``incumbent``. A name no config answers is
        ``unknown_candidate``, with ``resolver_error`` when the resolver
        raised, as in ``_resolve``; a name that resolves to another role is
        ``role_not_admitted``, with ``incumbent_role``.
        """
        name = self._config.consequence_implementer

        async def skip(reason: ShadowSkipReason, **detail: str) -> None:
            await self._emit_skip(
                leg_one.cell.task_id, ShadowShape.ARCHITECT_CONSEQUENCE, leg_one.candidate.name,
                reason, incumbent=name, **detail,
            )

        try:
            return resolve_incumbent_implementer(name, self._deps.resolve_candidate)
        except IncumbentImplementerUnresolved as exc:
            if exc.found is None:
                await skip(ShadowSkipReason.UNKNOWN_CANDIDATE)
            else:
                await skip(ShadowSkipReason.ROLE_NOT_ADMITTED, incumbent_role=exc.found.role.value)
        except Exception as exc:
            logger.exception('shadow coordinator: resolving the incumbent implementer %r raised', name)
            await skip(ShadowSkipReason.UNKNOWN_CANDIDATE, resolver_error=type(exc).__name__)
        return None

    async def _advance(
        self, cell_id: str, expected: ShadowCellState, change: CellChange,
    ) -> ShadowCell | None:
        cell = await asyncio.to_thread(
            self._deps.store.advance_shadow_cell, cell_id, expected=expected, change=change,
        )
        if cell is None:
            logger.warning(
                'shadow cell %s: no longer %r, so this run stops driving it',
                cell_id, expected.value,
            )
        return cell

    async def _fail_held(self, cell_id: str, reason: str) -> None:
        """Fail a cell this run still holds, from whatever held state it reached."""
        failed = await asyncio.to_thread(self._fail_held_sync, cell_id, reason)
        if failed is not None:
            self._discard_conclusion(failed)
            await self._emit_ended(failed)

    def _fail_held_sync(self, cell_id: str, reason: str) -> ShadowCell | None:
        store = self._deps.store
        cell = store.get_shadow_cell(cell_id)
        if cell is None or not cell.state.held_by_run:
            return None
        return store.advance_shadow_cell(
            cell_id,
            expected=cell.state,
            change=CellChange(ShadowCellState.FAILED, self._deps.clock(), reason=reason),
        )

    # -- settle -------------------------------------------------------------

    async def on_merge_finalized(self, payload: Mapping[str, Any]) -> list[str]:
        """Settle the task's awaiting cells against a landing; the cell ids settled."""
        landing = _landing_of(payload)
        return [] if landing is None else await self._settle_task(*landing)

    async def settle_observed(self) -> list[str]:
        """Settle every awaiting cell whose reference is observable now; the cell ids settled.

        The periodic pass behind both live settles: a landing whose notice was
        missed or cancelled at shutdown, and a cancelled task, which has no
        notice at all. An L0 cell settles on its L0's conclusion instead, from
        a stashed notice or the escalation record. Never raises.
        """
        settled: list[str] = []
        try:
            awaiting = await asyncio.to_thread(
                self._deps.store.find_shadow_cells,
                self._query(states=frozenset({ShadowCellState.AWAITING_REFERENCE})),
            )
            settled.extend(await self._settle_l0_cells(
                [cell for cell in awaiting if cell.shape.subject is ShadowSubject.L0],
            ))
            by_task: dict[str, list[ShadowCell]] = {}
            for cell in _phase_cells(awaiting):
                by_task.setdefault(cell.task_id, []).append(cell)
            for task_id, cells in by_task.items():
                settled.extend(await self._settle_observed(task_id, cells))
            if settled:
                await self._evaluate_storm()
        except Exception:
            logger.exception('shadow coordinator: the observed-reference settle sweep failed')
        return settled

    async def _settle_task(self, task_id: str, reference: ShadowReference) -> list[str]:
        """Settle the task's awaiting phase cells against a landing; like on_phase, it never raises.

        An L0 cell is never settled by a landing: it settles on its own L0's conclusion.
        """
        try:
            awaiting = await asyncio.to_thread(
                self._deps.store.find_shadow_cells,
                self._query(task_id=task_id, states=frozenset({ShadowCellState.AWAITING_REFERENCE})),
            )
            settled: list[str] = []
            for cell in _phase_cells(awaiting):
                if await self._settle(cell, reference):
                    settled.append(cell.cell_id)
            if settled:
                await self._evaluate_storm()
            return settled
        except Exception:
            logger.exception('shadow coordinator: settling task %s failed', task_id)
            return []

    async def _settle(self, cell: ShadowCell, reference: ShadowReference) -> bool:
        """Settle one awaiting cell against *reference*."""
        change = CellChange(
            ShadowCellState.SETTLED,
            self._deps.clock(),
            reference_kind=reference.kind,
            reference_sha=reference.sha,
        )
        return await self._close_awaiting(
            cell, change, reference_kind=reference.kind.value, reference_sha=reference.sha,
        )

    async def _close_awaiting(self, cell: ShadowCell, change: CellChange, **event: Any) -> bool:
        """Move an awaiting cell to its ``settled_at``-stamping end; False if another won it."""
        closed = await asyncio.to_thread(
            self._deps.store.advance_shadow_cell,
            cell.cell_id,
            expected=ShadowCellState.AWAITING_REFERENCE,
            change=change,
        )
        if closed is None:
            return False
        await self._emit(EventType.shadow_cell_settled, closed, **event)
        return True

    async def _settle_observed(self, task_id: str, cells: Sequence[ShadowCell]) -> list[str]:
        """Settle one task's awaiting *cells* against what is observable now; the ids settled.

        The late-reference catch-up and the periodic sweep both settle here.
        An unsettled cell stays awaiting: a later settle or expire owns it.
        Never raises.
        """
        try:
            settled: list[str] = []
            for cell, reference in await self._observed_references(task_id, cells):
                if await self._settle(cell, reference):
                    settled.append(cell.cell_id)
            return settled
        except Exception:
            logger.warning(
                'shadow coordinator: settling task %s from observed references failed; '
                'a later settle or expire still owns its cells', task_id, exc_info=True,
            )
            return []

    async def _observed_references(
        self, task_id: str, cells: Sequence[ShadowCell],
    ) -> list[tuple[ShadowCell, ShadowReference]]:
        """Each of one task's cells whose reference is observable, paired with it.

        A cell takes a landing recorded since it opened, direct or through a
        train, else none when the task's live record is cancelled. The live
        record is read at most once.
        """
        landing = await asyncio.to_thread(self._latest_landing, task_id)
        observed: list[tuple[ShadowCell, ShadowReference]] = []
        unlanded: list[ShadowCell] = []
        for cell in cells:
            if landing is not None and landing.finished_at >= cell.opened_at:
                observed.append((cell, landing.reference))
            else:
                unlanded.append(cell)
        if unlanded and task_is_cancelled(await self._read_live_task(task_id)):
            observed.extend((cell, ShadowReference.none()) for cell in unlanded)
        return observed

    def _latest_landing(self, task_id: str) -> _Landing | None:
        """The newer of the task's direct landing and its train landing."""
        landings = [
            landing
            for landing in (self._direct_landing(task_id), self._train_landing(task_id))
            if landing is not None
        ]
        return max(landings, key=lambda landing: landing.finished_at, default=None)

    def _direct_landing(self, task_id: str) -> _Landing | None:
        finalized = self._deps.events.latest_merge_finalized(task_id=task_id, cross_run=True)
        if finalized is None:
            return None
        reference = MergeFinalized.from_payload(finalized).reference()
        if reference is None:
            return None
        return _Landing(reference, datetime.fromisoformat(finalized['finished_at']))

    def _train_landing(self, task_id: str) -> _Landing | None:
        train = self._deps.events.latest_train_landing(task_id, cross_run=True)
        if train is None:
            return None
        return _Landing(ShadowReference.landed(train.merge_sha), train.landed_at)

    # -- expiry and restart -------------------------------------------------

    async def expire(self, now: datetime) -> ExpireSweep:
        """Expire the oldest awaiting cells past their deadline, at most EXPIRE_BATCH_LIMIT."""
        overdue = await asyncio.to_thread(
            self._deps.store.find_shadow_cells,
            self._query(states=frozenset({ShadowCellState.AWAITING_REFERENCE}), deadline_before=now),
        )
        batch, rest = overdue[:EXPIRE_BATCH_LIMIT], overdue[EXPIRE_BATCH_LIMIT:]
        reason = CellEndReason.SETTLE_DEADLINE.value
        change = CellChange(ShadowCellState.EXPIRED, now, reason=reason)
        expired: list[str] = []
        for cell in batch:
            if await self._close_awaiting(
                cell, change, state=ShadowCellState.EXPIRED.value, reason=reason,
            ):
                expired.append(cell.cell_id)
        if rest:
            logger.warning(
                'shadow expire: %d overdue awaiting cell(s) deferred past the batch limit of %d',
                len(rest), EXPIRE_BATCH_LIMIT,
            )
        await self._evaluate_storm()
        return ExpireSweep(expired=tuple(expired), deferred=tuple(cell.cell_id for cell in rest))

    async def reconcile_on_start(self) -> RestartSweep:
        """Re-run or end every held cell whose run is not this one: its run died with its process.

        Each such orphan is re-opened in place as a fresh attempt, on its base
        and the plan frozen at open, or ends lost to restarts when the restart
        policy (``shadow_restart_policy.py``) or a missing input refuses it.
        After the start only this run holds cells (INV-6). Uncapped, because
        every orphan must get its successor; each start reconciles the
        previous run, which held one cell per arm of each block it opened
        while the host and daily-budget gates let blocks open. An awaiting
        cell is left alone: settle or expire owns it, not its run. The
        decisions and writes happen under the open lock, as an open's do;
        the re-opened cells are announced and driven once it is released.
        """
        restart = _Restart()
        try:
            async with self._open_lock:
                await self._decide_restarts(restart)
        finally:
            await self._announce_and_drive_reopened(restart.reopened)
        lost = await self._end_lost(restart.lost)
        await self._steward_lineages(
            'reclaiming orphaned lineage worktrees', lambda lineages: lineages.reclaim_orphans(),
        )
        await self._evaluate_storm()
        return RestartSweep(
            reopened=tuple(item.request.cell.cell_id for item in restart.reopened),
            lost=tuple(cell.cell_id for cell in lost),
        )

    async def _decide_restarts(self, restart: _Restart) -> None:
        """The locked part of a start: re-open each re-runnable orphan, recording the rest as lost."""
        held = await asyncio.to_thread(
            self._deps.store.find_shadow_cells, self._query(states=_HELD_STATES),
        )
        orphans = [cell for cell in held if cell.run_id != self.run_id]
        if not orphans:
            return
        resources = await asyncio.to_thread(self._resource_facts)
        for cell in orphans:
            outcome = await self._restart_orphan(cell, resources)
            if isinstance(outcome, _Lost):
                restart.lost.append(outcome)
            elif outcome is not None:
                restart.reopened.append(outcome)

    async def _restart_orphan(
        self, cell: ShadowCell, resources: _ResourceFacts,
    ) -> _Reopened | _Lost | None:
        """Re-open one orphan, or say why it is lost; ``None`` when another writer moved it first."""
        end = restart_end(cell, self._reopen_inputs(cell, resources))
        if end is not None:
            return _Lost(cell, end)
        request = await self._rerun_request(cell)
        if not isinstance(request, CellRequest):
            return _Lost(cell, RestartEnd(refusal=request))
        reopened = await asyncio.to_thread(
            self._deps.store.reopen_shadow_cell,
            cell.cell_id, expected=cell.state, expected_run_id=cell.run_id, run_id=self.run_id,
        )
        if reopened is None:
            return None
        return _Reopened(
            request=replace(request, cell=reopened),
            old_worktree=cell.worktree_path,
            host=resources.host,
        )

    async def _rerun_request(
        self, cell: ShadowCell,
    ) -> CellRequest | RerunRefusal | ShadowSkipReason:
        """What a re-run of *cell* is driven with, or why it may not run.

        The resolved candidate and what the cell was handed at open: the task
        record and, for a shape that runs one, the plan. Never the live record
        or production's plan now. Production's own run changes both, and a
        planning architect's premise correction rewrites the description and
        may retitle the task, so a re-run handed either would no longer be
        paired with production's run.

        The candidate passes the arm gates a fresh open applies
        (``shadow_open_policy.py::decide_arm``). A restart is when a blanked
        credential takes effect, and a re-run that then fails at the provider
        would count toward the failure streak, which restarts must not feed.
        """
        try:
            candidate = self._deps.resolve_candidate(cell.candidate)
        except Exception:
            logger.exception('shadow coordinator: resolving candidate %r raised', cell.candidate)
            candidate = None
        if candidate is None:
            return RerunRefusal.UNKNOWN_CANDIDATE
        [arm] = await asyncio.to_thread(self._arm_inputs, (candidate,))
        arm_refusal = decide_arm(arm)
        if arm_refusal is not None:
            return arm_refusal
        inputs = await asyncio.to_thread(self._deps.store.shadow_cell_inputs, cell.cell_id)
        if inputs is None:
            return RerunRefusal.TASK_NOT_KEPT
        if cell.shape.requires_plan and inputs.plan is None:
            return RerunRefusal.PLAN_NOT_KEPT
        return CellRequest(cell=cell, task=inputs.task, candidate=candidate, plan=inputs.plan)

    async def _announce_and_drive_reopened(self, reopened: Sequence[_Reopened]) -> None:
        """Release each re-opened cell's old worktree, announce it, then start its drive.

        The old worktree goes before the new attempt's prepare: a re-run keeps
        its cell_id, so its new worktree is cut under the same cell directory
        the release removes. The drives start even if an emit fails.
        """
        try:
            for item in reopened:
                if item.old_worktree is not None:
                    await self._release(item.request, item.old_worktree)
            for item in reopened:
                cell = item.request.cell
                await self._emit(
                    EventType.shadow_cell_opened, cell,
                    host=item.host.value, attempt=cell.attempts,
                )
        finally:
            for item in reopened:
                self._spawn(item.request)

    async def _end_lost(self, lost: Sequence[_Lost]) -> list[ShadowCell]:
        """Fail each lost orphan from the held state it was read in; one that moved on is skipped.

        Its ended event names why it may not re-run, and the attempts it took.
        """
        now = self._deps.clock()
        ended: list[ShadowCell] = []
        for item in lost:
            successor = await asyncio.to_thread(
                self._deps.store.advance_shadow_cell,
                item.cell.cell_id,
                expected=item.cell.state,
                change=CellChange(ShadowCellState.FAILED, now, reason=item.end.reason.value),
            )
            if successor is None:
                continue
            ended.append(successor)
            await self._emit_ended(
                successor, rerun_refused=item.end.refusal.value, attempts=successor.attempts,
            )
        return ended

    async def _steward_lineages(
        self, doing: str, call: Callable[[StewardLineages], Awaitable[None]],
    ) -> None:
        """Drive one lineage-lifecycle call of the steward runner; a failure is logged, never raised."""
        steward = self._deps.steward
        if steward is None:
            return
        try:
            await call(steward.runner)
        except Exception:
            logger.exception('shadow coordinator: %s failed', doing)

    # -- storm escape -------------------------------------------------------

    def storm_state(self) -> StormState:
        """The latest pause this coordinator observed or wrote; advisory, never the open gate."""
        return self._storm

    async def resume(self, *, lifted_by: str, escalation_id: str) -> ShadowStormRecord | None:
        """Lift the standing pause, restarting every storm window now; the pause it cleared, or None when none stood.

        A cancelled resume still holds the storm lock until its lift lands, and
        its in-memory reset applies once it has.
        """
        async with self._storm_lock:
            return await _landed(
                self._lift_standing, self._deps.clock(), lifted_by, escalation_id,
                then=self._after_lift,
            )

    def _after_lift(self, cleared: ShadowStormRecord | None) -> None:
        """Re-sync the advisory state; a lift that cleared a pause also restarts the unreadable count."""
        self._storm = _UNPAUSED
        if cleared is not None:
            self._cost_unreadable_streak = 0

    def _lift_standing(
        self, now: datetime, lifted_by: str, escalation_id: str,
    ) -> ShadowStormRecord | None:
        """Read the row, lift it and record the lift, all in one thread hop under the storm lock."""
        store = self._deps.store
        standing = store.get_shadow_storm(self.project_id)
        if not standing.paused or not store.resume_shadow_storm(self.project_id, now):
            return None
        resumed_at = store.get_shadow_storm(self.project_id).resumed_at
        self._deps.events.emit(
            EventType.shadow_storm_resumed,
            data={
                'lifted_by': lifted_by,
                'escalation_id': escalation_id,
                'cause': standing.cause.value if standing.cause is not None else None,
                'detail': standing.detail,
                'paused_at': standing.paused_at.isoformat() if standing.paused_at else None,
                'resumed_at': resumed_at.isoformat() if resumed_at else None,
            },
        )
        return standing

    async def _evaluate_storm(self) -> None:
        """Pause on a tripped storm guard; run after every cell end, expire and start. Never raises.

        Evaluations run one at a time, so none acts on a snapshot another has
        overtaken; the escalation is filed after the lock is released.
        """
        try:
            async with self._storm_lock:
                created = await self._pause_if_tripped()
            if created is not None:
                await self._escalate(created)
        except Exception:
            logger.exception('shadow coordinator: storm evaluation failed')

    async def _pause_if_tripped(self) -> StormTrip | None:
        """Snapshot, decide and pause; the trip only when this call created the pause."""
        threshold = self._config.failure_streak_pause
        snapshot = await asyncio.to_thread(self._storm_snapshot, threshold)
        if snapshot.storm.paused:
            self._storm = StormState.of(snapshot.storm)
            return None
        ratio_guarded = [
            cell for cell in snapshot.window
            if cell.state is ShadowCellState.SETTLED and cell.shape.subject.cost_ratio_guarded
        ]
        ratios = await self._measured_ratios(ratio_guarded)
        facts = StormFacts(
            spend=snapshot.spend,
            daily_budget_usd=self._config.daily_budget_usd,
            run_ends_newest_first=tuple(
                RunEndedCell(cell.cell_id, cell.state) for cell in snapshot.run_ends_newest_first
            ),
            failure_streak_pause=threshold,
            ratios=ratios,
            cost_unreadable_streak=self._cost_unreadable_streak,
        )
        trip = evaluate_storm(facts)
        if trip is None:
            self._storm = StormState.of(snapshot.storm)
            return None
        return trip if await self._pause(trip) else None

    def _storm_snapshot(self, threshold: int) -> _StormSnapshot:
        store = self._deps.store
        storm = store.get_shadow_storm(self.project_id)
        if storm.paused:
            return _StormSnapshot(storm, (), (), BudgetSpend(()))
        since = storm_window_start(self._deps.clock(), storm.resumed_at)
        window = tuple(store.find_shadow_cells(self._query(opened_since=since)))
        return _StormSnapshot(
            storm=storm,
            window=window,
            run_ends_newest_first=tuple(store.find_shadow_cells(self._query(
                states=_RUN_ENDED_STATES,
                excluding_reasons=_OUTSIDE_STREAK_REASONS,
                opened_since=storm.resumed_at,
                newest_first=True,
                limit=threshold,
            ))),
            spend=self._window_spend(window),
        )

    async def _measured_ratios(self, settled: Sequence[ShadowCell]) -> dict[str, CostRatioVerdict]:
        """The cost ratios, or none this round when production's cost is unreadable.

        An unreadable cost store must not disarm the budget and streak guards
        too. Each failed read extends the count the cost_unreadable guard
        reads, and a read that succeeds restarts it. The count is
        process-local, so a restart re-arms it from zero.
        """
        if not settled:
            return {}
        try:
            ratios = await self._cost_ratios(settled)
        except Exception:
            self._cost_unreadable_streak += 1
            logger.warning(
                'shadow storm: production cost unreadable (%d consecutive); '
                'no cost ratio is measured this round',
                self._cost_unreadable_streak, exc_info=True,
            )
            return {}
        self._cost_unreadable_streak = 0
        return ratios

    async def _cost_ratios(self, settled: Sequence[ShadowCell]) -> dict[str, CostRatioVerdict]:
        """Each candidate's settled cost beside production's: one cost read per candidate and basis."""
        groups: dict[tuple[str, CostBasis], list[ShadowCell]] = {}
        for cell in settled:
            groups.setdefault((cell.candidate, cell.cost_basis), []).append(cell)
        pairs: dict[str, list[CostPair]] = {}
        for (candidate, basis), cells in sorted(groups.items()):
            production = await self._deps.costs.tasks_invocation_cost(
                self.project_id, sorted({cell.task_id for cell in cells}),
            )
            pairs.setdefault(candidate, []).append(CostPair(
                cell_cost_usd=sum(cell.cost_usd for cell in cells),
                cell_basis=basis,
                production_cost_usd=production,
                production_basis=PRODUCTION_COST_BASIS,
            ))
        ceiling = self._config.cost_ratio_ceiling
        return {candidate: cost_ratio_verdict(found, ceiling) for candidate, found in pairs.items()}

    async def _pause(self, trip: StormTrip) -> bool:
        """Write the durable pause and the advisory state; True only for the call that created it.

        A cancelled pause still holds the storm lock until its write lands, and
        sets the advisory state once it has.
        """
        store = self._deps.store
        created = await _landed(
            store.pause_shadow_storm, self.project_id, trip.cause, trip.detail, self._deps.clock(),
            then=lambda created: self._after_pause(trip, created),
        )
        if not created:
            self._storm = StormState.of(
                await asyncio.to_thread(store.get_shadow_storm, self.project_id),
            )
        return created

    def _after_pause(self, trip: StormTrip, created: bool) -> None:
        if created:
            self._storm = StormState(paused=True, cause=trip.cause, detail=trip.detail)
            logger.warning('shadow coordinator: paused on %s: %s', trip.cause.value, trip.detail)

    async def _escalate(self, trip: StormTrip) -> None:
        try:
            await self._deps.escalate(trip)
        except Exception:
            logger.exception(
                'shadow coordinator: the %s storm escalation failed; the pause stands',
                trip.cause.value,
            )

    # -- lifetime -----------------------------------------------------------

    async def join(self) -> None:
        """Wait for every trigger and drive still running, including any one of them spawned.

        A finished task can still sit in its set until its done-callback runs on a later loop turn.
        """
        while running := [task for task in (*self._triggers, *self._drives) if not task.done()]:
            await asyncio.gather(*running, return_exceptions=True)

    async def aclose(self) -> None:
        """Cancel every trigger, then every drive, releasing each drive's worktree.

        Every cell this run holds is left held, for the next start's
        ``reconcile_on_start`` to re-open or end (task 11773). Closing begins
        before the first await, so no drive starts after it: a cell inserted
        by a drive cancelled mid-open, such as consequence leg 2, stays
        ``sampled`` with no drive. Triggers are cancelled before drives, so
        none opens a cell mid-close. The steward lineages close last, once no
        drive holds their worktrees.
        """
        self._closing = True
        await _cancel_and_gather(self._triggers)
        await _cancel_and_gather(self._drives)
        await self._steward_lineages('closing steward lineages', lambda lineages: lineages.aclose())

    # -- events -------------------------------------------------------------

    async def _emit(self, event_type: EventType, cell: ShadowCell, **data: Any) -> None:
        payload = {
            'cell_id': cell.cell_id,
            'shape': cell.shape.value,
            'candidate': cell.candidate,
            **data,
        }
        await asyncio.to_thread(
            self._deps.events.emit, event_type, task_id=cell.task_id, data=payload,
        )

    async def _emit_ended(self, cell: ShadowCell, **detail: Any) -> None:
        await self._emit(
            EventType.shadow_cell_ended, cell, state=cell.state.value, reason=cell.reason, **detail,
        )

    async def _emit_skip(
        self,
        task_id: str,
        shape: ShadowShape,
        candidate: str,
        reason: ShadowSkipReason,
        **detail: str,
    ) -> None:
        await asyncio.to_thread(
            self._deps.events.emit,
            EventType.shadow_cell_skipped,
            task_id=task_id,
            data={'reason': reason.value, 'shape': shape.value, 'candidate': candidate, **detail},
        )


async def _landed(
    write: Callable[..., _WriteT], *args: Any, then: Callable[[_WriteT], None],
) -> _WriteT:
    """Run the store *write* in a thread and wait for it to land, even when cancelled, then apply *then*.

    A cancel, or any number of them, is held until the write has landed and
    *then* has run on its result, and is then re-raised once, so a caller's
    lock is never released while its write is still in flight (task 8535).
    """
    landing = asyncio.ensure_future(asyncio.to_thread(write, *args))
    try:
        result = await asyncio.shield(landing)
    except asyncio.CancelledError:
        while not landing.done():
            try:
                await asyncio.wait({landing})
            except asyncio.CancelledError:
                continue
        if landing.exception() is None:
            then(landing.result())
        raise
    then(result)
    return result


async def _cancel_and_gather(tasks: Collection[asyncio.Task[None]]) -> None:
    pending = list(tasks)
    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)
