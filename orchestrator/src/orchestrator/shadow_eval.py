"""The live shadow-eval coordinator: which cells open, how they run, settle and pause.

Each orchestrator process owns one coordinator. It turns production's phase
moves into shadow cells, drives each cell's run, settles the cell against
production's own outcome, and pauses itself on a storm. Synchronous callers
(the workflow, the merge lane) reach it through the ``notify_*`` methods, which
return at once and leave the work to a trigger task the coordinator owns. The pure policy
(sampling, the open-gate walk, the storm guards) is module functions over
typed snapshots; the coordinator only gathers those snapshots and records
their consequences. Design: plans/live-shadow-eval-prd.md C2.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import sqlite3
import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Protocol

from escalation.models import Escalation
from shared.cost_store import CostStore
from shared.psi import PsiSample
from shared.task_read import TaskAbsent, TaskFound, TaskRead, TaskReadFailed
from shared.task_statuses import TaskStatus

from orchestrator.config import PsiAdmissionConfig, ShadowEvalConfig
from orchestrator.evals.configs import CANDIDATE_ENDPOINT_PRICES, EvalConfig, get_config_by_name
from orchestrator.evals.live_fixture import live_stratum
from orchestrator.evals.metrics import EvalMetrics, RoleUnderTest
from orchestrator.evals.task_sampler import repo_of_project
from orchestrator.event_store import EventStore, EventType, ShadowSkipReason
from orchestrator.run_store import (
    CellChange,
    RunStore,
    ShadowCell,
    ShadowCellQuery,
    ShadowStormRecord,
)
from orchestrator.shadow_scoring import ShadowReference, consequence_leg_warranted
from orchestrator.shadow_steward import (
    ProductionL0Record,
    StewardCellResult,
    StewardConclusions,
    production_reference,
)
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
    ShadowStormCause,
    ShadowSubject,
)
from orchestrator.steward_session_mode import StewardSessionMode, other_session_mode
from orchestrator.workflow_types import (
    STATE_TO_STATUS,
    StewardL0,
    StewardOutcome,
    WorkflowState,
)

logger = logging.getLogger(__name__)

__all__ = [
    'COST_UNREADABLE_PAUSE',
    'CREDIT_WINDOW',
    'EXPIRE_BATCH_LIMIT',
    'PRODUCTION_COST_BASIS',
    'SHAPE_TRIGGERS',
    'TRAILING_WINDOW',
    'CellEndReason',
    'CellRequest',
    'CellRunOutcome',
    'CostPair',
    'CostRatioVerdict',
    'ExpireSweep',
    'HostVerdict',
    'MergeFinalized',
    'OpenDecision',
    'OpenInputs',
    'RatioSkip',
    'RunEnd',
    'RunEndedCell',
    'ShadowCoordinator',
    'ShadowCoordinatorDeps',
    'ShadowRunner',
    'StormFacts',
    'StormState',
    'StewardLineages',
    'StewardShapeDeps',
    'StormTrip',
    'budget_exhausted',
    'candidate_has_credentials',
    'cost_basis_of',
    'cost_ratio_verdict',
    'decide_open',
    'evaluate_storm',
    'failure_streak_tripped',
    'host_verdict',
    'phase_edges',
    'run_end_change',
    'runner_raised_reason',
    'sample_point',
    'sampled_in',
    'shape_admits',
    'shape_enabled',
    'shapes_triggered_by',
    'storm_window_start',
    'task_is_cancelled',
]


# --------------------------------------------------------------------------- #
# Deterministic sampling (PRD decision 8)                                      #
# --------------------------------------------------------------------------- #


def sample_point(
    task_id: str,
    candidate: str,
    shape: ShadowShape,
    stratum: tuple[str, str, str],
    seed: int,
) -> float:
    """The cell's fixed point in ``[0, 1)``, identical in every process.

    sha256 rather than ``hash()``, which is salted per process, so both
    projects' coordinators cut the same set.
    """
    canonical = json.dumps(
        [task_id, candidate, shape.value, list(stratum), seed], separators=(',', ':'),
    )
    digest = hashlib.sha256(canonical.encode()).digest()
    return int.from_bytes(digest[:8], 'big') / 2**64


def sampled_in(point: float, rate: float) -> bool:
    """Threshold sampling: raising *rate* only ever adds cells to the cut."""
    return point < rate


# --------------------------------------------------------------------------- #
# Host load, credentials and cost basis                                        #
# --------------------------------------------------------------------------- #


class HostVerdict(StrEnum):
    """What the host-load gate read; ``unreadable`` is the explicit fail-open arm."""

    CLEAR = 'clear'
    SATURATED = 'saturated'
    UNREADABLE = 'unreadable'


def host_verdict(sample: PsiSample, cfg: PsiAdmissionConfig) -> HostVerdict:
    """Mirror ``scheduler.py::Scheduler._phase_psi_gate`` for an optional cell.

    A disabled gate is clear; an unreadable sample never holds but is named,
    so a cell opened blind is told apart from one opened on a calm host. No
    in-flight floor applies: a cell is optional work.
    """
    if not cfg.enabled:
        return HostVerdict.CLEAR
    if not sample.read_ok:
        return HostVerdict.UNREADABLE
    if sample.saturated(cfg):
        return HostVerdict.SATURATED
    return HostVerdict.CLEAR


_CREDENTIAL_ENV_KEYS = ('ANTHROPIC_AUTH_TOKEN', 'ANTHROPIC_API_KEY')


def candidate_has_credentials(config: EvalConfig) -> bool:
    """False when the candidate names a credential key but it is blank."""
    return not any(
        key in config.env_overrides and not config.env_overrides[key].strip()
        for key in _CREDENTIAL_ENV_KEYS
    )


def cost_basis_of(config: EvalConfig) -> CostBasis:
    price = CANDIDATE_ENDPOINT_PRICES.get(config.model)
    return CostBasis.METERED if price is None else price.cost_basis


# --------------------------------------------------------------------------- #
# Triggers and the open decision                                               #
# --------------------------------------------------------------------------- #

# The consequence leg 2 is never phase-triggered: it opens from leg 1's run.
SHAPE_TRIGGERS: Mapping[tuple[WorkflowState, bool], frozenset[ShadowShape]] = MappingProxyType({
    (WorkflowState.PLAN, True): frozenset({ShadowShape.ARCHITECT, ShadowShape.END_TO_END}),
    (WorkflowState.PLAN, False): frozenset({ShadowShape.IMPLEMENTER}),
})


def shapes_triggered_by(phase: WorkflowState, entering: bool) -> frozenset[ShadowShape]:
    return SHAPE_TRIGGERS.get((phase, entering), frozenset())


# A move out of these exits no phase, as the workflow's phase_exit emit rule has it.
_NEVER_EXITED = frozenset({WorkflowState.DONE, WorkflowState.BLOCKED})


def phase_edges(
    prev: WorkflowState, new: WorkflowState,
) -> tuple[tuple[WorkflowState, bool], ...]:
    """The ``(phase, entering)`` edges of one raw workflow move.

    The new phase is always entered. *prev* is exited, which means completed,
    only when the workflow moved on to work: a self-move re-enters a phase and
    ends nothing (the task-start PLAN -> PLAN), and leaving for a stop (BLOCKED,
    CANCELLED, ESCALATED, DONE) completes nothing.
    """
    entered = ((new, True),)
    moved_on_to_work = prev is not new and STATE_TO_STATUS[new] is TaskStatus.IN_PROGRESS
    if not moved_on_to_work or prev in _NEVER_EXITED:
        return entered
    return ((prev, False), *entered)


def shape_enabled(shape: ShadowShape, enabled_shapes: frozenset[ShadowShape]) -> bool:
    """Whether *shape* is on; the architect cell is also consequence leg 1."""
    if shape is ShadowShape.ARCHITECT:
        return bool(enabled_shapes & {ShadowShape.ARCHITECT, ShadowShape.ARCHITECT_CONSEQUENCE})
    return shape in enabled_shapes


# The candidate roles each shape measures; leg 2's implementer is the
# incumbent. An end-to-end cell confirms survivors of either screen.
_ADMITTED_ROLES: Mapping[ShadowShape, frozenset[RoleUnderTest]] = MappingProxyType({
    ShadowShape.IMPLEMENTER: frozenset({RoleUnderTest.IMPLEMENTER}),
    ShadowShape.ARCHITECT: frozenset({RoleUnderTest.ARCHITECT}),
    ShadowShape.ARCHITECT_CONSEQUENCE: frozenset({RoleUnderTest.ARCHITECT}),
    ShadowShape.END_TO_END: frozenset({RoleUnderTest.IMPLEMENTER, RoleUnderTest.ARCHITECT}),
    ShadowShape.STEWARD: frozenset({RoleUnderTest.STEWARD}),
})


def shape_admits(shape: ShadowShape, role: RoleUnderTest) -> bool:
    """Whether a candidate of *role* is measured by a *shape* cell."""
    return role in _ADMITTED_ROLES[shape]


def budget_exhausted(spent_usd: float, cap_usd: float) -> bool:
    """The daily USD cap rule, shared by the open gate and the storm guard."""
    return spent_usd >= cap_usd


@dataclass(frozen=True)
class OpenInputs:
    """Everything one open decision reads, gathered as a snapshot."""

    task_id: str
    shape: ShadowShape
    candidate: str
    stratum: tuple[str, str, str]
    base_sha: str | None
    seed: int
    sample_rate: float
    enabled: bool
    enabled_shapes: frozenset[ShadowShape]
    end_to_end_candidates: frozenset[str]
    paused: bool
    already_open: bool
    has_credentials: bool
    isolation_available: bool
    credits_exhausted_recently: bool
    spent_usd: float
    daily_budget_usd: float
    held_cells: int
    max_concurrent: int
    host: HostVerdict
    parent_cell_id: str | None = None


@dataclass(frozen=True)
class OpenDecision:
    """Open, or a skip with its reason (INV-11); ``host`` records what the load gate read."""

    open: bool
    reason: ShadowSkipReason | None
    host: HostVerdict

    def __post_init__(self) -> None:
        if self.open is not (self.reason is None):
            raise ValueError(
                f'OpenDecision: an open decision has no reason and a skip names one '
                f'(got open={self.open!r}, reason={self.reason!r})'
            )


def _shape_refused(
    shape: ShadowShape,
    candidate: str,
    *,
    enabled: bool,
    enabled_shapes: frozenset[ShadowShape],
    end_to_end_candidates: frozenset[str],
) -> bool:
    """Whether shadow eval's config alone refuses a *shape* cell for *candidate*."""
    return (
        not enabled
        or not shape_enabled(shape, enabled_shapes)
        or (shape is ShadowShape.END_TO_END and candidate not in end_to_end_candidates)
    )


def _shape_disabled(inputs: OpenInputs) -> bool:
    return _shape_refused(
        inputs.shape, inputs.candidate,
        enabled=inputs.enabled,
        enabled_shapes=inputs.enabled_shapes,
        end_to_end_candidates=inputs.end_to_end_candidates,
    )


def _sampled_out(inputs: OpenInputs) -> bool:
    """A child cell was sampled with its parent; sampling it again would compound the rate."""
    if inputs.parent_cell_id is not None:
        return False
    point = sample_point(
        inputs.task_id, inputs.candidate, inputs.shape, inputs.stratum, inputs.seed,
    )
    return not sampled_in(point, inputs.sample_rate)


# Walked in order: the first refusing gate is the reason. Sampling precedes
# every resource gate, so a sampled-out cell never reports a load reason.
_OPEN_GATES: tuple[tuple[ShadowSkipReason, Callable[[OpenInputs], bool]], ...] = (
    (ShadowSkipReason.SHAPE_DISABLED, _shape_disabled),
    (ShadowSkipReason.PAUSED, lambda i: i.paused),
    (ShadowSkipReason.ALREADY_OPEN, lambda i: i.already_open),
    (ShadowSkipReason.SAMPLED_OUT, _sampled_out),
    (ShadowSkipReason.NO_BASE_SHA, lambda i: not (i.base_sha or '').strip()),
    (ShadowSkipReason.NO_CREDENTIALS, lambda i: not i.has_credentials),
    (ShadowSkipReason.ISOLATION_UNAVAILABLE, lambda i: not i.isolation_available),
    (ShadowSkipReason.CREDITS_EXHAUSTED, lambda i: i.credits_exhausted_recently),
    (ShadowSkipReason.BUDGET_EXHAUSTED, lambda i: budget_exhausted(i.spent_usd, i.daily_budget_usd)),
    (ShadowSkipReason.CONCURRENCY_FULL, lambda i: i.held_cells >= i.max_concurrent),
    (ShadowSkipReason.HOST_SATURATED, lambda i: i.host is HostVerdict.SATURATED),
)


def decide_open(inputs: OpenInputs) -> OpenDecision:
    reason = next((reason for reason, refuses in _OPEN_GATES if refuses(inputs)), None)
    return OpenDecision(open=reason is None, reason=reason, host=inputs.host)


# --------------------------------------------------------------------------- #
# Storm escape policy (PRD decision 10, INV-4)                                 #
# --------------------------------------------------------------------------- #

# The one window shared by the daily budget, the cost ratio and the open gate's budget.
TRAILING_WINDOW = timedelta(hours=24)

# PRD decision 16: production's invocations ledger meters token USD.
PRODUCTION_COST_BASIS = CostBasis.METERED

_STREAK_STATES = frozenset({ShadowCellState.FAILED, ShadowCellState.EXPIRED})

# Consecutive failed production-cost reads after which the cost-ratio guard
# counts as disarmed, and the storm pauses rather than spend on unmeasured.
COST_UNREADABLE_PAUSE = 3


def storm_window_start(now: datetime, resumed_at: datetime | None) -> datetime:
    """A resume restarts every storm window, so old failures cannot re-trip at once."""
    trailing = now - TRAILING_WINDOW
    return trailing if resumed_at is None else max(trailing, resumed_at)


def failure_streak_tripped(states_newest_first: Sequence[ShadowCellState], threshold: int) -> bool:
    """Whether the newest *threshold* run-ended cells all failed or expired."""
    newest = states_newest_first[:threshold]
    return len(newest) >= threshold and all(state in _STREAK_STATES for state in newest)


class RatioSkip(StrEnum):
    """Why no cost ratio was measured: a named skip, never a ratio of 0 (INV-11)."""

    COST_BASIS_MISMATCH = 'cost_basis_mismatch'
    NO_PAIRS = 'no_pairs'
    NO_PRODUCTION_COST = 'no_production_cost'


@dataclass(frozen=True)
class CostPair:
    """Settled cells' summed cost beside production's summed cost for the same tasks."""

    cell_cost_usd: float
    cell_basis: CostBasis
    production_cost_usd: float
    production_basis: CostBasis


@dataclass(frozen=True)
class CostRatioVerdict:
    """A measured cell/production cost ratio, or the named reason none was measured."""

    ratio: float | None
    skipped: RatioSkip | None
    ceiling: float

    def __post_init__(self) -> None:
        if (self.ratio is None) is (self.skipped is None):
            raise ValueError(
                f'CostRatioVerdict: exactly one of ratio and skipped is set '
                f'(got ratio={self.ratio!r}, skipped={self.skipped!r})'
            )

    @property
    def tripped(self) -> bool:
        return self.ratio is not None and self.ratio > self.ceiling


def cost_ratio_verdict(pairs: Sequence[CostPair], ceiling: float) -> CostRatioVerdict:
    """Compare only same-basis pairs: across bases the guard could never trip (decision 16)."""
    if not pairs:
        return CostRatioVerdict(None, RatioSkip.NO_PAIRS, ceiling)
    matching = [pair for pair in pairs if pair.cell_basis is pair.production_basis]
    if not matching:
        return CostRatioVerdict(None, RatioSkip.COST_BASIS_MISMATCH, ceiling)
    production = sum(pair.production_cost_usd for pair in matching)
    if production <= 0:
        return CostRatioVerdict(None, RatioSkip.NO_PRODUCTION_COST, ceiling)
    cells = sum(pair.cell_cost_usd for pair in matching)
    return CostRatioVerdict(cells / production, None, ceiling)


@dataclass(frozen=True)
class RunEndedCell:
    """A cell whose run has ended, as the failure streak reads it."""

    cell_id: str
    state: ShadowCellState


@dataclass(frozen=True)
class StormFacts:
    """What the storm guards read, gathered over the current storm window."""

    spent_usd: float
    daily_budget_usd: float
    run_ends_newest_first: tuple[RunEndedCell, ...]
    failure_streak_pause: int
    ratios: Mapping[str, CostRatioVerdict]
    cost_unreadable_streak: int


@dataclass(frozen=True)
class StormTrip:
    """A tripped storm guard, with the numbers that tripped it."""

    cause: ShadowStormCause
    detail: str


@dataclass(frozen=True)
class StormState:
    """Whether shadow evaluation is paused, and by which guard."""

    paused: bool
    cause: ShadowStormCause | None
    detail: str | None

    def __post_init__(self) -> None:
        if self.paused is (self.cause is None):
            raise ValueError(
                f'StormState: a pause names its cause and only a pause does '
                f'(got paused={self.paused!r}, cause={self.cause!r})'
            )

    @classmethod
    def of(cls, record: ShadowStormRecord) -> StormState:
        return cls(paused=record.paused, cause=record.cause, detail=record.detail)


_UNPAUSED = StormState(paused=False, cause=None, detail=None)


def _budget_trip(facts: StormFacts) -> str | None:
    if not budget_exhausted(facts.spent_usd, facts.daily_budget_usd):
        return None
    return (
        f'metered shadow spend {facts.spent_usd:.2f} USD reached the daily cap '
        f'{facts.daily_budget_usd:.2f} USD'
    )


def _streak_trip(facts: StormFacts) -> str | None:
    streak = facts.run_ends_newest_first[:facts.failure_streak_pause]
    if not failure_streak_tripped([cell.state for cell in streak], facts.failure_streak_pause):
        return None
    cells = ', '.join(f'{cell.cell_id} ({cell.state.value})' for cell in streak)
    return f'{len(streak)} consecutive failed or expired cells: {cells}'


def _ratio_trip(facts: StormFacts) -> str | None:
    tripped = sorted(
        (candidate, verdict) for candidate, verdict in facts.ratios.items() if verdict.tripped
    )
    if not tripped:
        return None
    candidate, verdict = tripped[0]
    return (
        f'candidate {candidate!r} cell/production cost ratio {verdict.ratio:.2f} '
        f'exceeds the ceiling {verdict.ceiling:.2f}'
    )


def _cost_unreadable_trip(facts: StormFacts) -> str | None:
    if facts.cost_unreadable_streak < COST_UNREADABLE_PAUSE:
        return None
    return (
        f'production cost unreadable on {facts.cost_unreadable_streak} consecutive storm '
        f'evaluations, so no cost ratio can be measured'
    )


_STORM_GUARDS: tuple[tuple[ShadowStormCause, Callable[[StormFacts], str | None]], ...] = (
    (ShadowStormCause.DAILY_BUDGET, _budget_trip),
    (ShadowStormCause.FAILURE_STREAK, _streak_trip),
    (ShadowStormCause.COST_RATIO, _ratio_trip),
    (ShadowStormCause.COST_UNREADABLE, _cost_unreadable_trip),
)


def evaluate_storm(facts: StormFacts) -> StormTrip | None:
    for cause, trip_detail in _STORM_GUARDS:
        detail = trip_detail(facts)
        if detail is not None:
            return StormTrip(cause, detail)
    return None


# --------------------------------------------------------------------------- #
# Typed boundary values of a cell's run                                        #
# --------------------------------------------------------------------------- #

# The Coding Plan's rolling allowance window (PRD decision 16).
CREDIT_WINDOW = timedelta(hours=5)


class RunEnd(StrEnum):
    """How a cell's run ended, as its runner reports it."""

    COMPLETED = 'completed'
    USAGE_CAP = 'usage_cap'
    CREDITS_EXHAUSTED = 'credits_exhausted'
    PROVIDER_LIMIT = 'provider_limit'
    STUCK = 'stuck'


class CellEndReason(StrEnum):
    """The ``shadow_cells.reason`` of a cell that ended without settling (C1)."""

    SETTLE_DEADLINE = 'settle_deadline'
    ORPHANED_BY_RESTART = 'orphaned_by_restart'
    USAGE_CAP = 'usage_cap'
    CREDITS_EXHAUSTED = ShadowSkipReason.CREDITS_EXHAUSTED.value
    PROVIDER_LIMIT = 'provider_limit'
    RUNNER_RAISED = 'runner_raised'
    CANCELLED_AT_SHUTDOWN = 'cancelled_at_shutdown'
    STUCK = 'stuck'


def runner_raised_reason(exc: BaseException) -> str:
    """The one builder of a failed cell's exception-class reason."""
    return f'{CellEndReason.RUNNER_RAISED.value}:{type(exc).__name__}'


@dataclass(frozen=True)
class CellRunOutcome:
    """What a runner reports when a cell's run ends; a completed run has its result.

    A completed run carries exactly one measurement: ``metrics`` for a phase
    cell, ``steward`` for a steward cell. ``served_model`` is the model string
    the provider (or harness) reported for the role under test, ``None`` when
    the run could not observe it. ``tip_sha`` is the workflow cell's kept final
    tip (``evals/shadow_cell.py::keep_cell_tip``), ``None`` when none was kept.
    """

    end: RunEnd
    metrics: EvalMetrics | None = None
    result_path: Path | None = None
    cost_usd: float = 0.0
    cost_credits: float = 0.0
    plan: dict | None = None
    served_model: str | None = None
    steward: StewardCellResult | None = None
    tip_sha: str | None = None

    def __post_init__(self) -> None:
        if self.end is not RunEnd.COMPLETED:
            return
        measurements = (self.metrics is not None) + (self.steward is not None)
        if measurements != 1 or self.result_path is None:
            raise ValueError(
                f'CellRunOutcome: a completed run carries its metrics (or, for a steward cell, '
                f'its steward result instead) and result_path '
                f'(got metrics={self.metrics!r}, steward={self.steward!r}, '
                f'result_path={self.result_path!r})'
            )


@dataclass(frozen=True)
class CellRequest:
    """Everything a runner needs for one cell.

    ``task`` is the production task record the cell shadows. ``plan`` is the
    plan the cell executes: production's plan as it stood at the PLAN ->
    EXECUTE edge for an implementer cell, the candidate's plan for a
    consequence leg 2, and ``None`` otherwise. ``steward`` is the L0 a steward
    cell shadows.
    """

    cell: ShadowCell
    task: dict
    candidate: EvalConfig
    plan: dict | None = None
    steward: StewardL0 | None = None

    def __post_init__(self) -> None:
        shadows_l0 = self.cell.shape.subject is ShadowSubject.L0
        if shadows_l0 is (self.steward is None):
            raise ValueError(
                f'CellRequest: a cell carries its L0 iff its shape shadows one '
                f'(cell {self.cell.cell_id} is {self.cell.shape.value!r}, steward={self.steward!r})'
            )


class ShadowRunner(Protocol):
    """A prepared worktree, a run in it, and its release, so every C1 state is real.

    ``release`` is called exactly once for every worktree ``prepare``
    returned, once the coordinator is done with it, whatever became of the
    cell: completed, capped, raised, lost to another writer or cancelled.
    """

    async def prepare(self, request: CellRequest) -> Path: ...

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome: ...

    async def release(self, request: CellRequest, worktree: Path) -> None: ...


_CAP_REASONS: Mapping[RunEnd, CellEndReason] = MappingProxyType({
    RunEnd.USAGE_CAP: CellEndReason.USAGE_CAP,
    RunEnd.CREDITS_EXHAUSTED: CellEndReason.CREDITS_EXHAUSTED,
    RunEnd.PROVIDER_LIMIT: CellEndReason.PROVIDER_LIMIT,
    RunEnd.STUCK: CellEndReason.STUCK,
})


def run_end_change(outcome: CellRunOutcome, at: datetime) -> CellChange:
    """The one mapping from a run's outcome to the running cell's successor."""
    if outcome.end is RunEnd.COMPLETED:
        return CellChange(
            ShadowCellState.AWAITING_REFERENCE,
            at,
            result_path=outcome.result_path,
            cost_usd=outcome.cost_usd,
            cost_credits=outcome.cost_credits,
            served_model=outcome.served_model,
            tip_sha=outcome.tip_sha,
        )
    return CellChange(
        ShadowCellState.CAP_EXCLUDED,
        at,
        reason=_CAP_REASONS[outcome.end].value,
        cost_usd=outcome.cost_usd,
        cost_credits=outcome.cost_credits,
        served_model=outcome.served_model,
        tip_sha=outcome.tip_sha,
    )


# --------------------------------------------------------------------------- #
# Production's outcome, as a settle reads it                                   #
# --------------------------------------------------------------------------- #

# Only these advance main with a merge_sha. 'superseded' is replaced by a later
# request and 'conflict'/'blocked' may be retried, so none of them is final.
_LANDING_STATES = frozenset({'done', 'done_wip_recovery'})



def task_is_cancelled(read: TaskRead) -> bool:
    """Whether a live task read says the task was cancelled, so it will not land.

    A run that ends blocked or cancelled says nothing of the kind: such a task
    is routinely re-dispatched and lands. An absent or unreadable record, and
    a missing or unknown status, are False.
    """
    if not isinstance(read, TaskFound):
        return False
    try:
        return TaskStatus(read.task.get('status')) is TaskStatus.CANCELLED
    except ValueError:
        return False


def _required_text(payload: Mapping[str, Any], name: str) -> str:
    value = payload.get(name)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'merge_finalized payload: {name} must be a non-blank str (got {value!r})')
    return value


@dataclass(frozen=True)
class MergeFinalized:
    """The fields of a ``merge_finalized`` payload that a settle reads, parsed once."""

    task_id: str
    state: str
    merge_sha: str | None

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> MergeFinalized:
        sha = payload.get('merge_sha')
        return cls(
            task_id=_required_text(payload, 'task_id'),
            state=_required_text(payload, 'state'),
            merge_sha=sha if isinstance(sha, str) and sha.strip() else None,
        )

    def reference(self) -> ShadowReference | None:
        """The landed reference, or ``None`` when this outcome landed nothing."""
        if self.state in _LANDING_STATES and self.merge_sha is not None:
            return ShadowReference.landed(self.merge_sha)
        return None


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


# --------------------------------------------------------------------------- #
# The coordinator                                                              #
# --------------------------------------------------------------------------- #

_HELD_STATES = frozenset(state for state in ShadowCellState if state.held_by_run)
_LIVE_L0_STATES = _HELD_STATES | {ShadowCellState.AWAITING_REFERENCE}

# The runs a failure streak reads. A cap-excluded run says nothing about the
# candidate, so it neither extends a streak nor breaks one.
_RUN_ENDED_STATES = frozenset({
    ShadowCellState.AWAITING_REFERENCE,
    ShadowCellState.SETTLED,
    ShadowCellState.FAILED,
    ShadowCellState.EXPIRED,
})

_PLAN_SOURCE_BY_SHAPE: Mapping[ShadowShape, PlanSource] = MappingProxyType({
    ShadowShape.IMPLEMENTER: PlanSource.PRODUCTION,
    ShadowShape.ARCHITECT_CONSEQUENCE: PlanSource.CANDIDATE,
})


def _runs_production_plan(shape: ShadowShape) -> bool:
    return _PLAN_SOURCE_BY_SHAPE.get(shape) is PlanSource.PRODUCTION


def metered_spend(cells: Sequence[ShadowCell]) -> float:
    """Real dollars only: a subscription arm's imputed ``cost_usd`` is not spend."""
    return sum(cell.cost_usd for cell in cells if cell.cost_basis is CostBasis.METERED)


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


@dataclass(frozen=True)
class _StormSnapshot:
    """The store's view a storm evaluation reads: the pause row and the window's cells."""

    storm: ShadowStormRecord
    window: tuple[ShadowCell, ...]
    run_ends_newest_first: tuple[ShadowCell, ...]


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
class _OpenSpec:
    """One cell to open: what it shadows, what it runs, and what it is compared against."""

    task: dict
    task_id: str
    shape: ShadowShape
    candidate: EvalConfig
    base_sha: str | None
    incumbent: str
    escalation_id: str | None = None
    parent_cell_id: str | None = None
    plan: dict | None = None
    steward: StewardL0 | None = None


@dataclass(frozen=True)
class ShadowCoordinatorDeps:
    """Every effect boundary of the coordinator.

    ``isolation`` has no default: until the isolation probe lands, a default
    would claim an isolation nobody checked. Nor has ``read_task``, the live
    task record a transition opens cells from and a settle reads a
    cancellation from. Nor has ``read_production_plan``, production's plan
    read at the edge an implementer cell opens on: a default would claim a
    plan source nobody wired. ``steward`` is ``None`` where no steward shape is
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

        Production's plan is read here, inside the workflow's own call, so a
        cell that runs it gets the plan as the edge left it, before production
        writes to it again.
        """
        if self._closing:
            return
        edges = phase_edges(prev, new)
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
        """The merge lane's hook for every settled request. Returns at once; never raises."""
        self._spawn_trigger('shadow-merge-finalized', lambda: self.on_merge_finalized(payload))

    def notify_steward_l0(self, l0: StewardL0) -> None:
        """Production's steward is handing *l0* to its agent: pair it. Returns at once; never raises."""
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

    def _triggered_shapes(self, phase: WorkflowState, entering: bool) -> list[ShadowShape]:
        """The enabled shapes an edge opens, in ShadowShape order; none while shadow eval is off."""
        if not self._config.enabled:
            return []
        enabled = frozenset(self._config.shapes)
        triggered = shapes_triggered_by(phase, entering)
        return [shape for shape in ShadowShape if shape in triggered and shape_enabled(shape, enabled)]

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
        if self._config_refuses(shape, arm):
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
            self._log_unadmitted(shape, candidate)
            return
        await self._open_cell(_OpenSpec(
            task=dict(l0.task),
            task_id=l0.task_id,
            shape=shape,
            candidate=candidate,
            base_sha=base_sha,
            incumbent=l0.production_mode,
            escalation_id=l0.escalation_id,
            steward=l0,
        ))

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

    async def should_open(
        self, task: dict, shape: ShadowShape, candidate: EvalConfig,
    ) -> OpenDecision:
        """Whether a cell for this triple would open now; writes nothing."""
        return decide_open(
            await asyncio.to_thread(self._open_inputs, self._phase_spec(task, shape, candidate)),
        )

    def _phase_spec(
        self,
        task: dict,
        shape: ShadowShape,
        candidate: EvalConfig,
        *,
        parent_cell_id: str | None = None,
        plan: dict | None = None,
    ) -> _OpenSpec:
        """A phase cell: based where production's branch was, against the shape's static incumbent."""
        if shape.subject is not ShadowSubject.PHASE:
            raise ValueError(f'shadow coordinator: {shape.value!r} cells do not shadow a phase')
        return _OpenSpec(
            task=task,
            task_id=_task_id_of(task),
            shape=shape,
            candidate=candidate,
            base_sha=_base_sha_of(task),
            incumbent=self._incumbents[shape],
            parent_cell_id=parent_cell_id,
            plan=plan,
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
        shapes = self._triggered_shapes(phase, entering)
        if not shapes:
            return []
        task_id = _task_id_of(task)
        opened: list[str] = []
        for shape in shapes:
            for name in self._config.candidates:
                cell_id = await self._try_open(
                    task, task_id, shape, name, production_plan=production_plan,
                )
                if cell_id is not None:
                    opened.append(cell_id)
        return opened

    async def _try_open(
        self,
        task: dict,
        task_id: str,
        shape: ShadowShape,
        name: str,
        *,
        production_plan: dict | None,
    ) -> str | None:
        """One (shape, candidate) attempt; a failure here never stops the others."""
        plan = production_plan if _runs_production_plan(shape) else None
        try:
            candidate = await self._resolve(task_id, shape, name)
            if candidate is None:
                return None
            if not shape_admits(shape, candidate.role):
                self._log_unadmitted(shape, candidate)
                return None
            return await self._open_cell(self._phase_spec(task, shape, candidate, plan=plan))
        except Exception:
            logger.exception(
                'shadow coordinator: opening %s/%s for task %s failed', shape.value, name, task_id,
            )
            return None

    def _log_unadmitted(self, shape: ShadowShape, candidate: EvalConfig) -> None:
        """A role mismatch is expected of the shared list, but not of a name listed for the shape itself."""
        if shape is ShadowShape.END_TO_END and candidate.name in self._config.end_to_end_candidates:
            logger.warning(
                'shadow coordinator: %s is listed in end_to_end_candidates but is a %s candidate, '
                'which no %s cell admits, so it opens none',
                candidate.name, candidate.role.value, shape.value,
            )
            return
        logger.debug(
            'shadow coordinator: %s is a %s candidate, so it opens no %s cell',
            candidate.name, candidate.role.value, shape.value,
        )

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

    async def _open_cell(self, spec: _OpenSpec) -> str | None:
        """Decide, then insert, announce and drive the cell; the one open path.

        The snapshot and the insert share one lock, so a concurrent opener
        counts this cell and ``max_concurrent`` is a hard limit. The daily cap
        counts dollars already spent, so the runs in flight can overshoot it
        by their own cost; the budget storm guard then pauses. Once inserted,
        the cell gets its drive even if the announcement is cancelled, unless
        the coordinator is closing. A shape the config refuses is skipped
        before the snapshot's store, host and isolation reads.
        """
        shape, candidate = spec.shape, spec.candidate
        if self._config_refuses(shape, candidate.name):
            await self._emit_skip(
                spec.task_id, shape, candidate.name, ShadowSkipReason.SHAPE_DISABLED,
            )
            return None
        async with self._open_lock:
            inputs = await asyncio.to_thread(self._open_inputs, spec)
            decision = decide_open(inputs)
            if decision.reason is not None:
                await self._emit_skip(inputs.task_id, shape, candidate.name, decision.reason)
                return None
            cell = self._sampled_cell(inputs, spec)
            try:
                await asyncio.to_thread(self._deps.store.insert_shadow_cell, cell)
            except sqlite3.IntegrityError:
                await self._emit_skip(
                    inputs.task_id, shape, candidate.name, ShadowSkipReason.ALREADY_OPEN,
                )
                return None
        try:
            await self._emit(EventType.shadow_cell_opened, cell, host=decision.host.value)
        finally:
            self._spawn(CellRequest(
                cell=cell, task=spec.task, candidate=candidate, plan=spec.plan, steward=spec.steward,
            ))
        return cell.cell_id

    def _config_refuses(self, shape: ShadowShape, candidate: str) -> bool:
        config = self._config
        return _shape_refused(
            shape, candidate,
            enabled=config.enabled,
            enabled_shapes=frozenset(config.shapes),
            end_to_end_candidates=frozenset(config.end_to_end_candidates),
        )

    def _open_inputs(self, spec: _OpenSpec) -> OpenInputs:
        config, store, now = self._config, self._deps.store, self._deps.clock()
        task_id, shape, candidate = spec.task_id, spec.shape, spec.candidate
        storm = store.get_shadow_storm(self.project_id)
        since = storm_window_start(now, storm.resumed_at)
        return OpenInputs(
            task_id=task_id,
            shape=shape,
            candidate=candidate.name,
            stratum=live_stratum(spec.task, project=self.project_id),
            base_sha=spec.base_sha,
            seed=config.seed,
            sample_rate=config.sample_rate_for(candidate.name),
            enabled=config.enabled,
            enabled_shapes=frozenset(config.shapes),
            end_to_end_candidates=frozenset(config.end_to_end_candidates),
            paused=storm.paused,
            already_open=bool(store.find_shadow_cells(self._query(
                task_id=task_id, shape=shape, candidate=candidate.name,
                escalation_id=spec.escalation_id, limit=1,
            ))),
            has_credentials=candidate_has_credentials(candidate),
            isolation_available=self._deps.isolation(),
            credits_exhausted_recently=self._credits_exhausted_since(
                candidate.name, now - CREDIT_WINDOW,
            ),
            spent_usd=metered_spend(store.find_shadow_cells(self._query(opened_since=since))),
            daily_budget_usd=config.daily_budget_usd,
            held_cells=len(store.find_shadow_cells(self._query(states=_HELD_STATES))),
            max_concurrent=config.max_concurrent,
            host=self._host(),
            parent_cell_id=spec.parent_cell_id,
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

    def _sampled_cell(self, inputs: OpenInputs, spec: _OpenSpec) -> ShadowCell:
        now, candidate = self._deps.clock(), spec.candidate
        assert inputs.base_sha is not None  # decide_open opened only with a base sha
        return ShadowCell(
            cell_id=uuid.uuid4().hex,
            parent_cell_id=inputs.parent_cell_id,
            project_id=self.project_id,
            task_id=inputs.task_id,
            shape=inputs.shape,
            candidate=candidate.name,
            incumbent=spec.incumbent,
            stratum=inputs.stratum,
            base_sha=inputs.base_sha,
            plan_source=_PLAN_SOURCE_BY_SHAPE.get(inputs.shape),
            state=ShadowCellState.SAMPLED,
            cost_basis=cost_basis_of(candidate),
            configured_model=candidate.model,
            run_id=self.run_id,
            opened_at=now,
            settle_deadline=now + timedelta(hours=self._config.settle_deadline_hours),
            escalation_id=spec.escalation_id,
        )

    # -- drive --------------------------------------------------------------

    def _spawn(self, request: CellRequest) -> None:
        """Start the cell's drive, the one place a drive is created; none once closing.

        A cell inserted after shutdown has begun therefore starts no work, and
        ``aclose``'s closing sweep writes its successor.
        """
        if self._closing:
            return
        drive = asyncio.create_task(
            self._drive(request), name=f'shadow-cell-{request.cell.cell_id}',
        )
        self._drives.add(drive)
        drive.add_done_callback(self._drives.discard)

    async def _drive(self, request: CellRequest) -> None:
        """Run one cell through its lifecycle; every exit writes the cell's successor.

        Every exit also releases the worktree, if ``prepare`` returned one.
        """
        cell_id = request.cell.cell_id
        worktree: Path | None = None
        try:
            worktree = await self._deps.runner.prepare(request)
            await self._run_prepared(request, worktree)
        except asyncio.CancelledError:
            await self._fail_held(cell_id, CellEndReason.CANCELLED_AT_SHUTDOWN.value)
            raise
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
        """Open consequence leg 2 on the candidate's plan when leg 1 produced one to run."""
        if ShadowShape.ARCHITECT_CONSEQUENCE not in self._config.shapes:
            return
        if outcome.metrics is None or not consequence_leg_warranted(outcome.metrics):
            return
        if leg_one.cell.cost_basis.imputes_dollars:
            logger.warning(
                'shadow cell %s: no consequence leg 2 for a %s-basis architect (%s): leg 2 spends '
                "the incumbent's metered dollars, which that line's cost basis would tag imputed",
                leg_one.cell.cell_id, leg_one.cell.cost_basis.value, leg_one.candidate.name,
            )
            return
        try:
            await self._open_cell(self._phase_spec(
                leg_one.task,
                ShadowShape.ARCHITECT_CONSEQUENCE,
                leg_one.candidate,
                parent_cell_id=leg_one.cell.cell_id,
                plan=outcome.plan,
            ))
        except Exception:
            logger.exception('shadow cell %s: opening consequence leg 2 failed', leg_one.cell.cell_id)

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
        try:
            finalized = MergeFinalized.from_payload(payload)
        except ValueError:
            logger.warning('shadow coordinator: unreadable merge_finalized payload %r', payload)
            return []
        reference = finalized.reference()
        if reference is None:
            return []
        return await self._settle_task(finalized.task_id, reference)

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

        A cell takes a landing recorded since it opened, else none when the
        task's live record is cancelled. The live record is read at most once.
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
        finalized = self._deps.events.latest_merge_finalized(task_id=task_id, cross_run=True)
        if finalized is None:
            return None
        reference = MergeFinalized.from_payload(finalized).reference()
        if reference is None:
            return None
        return _Landing(reference, datetime.fromisoformat(finalized['finished_at']))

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

    async def reconcile_on_start(self) -> list[str]:
        """Fail every held cell whose run is not this one: its run died with its process.

        Uncapped, because every orphan must get its successor (INV-6); each
        start reconciles the previous run, which held at most max_concurrent.
        An awaiting cell is left alone: settle or expire owns it, not its run.
        """
        orphans = await asyncio.to_thread(self._fail_orphans)
        for cell in orphans:
            await self._emit_ended(cell)
        await self._steward_lineages(
            'reclaiming orphaned lineage worktrees', lambda lineages: lineages.reclaim_orphans(),
        )
        await self._evaluate_storm()
        return [cell.cell_id for cell in orphans]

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

    def _fail_orphans(self) -> list[ShadowCell]:
        held = self._deps.store.find_shadow_cells(self._query(states=_HELD_STATES))
        return self._fail_cells(
            [cell for cell in held if cell.run_id != self.run_id],
            CellEndReason.ORPHANED_BY_RESTART,
        )

    def _fail_still_held(self) -> list[ShadowCell]:
        held = self._deps.store.find_shadow_cells(
            self._query(states=_HELD_STATES, run_id=self.run_id),
        )
        return self._fail_cells(held, CellEndReason.CANCELLED_AT_SHUTDOWN)

    def _fail_cells(self, cells: Sequence[ShadowCell], reason: CellEndReason) -> list[ShadowCell]:
        """Fail each cell from the held state it was read in; one that moved on is skipped."""
        change = CellChange(ShadowCellState.FAILED, self._deps.clock(), reason=reason.value)
        failed: list[ShadowCell] = []
        for cell in cells:
            successor = self._deps.store.advance_shadow_cell(
                cell.cell_id, expected=cell.state, change=change,
            )
            if successor is not None:
                failed.append(successor)
        return failed

    # -- storm escape -------------------------------------------------------

    def storm_state(self) -> StormState:
        """The latest pause this coordinator observed or wrote; advisory, never the open gate."""
        return self._storm

    async def resume(self) -> bool:
        """Lift the pause, restarting every storm window now; False when none stood."""
        async with self._storm_lock:
            resumed = await asyncio.to_thread(
                self._deps.store.resume_shadow_storm, self.project_id, self._deps.clock(),
            )
            self._storm = _UNPAUSED
            self._cost_unreadable_streak = 0
        return resumed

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
            spent_usd=metered_spend(snapshot.window),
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
            return _StormSnapshot(storm, (), ())
        since = storm_window_start(self._deps.clock(), storm.resumed_at)
        return _StormSnapshot(
            storm=storm,
            window=tuple(store.find_shadow_cells(self._query(opened_since=since))),
            run_ends_newest_first=tuple(store.find_shadow_cells(self._query(
                states=_RUN_ENDED_STATES,
                opened_since=storm.resumed_at,
                newest_first=True,
                limit=threshold,
            ))),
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
        """Write the durable pause and the advisory state; True only for the call that created it."""
        store = self._deps.store
        created = await asyncio.to_thread(
            store.pause_shadow_storm, self.project_id, trip.cause, trip.detail, self._deps.clock(),
        )
        if not created:
            self._storm = StormState.of(
                await asyncio.to_thread(store.get_shadow_storm, self.project_id),
            )
            return False
        self._storm = StormState(paused=True, cause=trip.cause, detail=trip.detail)
        logger.warning('shadow coordinator: paused on %s: %s', trip.cause.value, trip.detail)
        return True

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
        """Cancel every drive, then fail whatever cell this run still holds (INV-6).

        Closing begins before the first await, so no drive starts after it. A
        cell inserted by a drive cancelled mid-open, such as consequence leg 2,
        gets no drive, and the closing sweep fails it from ``sampled``; so
        does a drive cancelled before its first step, which never wrote its
        own successor. An insert that lands after the sweep, such as one from
        an ``on_phase`` arriving once closing has begun, is left to the next
        start's ``reconcile_on_start``; task 7674 makes that open refuse.

        Triggers are cancelled before drives, so none opens a cell mid-close.
        The steward lineages close last, once no drive holds their worktrees.
        """
        self._closing = True
        await _cancel_and_gather(self._triggers)
        await _cancel_and_gather(self._drives)
        for cell in await asyncio.to_thread(self._fail_still_held):
            await self._emit_ended(cell)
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

    async def _emit_ended(self, cell: ShadowCell) -> None:
        await self._emit(
            EventType.shadow_cell_ended, cell, state=cell.state.value, reason=cell.reason,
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


async def _cancel_and_gather(tasks: Collection[asyncio.Task[None]]) -> None:
    pending = list(tasks)
    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)
