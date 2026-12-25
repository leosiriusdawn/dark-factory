"""When shadow evaluation pauses itself (plans/live-shadow-eval-prd.md decision 10, INV-4).

The pure storm-escape policy: the trailing window, the failure streak, the
same-basis cost-ratio verdict, and the ordered guard walk over a
``StormFacts`` snapshot. The coordinator (``shadow_eval.py::ShadowCoordinator``)
gathers the facts, persists the pause and files the escalation.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum

from orchestrator.run_store import ShadowStormRecord
from orchestrator.shadow_budget import BudgetSpend
from orchestrator.shadow_open_policy import budget_exhausted
from orchestrator.shadow_types import CostBasis, ShadowCellState, ShadowStormCause

__all__ = [
    'COST_UNREADABLE_PAUSE',
    'PRODUCTION_COST_BASIS',
    'TRAILING_WINDOW',
    'CostPair',
    'CostRatioVerdict',
    'RatioSkip',
    'RunEndedCell',
    'StormFacts',
    'StormState',
    'StormTrip',
    'cost_ratio_verdict',
    'evaluate_storm',
    'failure_streak_tripped',
    'storm_window_start',
]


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

    spend: BudgetSpend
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


def _budget_trip(facts: StormFacts) -> str | None:
    spend = facts.spend
    if not budget_exhausted(spend.usd, facts.daily_budget_usd):
        return None
    return (
        f'shadow model spend {spend.usd:.2f} USD reached the daily cap '
        f'{facts.daily_budget_usd:.2f} USD: {spend.describe()}'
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
