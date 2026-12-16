"""The figures every shadow view prints: a side's cost per outcome, and the one wording of each figure.

Contract: plans/live-shadow-eval-prd.md C5. The lines against production
(shadow_report.py), the arm comparisons (shadow_arms.py), the consequence
view (shadow_consequence_view.py) and the steward view
(steward_shadow_report.py) all word their dollars, differences, variances,
abandoned spend and the UNDERPOWERED threshold through this module, so a
figure has one wording and an imputed dollar can never print untagged. It
reads nothing and imports no view.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from orchestrator.evals.paired_stats import PairedDifference, RatioDifference
from orchestrator.evals.shadow_cell_readings import ScoredCell
from orchestrator.shadow_types import CostBasis

__all__ = [
    'NO_FIGURE',
    'SECONDS_PER_MINUTE',
    'CostPerOutcome',
    'abandoned_figure',
    'abandoned_spend',
    'candidate_cost',
    'cost_figure',
    'cost_per_outcome',
    'credits_figure',
    'difference_dict',
    'difference_figure',
    'dollar_figure',
    'is_underpowered',
    'joined_figure',
    'kind_counts_figure',
    'ratio_difference_dict',
    'ratio_dollar_figure',
    'underpowered_wording',
    'variance_figure',
]

NO_FIGURE = '-'
"""What a view prints where a figure does not exist."""
SECONDS_PER_MINUTE = 60.0
_UNMEASURED_FIGURE = 'unmeasured'


@dataclass(frozen=True)
class CostPerOutcome:
    """One side's spend per outcome (usable, or planned on an architect line); its dollars are imputed exactly when its basis says so."""

    usd_per_outcome: float | None
    credits_per_outcome: float | None
    cost_basis: CostBasis

    def __post_init__(self) -> None:
        if self.credits_per_outcome is not None and not self.cost_basis.imputes_dollars:
            raise ValueError(
                f'CostPerOutcome: a {self.cost_basis.value} side meters dollars, never credits '
                f'(got credits_per_outcome={self.credits_per_outcome!r})'
            )

    @property
    def usd_imputed(self) -> bool:
        return self.cost_basis.imputes_dollars

    def to_dict(self) -> dict[str, Any]:
        return {
            'usd_per_outcome': self.usd_per_outcome,
            'usd_imputed': self.usd_imputed,
            'credits_per_outcome': self.credits_per_outcome,
            'cost_basis': self.cost_basis.value,
        }


def cost_per_outcome(
    *, usd: float, credits: float | None, outcomes: float, basis: CostBasis,
) -> CostPerOutcome:
    """The one place a side's spend becomes a cost per outcome, so both columns are one quantity."""
    return CostPerOutcome(
        usd_per_outcome=_per(usd, outcomes),
        credits_per_outcome=None if credits is None else _per(credits, outcomes),
        cost_basis=basis,
    )


def _per(total: float, count: float) -> float | None:
    return total / count if count else None


def candidate_cost(basis: CostBasis, cells: Iterable[ScoredCell]) -> CostPerOutcome:
    """*cells*' spend per usable outcome on *basis*: each row's own spend is the authority (PRD decision 11), never the result JSON's."""
    read = list(cells)
    return cost_per_outcome(
        usd=sum(r.cell.cost_usd for r in read),
        credits=sum(r.cell.cost_credits for r in read) if basis.imputes_dollars else None,
        outcomes=sum(r.succeeded for r in read),
        basis=basis,
    )


def abandoned_spend(spends: Iterable[float | None]) -> float | None:
    """The summed abandoned spend, None when any attempt's was not measured."""
    total = 0.0
    for spend in spends:
        if spend is None:
            return None
        total += spend
    return total


def is_underpowered(n: int, n_min: int) -> bool:
    """Whether *n* pairs fall short of *n_min*: the one home of the UNDERPOWERED threshold."""
    return n < n_min


def underpowered_wording(n_min: int) -> str:
    """How every shadow report words its UNDERPOWERED threshold."""
    return (
        f'n_min {n_min}: a line with fewer pairs is UNDERPOWERED '
        f'(provisional, PRD open question 2; not a power calculation)'
    )


def difference_figure(primary: PairedDifference) -> str:
    if primary.mean is None:
        return NO_FIGURE
    if primary.ci_low is None or primary.ci_high is None:
        return f'{primary.mean:+.3f}'
    return f'{primary.mean:+.3f} [{primary.ci_low:+.3f}, {primary.ci_high:+.3f}]'


def variance_figure(primary: PairedDifference) -> str:
    return NO_FIGURE if primary.variance is None else f'{primary.variance:.3f}'


def difference_dict(difference: PairedDifference) -> dict[str, Any]:
    """The machine form of a paired difference, as every shadow view carries it."""
    return {
        'n': difference.n,
        'mean_difference': difference.mean,
        'ci95_low': difference.ci_low,
        'ci95_high': difference.ci_high,
        'variance': difference.variance,
    }


def cost_figure(cost: CostPerOutcome) -> str:
    if cost.usd_per_outcome is None:
        return NO_FIGURE
    return dollar_figure(cost.usd_per_outcome, imputed=cost.usd_imputed)


def credits_figure(cost: CostPerOutcome) -> str:
    return NO_FIGURE if cost.credits_per_outcome is None else f'{cost.credits_per_outcome:.2f}'


def dollar_figure(
    usd: float,
    *,
    imputed: bool,
    signed: bool = False,
    interval: tuple[float, float] | None = None,
) -> str:
    """The only formatter of a dollar figure, so an imputed one can never print untagged.

    *signed* prints a difference with its sign; *interval* appends its bounds.
    """
    spec = '+.2f' if signed else '.2f'
    figure = format(usd, spec)
    if interval is not None:
        figure = f'{figure} [{format(interval[0], spec)}, {format(interval[1], spec)}]'
    return f'{figure} [imputed]' if imputed else figure


def ratio_dollar_figure(cost: RatioDifference, *, imputed: bool) -> str:
    """A dollar ratio-of-sums difference with its interval, through the one dollar formatter."""
    if cost.difference is None:
        return NO_FIGURE
    interval = None if cost.ci_low is None or cost.ci_high is None else (cost.ci_low, cost.ci_high)
    return dollar_figure(cost.difference, imputed=imputed, signed=True, interval=interval)


def ratio_difference_dict(cost: RatioDifference, *, usd_imputed: bool) -> dict[str, Any]:
    """The machine form of a dollar ratio-of-sums difference."""
    return {
        'n': cost.n,
        'usd_difference': cost.difference,
        'ci95_low': cost.ci_low,
        'ci95_high': cost.ci_high,
        'undefined_resamples': cost.undefined_resamples,
        'usd_imputed': usd_imputed,
    }


def abandoned_figure(*, abandoned: bool, usd: float | None, imputed: bool) -> str:
    """The one wording of abandoned spend: '-' when nothing was abandoned, 'unmeasured' while any of it is unknown."""
    if not abandoned:
        return NO_FIGURE
    if usd is None:
        return _UNMEASURED_FIGURE
    return dollar_figure(usd, imputed=imputed)


def kind_counts_figure(counts: Iterable[tuple[str, int]]) -> str:
    """A terminal_kind split as kind:count pairs, '-' when empty."""
    return joined_figure(f'{kind}:{count}' for kind, count in counts)


def joined_figure(items: Iterable[str]) -> str:
    """*items* comma-joined, NO_FIGURE when there are none."""
    return ','.join(items) or NO_FIGURE
