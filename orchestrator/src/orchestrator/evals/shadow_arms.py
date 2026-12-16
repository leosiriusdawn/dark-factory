"""One shape's arms compared with each other over the tasks they share.

Contract: plans/live-shadow-eval-prd.md C5 and its 2026-11-25 amendment. An
arm is a (candidate, cost_basis); two arms share a task when both have a
SCORED cell on it — settled, readable and decided, whatever its
reference_kind, because C4 scores gates and review without production. When
``shadow_eval.control`` names an arm, every other arm is compared against it
and those comparisons are the headline; every other pair appears once, in
name order, as the first name minus the second.

Pure over its inputs: every read happened in ``read_shape_cells``.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from itertools import combinations
from typing import Any

from orchestrator.evals.paired_stats import (
    PairedDifference,
    RatioDifference,
    bootstrap_mean_ci,
    bootstrap_ratio_difference,
)
from orchestrator.evals.shadow_cell_readings import ScoredCell, ShapeCells, shape_rule
from orchestrator.evals.shadow_report import (
    CostPerOutcome,
    cost_figure,
    cost_per_outcome,
    credits_figure,
    difference_figure,
    dollar_figure,
    is_underpowered,
    variance_figure,
)
from orchestrator.evals.table_render import render_fixed_table
from orchestrator.shadow_types import CostBasis, ShadowShape

__all__ = [
    'ArmComparison',
    'ArmKey',
    'ArmTag',
    'compare_arms',
    'render_arm_pairs',
    'render_headline',
]

HEADLINE_TITLE = 'headline: each arm against the control (shadow_eval.control), over the tasks both scored'
ARM_PAIRS_TITLE = 'arm against arm: every other pair once, first name minus second, over the tasks both scored'
_COLUMNS = (
    'shape', 'arm', 'against', 'shared', 'Δ [95% CI]', 'var', '$/outcome Δ [95% CI]',
    '$/outcome arm', '$/outcome against', 'credits/outcome arm', 'credits/outcome against',
    'active min Δ', 'waited min Δ', 'tags',
)
_NO_FIGURE = '-'
_SECONDS_PER_MINUTE = 60.0


class ArmTag(StrEnum):
    HEADLINE = 'HEADLINE'
    UNDERPOWERED = 'UNDERPOWERED'


@dataclass(frozen=True, order=True)
class ArmKey:
    candidate: str
    cost_basis: CostBasis

    @property
    def label(self) -> str:
        """The candidate, with its basis named when it is not metered."""
        if self.cost_basis is CostBasis.METERED:
            return self.candidate
        return f'{self.candidate} ({self.cost_basis.value})'

    def to_dict(self) -> dict[str, Any]:
        return {'candidate': self.candidate, 'cost_basis': self.cost_basis.value}


@dataclass(frozen=True)
class ArmComparison:
    """*arm* minus *against* over the tasks both scored: outcome, cost per outcome and time."""

    shape: ShadowShape
    arm: ArmKey
    against: ArmKey
    outcome: PairedDifference
    cost: RatioDifference
    """USD per outcome, arm minus against, as a ratio of sums bootstrapped over the shared tasks."""
    arm_cost: CostPerOutcome
    against_cost: CostPerOutcome
    active: PairedDifference
    """Active seconds, arm minus against, over the shared tasks where both recorded it."""
    waited: PairedDifference
    headline: bool
    n_min: int

    @property
    def shared(self) -> int:
        return self.outcome.n

    @property
    def usd_imputed(self) -> bool:
        return self.arm.cost_basis.imputes_dollars or self.against.cost_basis.imputes_dollars

    @property
    def tags(self) -> tuple[ArmTag, ...]:
        flagged = (
            (ArmTag.HEADLINE, self.headline),
            (ArmTag.UNDERPOWERED, is_underpowered(self.shared, self.n_min)),
        )
        return tuple(tag for tag, raised in flagged if raised)

    def to_dict(self) -> dict[str, Any]:
        return {
            'shape': self.shape.value,
            'outcome_name': shape_rule(self.shape).outcome_name,
            'arm': self.arm.to_dict(),
            'against': self.against.to_dict(),
            'shared': self.shared,
            'headline': self.headline,
            'outcome': _difference_dict(self.outcome),
            'cost_difference': {
                'n': self.cost.n,
                'usd_difference': self.cost.difference,
                'ci95_low': self.cost.ci_low,
                'ci95_high': self.cost.ci_high,
                'undefined_resamples': self.cost.undefined_resamples,
                'usd_imputed': self.usd_imputed,
            },
            'arm_cost': self.arm_cost.to_dict(),
            'against_cost': self.against_cost.to_dict(),
            'active_secs_difference': _difference_dict(self.active),
            'waited_secs_difference': _difference_dict(self.waited),
            'tags': [tag.value for tag in self.tags],
        }


def _difference_dict(difference: PairedDifference) -> dict[str, Any]:
    return {
        'n': difference.n,
        'mean_difference': difference.mean,
        'ci95_low': difference.ci_low,
        'ci95_high': difference.ci_high,
        'variance': difference.variance,
    }


def compare_arms(
    shape_cells: ShapeCells, *, control: str | None, n_min: int, candidate: str | None = None,
) -> tuple[ArmComparison, ...]:
    """Every pair of *shape_cells*' arms, the control's first; with *candidate*, only its own."""
    scored = _scored_by_arm(shape_cells)
    controls = sorted(arm for arm in scored if arm.candidate == control)
    others = sorted(arm for arm in scored if arm.candidate != control)
    pairs = [
        *((arm, against, True) for arm in others for against in controls),
        *((first, second, False) for first, second in combinations(sorted(scored), 2)
          if not (first in controls) ^ (second in controls)),
    ]
    return tuple(
        _compare(shape_cells.shape, scored[arm], scored[against], arm, against, headline, n_min)
        for arm, against, headline in pairs
        if candidate is None or candidate in (arm.candidate, against.candidate)
    )


def _scored_by_arm(shape_cells: ShapeCells) -> dict[ArmKey, dict[str, ScoredCell]]:
    """Each arm's decided, readable settled cells by task id."""
    scored: defaultdict[ArmKey, dict[str, ScoredCell]] = defaultdict(dict)
    for reading in shape_cells.readings.values():
        if isinstance(reading, ScoredCell) and not reading.undecided:
            cell = reading.cell
            scored[ArmKey(cell.candidate, cell.cost_basis)][cell.task_id] = reading
    return dict(scored)


def _compare(
    shape: ShadowShape,
    arm_cells: Mapping[str, ScoredCell],
    against_cells: Mapping[str, ScoredCell],
    arm: ArmKey,
    against: ArmKey,
    headline: bool,
    n_min: int,
) -> ArmComparison:
    shared = sorted(arm_cells.keys() & against_cells.keys())
    pairs = [(arm_cells[task], against_cells[task]) for task in shared]
    return ArmComparison(
        shape=shape,
        arm=arm,
        against=against,
        outcome=bootstrap_mean_ci([float(a.succeeded) - float(b.succeeded) for a, b in pairs]),
        cost=bootstrap_ratio_difference([
            (a.cell.cost_usd, float(a.succeeded), b.cell.cost_usd, float(b.succeeded))
            for a, b in pairs
        ]),
        arm_cost=_arm_cost(arm.cost_basis, (a for a, _ in pairs)),
        against_cost=_arm_cost(against.cost_basis, (b for _, b in pairs)),
        active=_time_difference(pairs, lambda r: r.metrics.active_secs),
        waited=_time_difference(pairs, lambda r: r.metrics.waited_secs),
        headline=headline,
        n_min=n_min,
    )


def _arm_cost(basis: CostBasis, cells: Iterable[ScoredCell]) -> CostPerOutcome:
    read = list(cells)
    return cost_per_outcome(
        usd=sum(r.cell.cost_usd for r in read),
        credits=sum(r.cell.cost_credits for r in read) if basis.imputes_dollars else None,
        outcomes=sum(r.succeeded for r in read),
        basis=basis,
    )


def _time_difference(
    pairs: Sequence[tuple[ScoredCell, ScoredCell]], field: Callable[[ScoredCell], float | None],
) -> PairedDifference:
    differences = []
    for a, b in pairs:
        mine, theirs = field(a), field(b)
        if mine is not None and theirs is not None:
            differences.append(mine - theirs)
    return bootstrap_mean_ci(differences)


def render_headline(comparisons: Sequence[ArmComparison]) -> list[str]:
    """The headline comparisons under their title; no lines when there is no control arm."""
    return _section(HEADLINE_TITLE, [c for c in comparisons if c.headline])


def render_arm_pairs(comparisons: Sequence[ArmComparison]) -> list[str]:
    """Every other comparison under its title; no lines when there is none."""
    return _section(ARM_PAIRS_TITLE, [c for c in comparisons if not c.headline])


def _section(title: str, comparisons: Sequence[ArmComparison]) -> list[str]:
    if not comparisons:
        return []
    return render_fixed_table(_COLUMNS, [_row(c) for c in comparisons], header=title)


def _row(comparison: ArmComparison) -> dict[str, str]:
    cells = (
        comparison.shape.value,
        comparison.arm.label,
        comparison.against.label,
        str(comparison.shared),
        difference_figure(comparison.outcome),
        variance_figure(comparison.outcome),
        _cost_difference(comparison),
        cost_figure(comparison.arm_cost),
        cost_figure(comparison.against_cost),
        credits_figure(comparison.arm_cost),
        credits_figure(comparison.against_cost),
        _minutes(comparison.active),
        _minutes(comparison.waited),
        ','.join(tag.value for tag in comparison.tags) or _NO_FIGURE,
    )
    return dict(zip(_COLUMNS, cells, strict=True))


def _cost_difference(comparison: ArmComparison) -> str:
    cost = comparison.cost
    if cost.difference is None:
        return _NO_FIGURE
    interval = None if cost.ci_low is None or cost.ci_high is None else (cost.ci_low, cost.ci_high)
    return dollar_figure(
        cost.difference, imputed=comparison.usd_imputed, signed=True, interval=interval,
    )


def _minutes(difference: PairedDifference) -> str:
    if difference.mean is None:
        return _NO_FIGURE
    return f'{difference.mean / _SECONDS_PER_MINUTE:+.1f} (n={difference.n})'
