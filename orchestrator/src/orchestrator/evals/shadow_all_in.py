"""All-in dollars per finished task: each candidate against the control, on the plan and list bases.

Contract: plans/live-shadow-eval-prd.md C5, "All-in cost per finished task
(task 11779)". Over the tasks a candidate and the control both scored
(``shadow_arms.scored_by_arm``, the headline's population), every task counts
once: it is finished by the arm's own usable pass or by the fallback, which
charges the control's all-in cost on that task plus the expected escalation
charge. The ratio of the candidate's summed all-in to the control's carries a
90% percentile-bootstrap interval over tasks. The view states facts and makes
no adopt decision.

What one cell cost on one basis is ``shadow_cell_pricing.price_cell``'s; the
sheet's terms are ``price_sheet``'s. Without a sheet the plan basis is
unavailable, and the list basis is model spend plus fallback only, flagged
partial, because the verify price, escalation charge and level-2 share are
sheet fields.
"""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from orchestrator.evals.paired_stats import RatioOfSums, bootstrap_ratio_of_sums
from orchestrator.evals.price_sheet import MissingPriceSheet, PriceSheet
from orchestrator.evals.shadow_arms import ArmKey, scored_by_arm
from orchestrator.evals.shadow_cell_pricing import (
    CellPrice,
    PriceBasis,
    Priced,
    PurchaseRules,
    Unmeasured,
    Unpriced,
    price_cell,
)
from orchestrator.evals.shadow_cell_readings import ScoredCell, ShapeCells
from orchestrator.evals.shadow_figures import SECONDS_PER_MINUTE

__all__ = [
    'ADOPTION_CONFIDENCE',
    'NO_CONTROL',
    'AllInLine',
    'AllInPricing',
    'AllInReport',
    'BasisFigure',
    'build_all_in',
]

ADOPTION_CONFIDENCE = 0.90
NO_CONTROL = 'no control arm (shadow_eval.control)'


@dataclass(frozen=True)
class AllInPricing:
    """The sheet read for this report (or why none was), where it was looked for, and the purchase rules."""

    sheet: PriceSheet | MissingPriceSheet
    rules: PurchaseRules
    path: Path

    @property
    def escalation_usd(self) -> float:
        """The expected escalation charge of one implementer failure: E x s; zero without a sheet."""
        if isinstance(self.sheet, MissingPriceSheet):
            return 0.0
        return self.sheet.escalation_charge_usd * self.sheet.level_two_share.share


@dataclass(frozen=True)
class BasisFigure:
    """One line's figures on one basis; *unpriced* is why there are none.

    *partial* marks a list basis read without a sheet: model spend plus
    fallback, without the verify and escalation terms.
    """

    basis: PriceBasis
    arm_per_task: float | None
    control_per_task: float | None
    ratio: RatioOfSums | None
    unpriced: str | None
    partial: bool

    @property
    def interval_below_one(self) -> bool | None:
        """Whether the whole interval of the ratio lies below 1; None without an interval."""
        if self.ratio is None or self.ratio.ci_high is None:
            return None
        return self.ratio.ci_high < 1


@dataclass(frozen=True)
class AllInLine:
    """One arm's all-in figures; *control* is None on the control's own line."""

    arm: ArmKey
    control: ArmKey | None
    tasks: tuple[str, ...]
    not_shared: int
    unmeasured: tuple[str, ...]
    plan_basis: BasisFigure
    list_basis: BasisFigure
    active_minutes: float | None

    def basis(self, basis: PriceBasis) -> BasisFigure:
        return self.plan_basis if basis is PriceBasis.PLAN else self.list_basis


@dataclass(frozen=True)
class AllInReport:
    control: str | None
    no_control: str | None
    lines: tuple[AllInLine, ...]
    control_lines: tuple[AllInLine, ...]
    pricing: AllInPricing


@dataclass(frozen=True)
class _Cell:
    """One scored cell as the measure reads it: its price on each basis, its verdict and its active time."""

    cell_id: str
    prices: Mapping[PriceBasis, CellPrice]
    usable: bool
    active_secs: float | None

    @property
    def unmeasured(self) -> bool:
        return any(isinstance(price, Unmeasured) for price in self.prices.values())


def build_all_in(
    shape_cells: ShapeCells, *, control: str | None, candidate: str | None, pricing: AllInPricing,
) -> AllInReport:
    """Every arm's all-in line against the control, and the control's own; with *candidate*, only its line beside the control's."""
    if control is None:
        return AllInReport(None, NO_CONTROL, (), (), pricing)
    scored = {
        arm: {task: _read(reading, pricing) for task, reading in cells.items()}
        for arm, cells in scored_by_arm(shape_cells).items()
    }
    tasks_by_arm: defaultdict[ArmKey, set[str]] = defaultdict(set)
    for cell in shape_cells.cells:
        tasks_by_arm[ArmKey(cell.candidate, cell.cost_basis)].add(cell.task_id)
    controls = sorted(arm for arm in scored if arm.candidate == control)
    others = sorted(
        arm for arm in scored
        if arm.candidate != control and candidate in (None, arm.candidate)
    )
    no_control = None if controls else f'the control {control} scored no task'
    return AllInReport(
        control=control,
        no_control=no_control,
        lines=tuple(
            _line(arm, scored[arm], against, scored[against], tasks_by_arm[arm], pricing)
            for arm in others for against in controls
        ),
        control_lines=tuple(
            _control_line(arm, scored[arm], tasks_by_arm[arm], pricing) for arm in controls
        ),
        pricing=pricing,
    )


def _read(reading: ScoredCell, pricing: AllInPricing) -> _Cell:
    return _Cell(
        cell_id=reading.cell.cell_id,
        prices={
            basis: price_cell(reading, basis=basis, sheet=pricing.sheet, rules=pricing.rules)
            for basis in PriceBasis
        },
        usable=reading.succeeded,
        active_secs=reading.metrics.active_secs,
    )


def _line(
    arm: ArmKey,
    arm_cells: Mapping[str, _Cell],
    control: ArmKey,
    control_cells: Mapping[str, _Cell],
    arm_tasks: set[str],
    pricing: AllInPricing,
) -> AllInLine:
    shared = sorted(arm_cells.keys() & control_cells.keys())
    pairs = {task: (arm_cells[task], control_cells[task]) for task in shared}
    unmeasured = tuple(
        cell.cell_id for pair in pairs.values() for cell in pair if cell.unmeasured
    )
    measured = tuple(task for task, pair in pairs.items() if not any(c.unmeasured for c in pair))
    figures = {
        basis: _pair_figure(basis, [pairs[task] for task in measured], pricing) for basis in PriceBasis
    }
    return AllInLine(
        arm=arm,
        control=control,
        tasks=measured,
        not_shared=len(arm_tasks - set(shared)),
        unmeasured=unmeasured,
        plan_basis=figures[PriceBasis.PLAN],
        list_basis=figures[PriceBasis.LIST],
        active_minutes=_active_minutes([pairs[task] for task in measured]),
    )


def _control_line(
    arm: ArmKey, cells: Mapping[str, _Cell], arm_tasks: set[str], pricing: AllInPricing,
) -> AllInLine:
    measured = tuple(task for task in sorted(cells) if not cells[task].unmeasured)
    figures = {
        basis: _control_figure(basis, [cells[task] for task in measured], pricing)
        for basis in PriceBasis
    }
    actives = [cells[task].active_secs for task in measured]
    return AllInLine(
        arm=arm,
        control=None,
        tasks=measured,
        not_shared=len(arm_tasks - set(cells)),
        unmeasured=tuple(cells[task].cell_id for task in sorted(cells) if cells[task].unmeasured),
        plan_basis=figures[PriceBasis.PLAN],
        list_basis=figures[PriceBasis.LIST],
        active_minutes=_mean_minutes([
            None if a is None else _control_all_in(a, cells[t].usable, 0.0)
            for a, t in zip(actives, measured, strict=True)
        ]),
    )


def _control_all_in(direct: float, usable: bool, escalation: float) -> float:
    """The control's all-in cost on one task: the base case of the fallback.

    The fallback for a failed cell is the control's all-in cost on the same
    task, which applied to the control itself would never terminate. So a task
    the control failed is charged one more control run plus the expected
    escalation charge, the redo assumed to finish
    (plans/live-shadow-eval-prd.md C5, "All-in cost per finished task").
    """
    return direct if usable else direct + direct + escalation


def _arm_all_in(direct: float, usable: bool, control_all_in: float, escalation: float) -> float:
    """A candidate's all-in cost on one task: its own run, plus on a failure the control's all-in and E x s."""
    return direct if usable else direct + control_all_in + escalation


def _pair_figure(
    basis: PriceBasis, pairs: Sequence[tuple[_Cell, _Cell]], pricing: AllInPricing,
) -> BasisFigure:
    partial = _partial(basis, pricing)
    priced = _priced([cell for pair in pairs for cell in pair], basis)
    if isinstance(priced, Unpriced):
        return BasisFigure(basis, None, None, None, priced.reason, partial)
    escalation = pricing.escalation_usd
    units = []
    for arm, control in pairs:
        control_cost = _control_all_in(priced[control.cell_id], control.usable, escalation)
        units.append((
            _arm_all_in(priced[arm.cell_id], arm.usable, control_cost, escalation), control_cost,
        ))
    ratio = bootstrap_ratio_of_sums(units, confidence=ADOPTION_CONFIDENCE)
    return BasisFigure(
        basis,
        _mean([arm for arm, _ in units]),
        _mean([control for _, control in units]),
        ratio,
        None,
        partial,
    )


def _control_figure(basis: PriceBasis, cells: Sequence[_Cell], pricing: AllInPricing) -> BasisFigure:
    partial = _partial(basis, pricing)
    priced = _priced(cells, basis)
    if isinstance(priced, Unpriced):
        return BasisFigure(basis, None, None, None, priced.reason, partial)
    costs = [
        _control_all_in(priced[cell.cell_id], cell.usable, pricing.escalation_usd) for cell in cells
    ]
    return BasisFigure(basis, _mean(costs), None, None, None, partial)


def _priced(cells: Sequence[_Cell], basis: PriceBasis) -> dict[str, float] | Unpriced:
    """Each cell's dollars on *basis* by cell id, or the first reason one has none."""
    dollars = {}
    for cell in cells:
        price = cell.prices[basis]
        if not isinstance(price, Priced):
            assert isinstance(price, Unpriced), 'unmeasured cells are left out before pricing'
            return price
        dollars[cell.cell_id] = price.usd
    return dollars


def _partial(basis: PriceBasis, pricing: AllInPricing) -> bool:
    return basis is PriceBasis.LIST and isinstance(pricing.sheet, MissingPriceSheet)


def _active_minutes(pairs: Sequence[tuple[_Cell, _Cell]]) -> float | None:
    """Active minutes per finished task under the same fallback rule, with no escalation term."""
    totals: list[float | None] = []
    for arm, control in pairs:
        if arm.active_secs is None or control.active_secs is None:
            totals.append(None)
            continue
        control_time = _control_all_in(control.active_secs, control.usable, 0.0)
        totals.append(_arm_all_in(arm.active_secs, arm.usable, control_time, 0.0))
    return _mean_minutes(totals)


def _mean_minutes(seconds: Sequence[float | None]) -> float | None:
    if any(value is None for value in seconds):
        return None
    mean = _mean([value for value in seconds if value is not None])
    return None if mean is None else mean / SECONDS_PER_MINUTE


def _mean(values: Sequence[float]) -> float | None:
    return math.fsum(values) / len(values) if values else None
