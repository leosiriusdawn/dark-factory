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
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from orchestrator.evals.landed_test_report import (
    LandedTestLine,
    StoredRecords,
    build_landed_test_report,
    headline_shares,
    read_arm_records,
)
from orchestrator.evals.paired_stats import PairedDifference, RatioOfSums, bootstrap_ratio_of_sums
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
from orchestrator.evals.shadow_figures import NO_FIGURE, SECONDS_PER_MINUTE, dollar_figure
from orchestrator.evals.shadow_judge_records import JudgeName
from orchestrator.evals.shadow_judge_report import JudgingLine, build_judging_report
from orchestrator.evals.table_render import render_fixed_table

__all__ = [
    'ADOPTION_CONFIDENCE',
    'ALL_IN_TABLE_HEADER',
    'ALL_IN_TITLE',
    'NO_CONTROL',
    'AllInLine',
    'AllInPricing',
    'AllInReport',
    'BasisFigure',
    'build_all_in',
    'render_all_in',
]

ADOPTION_CONFIDENCE = 0.90
NO_CONTROL = 'no control arm (shadow_eval.control)'
ALL_IN_TITLE = (
    'all-in cost per finished task: each candidate against the control (shadow_eval.control), '
    'over the tasks both scored'
)
ALL_IN_TABLE_HEADER = 'per arm: plan basis, then list basis, then what sits beside them; active time last'
_COLUMNS = (
    'candidate', 'control', 'tasks', 'not shared', 'unmeasured',
    'plan $/finished cand', 'plan $/finished ctl', 'plan ratio [90% CI]', 'plan below 1',
    'list $/finished cand', 'list $/finished ctl', 'list ratio [90% CI]', 'list below 1',
    'opus win (n)', 'sol win (n)', 'landed cand unmod/adapt/np/fail', 'landed ctl unmod/adapt/np/fail',
    'active min/finished',
)
_UNPRICED = 'unpriced'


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

    def to_dict(self, *, arm_imputed: bool, control_imputed: bool) -> dict[str, Any]:
        ratio = self.ratio
        return {
            'basis': self.basis.value,
            'arm_usd_per_finished_task': self.arm_per_task,
            'control_usd_per_finished_task': self.control_per_task,
            'arm_usd_imputed': arm_imputed,
            'control_usd_imputed': control_imputed,
            'ratio': None if ratio is None else {
                'n': ratio.n, 'ratio': ratio.ratio, 'ci90_low': ratio.ci_low, 'ci90_high': ratio.ci_high,
                'undefined_resamples': ratio.undefined_resamples,
            },
            'interval_below_one': self.interval_below_one,
            'unpriced': self.unpriced,
            'partial': self.partial,
        }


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
    judging: JudgingLine | None = None
    """The blind side-by-side judging of this arm against the control (task 11771); None when none is stored."""
    landed: LandedTestLine | None = None
    """Production's landed tests on this arm and the control, over this line's tasks (task 11772)."""
    judging_unreadable: tuple[str, ...] = ()
    """This line's cells whose stored judgement could not be read, so *judging* leaves them out."""
    landed_unreadable: tuple[str, ...] = ()
    """This line's cells whose stored landed-test record could not be read, so *landed* leaves them out."""

    def basis(self, basis: PriceBasis) -> BasisFigure:
        return self.plan_basis if basis is PriceBasis.PLAN else self.list_basis

    def imputed(self, basis: PriceBasis) -> tuple[bool, bool]:
        """Whether the arm's and the control's dollars on *basis* are imputed: list dollars of a credit-billed arm are."""
        if basis is PriceBasis.PLAN:
            return False, False
        control = self.arm if self.control is None else self.control
        return self.arm.cost_basis.imputes_dollars, control.cost_basis.imputes_dollars

    def to_dict(self) -> dict[str, Any]:
        return {
            'arm': self.arm.to_dict(),
            'control': None if self.control is None else self.control.to_dict(),
            'tasks': list(self.tasks),
            'not_shared': self.not_shared,
            'unmeasured': list(self.unmeasured),
            **{
                basis.value: self.basis(basis).to_dict(
                    arm_imputed=self.imputed(basis)[0], control_imputed=self.imputed(basis)[1],
                )
                for basis in PriceBasis
            },
            'active_minutes': self.active_minutes,
            'judging': None if self.judging is None else self.judging.to_dict(),
            'judging_unreadable': list(self.judging_unreadable),
            'landed': None if self.landed is None else self.landed.to_dict(),
            'landed_unreadable': list(self.landed_unreadable),
        }


@dataclass(frozen=True)
class AllInReport:
    control: str | None
    no_control: str | None
    lines: tuple[AllInLine, ...]
    control_lines: tuple[AllInLine, ...]
    pricing: AllInPricing

    def to_dict(self) -> dict[str, Any]:
        return {
            'control': self.control,
            'no_control': self.no_control,
            'confidence': ADOPTION_CONFIDENCE,
            'price_sheet': _sheet_dict(self.pricing),
            'lines': [line.to_dict() for line in self.lines],
            'control_lines': [line.to_dict() for line in self.control_lines],
        }


def _sheet_dict(pricing: AllInPricing) -> dict[str, Any]:
    sheet = pricing.sheet
    if isinstance(sheet, MissingPriceSheet):
        return {
            'path': str(pricing.path), 'read': False, 'missing_reason': sheet.reason,
            'escalation_charge_usd': None, 'level_two_share': None, 'verify_usd_per_hour': None,
        }
    share = sheet.level_two_share
    return {
        'path': str(pricing.path), 'read': True, 'missing_reason': None,
        'escalation_charge_usd': sheet.escalation_charge_usd,
        'level_two_share': {
            'share': share.share, 'window_from': share.window_from.isoformat(),
            'window_before': share.window_before.isoformat(), 'failed_runs': share.failed_runs,
            'method': share.method,
        },
        'verify_usd_per_hour': sheet.verify_usd_per_hour,
    }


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
    landed = read_arm_records(shape_cells.cells)
    return AllInReport(
        control=control,
        no_control=no_control,
        lines=tuple(
            _beside(
                _line(arm, scored[arm], against, scored[against], tasks_by_arm[arm], pricing),
                shape_cells, landed,
            )
            for arm in others for against in controls
        ),
        control_lines=tuple(
            _control_line(arm, scored[arm], tasks_by_arm[arm], pricing) for arm in controls
        ),
        pricing=pricing,
    )


def _beside(line: AllInLine, shape_cells: ShapeCells, landed: StoredRecords) -> AllInLine:
    """*line* with the judging and landed-test figures of its arm against the control, over the line's tasks.

    Both read the same population, the line's own cells on its measured tasks,
    and each names the cells whose record could not be read rather than
    shrinking silently. *landed* is every record of the shape, read once per report.
    """
    control = line.control
    assert control is not None
    tasks = set(line.tasks)
    arm_cells, control_cells = (
        {
            cell.cell_id for cell in shape_cells.cells
            if cell.task_id in tasks and ArmKey(cell.candidate, cell.cost_basis) == key
        }
        for key in (line.arm, control)
    )
    cells = arm_cells | control_cells
    judged = [
        record for record in shape_cells.judgements.records
        if record.candidate_cell_id in arm_cells and record.control_cell_id in control_cells
    ]
    judging = [
        item for item in build_judging_report(judged).lines
        if (item.candidate, item.control) == (line.arm.candidate, control.candidate)
    ]
    landed_lines = build_landed_test_report(
        [record for record in landed.records if record.cell_id in cells], control=control.candidate,
    ).lines
    return replace(
        line,
        judging=judging[0] if judging else None,
        landed=next((item for item in landed_lines if item.candidate == line.arm.candidate), None),
        judging_unreadable=tuple(sorted(
            arm.cell_id for arm in shape_cells.judgements.unreadable if arm.cell_id in cells
        )),
        landed_unreadable=tuple(sorted(gap.cell_id for gap in landed.unreadable if gap.cell_id in cells)),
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


def render_all_in(report: AllInReport) -> list[str]:
    """The section: its title, the terms it used, and one row per arm, the control's first."""
    if report.no_control is not None:
        return [ALL_IN_TITLE, report.no_control]
    rows = [_row(line) for line in (*report.control_lines, *report.lines)]
    return [
        ALL_IN_TITLE,
        *_terms(report.pricing),
        *render_fixed_table(_COLUMNS, rows, header=ALL_IN_TABLE_HEADER),
    ]


def _terms(pricing: AllInPricing) -> list[str]:
    method = (
        "a task is finished by the arm's own usable pass or by the fallback: the control's all-in "
        'cost on that task plus the expected escalation charge; ratio = candidate over control, '
        f'{ADOPTION_CONFIDENCE:.0%} bootstrap interval over tasks'
    )
    sheet = pricing.sheet
    if isinstance(sheet, MissingPriceSheet):
        return [
            f'plan basis unavailable: {sheet.reason}',
            'list basis partial: model spend plus fallback; verify and escalation terms excluded, '
            'because no price sheet was read',
            method,
        ]
    share = sheet.level_two_share
    return [
        f'price sheet: {pricing.path}',
        f'escalation charge {dollar_figure(sheet.escalation_charge_usd, imputed=False)} x '
        f'level-2 share {share.share:.2f} ({share.window_from} to {share.window_before}, '
        f'n={share.failed_runs}); verify {dollar_figure(sheet.verify_usd_per_hour, imputed=False)}/hour',
        method,
    ]


def _row(line: AllInLine) -> dict[str, str]:
    row = {
        'candidate': line.arm.label,
        'control': NO_FIGURE if line.control is None else line.control.label,
        'tasks': str(len(line.tasks)),
        'not shared': str(line.not_shared),
        'unmeasured': str(len(line.unmeasured)),
    }
    for basis in PriceBasis:
        row.update(_basis_cells(basis, line.basis(basis), *line.imputed(basis)))
    row.update(_judging_cells(line.judging, line.judging_unreadable))
    landed_mark = _unreadable_mark(line.landed_unreadable)
    row['landed cand unmod/adapt/np/fail'] = (
        NO_FIGURE if line.landed is None else headline_shares(line.landed.arm)
    ) + landed_mark
    row['landed ctl unmod/adapt/np/fail'] = (
        NO_FIGURE if line.landed is None else headline_shares(line.landed.control)
    ) + landed_mark
    row['active min/finished'] = NO_FIGURE if line.active_minutes is None else f'{line.active_minutes:.1f}'
    return row


def _basis_cells(
    basis: PriceBasis, figure: BasisFigure, arm_imputed: bool, control_imputed: bool,
) -> dict[str, str]:
    prefix = basis.value
    keys = (
        f'{prefix} $/finished cand', f'{prefix} $/finished ctl',
        f'{prefix} ratio [90% CI]', f'{prefix} below 1',
    )
    if figure.unpriced is not None:
        return dict(zip(keys, (f'{_UNPRICED}: {figure.unpriced}', _UNPRICED, _UNPRICED, _UNPRICED), strict=True))
    return dict(zip(keys, (
        _dollars(figure.arm_per_task, arm_imputed),
        _dollars(figure.control_per_task, control_imputed),
        _ratio(figure.ratio),
        {None: NO_FIGURE, True: 'yes', False: 'no'}[figure.interval_below_one],
    ), strict=True))


def _dollars(usd: float | None, imputed: bool) -> str:
    return NO_FIGURE if usd is None else dollar_figure(usd, imputed=imputed)


def _ratio(ratio: RatioOfSums | None) -> str:
    if ratio is None or ratio.ratio is None:
        return NO_FIGURE
    if ratio.ci_low is None or ratio.ci_high is None:
        return f'{ratio.ratio:.2f}'
    return f'{ratio.ratio:.2f} [{ratio.ci_low:.2f}, {ratio.ci_high:.2f}]'


def _judging_cells(judging: JudgingLine | None, unreadable: Sequence[str]) -> dict[str, str]:
    mark = _unreadable_mark(unreadable)
    return {
        f'{judge.value} win (n)': _win_rate(None if judging is None else judging.tallies[judge].win_rate) + mark
        for judge in (JudgeName.OPUS, JudgeName.SOL)
    }


def _unreadable_mark(unreadable: Sequence[str]) -> str:
    """A figure's suffix when some of its records could not be read; the machine form names the cells."""
    return f' [{len(unreadable)} unreadable]' if unreadable else ''


def _win_rate(rate: PairedDifference | None) -> str:
    if rate is None or rate.mean is None:
        return NO_FIGURE
    return f'{rate.mean:.2f} (n={rate.n})'
