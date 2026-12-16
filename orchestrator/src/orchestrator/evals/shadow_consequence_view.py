"""The architect-consequence comparison of two candidate architects: the view the Fable-as-architect gate reads.

Contract: plans/live-shadow-eval-prd.md C5 and θ2's consequence view (task
5394 is the gate that reads it). The same incumbent implementer runs each
candidate's plan (leg 2), so the arms differ only in the plan. Over the tasks
where both arms scored a leg 2 — settled, readable and decided, whatever its
reference — the view pairs usable, tests_pass, review_blocking_issues,
iterations, leg-2 cost and chain cost (leg 1 + leg 2), arm minus against.

Leg-2 deltas are survivor-biased toward a candidate that declines hard tasks,
so two figures keep the declines in view (INV-11): each arm's cost per usable
outcome is ALL-IN, charging every leg-1 attempt, declines and ended cells
included, to the usable leg-2 outcomes it bought; and the leg-1 decline split
is printed beside the deltas. Abandoned spend (task 11773) sits beside the
all-in cost, never inside it.

Leg 2 is joined to leg 1 by ``parent_cell_id``, a column, never a cell-id
prefix. A pair's chain cost needs both of its leg-1 cells in the window, so
the chain rows carry their own n. Candidates are opaque strings from the caller.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

from orchestrator.evals.paired_stats import (
    PairedDifference,
    RatioDifference,
    bootstrap_mean_ci,
    bootstrap_ratio_difference,
)
from orchestrator.evals.shadow_cell_readings import (
    CellWindow,
    MissingResult,
    ScoredCell,
    ShapeCells,
    UnsettledEnd,
    read_shape_cells,
    unsettled_end,
)
from orchestrator.evals.shadow_report import (
    CostPerOutcome,
    RunsDbMissingError,
    abandoned_figure,
    abandoned_spend,
    cost_figure,
    cost_per_outcome,
    credits_figure,
    difference_dict,
    difference_figure,
    dollar_figure,
    is_underpowered,
    kind_counts_figure,
    ratio_difference_dict,
    ratio_dollar_figure,
    underpowered_wording,
    variance_figure,
)
from orchestrator.evals.table_render import render_fixed_table
from orchestrator.run_store import RunStore, ShadowCell
from orchestrator.shadow_types import CostBasis, ReferenceKind, ShadowCellState, ShadowShape

__all__ = [
    'ArmChain',
    'ConsequenceView',
    'LegOneSplit',
    'LegTwoCounts',
    'OutcomeDelta',
    'ViewTag',
    'read_consequence_view',
    'render_consequence_view',
]

DELTAS_TITLE = 'leg-2 deltas, arm minus against, over the tasks both arms scored'
ARMS_TITLE = (
    'per arm: all-in cost per usable (every leg-1 attempt, declines included, plus leg 2), '
    'abandoned spend beside it, the leg-1 decline split and the counts'
)
_DELTA_COLUMNS: tuple[str, ...] = ('outcome', 'Δ [95% CI]', 'var', 'n')
_CHAIN_COST_ROW = 'chain $/usable'
_FIGURE_COLUMN = 'figure'
_NO_FIGURE = '-'
_KIND = 'consequence_view'


class ViewTag(StrEnum):
    UNDERPOWERED = 'UNDERPOWERED'


@dataclass(frozen=True)
class LegOneSplit:
    """An arm's leg-1 population: the terminal_kind split of its settled cells, and how the rest ended."""

    terminal_kinds: tuple[tuple[str, int], ...]
    cap_excluded: int
    stuck: int
    expired: int
    failed: int
    lost_to_restarts: int
    rerun: int

    def to_dict(self) -> dict[str, Any]:
        return {
            'terminal_kinds': dict(self.terminal_kinds),
            'cap_excluded': self.cap_excluded,
            'stuck': self.stuck,
            'expired': self.expired,
            'failed': self.failed,
            'lost_to_restarts': self.lost_to_restarts,
            'rerun': self.rerun,
        }


@dataclass(frozen=True)
class LegTwoCounts:
    """An arm's leg-2 cells that did not score cleanly, by why, and the re-run count."""

    cap_excluded: int
    stuck: int
    expired: int
    failed: int
    lost_to_restarts: int
    rerun: int
    unreferenced: int
    """Settled against no production landing (reference_kind none); such a cell still pairs."""
    unreviewed: int
    in_flight: int

    def to_dict(self) -> dict[str, Any]:
        return {
            'cap_excluded': self.cap_excluded,
            'stuck': self.stuck,
            'expired': self.expired,
            'failed': self.failed,
            'lost_to_restarts': self.lost_to_restarts,
            'rerun': self.rerun,
            'unreferenced': self.unreferenced,
            'unreviewed': self.unreviewed,
            'in_flight': self.in_flight,
        }


@dataclass(frozen=True)
class ArmChain:
    """One candidate architect's whole consequence population: its all-in cost, abandoned spend and counts."""

    candidate: str
    cost: CostPerOutcome
    """All-in: every leg-1 and leg-2 cell's spend over the usable leg-2 outcomes, on the leg-1 basis."""
    usable: int
    leg_one_cost_usd: float
    leg_two_cost_usd: float
    abandoned: bool
    """Whether any attempt of either leg was abandoned: a re-run, or a cell lost to restarts."""
    abandoned_cost_usd: float | None
    abandoned_cost_credits: float | None
    leg_one: LegOneSplit
    leg_two: LegTwoCounts

    def to_dict(self) -> dict[str, Any]:
        return {
            'candidate': self.candidate,
            'cost_per_usable': self.cost.to_dict(),
            'usable': self.usable,
            'leg_one_cost_usd': self.leg_one_cost_usd,
            'leg_two_cost_usd': self.leg_two_cost_usd,
            'abandoned': self.abandoned,
            'abandoned_cost_usd': self.abandoned_cost_usd,
            'abandoned_cost_credits': self.abandoned_cost_credits,
            'leg_one': self.leg_one.to_dict(),
            'leg_two': self.leg_two.to_dict(),
        }


@dataclass(frozen=True)
class OutcomeDelta:
    """One leg-2 outcome's paired difference, arm minus against; ``usd`` when it is a dollar figure."""

    name: str
    difference: PairedDifference
    usd: bool

    def to_dict(self) -> dict[str, Any]:
        return {'name': self.name, 'usd': self.usd, **difference_dict(self.difference)}


@dataclass(frozen=True)
class ConsequenceView:
    """*arm* against *against* on the architect-consequence shape, with each arm's whole population beside the pairs."""

    project_id: str
    n_min: int
    window: CellWindow | None
    arm: ArmChain
    against: ArmChain
    pairs: int
    deltas: tuple[OutcomeDelta, ...]
    cost_difference: RatioDifference
    """Chain $ per usable, arm minus against, a ratio of sums bootstrapped over the pairs."""
    result_missing: tuple[MissingResult, ...]

    @property
    def tags(self) -> tuple[ViewTag, ...]:
        return (ViewTag.UNDERPOWERED,) if is_underpowered(self.pairs, self.n_min) else ()

    @property
    def complete(self) -> bool:
        return not self.result_missing

    @property
    def usd_imputed(self) -> bool:
        return self.arm.cost.usd_imputed or self.against.cost.usd_imputed

    def to_dict(self) -> dict[str, Any]:
        return {
            'kind': _KIND,
            'project_id': self.project_id,
            'n_min': self.n_min,
            'window': None if self.window is None else self.window.to_dict(),
            'arm': self.arm.to_dict(),
            'against': self.against.to_dict(),
            'pairs': self.pairs,
            'tags': [tag.value for tag in self.tags],
            'complete': self.complete,
            'deltas': [delta.to_dict() for delta in self.deltas],
            'cost_difference': ratio_difference_dict(self.cost_difference, usd_imputed=self.usd_imputed),
            'result_missing': [missing.to_dict() for missing in self.result_missing],
        }


@dataclass(frozen=True)
class _Leg2:
    """A scored leg 2 and its leg-1 cell's spend, None when the window left leg 1 out."""

    reading: ScoredCell
    leg_one_cost_usd: float | None

    @property
    def chain_cost_usd(self) -> float | None:
        if self.leg_one_cost_usd is None:
            return None
        return self.leg_one_cost_usd + self.reading.cell.cost_usd


_Field = Callable[[ScoredCell], float | None]
_DELTA_FIELDS: tuple[tuple[str, _Field, bool], ...] = (
    ('usable', lambda r: float(r.succeeded), False),
    ('tests_pass', lambda r: None if r.metrics.tests_pass is None else float(r.metrics.tests_pass), False),
    ('review_blocking_issues', lambda r: float(r.metrics.review_blocking_issues), False),
    ('iterations', lambda r: float(r.metrics.iterations), False),
    ('leg2_cost_usd', lambda r: r.cell.cost_usd, True),
)
_CHAIN_DELTA = 'chain_cost_usd'


def read_consequence_view(
    db_path: Path,
    *,
    project_id: str,
    arm: str,
    against: str,
    n_min: int,
    window: CellWindow | None = None,
) -> ConsequenceView:
    """Compare *arm*'s consequence chains with *against*'s in the runs.db at *db_path*, inside *window*."""
    if arm == against:
        raise ValueError(
            f'consequence view: arm {arm!r} and against {against!r} name the same candidate'
        )
    if not db_path.is_file():
        raise RunsDbMissingError(db_path)
    store = RunStore(db_path)
    arm_cells = read_shape_cells(
        store, project_id, ShadowShape.ARCHITECT_CONSEQUENCE, arm, window=window,
    )
    against_cells = read_shape_cells(
        store, project_id, ShadowShape.ARCHITECT_CONSEQUENCE, against, window=window,
    )
    mine, theirs = _scored_leg_twos(arm_cells), _scored_leg_twos(against_cells)
    pairs = [(mine[task], theirs[task]) for task in sorted(mine.keys() & theirs.keys())]
    chains = [
        (a.chain_cost_usd, b.chain_cost_usd, a.reading, b.reading) for a, b in pairs
        if a.chain_cost_usd is not None and b.chain_cost_usd is not None
    ]
    deltas = (
        *(
            OutcomeDelta(name, _paired(((a.reading, b.reading) for a, b in pairs), field), usd)
            for name, field, usd in _DELTA_FIELDS
        ),
        OutcomeDelta(
            _CHAIN_DELTA, bootstrap_mean_ci([a - b for a, b, _, _ in chains]), usd=True,
        ),
    )
    return ConsequenceView(
        project_id=project_id,
        n_min=n_min,
        window=window,
        arm=_arm_chain(arm, arm_cells),
        against=_arm_chain(against, against_cells),
        pairs=len(pairs),
        deltas=deltas,
        cost_difference=bootstrap_ratio_difference([
            (a, float(ra.succeeded), b, float(rb.succeeded)) for a, b, ra, rb in chains
        ]),
        result_missing=(*_missing(arm_cells), *_missing(against_cells)),
    )


def _scored_leg_twos(shape_cells: ShapeCells) -> dict[str, _Leg2]:
    """Each task's latest scored leg 2, with its leg-1 cell's spend."""
    leg_one_costs = {parent.cell_id: parent.cost_usd for parent in shape_cells.parents}
    scored = sorted(
        (r for r in shape_cells.readings.values() if isinstance(r, ScoredCell) and not r.undecided),
        key=lambda r: (r.cell.opened_at, r.cell.cell_id),
    )
    return {
        r.cell.task_id: _Leg2(r, leg_one_costs.get(r.cell.parent_cell_id or ''))
        for r in scored
    }


def _paired(pairs: Iterable[tuple[ScoredCell, ScoredCell]], field: _Field) -> PairedDifference:
    """*field*, arm minus against, over the pairs where both recorded it."""
    differences = []
    for a, b in pairs:
        mine, theirs = field(a), field(b)
        if mine is not None and theirs is not None:
            differences.append(mine - theirs)
    return bootstrap_mean_ci(differences)


def _arm_chain(candidate: str, shape_cells: ShapeCells) -> ArmChain:
    leg_ones, leg_twos = shape_cells.parents, shape_cells.cells
    basis = _leg_one_basis(candidate, leg_ones)
    scored = [r for r in shape_cells.readings.values() if isinstance(r, ScoredCell)]
    usable = sum(r.succeeded for r in scored)
    every = (*leg_ones, *leg_twos)
    leg_one_usd = sum(cell.cost_usd for cell in leg_ones)
    leg_two_usd = sum(cell.cost_usd for cell in leg_twos)
    return ArmChain(
        candidate=candidate,
        cost=cost_per_outcome(
            usd=leg_one_usd + leg_two_usd,
            credits=sum(cell.cost_credits for cell in every) if basis.imputes_dollars else None,
            outcomes=usable,
            basis=basis,
        ),
        usable=usable,
        leg_one_cost_usd=leg_one_usd,
        leg_two_cost_usd=leg_two_usd,
        abandoned=any(
            cell.attempts > 1 or unsettled_end(cell) is UnsettledEnd.LOST_TO_RESTARTS
            for cell in every
        ),
        abandoned_cost_usd=abandoned_spend(cell.abandoned_cost_usd for cell in every),
        abandoned_cost_credits=abandoned_spend(cell.abandoned_cost_credits for cell in every),
        leg_one=_leg_one_split(shape_cells),
        leg_two=_leg_two_counts(shape_cells),
    )


def _leg_one_basis(candidate: str, leg_ones: Sequence[ShadowCell]) -> CostBasis:
    """The arm's one leg-1 cost basis; metered for an arm with no leg-1 cells."""
    bases = {cell.cost_basis for cell in leg_ones}
    if len(bases) > 1:
        raise ValueError(
            f'consequence view: {candidate!r} has leg-1 cells on several cost bases '
            f'({", ".join(sorted(basis.value for basis in bases))}), so no one all-in cost exists'
        )
    return next(iter(bases), CostBasis.METERED)


def _leg_one_split(shape_cells: ShapeCells) -> LegOneSplit:
    kinds = Counter(kind for kind in shape_cells.parent_kinds.values() if isinstance(kind, str))
    ends = _ends_of(shape_cells.parents)
    return LegOneSplit(
        terminal_kinds=tuple(sorted(kinds.items())),
        cap_excluded=ends[UnsettledEnd.CAP_EXCLUDED],
        stuck=ends[UnsettledEnd.STUCK],
        expired=ends[UnsettledEnd.EXPIRED],
        failed=ends[UnsettledEnd.FAILED],
        lost_to_restarts=ends[UnsettledEnd.LOST_TO_RESTARTS],
        rerun=sum(cell.attempts > 1 for cell in shape_cells.parents),
    )


def _leg_two_counts(shape_cells: ShapeCells) -> LegTwoCounts:
    cells = shape_cells.cells
    ends = _ends_of(cells)
    return LegTwoCounts(
        cap_excluded=ends[UnsettledEnd.CAP_EXCLUDED],
        stuck=ends[UnsettledEnd.STUCK],
        expired=ends[UnsettledEnd.EXPIRED],
        failed=ends[UnsettledEnd.FAILED],
        lost_to_restarts=ends[UnsettledEnd.LOST_TO_RESTARTS],
        rerun=sum(cell.attempts > 1 for cell in cells),
        unreferenced=sum(
            cell.state is ShadowCellState.SETTLED and cell.reference_kind is ReferenceKind.NONE
            for cell in cells
        ),
        unreviewed=sum(
            isinstance(r, ScoredCell) and r.undecided for r in shape_cells.readings.values()
        ),
        in_flight=sum(
            cell.state is not ShadowCellState.SETTLED and unsettled_end(cell) is None
            for cell in cells
        ),
    )


def _ends_of(cells: Iterable[ShadowCell]) -> Counter[UnsettledEnd]:
    return Counter(end for cell in cells if (end := unsettled_end(cell)) is not None)


def _missing(shape_cells: ShapeCells) -> tuple[MissingResult, ...]:
    return (
        *(kind for kind in shape_cells.parent_kinds.values() if isinstance(kind, MissingResult)),
        *(r for r in shape_cells.readings.values() if isinstance(r, MissingResult)),
    )


def render_consequence_view(view: ConsequenceView) -> str:
    """The view as a header naming both arms, the deltas table and the per-arm table."""
    head = [
        f'consequence view (architect-consequence): {view.arm.candidate} against '
        f'{view.against.candidate}, project {view.project_id}',
        f'pairs {view.pairs}, n_min {view.n_min}, tags '
        f'{",".join(tag.value for tag in view.tags) or _NO_FIGURE}',
        underpowered_wording(view.n_min),
    ]
    if view.window is not None:
        head.append(f'window: {_window_figure(view.window)}')
    sections = [
        '\n'.join(head),
        '\n'.join(render_fixed_table(_DELTA_COLUMNS, _delta_rows(view), header=DELTAS_TITLE)),
        '\n'.join(_arm_table(view)),
    ]
    if view.result_missing:
        sections.append('\n'.join((
            'result_missing (the view is incomplete):',
            *(f'  {m.cell_id} task {m.task_id}: {m.detail}' for m in view.result_missing),
        )))
    return '\n\n'.join(sections) + '\n'


def _window_figure(window: CellWindow) -> str:
    return ', '.join(f'{key} {value}' for key, value in window.to_dict().items() if value is not None)


def _delta_rows(view: ConsequenceView) -> list[dict[str, str]]:
    rows = [
        dict(zip(_DELTA_COLUMNS, (
            delta.name,
            _delta_figure(delta, imputed=view.usd_imputed),
            variance_figure(delta.difference),
            str(delta.difference.n),
        ), strict=True))
        for delta in view.deltas
    ]
    rows.append(dict(zip(_DELTA_COLUMNS, (
        _CHAIN_COST_ROW,
        ratio_dollar_figure(view.cost_difference, imputed=view.usd_imputed),
        _NO_FIGURE,
        str(view.cost_difference.n),
    ), strict=True)))
    return rows


def _delta_figure(delta: OutcomeDelta, *, imputed: bool) -> str:
    difference = delta.difference
    if not delta.usd or difference.mean is None:
        return difference_figure(difference)
    interval = (
        None if difference.ci_low is None or difference.ci_high is None
        else (difference.ci_low, difference.ci_high)
    )
    return dollar_figure(difference.mean, imputed=imputed, signed=True, interval=interval)


def _arm_table(view: ConsequenceView) -> list[str]:
    arms = (view.arm, view.against)
    columns = (_FIGURE_COLUMN, *(arm.candidate for arm in arms))
    figures: Mapping[str, Callable[[ArmChain], str]] = {
        '$/usable all-in': lambda a: cost_figure(a.cost),
        'credits/usable all-in': lambda a: credits_figure(a.cost),
        'abandoned $': lambda a: abandoned_figure(
            abandoned=a.abandoned, usd=a.abandoned_cost_usd, imputed=a.cost.usd_imputed,
        ),
        'leg-1 terminal_kind': lambda a: kind_counts_figure(a.leg_one.terminal_kinds),
        'leg-1 cap_excluded': lambda a: str(a.leg_one.cap_excluded),
        'leg-1 stuck': lambda a: str(a.leg_one.stuck),
        'leg-1 expired': lambda a: str(a.leg_one.expired),
        'leg-1 failed': lambda a: str(a.leg_one.failed),
        'leg-1 lost to restarts': lambda a: str(a.leg_one.lost_to_restarts),
        'leg-1 re-run': lambda a: str(a.leg_one.rerun),
        'leg-2 cap_excluded': lambda a: str(a.leg_two.cap_excluded),
        'leg-2 stuck': lambda a: str(a.leg_two.stuck),
        'leg-2 expired': lambda a: str(a.leg_two.expired),
        'leg-2 failed': lambda a: str(a.leg_two.failed),
        'leg-2 lost to restarts': lambda a: str(a.leg_two.lost_to_restarts),
        'leg-2 re-run': lambda a: str(a.leg_two.rerun),
        'leg-2 unreferenced': lambda a: str(a.leg_two.unreferenced),
        'leg-2 unreviewed': lambda a: str(a.leg_two.unreviewed),
        'leg-2 in_flight': lambda a: str(a.leg_two.in_flight),
    }
    rows = [
        dict(zip(columns, (name, *(figure(arm) for arm in arms)), strict=True))
        for name, figure in figures.items()
    ]
    return render_fixed_table(columns, rows, header=ARMS_TITLE)
