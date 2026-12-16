"""One shape's arms compared with each other over the tasks they share.

Contract: plans/live-shadow-eval-prd.md C5 and its 2026-11-25 amendment. An
arm is a (candidate, cost_basis); two arms share a task when both have a
SCORED cell on it — settled, readable and decided, whatever its
reference_kind, because C4 scores gates and review without production. When
``shadow_eval.control`` names an arm, every other arm is compared against it
and those comparisons are the headline; every other pair appears once, in
name order, as the first name minus the second.

Block completeness counts, per candidate, the blocks it misses and why: a
block is a task with a cell of the shape or an arm-gate skip for it, and each
missed block has exactly one ``BlockGap``. The comparisons and the census are
pure over their inputs: every cell read happened in ``read_shape_cells``, and
``read_arm_skips`` is this module's one read, of the skip events.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from itertools import combinations
from pathlib import Path
from types import MappingProxyType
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
    shape_rule,
    unsettled_end,
)
from orchestrator.evals.shadow_report import (
    CostPerOutcome,
    RunsDbMissingError,
    cost_figure,
    cost_per_outcome,
    credits_figure,
    difference_figure,
    dollar_figure,
    is_underpowered,
    variance_figure,
)
from orchestrator.evals.table_render import render_fixed_table
from orchestrator.event_store import EventStore, EventType, ShadowSkipReason
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_open_policy import ARM_SKIP_REASONS
from orchestrator.shadow_types import CostBasis, ShadowCellState, ShadowShape

__all__ = [
    'ArmComparison',
    'ArmGaps',
    'ArmKey',
    'ArmSkip',
    'ArmTag',
    'BlockCompleteness',
    'BlockGap',
    'block_completeness',
    'compare_arms',
    'read_arm_skips',
    'render_arm_pairs',
    'render_completeness',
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


# --------------------------------------------------------------------------- #
# Block completeness: which blocks each candidate misses, and why              #
# --------------------------------------------------------------------------- #

COMPLETENESS_TITLE = (
    "block completeness: a block is a task with a cell or an arm skip; each arm's missed blocks "
    'by why'
)
_SKIP_READER = 'shadow-report-arm-skips'
_SKIP_FIELDS = ('reason', 'shape', 'candidate')


class BlockGap(StrEnum):
    """Why a candidate has no scored cell on a block, in column order: its cell's end, its arm skip, or neither."""

    CAP_EXCLUDED = 'cap_excluded'
    STUCK = 'stuck'
    FAILED = 'failed'
    LOST_TO_RESTARTS = 'lost_to_restarts'
    EXPIRED = 'expired'
    IN_FLIGHT = 'in_flight'
    UNREVIEWED = 'unreviewed'
    RESULT_MISSING = 'result_missing'
    NO_CREDENTIALS = 'no_credentials'
    CREDITS_EXHAUSTED = 'credits_exhausted'
    NO_CELL = 'no_cell'


_END_GAPS: Mapping[UnsettledEnd, BlockGap] = MappingProxyType({
    UnsettledEnd.CAP_EXCLUDED: BlockGap.CAP_EXCLUDED,
    UnsettledEnd.STUCK: BlockGap.STUCK,
    UnsettledEnd.EXPIRED: BlockGap.EXPIRED,
    UnsettledEnd.FAILED: BlockGap.FAILED,
    UnsettledEnd.LOST_TO_RESTARTS: BlockGap.LOST_TO_RESTARTS,
})
# Each arm gate's reason is its own gap, so a new arm gate fails here at import, not in a report.
_SKIP_GAPS: Mapping[ShadowSkipReason, BlockGap] = MappingProxyType({
    reason: BlockGap(reason.value) for reason in ARM_SKIP_REASONS
})
_COMPLETENESS_COLUMNS = (
    'shape', 'candidate', 'blocks', 'complete', 'missing', *(gap.value for gap in BlockGap),
)


@dataclass(frozen=True)
class ArmSkip:
    """One arm-gate ``shadow_cell_skipped`` event: an arm of an open block that opened no cell."""

    task_id: str
    shape: ShadowShape
    candidate: str
    reason: ShadowSkipReason
    timestamp: datetime

    @classmethod
    def from_event(cls, event: Mapping[str, Any]) -> ArmSkip:
        """Parse one event row; a payload ``_emit_skip`` could not have written raises, naming the event."""
        event_id = event['id']
        data = event['data']
        missing = [key for key in _SKIP_FIELDS if not isinstance(data.get(key), str)]
        if missing or not isinstance(event['task_id'], str):
            raise ValueError(
                f'shadow_cell_skipped event {event_id}: payload lacks {", ".join(missing) or "task_id"} '
                f'(got data={data!r}, task_id={event["task_id"]!r})'
            )
        try:
            timestamp = datetime.fromisoformat(event['timestamp'])
            skip = cls(
                task_id=event['task_id'],
                shape=ShadowShape(data['shape']),
                candidate=data['candidate'],
                reason=ShadowSkipReason(data['reason']),
                timestamp=timestamp,
            )
        except (TypeError, ValueError) as e:
            raise ValueError(f'shadow_cell_skipped event {event_id}: {e}') from e
        if timestamp.utcoffset() is None:
            raise ValueError(f'shadow_cell_skipped event {event_id}: naive timestamp {event["timestamp"]!r}')
        return skip


def read_arm_skips(
    db_path: Path, shape: ShadowShape, window: CellWindow | None,
) -> tuple[ArmSkip, ...]:
    """*shape*'s arm-gate skips across every run, oldest first, inside *window*.

    A failed read raises rather than reading as no skips (INV-11). A dated
    window keeps a skip by its event timestamp; a served_model window keeps
    none, because a skipped arm served nothing.
    """
    if not db_path.is_file():
        raise RunsDbMissingError(db_path)
    events = EventStore(db_path, _SKIP_READER).fetch_events_by_type_all_runs(
        EventType.shadow_cell_skipped, fire_safe=False,
    )
    skips = [ArmSkip.from_event(event) for event in events]
    if window is not None and window.served_model is not None:
        return ()
    return tuple(
        skip for skip in skips
        if skip.shape is shape and skip.reason in ARM_SKIP_REASONS
        and (window is None or window.admits_instant(skip.timestamp))
    )


@dataclass(frozen=True)
class ArmGaps:
    """One candidate's missed blocks, counted by gap; ``gaps`` holds every BlockGap, in order."""

    candidate: str
    gaps: Mapping[BlockGap, int]

    @property
    def missing(self) -> int:
        return sum(self.gaps.values())

    def to_dict(self) -> dict[str, Any]:
        return {
            'candidate': self.candidate,
            'missing': self.missing,
            'gaps': {gap.value: self.gaps[gap] for gap in BlockGap},
        }


@dataclass(frozen=True)
class BlockCompleteness:
    """One shape's blocks, how many every slate candidate scored, and each candidate's gaps."""

    shape: ShadowShape
    blocks: int
    complete: int
    arms: tuple[ArmGaps, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            'shape': self.shape.value,
            'blocks': self.blocks,
            'complete': self.complete,
            'arms': [arm.to_dict() for arm in self.arms],
        }


def block_completeness(
    shape_cells: ShapeCells, skips: Sequence[ArmSkip], *, candidate: str | None = None,
) -> BlockCompleteness:
    """Count *shape_cells*' blocks and each slate candidate's gaps; *candidate* keeps only its own row.

    *skips* are ``read_arm_skips``' for the same shape, oldest first: with
    several for one task and candidate, the latest is the gap, and a cell of
    that candidate on the task decides the gap over any skip.
    """
    cells: defaultdict[tuple[str, str], list[ShadowCell]] = defaultdict(list)
    for cell in shape_cells.cells:
        cells[(cell.task_id, cell.candidate)].append(cell)
    latest_skip: dict[tuple[str, str], ArmSkip] = {}
    for skip in skips:
        if skip.shape is not shape_cells.shape or skip.reason not in ARM_SKIP_REASONS:
            raise ValueError(
                f'block_completeness({shape_cells.shape.value}): handed a {skip.shape.value} '
                f'{skip.reason.value} skip, which is no arm skip of this shape'
            )
        latest_skip[(skip.task_id, skip.candidate)] = skip
    seen = cells.keys() | latest_skip.keys()
    blocks = sorted({task for task, _ in seen})
    slate = sorted({name for _, name in seen})
    gaps: dict[str, Counter[BlockGap]] = {name: Counter() for name in slate}
    complete = 0
    for task in blocks:
        missed = False
        for name in slate:
            gap = _gap(shape_cells, cells.get((task, name), ()), latest_skip.get((task, name)))
            if gap is not None:
                gaps[name][gap] += 1
                missed = True
        complete += not missed
    return BlockCompleteness(
        shape=shape_cells.shape,
        blocks=len(blocks),
        complete=complete,
        arms=tuple(
            ArmGaps(name, MappingProxyType({gap: gaps[name][gap] for gap in BlockGap}))
            for name in slate
            if candidate is None or name == candidate
        ),
    )


def _gap(
    shape_cells: ShapeCells, cells: Sequence[ShadowCell], skip: ArmSkip | None,
) -> BlockGap | None:
    """None when one of *cells* scored; otherwise the latest cell's gap, the skip's, or NO_CELL."""
    if any(_scored(shape_cells, cell) for cell in cells):
        return None
    if cells:
        return _cell_gap(shape_cells, max(cells, key=lambda cell: (cell.opened_at, cell.cell_id)))
    if skip is not None:
        return _SKIP_GAPS[skip.reason]
    return BlockGap.NO_CELL


def _scored(shape_cells: ShapeCells, cell: ShadowCell) -> bool:
    reading = shape_cells.readings.get(cell.cell_id)
    return isinstance(reading, ScoredCell) and not reading.undecided


def _cell_gap(shape_cells: ShapeCells, cell: ShadowCell) -> BlockGap:
    end = unsettled_end(cell)
    if end is not None:
        return _END_GAPS[end]
    if cell.state is not ShadowCellState.SETTLED:
        return BlockGap.IN_FLIGHT
    reading = shape_cells.readings[cell.cell_id]
    return BlockGap.RESULT_MISSING if isinstance(reading, MissingResult) else BlockGap.UNREVIEWED


def render_completeness(completenesses: Sequence[BlockCompleteness]) -> list[str]:
    """One row per (shape, candidate) under the completeness title; no lines when there is none."""
    rows = [
        dict(zip(_COMPLETENESS_COLUMNS, (
            completeness.shape.value,
            arm.candidate,
            str(completeness.blocks),
            str(completeness.complete),
            str(arm.missing),
            *(str(arm.gaps[gap]) for gap in BlockGap),
        ), strict=True))
        for completeness in completenesses
        for arm in completeness.arms
    ]
    if not rows:
        return []
    return render_fixed_table(_COMPLETENESS_COLUMNS, rows, header=COMPLETENESS_TITLE)
