"""The shadow-eval report: one paired line per candidate over a project's shadow_cells rows.

Contract: plans/live-shadow-eval-prd.md C5. A settled cell's verdict is C4's,
from ``shadow_scoring.implementer_verdict``; an unreviewed cell is counted on
its own and never paired. A line also carries the landed-test shares of its
paired cells' records (``landed_test_report.line_shares``), and an all-settled
line: usable over every readable settled cell, referenced or not. The
implementer shape closes with the stored side-by-side judgements
(``shadow_judge_report``), pre-registered in plans/live-shadow-eval-prd.md
§"Blind side-by-side judging (task 11771)".
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any

from shared.cost_store import CostStore

from orchestrator.evals.landed_test_report import (
    LandedTestShares,
    UnreadableRecord,
    headline_shares,
    line_shares,
    read_arm_records,
)
from orchestrator.evals.metrics import EvalMetrics, terminal_kind_of
from orchestrator.evals.paired_stats import PairedDifference, bootstrap_mean_ci
from orchestrator.evals.results import ResultLoadError, load_result
from orchestrator.evals.shadow_judge_report import (
    JudgingReport,
    build_judging_report,
    read_judgements,
    render_judging,
)
from orchestrator.run_store import RunStore, ShadowCell, ShadowCellQuery
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_scoring import CellVerdict, ShadowReference, score_implementer_cell
from orchestrator.shadow_storm_policy import PRODUCTION_COST_BASIS
from orchestrator.shadow_types import CostBasis, ReferenceKind, ShadowCellState, ShadowShape

__all__ = [
    'AllSettled',
    'CostPerUsable',
    'LineKey',
    'LineTag',
    'MissingResult',
    'ReportLine',
    'RunsDbMissingError',
    'ShadowReport',
    'UnsettledEnd',
    'UnsupportedShapeError',
    'read_shadow_report',
    'render_text',
    'underpowered_wording',
]

UNMEASURED_KIND = 'unmeasured'
_NO_FIGURE = '-'
_UNREADABLE_FIGURE = '?'
_UNMEASURED_FIGURE = 'unmeasured'
_COLUMN_GAP = '  '
_COLUMNS = (
    'shape', 'candidate', 'incumbent', 'pairs', 'unpaired', 'unreviewed', 'cap_excluded',
    'stuck', 'expired', 'failed', 'lost to restarts', 're-run', 'usable \u0394 [95% CI]',
    '$/usable cand', '$/usable inc', 'abandoned $', 'credits/usable cand', 'credits/usable inc',
    'terminal_kind', 'landed unmod/adapt/np/fail', 'tags',
)
_ALL_SETTLED_TITLE = (
    'all settled cells, referenced or not: usable over decided, unreviewed counted apart '
    '(the paired table above is the headline)'
)
_ALL_SETTLED_COLUMNS = ('candidate', 'incumbent', 'settled', 'unreviewed', 'usable', 'usable/decided')
# On a pair production landed, so production's side of the difference is usable.
_PRODUCTION_USABLE_ON_A_PAIR = 1.0
_LEG_ONE_PREFIX = 'leg1_'


class LineTag(StrEnum):
    UNDERPOWERED = 'UNDERPOWERED'
    RESULT_MISSING = 'result_missing'
    LANDED_TESTS_UNREADABLE = 'landed_tests_unreadable'


class UnsettledEnd(StrEnum):
    """How a cell that never settled ended, as the report counts it, in column order.

    A cap_excluded cell the stuck-catcher ended is ``STUCK``, apart from the
    limits that ended the others. Likewise a failed cell that orchestrator
    restarts ended is ``LOST_TO_RESTARTS``, apart from the runs that failed.
    """

    CAP_EXCLUDED = ShadowCellState.CAP_EXCLUDED.value
    STUCK = CellEndReason.STUCK.value
    EXPIRED = ShadowCellState.EXPIRED.value
    FAILED = ShadowCellState.FAILED.value
    LOST_TO_RESTARTS = CellEndReason.LOST_TO_RESTARTS.value


_UNSETTLED_ENDS: Mapping[ShadowCellState, UnsettledEnd] = MappingProxyType({
    ShadowCellState.CAP_EXCLUDED: UnsettledEnd.CAP_EXCLUDED,
    ShadowCellState.EXPIRED: UnsettledEnd.EXPIRED,
    ShadowCellState.FAILED: UnsettledEnd.FAILED,
})


def _unsettled_end(cell: ShadowCell) -> UnsettledEnd | None:
    """How *cell* ended without settling, None while it is in flight or once it settled."""
    end = _UNSETTLED_ENDS.get(cell.state)
    if end is UnsettledEnd.CAP_EXCLUDED and _cap_reason(cell) is CellEndReason.STUCK:
        return UnsettledEnd.STUCK
    # A FAILED reason such as runner_raised:X is no CellEndReason, so compare the string.
    if end is UnsettledEnd.FAILED and cell.reason == CellEndReason.LOST_TO_RESTARTS.value:
        return UnsettledEnd.LOST_TO_RESTARTS
    return end


def _cap_reason(cell: ShadowCell) -> CellEndReason:
    try:
        return CellEndReason(cell.reason)
    except ValueError:
        raise ValueError(
            f'shadow cell {cell.cell_id!r} is cap_excluded with reason {cell.reason!r}, '
            f'which is no CellEndReason'
        ) from None


class RunsDbMissingError(FileNotFoundError):
    """The runs.db to report on does not exist; reading never creates one."""

    def __init__(self, db_path: Path) -> None:
        super().__init__(f'no runs.db at {db_path}')
        self.db_path = db_path


class UnsupportedShapeError(ValueError):
    """The report has no rule for the requested shape; the message names the supported ones."""


@dataclass(frozen=True, order=True)
class LineKey:
    shape: ShadowShape
    candidate: str
    incumbent: str
    cost_basis: CostBasis

    @classmethod
    def of(cls, cell: ShadowCell) -> LineKey:
        return cls(cell.shape, cell.candidate, cell.incumbent, cell.cost_basis)


@dataclass(frozen=True)
class CostPerUsable:
    """One side's spend per usable outcome; its dollars are imputed exactly when its basis says so."""

    usd_per_usable: float | None
    credits_per_usable: float | None
    cost_basis: CostBasis

    def __post_init__(self) -> None:
        if self.credits_per_usable is not None and not self.cost_basis.imputes_dollars:
            raise ValueError(
                f'CostPerUsable: a {self.cost_basis.value} side meters dollars, never credits '
                f'(got credits_per_usable={self.credits_per_usable!r})'
            )

    @property
    def usd_imputed(self) -> bool:
        return self.cost_basis.imputes_dollars

    def to_dict(self) -> dict[str, Any]:
        return {
            'usd_per_usable': self.usd_per_usable,
            'usd_imputed': self.usd_imputed,
            'credits_per_usable': self.credits_per_usable,
            'cost_basis': self.cost_basis.value,
        }


@dataclass(frozen=True)
class MissingResult:
    """A settled cell whose result could not be read, so it is neither paired nor unpaired."""

    cell_id: str
    task_id: str
    result_path: Path | None
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            'cell_id': self.cell_id,
            'task_id': self.task_id,
            'result_path': None if self.result_path is None else str(self.result_path),
            'detail': self.detail,
        }


@dataclass(frozen=True)
class _ScoredCell:
    """A settled cell read back from its result: its verdict, whether it pairs, and its outcome.

    An unreviewed cell never pairs, whatever its reference.
    """

    cell: ShadowCell
    verdict: CellVerdict
    paired: bool
    terminal_kind: str

    @property
    def usable(self) -> bool:
        return self.verdict is CellVerdict.USABLE

    @property
    def unreviewed(self) -> bool:
        return self.verdict is CellVerdict.UNREVIEWED


_Reading = _ScoredCell | MissingResult


@dataclass(frozen=True)
class AllSettled:
    """A line's readable settled cells, referenced or not, by C4's verdict; unreviewed ones are neither usable nor not."""

    settled: int
    unreviewed: int
    usable: int

    def __post_init__(self) -> None:
        if self.usable < 0 or self.unreviewed < 0 or self.usable + self.unreviewed > self.settled:
            raise ValueError(
                f'AllSettled: need 0 <= usable, 0 <= unreviewed and usable + unreviewed <= settled '
                f'(got settled={self.settled}, unreviewed={self.unreviewed}, usable={self.usable})'
            )

    @classmethod
    def of(cls, scored: Sequence[_ScoredCell]) -> AllSettled:
        return cls(len(scored), sum(r.unreviewed for r in scored), sum(r.usable for r in scored))

    @property
    def decided(self) -> int:
        return self.settled - self.unreviewed

    @property
    def rate(self) -> float | None:
        return self.usable / self.decided if self.decided else None

    def to_dict(self) -> dict[str, Any]:
        return {
            'settled': self.settled, 'unreviewed': self.unreviewed, 'usable': self.usable,
            'usable_rate': self.rate,
        }

_FindCells = Callable[[ShadowShape], Sequence[ShadowCell]]


_EndCounts = tuple[tuple[UnsettledEnd, int], ...]


@dataclass(frozen=True)
class _KindSplit:
    """A line's terminal_kind counts, the population cells whose kind could not be read, and those that never settled.

    ``leg_one_ended`` is a consequence line's leg-1 cells that ended without a
    terminal kind; a line over its own cells counts those in its own columns.
    """

    counts: tuple[tuple[str, int], ...] = ()
    missing: tuple[MissingResult, ...] = ()
    leg_one_ended: _EndCounts = ()


_KindSource = Callable[
    [Sequence[ShadowCell], Mapping[str, _Reading], _FindCells], Mapping['LineKey', _KindSplit],
]


@dataclass(frozen=True)
class ReportLine:
    key: LineKey
    unpaired: int
    unreviewed: int
    cap_excluded: int
    stuck: int
    expired: int
    failed: int
    lost_to_restarts: int
    rerun: int
    """The line's cells with more than one attempt, however each ended."""
    abandoned_cost_usd: float | None
    """The abandoned attempts' spend over the line's cells; None when any is unmeasured."""
    abandoned_cost_credits: float | None
    primary: PairedDifference
    candidate_cost: CostPerUsable
    incumbent_cost: CostPerUsable
    terminal_kinds: tuple[tuple[str, int], ...]
    leg_one_ended: _EndCounts
    result_missing: tuple[MissingResult, ...]
    landed_tests: LandedTestShares | None
    landed_tests_unreadable: tuple[UnreadableRecord, ...]
    all_settled: AllSettled
    n_min: int

    @property
    def pairs(self) -> int:
        return self.primary.n

    @property
    def tags(self) -> tuple[LineTag, ...]:
        flagged = (
            (LineTag.UNDERPOWERED, self.pairs < self.n_min),
            (LineTag.RESULT_MISSING, bool(self.result_missing)),
            (LineTag.LANDED_TESTS_UNREADABLE, bool(self.landed_tests_unreadable)),
        )
        return tuple(tag for tag, raised in flagged if raised)

    def to_dict(self) -> dict[str, Any]:
        return {
            'shape': self.key.shape.value,
            'candidate': self.key.candidate,
            'incumbent': self.key.incumbent,
            'cost_basis': self.key.cost_basis.value,
            'pairs': self.pairs,
            'unpaired': self.unpaired,
            'unreviewed': self.unreviewed,
            'cap_excluded': self.cap_excluded,
            'stuck': self.stuck,
            'expired': self.expired,
            'failed': self.failed,
            'lost_to_restarts': self.lost_to_restarts,
            'rerun': self.rerun,
            'abandoned_cost_usd': self.abandoned_cost_usd,
            'abandoned_cost_credits': self.abandoned_cost_credits,
            'primary_outcome': {
                'name': _shape_rule(self.key.shape).outcome_name,
                'n': self.primary.n,
                'mean_difference': self.primary.mean,
                'ci95_low': self.primary.ci_low,
                'ci95_high': self.primary.ci_high,
            },
            'candidate_cost': self.candidate_cost.to_dict(),
            'incumbent_cost': self.incumbent_cost.to_dict(),
            'terminal_kind': dict(self.terminal_kinds),
            'leg_one_ended': {end.value: count for end, count in self.leg_one_ended},
            'tags': [tag.value for tag in self.tags],
            'result_missing': [gap.to_dict() for gap in self.result_missing],
            'landed_tests': None if self.landed_tests is None else self.landed_tests.to_dict(),
            'landed_tests_unreadable': [gap.to_dict() for gap in self.landed_tests_unreadable],
            'all_settled': self.all_settled.to_dict(),
        }


@dataclass(frozen=True)
class ShadowReport:
    project_id: str
    db_path: Path
    shape: ShadowShape
    n_min: int
    lines: tuple[ReportLine, ...]
    judging: JudgingReport | None = None
    """The stored side-by-side judgements; None for another shape, or when none is stored."""

    @property
    def complete(self) -> bool:
        return not any(line.result_missing for line in self.lines)

    def to_dict(self) -> dict[str, Any]:
        return {
            'project_id': self.project_id,
            'db_path': str(self.db_path),
            'shape': self.shape.value,
            'n_min': self.n_min,
            'complete': self.complete,
            'lines': [line.to_dict() for line in self.lines],
            'judging': None if self.judging is None else self.judging.to_dict(),
        }


@dataclass(frozen=True)
class _ShapeRule:
    """How a settled cell of one shape becomes a paired outcome."""

    outcome_name: str
    needs_reference: bool
    verdict: Callable[[EvalMetrics, ShadowReference], CellVerdict]
    terminal_kinds: _KindSource

    def pairs(self, reference: ShadowReference) -> bool:
        return not self.needs_reference or reference.kind is ReferenceKind.LANDED


def _implementer_verdict(metrics: EvalMetrics, reference: ShadowReference) -> CellVerdict:
    return score_implementer_cell(metrics, reference).verdict


def _own_terminal_kinds(
    cells: Sequence[ShadowCell], readings: Mapping[str, _Reading], find: _FindCells,
) -> dict[LineKey, _KindSplit]:
    """Each line's split over its own readable settled cells."""
    return {
        key: _KindSplit(counts=_counted(
            reading.terminal_kind
            for cell in group
            if isinstance(reading := readings.get(cell.cell_id), _ScoredCell)
        ))
        for key, group in _group_by_line(cells).items()
    }


def _leg_one_terminal_kinds(
    cells: Sequence[ShadowCell], readings: Mapping[str, _Reading], find: _FindCells,
) -> dict[LineKey, _KindSplit]:
    """Each consequence line's split over its candidate's leg-1 architect cells.

    Leg 2 runs only on a plan, so its own results would hide every decline;
    the leg-1 population keeps a declining candidate in view (INV-11). A leg-1
    cell that ended without settling has no terminal kind, so it is counted by
    how it ended, keeping a candidate whose architect never finishes in view too.
    """
    leg_one = find(ShadowShape.ARCHITECT)
    _require_parents(cells, {cell.cell_id for cell in leg_one})
    kinds: defaultdict[LineKey, list[str]] = defaultdict(list)
    missing: defaultdict[LineKey, list[MissingResult]] = defaultdict(list)
    ended: defaultdict[LineKey, Counter[UnsettledEnd]] = defaultdict(Counter)
    for parent in leg_one:
        key = replace(LineKey.of(parent), shape=ShadowShape.ARCHITECT_CONSEQUENCE)
        found = kinds[key]
        end = _unsettled_end(parent)
        if end is not None:
            ended[key][end] += 1
        if parent.state is not ShadowCellState.SETTLED:
            continue
        read = _read_terminal_kind(parent)
        if isinstance(read, MissingResult):
            missing[key].append(read)
        else:
            found.append(read)
    return {
        key: _KindSplit(
            counts=_counted(found), missing=tuple(missing[key]), leg_one_ended=_ends(ended[key]),
        )
        for key, found in kinds.items()
    }


def _ends(ends: Counter[UnsettledEnd]) -> _EndCounts:
    return tuple((end, ends[end]) for end in UnsettledEnd if ends[end])


def _require_parents(leg_two: Iterable[ShadowCell], leg_one_ids: set[str]) -> None:
    for cell in leg_two:
        if cell.parent_cell_id not in leg_one_ids:
            raise ValueError(
                f'consequence cell {cell.cell_id!r}: parent_cell_id {cell.parent_cell_id!r} '
                f'names no architect cell of this project and candidate'
            )


def _counted(kinds: Iterable[str]) -> tuple[tuple[str, int], ...]:
    return tuple(sorted(Counter(kinds).items()))


_SHAPE_RULES: Mapping[ShadowShape, _ShapeRule] = MappingProxyType({
    ShadowShape.IMPLEMENTER: _ShapeRule(
        outcome_name='usable', needs_reference=True, verdict=_implementer_verdict,
        terminal_kinds=_own_terminal_kinds,
    ),
    # Leg 2 is the incumbent implementer on the candidate's plan, scored as an implementer cell (C4).
    ShadowShape.ARCHITECT_CONSEQUENCE: _ShapeRule(
        outcome_name='usable', needs_reference=True, verdict=_implementer_verdict,
        terminal_kinds=_leg_one_terminal_kinds,
    ),
    # The candidate's own plan executed by itself, scored as the implementer shape (C4).
    ShadowShape.END_TO_END: _ShapeRule(
        outcome_name='usable', needs_reference=True, verdict=_implementer_verdict,
        terminal_kinds=_own_terminal_kinds,
    ),
})


def _shape_rule(shape: ShadowShape) -> _ShapeRule:
    try:
        return _SHAPE_RULES[shape]
    except KeyError:
        raise UnsupportedShapeError(
            f'the shadow report has no rule for shape {shape.value!r}; '
            f'supported shapes: {", ".join(sorted(_SHAPE_RULES))}'
        ) from None


async def read_shadow_report(
    db_path: Path,
    *,
    project_id: str,
    shape: ShadowShape,
    candidate: str | None,
    n_min: int,
) -> ShadowReport:
    """Report *project_id*'s *shape* cells in the runs.db at *db_path*, optionally one candidate's."""
    rule = _shape_rule(shape)
    if not db_path.is_file():
        raise RunsDbMissingError(db_path)
    store = RunStore(db_path)
    query = ShadowCellQuery(project_id, shape=shape, candidate=candidate)
    cells = store.find_shadow_cells(query)
    readings = {
        cell.cell_id: _read_settled_cell(cell, rule)
        for cell in cells
        if cell.state is ShadowCellState.SETTLED
    }
    splits = rule.terminal_kinds(
        cells, readings, lambda other: store.find_shadow_cells(replace(query, shape=other)),
    )
    pairs = [r.cell for r in readings.values() if isinstance(r, _ScoredCell) and r.paired]
    production_costs = await _production_costs(db_path, project_id, pairs)
    groups = _group_by_line(cells)
    lines = tuple(
        _summarise_line(
            key, groups.get(key, ()), readings, splits.get(key, _KindSplit()),
            production_costs, n_min,
        )
        for key in sorted(groups.keys() | splits.keys())
    )
    return ShadowReport(project_id, db_path, shape, n_min, lines, _judging(shape, cells))


def _judging(shape: ShadowShape, cells: Iterable[ShadowCell]) -> JudgingReport | None:
    """The judgements stored beside the cells' results: implementer cells only, where the control runs."""
    if shape is not ShadowShape.IMPLEMENTER:
        return None
    stored = read_judgements(cells)
    if not stored.records and not stored.unreadable:
        return None
    return build_judging_report(stored.records, unreadable=stored.unreadable)


def _read_settled_cell(cell: ShadowCell, rule: _ShapeRule) -> _Reading:
    reference = _reference_of(cell)
    loaded = _load_cell_result(cell)
    if isinstance(loaded, MissingResult):
        return loaded
    metrics, raw = loaded
    verdict = rule.verdict(metrics, reference)
    return _ScoredCell(
        cell=cell,
        verdict=verdict,
        paired=rule.pairs(reference) and verdict is not CellVerdict.UNREVIEWED,
        terminal_kind=_kind_of(raw),
    )


def _read_terminal_kind(cell: ShadowCell) -> str | MissingResult:
    loaded = _load_cell_result(cell)
    return loaded if isinstance(loaded, MissingResult) else _kind_of(loaded[1])


def _kind_of(raw: dict[str, Any]) -> str:
    kind = terminal_kind_of(raw)
    return UNMEASURED_KIND if kind is None else kind


def _load_cell_result(cell: ShadowCell) -> tuple[EvalMetrics, dict[str, Any]] | MissingResult:
    if cell.result_path is None:
        return MissingResult(cell.cell_id, cell.task_id, None, 'the row names no result_path')
    try:
        return _load_metrics(cell.result_path)
    except ResultLoadError as e:
        return MissingResult(cell.cell_id, cell.task_id, cell.result_path, e.detail)


def _reference_of(cell: ShadowCell) -> ShadowReference:
    if cell.reference_kind is None:
        raise ValueError(f'shadow cell {cell.cell_id!r} is settled but carries no reference_kind')
    try:
        return ShadowReference(cell.reference_kind, cell.reference_sha)
    except ValueError as e:
        raise ValueError(f'shadow cell {cell.cell_id!r}: {e}') from e


def _load_metrics(path: Path) -> tuple[EvalMetrics, dict[str, Any]]:
    raw = load_result(path).metrics
    try:
        return EvalMetrics.from_dict(raw), raw
    except (ValueError, TypeError, AttributeError) as e:
        raise ResultLoadError(path, f'unreadable metrics: {type(e).__name__}: {e}') from e


async def _production_costs(
    db_path: Path, project_id: str, pairs: Sequence[ShadowCell],
) -> dict[str, float]:
    """Production's spend on each pair's task after the cell opened, keyed by cell id.

    The window fits the implementer shape, which opens at production's
    PLAN -> EXECUTE edge. An end-to-end cell opens at production's PLAN
    entry, so the window covers production's whole run: on that line both
    cost columns are whole-run dollars per done. A consequence leg 2 opens
    when its leg 1 finishes, so on that line the figure can omit production's
    early implementer spend or include its architect spend (ticket
    tkt_0RXZ8YE0BBTXKGRFYR5B6VAJ3C).
    """
    if not pairs:
        return {}
    async with CostStore(db_path) as costs:
        return {
            cell.cell_id: await costs.task_invocation_cost(
                project_id, cell.task_id, since=cell.opened_at,
            )
            for cell in pairs
        }


def _group_by_line(cells: Iterable[ShadowCell]) -> dict[LineKey, list[ShadowCell]]:
    groups: defaultdict[LineKey, list[ShadowCell]] = defaultdict(list)
    for cell in cells:
        groups[LineKey.of(cell)].append(cell)
    return groups


def _summarise_line(
    key: LineKey,
    cells: Sequence[ShadowCell],
    readings: Mapping[str, _Reading],
    split: _KindSplit,
    production_costs: Mapping[str, float],
    n_min: int,
) -> ReportLine:
    """One line from its cells, their settled readings, its terminal_kind split and production's cost on each pair."""
    read = [readings[cell.cell_id] for cell in cells if cell.cell_id in readings]
    scored = [r for r in read if isinstance(r, _ScoredCell)]
    pairs = [r for r in scored if r.paired]
    all_settled = AllSettled.of(scored)
    unreviewed = all_settled.unreviewed
    ends = Counter(end for cell in cells if (end := _unsettled_end(cell)) is not None)
    landed = read_arm_records(pair.cell for pair in pairs)
    return ReportLine(
        key=key,
        unpaired=len(scored) - len(pairs) - unreviewed,
        unreviewed=unreviewed,
        cap_excluded=ends[UnsettledEnd.CAP_EXCLUDED],
        stuck=ends[UnsettledEnd.STUCK],
        expired=ends[UnsettledEnd.EXPIRED],
        failed=ends[UnsettledEnd.FAILED],
        lost_to_restarts=ends[UnsettledEnd.LOST_TO_RESTARTS],
        rerun=sum(cell.attempts > 1 for cell in cells),
        abandoned_cost_usd=_abandoned(cell.abandoned_cost_usd for cell in cells),
        abandoned_cost_credits=_abandoned(cell.abandoned_cost_credits for cell in cells),
        primary=bootstrap_mean_ci(
            [float(pair.usable) - _PRODUCTION_USABLE_ON_A_PAIR for pair in pairs]
        ),
        candidate_cost=_candidate_cost(key.cost_basis, pairs),
        incumbent_cost=_incumbent_cost([production_costs[p.cell.cell_id] for p in pairs]),
        terminal_kinds=split.counts,
        leg_one_ended=split.leg_one_ended,
        result_missing=(*(r for r in read if isinstance(r, MissingResult)), *split.missing),
        landed_tests=line_shares(landed.records) if landed.records and not landed.unreadable else None,
        landed_tests_unreadable=landed.unreadable,
        all_settled=all_settled,
        n_min=n_min,
    )


def _abandoned(spends: Iterable[float | None]) -> float | None:
    """The summed abandoned spend, None when any attempt's was not measured."""
    total = 0.0
    for spend in spends:
        if spend is None:
            return None
        total += spend
    return total


def _candidate_cost(basis: CostBasis, pairs: Sequence[_ScoredCell]) -> CostPerUsable:
    """The row's own spend is the authority (PRD decision 11), never the result JSON's."""
    usable = sum(pair.usable for pair in pairs)
    credits = sum(pair.cell.cost_credits for pair in pairs)
    return CostPerUsable(
        usd_per_usable=_per(sum(pair.cell.cost_usd for pair in pairs), usable),
        credits_per_usable=_per(credits, usable) if basis.imputes_dollars else None,
        cost_basis=basis,
    )


def _incumbent_cost(production_usd: Sequence[float]) -> CostPerUsable:
    return CostPerUsable(
        usd_per_usable=_per(sum(production_usd), len(production_usd)),
        credits_per_usable=None,
        cost_basis=PRODUCTION_COST_BASIS,
    )


def _per(total: float, count: int) -> float | None:
    return total / count if count else None


def render_text(report: ShadowReport) -> str:
    """The report as a preamble, a column-aligned table and any result_missing detail."""
    sections = [_preamble(report)]
    if report.lines:
        sections.append(_aligned([_COLUMNS, *(_row_cells(line) for line in report.lines)]))
        sections.append(_all_settled_section(report.lines))
    else:
        sections.append('no shadow cells match')
    trailer = [*_missing_trailer(report), *_unreadable_landed_trailer(report)]
    if trailer:
        sections.append('\n'.join(trailer))
    if report.judging is not None:
        sections.append(render_judging(report.judging).rstrip('\n'))
    return '\n\n'.join(sections) + '\n'


def _preamble(report: ShadowReport) -> str:
    return '\n'.join((
        f'shadow-eval report: project {report.project_id}, shape {report.shape.value}',
        f'runs.db: {report.db_path}',
        underpowered_wording(report.n_min),
    ))


def underpowered_wording(n_min: int) -> str:
    """How every shadow report words its UNDERPOWERED threshold."""
    return (
        f'n_min {n_min}: a line with fewer pairs is UNDERPOWERED '
        f'(provisional, PRD open question 2; not a power calculation)'
    )


def _row_cells(line: ReportLine) -> tuple[str, ...]:
    return (
        line.key.shape.value,
        line.key.candidate,
        line.key.incumbent,
        *(str(count) for count in (
            line.pairs, line.unpaired, line.unreviewed, line.cap_excluded, line.stuck,
            line.expired, line.failed, line.lost_to_restarts, line.rerun,
        )),
        _difference(line.primary),
        _dollars(line.candidate_cost),
        _dollars(line.incumbent_cost),
        _abandoned_dollars(line),
        _credits(line.candidate_cost),
        _credits(line.incumbent_cost),
        _joined((
            *(f'{kind}:{count}' for kind, count in line.terminal_kinds),
            *(f'{_LEG_ONE_PREFIX}{end.value}:{count}' for end, count in line.leg_one_ended),
        )),
        _landed_figure(line),
        _joined(tag.value for tag in line.tags),
    )


def _all_settled_section(lines: Sequence[ReportLine]) -> str:
    return '\n'.join((_ALL_SETTLED_TITLE, _aligned([_ALL_SETTLED_COLUMNS, *map(_all_settled_cells, lines)])))


def _all_settled_cells(line: ReportLine) -> tuple[str, ...]:
    everything = line.all_settled
    rate = _NO_FIGURE if everything.rate is None else f'{everything.rate:.2f}'
    return (
        line.key.candidate, line.key.incumbent,
        str(everything.settled), str(everything.unreviewed), str(everything.usable), rate,
    )


def _landed_figure(line: ReportLine) -> str:
    """The landed-test shares, '?' when a paired cell's record could not be read, '-' when no pair has one."""
    if line.landed_tests_unreadable:
        return _UNREADABLE_FIGURE
    return _NO_FIGURE if line.landed_tests is None else headline_shares(line.landed_tests)


def _difference(primary: PairedDifference) -> str:
    if primary.mean is None:
        return _NO_FIGURE
    if primary.ci_low is None or primary.ci_high is None:
        return f'{primary.mean:+.3f}'
    return f'{primary.mean:+.3f} [{primary.ci_low:+.3f}, {primary.ci_high:+.3f}]'


def _dollars(cost: CostPerUsable) -> str:
    if cost.usd_per_usable is None:
        return _NO_FIGURE
    return _dollar_figure(cost.usd_per_usable, imputed=cost.usd_imputed)


def _abandoned_dollars(line: ReportLine) -> str:
    """'-' when no attempt was abandoned, 'unmeasured' while any abandoned attempt's spend is unknown.

    A re-run cell abandoned its earlier attempts; a cell lost to restarts
    abandoned its final one too, even at its first attempt.
    """
    if not (line.rerun or line.lost_to_restarts):
        return _NO_FIGURE
    if line.abandoned_cost_usd is None:
        return _UNMEASURED_FIGURE
    return _dollar_figure(line.abandoned_cost_usd, imputed=line.key.cost_basis.imputes_dollars)


def _dollar_figure(usd: float, *, imputed: bool) -> str:
    """The only formatter of a dollar figure, so an imputed one can never print untagged."""
    figure = f'{usd:.2f}'
    return f'{figure} [imputed]' if imputed else figure


def _credits(cost: CostPerUsable) -> str:
    return _NO_FIGURE if cost.credits_per_usable is None else f'{cost.credits_per_usable:.2f}'


def _joined(items: Iterable[str]) -> str:
    return ','.join(items) or _NO_FIGURE


def _aligned(rows: Sequence[Sequence[str]]) -> str:
    widths = [max(len(row[column]) for row in rows) for column in range(len(rows[0]))]
    return '\n'.join(
        _COLUMN_GAP.join(
            cell.ljust(width) for cell, width in zip(row, widths, strict=True)
        ).rstrip()
        for row in rows
    )


def _unreadable_landed_trailer(report: ShadowReport) -> list[str]:
    return [
        f'landed_tests_unreadable: cell {gap.cell_id} task {gap.task_id} ({gap.candidate}) {gap.path}: {gap.detail}'
        for line in report.lines
        for gap in line.landed_tests_unreadable
    ]


def _missing_trailer(report: ShadowReport) -> list[str]:
    trailer = [
        f'result_missing: cell {gap.cell_id} task {gap.task_id} ({line.key.candidate}) '
        f'{_NO_FIGURE if gap.result_path is None else gap.result_path}: {gap.detail}'
        for line in report.lines
        for gap in line.result_missing
    ]
    if not report.complete:
        trailer.append(
            f'INCOMPLETE: {len(trailer)} settled cell(s) have no readable result and are '
            f'counted in no column; this is not a complete measurement'
        )
    return trailer
