"""The shadow-eval report: one paired line per candidate over a project's shadow_cells rows.

Contract: plans/live-shadow-eval-prd.md C5. A settled cell's verdict is C4's,
from ``shadow_scoring.implementer_verdict``; an unreviewed cell is counted on
its own and never paired. A line also carries the landed-test shares of its
paired cells' records (``landed_test_report.line_shares``), and an all-settled
line: usable over every readable settled cell, referenced or not. The
implementer shape's report carries the stored side-by-side judgements
(``shadow_judge_report``), pre-registered in plans/live-shadow-eval-prd.md
§"Blind side-by-side judging (task 11771)".

This module renders its own sections (``render_paired_section`` and its
siblings); ``shadow_full_report`` is the one composer that orders them.

The architect shape (leg 1) has its own line, ``ArchitectLine``: its outcome
is planned, not usable, its plan_quality is a secondary mean, and it carries
no production cost, since production's architect spend cannot be separated
from the rest of its run (ticket tkt_0RXZ8YE0BBTXKGRFYR5B6VAJ3C).
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
from pathlib import Path
from typing import Any, TypeVar

from shared.cost_store import CostStore

from orchestrator.evals.landed_test_report import (
    LandedTestShares,
    UnreadableRecord,
    headline_shares,
    line_shares,
    read_arm_records,
)
from orchestrator.evals.paired_stats import PairedDifference, RatioDifference, bootstrap_mean_ci
from orchestrator.evals.shadow_cell_readings import (
    CellWindow,
    MissingResult,
    Reading,
    ScoredCell,
    ShapeCells,
    UnsettledEnd,
    read_shape_cells,
    shape_rule,
    unsettled_end,
)
from orchestrator.evals.shadow_judge_report import (
    JudgingReport,
    StoredJudgements,
    build_judging_report,
)
from orchestrator.run_store import RunStore, ShadowCell
from orchestrator.shadow_scoring import score_architect_cell
from orchestrator.shadow_storm_policy import PRODUCTION_COST_BASIS
from orchestrator.shadow_types import CostBasis, ShadowShape

__all__ = [
    'AllSettled',
    'ArchitectLine',
    'CellTime',
    'CostPerOutcome',
    'IterationsPerStep',
    'LineKey',
    'LineTag',
    'MeanScore',
    'ReportLine',
    'RunsDbMissingError',
    'ShadowReport',
    'StratumLine',
    'abandoned_figure',
    'abandoned_spend',
    'cost_figure',
    'cost_per_outcome',
    'credits_figure',
    'difference_dict',
    'difference_figure',
    'dollar_figure',
    'is_underpowered',
    'kind_counts_figure',
    'ratio_difference_dict',
    'ratio_dollar_figure',
    'PAIRED_TITLE',
    'read_shadow_report',
    'render_all_settled_section',
    'render_architect_section',
    'render_paired_section',
    'render_strata_section',
    'summarise_against_production',
    'trailer_lines',
    'underpowered_wording',
    'variance_figure',
]

_NO_FIGURE = '-'
_UNREADABLE_FIGURE = '?'
_UNMEASURED_FIGURE = 'unmeasured'
_COLUMN_GAP = '  '
_COLUMNS = (
    'shape', 'candidate', 'incumbent', 'pairs', 'unpaired', 'unreviewed', 'cap_excluded',
    'stuck', 'expired', 'failed', 'lost to restarts', 're-run', 'usable \u0394 [95% CI]', 'pair var',
    '$/usable cand', '$/usable inc', 'abandoned $', 'credits/usable cand', 'credits/usable inc',
    'terminal_kind', 'landed unmod/adapt/np/fail', 'iter/step', 'active min', 'waited min', 'tags',
)
PAIRED_TITLE = (
    "against production (secondary): each line paired against production's landed run "
    'on the same task'
)
_ALL_SETTLED_TITLE = (
    'all settled cells, referenced or not: usable over decided, unreviewed counted apart '
    '(the paired table above is the headline)'
)
_ALL_SETTLED_COLUMNS = (
    'shape', 'candidate', 'incumbent', 'settled', 'unreviewed', 'usable', 'usable/decided',
)
_ARCHITECT_TITLE = (
    'architect (leg 1): planned over the pairs, plan_quality the secondary reference-judged '
    "score; no production cost, since production's architect spend cannot be separated"
)
_ARCHITECT_COLUMNS = (
    'candidate', 'incumbent', 'settled', 'pairs', 'unpaired', 'cap_excluded', 'stuck', 'expired',
    'failed', 'lost to restarts', 're-run', 'planned \u0394 [95% CI]', 'pair var',
    'plan_quality (n)', '$/planned cand', 'abandoned $', 'credits/planned cand', 'terminal_kind',
    'tags',
)
# On a pair production landed, so production's side of the difference is usable.
_PRODUCTION_USABLE_ON_A_PAIR = 1.0
_LEG_ONE_PREFIX = 'leg1_'
_SECONDS_PER_MINUTE = 60.0
_STRATA_TITLE = "per stratum: each line's own figures over one stratum's cells (repo/kind/path)"
_STRATA_COLUMNS = (
    'shape', 'candidate', 'stratum', 'pairs', 'outcome \u0394 [95% CI]', 'pair var', '$/outcome cand',
    '$/outcome inc', 'tags',
)
_STRATUM_JOIN = '/'


class LineTag(StrEnum):
    CONTROL = 'CONTROL'
    UNDERPOWERED = 'UNDERPOWERED'
    RESULT_MISSING = 'result_missing'
    LANDED_TESTS_UNREADABLE = 'landed_tests_unreadable'


class RunsDbMissingError(FileNotFoundError):
    """The runs.db to report on does not exist; reading never creates one."""

    def __init__(self, db_path: Path) -> None:
        super().__init__(f'no runs.db at {db_path}')
        self.db_path = db_path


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
    def of(cls, scored: Sequence[ScoredCell]) -> AllSettled:
        return cls(len(scored), sum(r.undecided for r in scored), sum(r.succeeded for r in scored))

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

@dataclass(frozen=True)
class IterationsPerStep:
    """Implementer iterations per plan step over a line's readable settled cells that had a plan.

    ``ratio`` is a ratio of sums, so a long plan weighs more than a short
    one; ``max`` is the largest single cell's ratio.
    """

    cells: int
    ratio: float
    max: float

    @classmethod
    def of(cls, scored: Iterable[ScoredCell]) -> IterationsPerStep | None:
        planned = [r.metrics for r in scored if r.metrics.plan_steps > 0]
        if not planned:
            return None
        return cls(
            cells=len(planned),
            ratio=sum(m.iterations for m in planned) / sum(m.plan_steps for m in planned),
            max=max(m.iterations / m.plan_steps for m in planned),
        )

    def to_dict(self) -> dict[str, Any]:
        return {'cells': self.cells, 'ratio': self.ratio, 'max': self.max}


@dataclass(frozen=True)
class CellTime:
    """The mean of one time field in seconds over the cells that recorded it, and their count."""

    mean: float | None
    cells: int

    def __post_init__(self) -> None:
        if (self.mean is None) != (self.cells == 0):
            raise ValueError(
                f'CellTime: a mean exists exactly when a cell recorded the field '
                f'(got mean={self.mean!r}, cells={self.cells!r})'
            )

    @classmethod
    def of(cls, seconds: Iterable[float | None]) -> CellTime:
        recorded = [value for value in seconds if value is not None]
        return cls(sum(recorded) / len(recorded) if recorded else None, len(recorded))

    def to_dict(self) -> dict[str, Any]:
        return {'mean': self.mean, 'cells': self.cells}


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


@dataclass(frozen=True)
class StratumLine:
    """One line's figures over one stratum's cells, from the line's own summariser.

    ``incumbent_cost`` is None on an architect line, which carries no production cost.
    """

    stratum: tuple[str, str, str]
    unpaired: int
    primary: PairedDifference
    candidate_cost: CostPerOutcome
    incumbent_cost: CostPerOutcome | None
    tags: tuple[LineTag, ...]
    shape: ShadowShape

    @property
    def pairs(self) -> int:
        return self.primary.n

    @classmethod
    def of(cls, stratum: tuple[str, str, str], line: ReportLine | ArchitectLine) -> StratumLine:
        return cls(
            stratum=stratum,
            unpaired=line.unpaired,
            primary=line.primary,
            candidate_cost=line.candidate_cost,
            incumbent_cost=line.incumbent_cost if isinstance(line, ReportLine) else None,
            tags=line.tags,
            shape=line.key.shape,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            'stratum': list(self.stratum),
            'pairs': self.pairs,
            'unpaired': self.unpaired,
            'primary_outcome': _primary_dict(self.shape, self.primary),
            'candidate_cost': self.candidate_cost.to_dict(),
            'incumbent_cost': None if self.incumbent_cost is None else self.incumbent_cost.to_dict(),
            'tags': [tag.value for tag in self.tags],
        }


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
    candidate_cost: CostPerOutcome
    incumbent_cost: CostPerOutcome
    terminal_kinds: tuple[tuple[str, int], ...]
    leg_one_ended: _EndCounts
    result_missing: tuple[MissingResult, ...]
    landed_tests: LandedTestShares | None
    landed_tests_unreadable: tuple[UnreadableRecord, ...]
    all_settled: AllSettled
    iterations_per_step: IterationsPerStep | None
    active_time: CellTime
    waited_time: CellTime
    n_min: int
    control: str | None
    """The control arm's candidate name, if one is configured; its line is tagged CONTROL."""
    strata: tuple[StratumLine, ...] = ()

    @property
    def pairs(self) -> int:
        return self.primary.n

    @property
    def tags(self) -> tuple[LineTag, ...]:
        return _tags(
            self.key, self.control, self.pairs, self.n_min, self.result_missing,
            landed_tests_unreadable=bool(self.landed_tests_unreadable),
        )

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
            'primary_outcome': _primary_dict(self.key.shape, self.primary),
            'candidate_cost': self.candidate_cost.to_dict(),
            'incumbent_cost': self.incumbent_cost.to_dict(),
            'terminal_kind': dict(self.terminal_kinds),
            'leg_one_ended': {end.value: count for end, count in self.leg_one_ended},
            'tags': [tag.value for tag in self.tags],
            'result_missing': [gap.to_dict() for gap in self.result_missing],
            'landed_tests': None if self.landed_tests is None else self.landed_tests.to_dict(),
            'landed_tests_unreadable': [gap.to_dict() for gap in self.landed_tests_unreadable],
            'all_settled': self.all_settled.to_dict(),
            'iterations_per_step': (
                None if self.iterations_per_step is None else self.iterations_per_step.to_dict()
            ),
            'active_secs': self.active_time.to_dict(),
            'waited_secs': self.waited_time.to_dict(),
            'strata': [stratum.to_dict() for stratum in self.strata],
        }


def _tags(
    key: LineKey,
    control: str | None,
    pairs: int,
    n_min: int,
    result_missing: Sequence[MissingResult],
    *,
    landed_tests_unreadable: bool = False,
) -> tuple[LineTag, ...]:
    flagged = (
        (LineTag.CONTROL, key.candidate == control),
        (LineTag.UNDERPOWERED, is_underpowered(pairs, n_min)),
        (LineTag.RESULT_MISSING, bool(result_missing)),
        (LineTag.LANDED_TESTS_UNREADABLE, landed_tests_unreadable),
    )
    return tuple(tag for tag, raised in flagged if raised)


@dataclass(frozen=True)
class MeanScore:
    """The mean of a score over the ``n`` cells that have one."""

    n: int
    mean: float | None

    def __post_init__(self) -> None:
        if (self.mean is None) != (self.n == 0):
            raise ValueError(
                f'MeanScore: a mean exists exactly when a cell has a score '
                f'(got n={self.n!r}, mean={self.mean!r})'
            )

    @classmethod
    def of(cls, scores: Iterable[float | None]) -> MeanScore:
        present = [score for score in scores if score is not None]
        return cls(len(present), sum(present) / len(present) if present else None)

    def to_dict(self) -> dict[str, Any]:
        return {'n': self.n, 'mean': self.mean}


@dataclass(frozen=True)
class ArchitectLine:
    """An architect (leg 1) line: planned against production's plan on the pairs, and the candidate's cost per plan.

    It carries no production cost: production's architect spend cannot be
    separated from the rest of its run (ticket tkt_0RXZ8YE0BBTXKGRFYR5B6VAJ3C).
    """

    key: LineKey
    settled: int
    """The line's readable settled cells."""
    unpaired: int
    cap_excluded: int
    stuck: int
    expired: int
    failed: int
    lost_to_restarts: int
    rerun: int
    abandoned_cost_usd: float | None
    abandoned_cost_credits: float | None
    primary: PairedDifference
    plan_quality: MeanScore
    """The reference-judged plan quality over the pairs whose judge had a reference."""
    candidate_cost: CostPerOutcome
    terminal_kinds: tuple[tuple[str, int], ...]
    result_missing: tuple[MissingResult, ...]
    n_min: int
    control: str | None
    strata: tuple[StratumLine, ...] = ()

    @property
    def pairs(self) -> int:
        return self.primary.n

    @property
    def tags(self) -> tuple[LineTag, ...]:
        return _tags(self.key, self.control, self.pairs, self.n_min, self.result_missing)

    def to_dict(self) -> dict[str, Any]:
        return {
            'shape': self.key.shape.value,
            'candidate': self.key.candidate,
            'incumbent': self.key.incumbent,
            'cost_basis': self.key.cost_basis.value,
            'pairs': self.pairs,
            'unpaired': self.unpaired,
            'cap_excluded': self.cap_excluded,
            'stuck': self.stuck,
            'expired': self.expired,
            'failed': self.failed,
            'lost_to_restarts': self.lost_to_restarts,
            'rerun': self.rerun,
            'abandoned_cost_usd': self.abandoned_cost_usd,
            'abandoned_cost_credits': self.abandoned_cost_credits,
            'primary_outcome': _primary_dict(self.key.shape, self.primary),
            'plan_quality': self.plan_quality.to_dict(),
            'candidate_cost': self.candidate_cost.to_dict(),
            'terminal_kind': dict(self.terminal_kinds),
            'tags': [tag.value for tag in self.tags],
            'result_missing': [gap.to_dict() for gap in self.result_missing],
            'strata': [stratum.to_dict() for stratum in self.strata],
        }


def _primary_dict(shape: ShadowShape, primary: PairedDifference) -> dict[str, Any]:
    return {
        'name': shape_rule(shape).outcome_name,
        'n': primary.n,
        'mean_difference': primary.mean,
        'ci95_low': primary.ci_low,
        'ci95_high': primary.ci_high,
        'variance': primary.variance,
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
    control: str | None = None
    architect_lines: tuple[ArchitectLine, ...] = ()
    """The architect shape's lines; empty for every other shape, as ``lines`` is for the architect."""
    window: CellWindow | None = None
    """The cells the report read; None for every cell."""

    @property
    def complete(self) -> bool:
        return not any(line.result_missing for line in (*self.lines, *self.architect_lines))

    def to_dict(self) -> dict[str, Any]:
        return {
            'project_id': self.project_id,
            'db_path': str(self.db_path),
            'shape': self.shape.value,
            'n_min': self.n_min,
            'complete': self.complete,
            'lines': [line.to_dict() for line in self.lines],
            'architect_lines': [line.to_dict() for line in self.architect_lines],
            'judging': None if self.judging is None else self.judging.to_dict(),
            'control': self.control,
            'window': None if self.window is None else self.window.to_dict(),
        }


def _terminal_kinds(shape_cells: ShapeCells) -> dict[LineKey, _KindSplit]:
    """Each line's split: over its own cells, or over its parents' for a shape whose rule names a parent shape."""
    if shape_rule(shape_cells.shape).parent_shape is None:
        return _own_terminal_kinds(shape_cells.cells, shape_cells.readings)
    return _leg_one_terminal_kinds(shape_cells)


def _own_terminal_kinds(
    cells: Sequence[ShadowCell], readings: Mapping[str, Reading],
) -> dict[LineKey, _KindSplit]:
    """Each line's split over its own readable settled cells."""
    return {
        key: _KindSplit(counts=_counted(
            reading.terminal_kind
            for cell in group
            if isinstance(reading := readings.get(cell.cell_id), ScoredCell)
        ))
        for key, group in _group_by_line(cells).items()
    }


def _leg_one_terminal_kinds(shape_cells: ShapeCells) -> dict[LineKey, _KindSplit]:
    """Each consequence line's split over its candidate's leg-1 architect cells.

    Leg 2 runs only on a plan, so its own results would hide every decline;
    the leg-1 population keeps a declining candidate in view (INV-11). A leg-1
    cell that ended without settling has no terminal kind, so it is counted by
    how it ended, keeping a candidate whose architect never finishes in view too.
    """
    leg_one = shape_cells.parents
    kinds: defaultdict[LineKey, list[str]] = defaultdict(list)
    missing: defaultdict[LineKey, list[MissingResult]] = defaultdict(list)
    ended: defaultdict[LineKey, Counter[UnsettledEnd]] = defaultdict(Counter)
    for parent in leg_one:
        key = replace(LineKey.of(parent), shape=shape_cells.shape)
        found = kinds[key]
        end = unsettled_end(parent)
        if end is not None:
            ended[key][end] += 1
        read = shape_cells.parent_kinds.get(parent.cell_id)
        if read is None:
            continue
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


def _counted(kinds: Iterable[str]) -> tuple[tuple[str, int], ...]:
    return tuple(sorted(Counter(kinds).items()))


async def read_shadow_report(
    db_path: Path,
    *,
    project_id: str,
    shape: ShadowShape,
    candidate: str | None,
    n_min: int,
    control: str | None = None,
    window: CellWindow | None = None,
) -> ShadowReport:
    """Report *project_id*'s *shape* cells in the runs.db at *db_path*, optionally one candidate's.

    *control* names the control arm's candidate (``shadow_eval.control``); its line is tagged CONTROL.
    *window* restricts every cell read, leg-1 cells and judgements included.
    """
    shape_rule(shape)
    if not db_path.is_file():
        raise RunsDbMissingError(db_path)
    shape_cells = read_shape_cells(RunStore(db_path), project_id, shape, candidate, window=window)
    return await summarise_against_production(
        shape_cells, db_path=db_path, project_id=project_id, n_min=n_min, control=control,
        window=window,
    )


async def summarise_against_production(
    shape_cells: ShapeCells,
    *,
    db_path: Path,
    project_id: str,
    n_min: int,
    control: str | None,
    window: CellWindow | None,
) -> ShadowReport:
    """The report over cells already read, with production's cost on each pair read from *db_path*.

    *window* is the one *shape_cells* was read under; the report records it.
    """
    pairs = [
        r.cell for r in shape_cells.readings.values() if isinstance(r, ScoredCell) and r.paired
    ]
    # An architect line carries no production cost, so its pairs read none.
    production_costs = (
        {} if shape_cells.shape is ShadowShape.ARCHITECT
        else await _production_costs(db_path, project_id, pairs)
    )
    report = _summarise(shape_cells, project_id, db_path, production_costs, n_min, control)
    return replace(report, window=window)


def _summarise(
    shape_cells: ShapeCells,
    project_id: str,
    db_path: Path,
    production_costs: Mapping[str, float],
    n_min: int,
    control: str | None,
) -> ShadowReport:
    """The report from one shape's readings and production's cost on each pair."""
    splits = _terminal_kinds(shape_cells)
    groups = _group_by_line(shape_cells.cells)
    keys = sorted(groups.keys() | splits.keys())
    judging = _judging(shape_cells.judgements)
    readings = shape_cells.readings
    if shape_cells.shape is ShadowShape.ARCHITECT:
        architect_lines = tuple(
            _stratified(
                lambda cells, split, key=key: _summarise_architect_line(
                    key, cells, readings, split, n_min, control,
                ),
                groups.get(key, ()), splits.get(key, _KindSplit()),
            )
            for key in keys
        )
        return ShadowReport(
            project_id, db_path, shape_cells.shape, n_min, (), judging, control, architect_lines,
        )
    lines = tuple(
        _stratified(
            lambda cells, split, key=key: _summarise_line(
                key, cells, readings, split, production_costs, n_min, control,
            ),
            groups.get(key, ()), splits.get(key, _KindSplit()),
        )
        for key in keys
    )
    return ShadowReport(project_id, db_path, shape_cells.shape, n_min, lines, judging, control)


_Line = TypeVar('_Line', ReportLine, ArchitectLine)


def _stratified(
    summarise: Callable[[Sequence[ShadowCell], _KindSplit], _Line],
    cells: Sequence[ShadowCell],
    split: _KindSplit,
) -> _Line:
    """The line over *cells*, with one StratumLine per stratum from the SAME summariser over that stratum's cells.

    A stratum shows no terminal kinds, so it is summarised with an empty split.
    """
    by_stratum: defaultdict[tuple[str, str, str], list[ShadowCell]] = defaultdict(list)
    for cell in cells:
        by_stratum[cell.stratum].append(cell)
    return replace(summarise(cells, split), strata=tuple(
        StratumLine.of(stratum, summarise(group, _KindSplit()))
        for stratum, group in sorted(by_stratum.items())
    ))


def _judging(stored: StoredJudgements) -> JudgingReport | None:
    """The stored side-by-side judgements as a report, None when none is stored, readable or not."""
    if not stored.records and not stored.unreadable:
        return None
    return build_judging_report(stored.records, unreadable=stored.unreadable)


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
    readings: Mapping[str, Reading],
    split: _KindSplit,
    production_costs: Mapping[str, float],
    n_min: int,
    control: str | None,
) -> ReportLine:
    """One line from its cells, their settled readings, its terminal_kind split and production's cost on each pair."""
    read = [readings[cell.cell_id] for cell in cells if cell.cell_id in readings]
    scored = [r for r in read if isinstance(r, ScoredCell)]
    pairs = [r for r in scored if r.paired]
    all_settled = AllSettled.of(scored)
    unreviewed = all_settled.unreviewed
    ends = _ends_of(cells)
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
        abandoned_cost_usd=abandoned_spend(cell.abandoned_cost_usd for cell in cells),
        abandoned_cost_credits=abandoned_spend(cell.abandoned_cost_credits for cell in cells),
        primary=bootstrap_mean_ci(
            [float(pair.succeeded) - _PRODUCTION_USABLE_ON_A_PAIR for pair in pairs]
        ),
        candidate_cost=_candidate_cost(key.cost_basis, pairs),
        incumbent_cost=_incumbent_cost(production_costs, pairs),
        terminal_kinds=split.counts,
        leg_one_ended=split.leg_one_ended,
        result_missing=(*(r for r in read if isinstance(r, MissingResult)), *split.missing),
        landed_tests=line_shares(landed.records) if landed.records and not landed.unreadable else None,
        landed_tests_unreadable=landed.unreadable,
        all_settled=all_settled,
        iterations_per_step=IterationsPerStep.of(scored),
        active_time=CellTime.of(r.metrics.active_secs for r in scored),
        waited_time=CellTime.of(r.metrics.waited_secs for r in scored),
        n_min=n_min,
        control=control,
    )


def _summarise_architect_line(
    key: LineKey,
    cells: Sequence[ShadowCell],
    readings: Mapping[str, Reading],
    split: _KindSplit,
    n_min: int,
    control: str | None,
) -> ArchitectLine:
    """One architect line: planned against production's plan on each landed pair."""
    read = [readings[cell.cell_id] for cell in cells if cell.cell_id in readings]
    scored = [r for r in read if isinstance(r, ScoredCell)]
    pairs = [r for r in scored if r.paired]
    ends = _ends_of(cells)
    return ArchitectLine(
        key=key,
        settled=len(scored),
        unpaired=len(scored) - len(pairs),
        cap_excluded=ends[UnsettledEnd.CAP_EXCLUDED],
        stuck=ends[UnsettledEnd.STUCK],
        expired=ends[UnsettledEnd.EXPIRED],
        failed=ends[UnsettledEnd.FAILED],
        lost_to_restarts=ends[UnsettledEnd.LOST_TO_RESTARTS],
        rerun=sum(cell.attempts > 1 for cell in cells),
        abandoned_cost_usd=abandoned_spend(cell.abandoned_cost_usd for cell in cells),
        abandoned_cost_credits=abandoned_spend(cell.abandoned_cost_credits for cell in cells),
        # Production planned every task it landed.
        primary=bootstrap_mean_ci(
            [float(pair.succeeded) - _PRODUCTION_USABLE_ON_A_PAIR for pair in pairs]
        ),
        plan_quality=MeanScore.of(
            score_architect_cell(pair.metrics, pair.reference, plan=None).plan_quality
            for pair in pairs
        ),
        candidate_cost=_candidate_cost(key.cost_basis, pairs),
        terminal_kinds=split.counts,
        result_missing=tuple(r for r in read if isinstance(r, MissingResult)),
        n_min=n_min,
        control=control,
    )


def _ends_of(cells: Iterable[ShadowCell]) -> Counter[UnsettledEnd]:
    return Counter(end for cell in cells if (end := unsettled_end(cell)) is not None)


def abandoned_spend(spends: Iterable[float | None]) -> float | None:
    """The summed abandoned spend, None when any attempt's was not measured."""
    total = 0.0
    for spend in spends:
        if spend is None:
            return None
        total += spend
    return total


def _candidate_cost(basis: CostBasis, pairs: Sequence[ScoredCell]) -> CostPerOutcome:
    """The row's own spend is the authority (PRD decision 11), never the result JSON's."""
    return cost_per_outcome(
        usd=sum(pair.cell.cost_usd for pair in pairs),
        credits=sum(pair.cell.cost_credits for pair in pairs) if basis.imputes_dollars else None,
        outcomes=sum(pair.succeeded for pair in pairs),
        basis=basis,
    )


def _incumbent_cost(
    production_costs: Mapping[str, float], pairs: Sequence[ScoredCell],
) -> CostPerOutcome:
    """Production's spend on the pairs over production's usable outcomes on them."""
    return cost_per_outcome(
        usd=sum(production_costs[pair.cell.cell_id] for pair in pairs),
        credits=None,
        outcomes=sum(_PRODUCTION_USABLE_ON_A_PAIR for _ in pairs),
        basis=PRODUCTION_COST_BASIS,
    )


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


def render_paired_section(lines: Sequence[ReportLine]) -> list[str]:
    """The lines paired against production under their title, CONTRACTED columns; none without a line."""
    if not lines:
        return []
    return [PAIRED_TITLE, _aligned([_COLUMNS, *map(_row_cells, lines)])]


def render_architect_section(lines: Sequence[ArchitectLine]) -> list[str]:
    """The architect (leg 1) lines under their title; none without a line."""
    if not lines:
        return []
    return [_ARCHITECT_TITLE, _aligned([_ARCHITECT_COLUMNS, *map(_architect_cells, lines)])]


def render_strata_section(lines: Sequence[ReportLine | ArchitectLine]) -> list[str]:
    """Every line's strata under their title; none without a stratum."""
    rows = _strata_rows(lines)
    if not rows:
        return []
    return [_STRATA_TITLE, _aligned([_STRATA_COLUMNS, *rows])]


def render_all_settled_section(lines: Sequence[ReportLine]) -> list[str]:
    """Every workflow line's all-settled figures under their title; none without a line.

    The rows of every shape share one table, each named by its shape: a real
    slate reuses one candidate name across shapes, so the name alone does not
    identify a line.
    """
    if not lines:
        return []
    return [_ALL_SETTLED_TITLE, _aligned([_ALL_SETTLED_COLUMNS, *map(_all_settled_cells, lines)])]


def trailer_lines(lines: Sequence[ReportLine | ArchitectLine]) -> list[str]:
    """Each result_missing cell, the INCOMPLETE verdict when there is one, then each unreadable landed-test record."""
    missing = [
        f'result_missing: cell {gap.cell_id} task {gap.task_id} ({line.key.candidate}) '
        f'{_NO_FIGURE if gap.result_path is None else gap.result_path}: {gap.detail}'
        for line in lines
        for gap in line.result_missing
    ]
    if missing:
        missing.append(
            f'INCOMPLETE: {len(missing)} settled cell(s) have no readable result and are '
            f'counted in no column; this is not a complete measurement'
        )
    unreadable = [
        f'landed_tests_unreadable: cell {gap.cell_id} task {gap.task_id} ({gap.candidate}) {gap.path}: {gap.detail}'
        for line in lines
        if isinstance(line, ReportLine)
        for gap in line.landed_tests_unreadable
    ]
    return [*missing, *unreadable]


def is_underpowered(n: int, n_min: int) -> bool:
    """Whether *n* pairs fall short of *n_min*: the one home of the UNDERPOWERED threshold."""
    return n < n_min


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
        difference_figure(line.primary),
        variance_figure(line.primary),
        cost_figure(line.candidate_cost),
        cost_figure(line.incumbent_cost),
        _abandoned_dollars(line),
        credits_figure(line.candidate_cost),
        credits_figure(line.incumbent_cost),
        _joined((
            *(f'{kind}:{count}' for kind, count in line.terminal_kinds),
            *(f'{_LEG_ONE_PREFIX}{end.value}:{count}' for end, count in line.leg_one_ended),
        )),
        _landed_figure(line),
        _iterations_figure(line.iterations_per_step),
        _minutes(line.active_time),
        _minutes(line.waited_time),
        _joined(tag.value for tag in line.tags),
    )


def _architect_cells(line: ArchitectLine) -> tuple[str, ...]:
    quality = line.plan_quality
    return (
        line.key.candidate,
        line.key.incumbent,
        *(str(count) for count in (
            line.settled, line.pairs, line.unpaired, line.cap_excluded, line.stuck, line.expired,
            line.failed, line.lost_to_restarts, line.rerun,
        )),
        difference_figure(line.primary),
        variance_figure(line.primary),
        _NO_FIGURE if quality.mean is None else f'{quality.mean:.2f} ({quality.n})',
        cost_figure(line.candidate_cost),
        _abandoned_dollars(line),
        credits_figure(line.candidate_cost),
        kind_counts_figure(line.terminal_kinds),
        _joined(tag.value for tag in line.tags),
    )


def _strata_rows(lines: Iterable[ReportLine | ArchitectLine]) -> list[tuple[str, ...]]:
    return [
        (
            line.key.shape.value,
            line.key.candidate,
            _STRATUM_JOIN.join(stratum.stratum),
            str(stratum.pairs),
            difference_figure(stratum.primary),
            variance_figure(stratum.primary),
            cost_figure(stratum.candidate_cost),
            _NO_FIGURE if stratum.incumbent_cost is None else cost_figure(stratum.incumbent_cost),
            _joined(tag.value for tag in stratum.tags),
        )
        for line in lines
        for stratum in line.strata
    ]


def _all_settled_cells(line: ReportLine) -> tuple[str, ...]:
    everything = line.all_settled
    rate = _NO_FIGURE if everything.rate is None else f'{everything.rate:.2f}'
    return (
        line.key.shape.value, line.key.candidate, line.key.incumbent,
        str(everything.settled), str(everything.unreviewed), str(everything.usable), rate,
    )


def _landed_figure(line: ReportLine) -> str:
    """The landed-test shares, '?' when a paired cell's record could not be read, '-' when no pair has one."""
    if line.landed_tests_unreadable:
        return _UNREADABLE_FIGURE
    return _NO_FIGURE if line.landed_tests is None else headline_shares(line.landed_tests)


def difference_figure(primary: PairedDifference) -> str:
    if primary.mean is None:
        return _NO_FIGURE
    if primary.ci_low is None or primary.ci_high is None:
        return f'{primary.mean:+.3f}'
    return f'{primary.mean:+.3f} [{primary.ci_low:+.3f}, {primary.ci_high:+.3f}]'


def variance_figure(primary: PairedDifference) -> str:
    return _NO_FIGURE if primary.variance is None else f'{primary.variance:.3f}'


def _iterations_figure(figure: IterationsPerStep | None) -> str:
    return _NO_FIGURE if figure is None else f'{figure.ratio:.2f} (max {figure.max:.2f})'


def _minutes(time: CellTime) -> str:
    if time.mean is None:
        return _NO_FIGURE
    return f'{time.mean / _SECONDS_PER_MINUTE:.1f} (n={time.cells})'


def cost_figure(cost: CostPerOutcome) -> str:
    if cost.usd_per_outcome is None:
        return _NO_FIGURE
    return dollar_figure(cost.usd_per_outcome, imputed=cost.usd_imputed)


def _abandoned_dollars(line: ReportLine | ArchitectLine) -> str:
    """'-' when no attempt was abandoned, 'unmeasured' while any abandoned attempt's spend is unknown.

    A re-run cell abandoned its earlier attempts; a cell lost to restarts
    abandoned its final one too, even at its first attempt.
    """
    return abandoned_figure(
        abandoned=bool(line.rerun or line.lost_to_restarts),
        usd=line.abandoned_cost_usd,
        imputed=line.key.cost_basis.imputes_dollars,
    )


def abandoned_figure(*, abandoned: bool, usd: float | None, imputed: bool) -> str:
    """The one wording of abandoned spend: '-' when nothing was abandoned, 'unmeasured' while any of it is unknown."""
    if not abandoned:
        return _NO_FIGURE
    if usd is None:
        return _UNMEASURED_FIGURE
    return dollar_figure(usd, imputed=imputed)


def kind_counts_figure(counts: Iterable[tuple[str, int]]) -> str:
    """A terminal_kind split as kind:count pairs, '-' when empty."""
    return _joined(f'{kind}:{count}' for kind, count in counts)


def ratio_dollar_figure(cost: RatioDifference, *, imputed: bool) -> str:
    """A dollar ratio-of-sums difference with its interval, through the one dollar formatter."""
    if cost.difference is None:
        return _NO_FIGURE
    interval = None if cost.ci_low is None or cost.ci_high is None else (cost.ci_low, cost.ci_high)
    return dollar_figure(cost.difference, imputed=imputed, signed=True, interval=interval)


def difference_dict(difference: PairedDifference) -> dict[str, Any]:
    """The machine form of a paired difference, as every shadow view carries it."""
    return {
        'n': difference.n,
        'mean_difference': difference.mean,
        'ci95_low': difference.ci_low,
        'ci95_high': difference.ci_high,
        'variance': difference.variance,
    }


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


def credits_figure(cost: CostPerOutcome) -> str:
    return _NO_FIGURE if cost.credits_per_outcome is None else f'{cost.credits_per_outcome:.2f}'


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
