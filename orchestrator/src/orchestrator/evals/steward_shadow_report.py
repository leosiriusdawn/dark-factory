"""The steward view of the shadow report: paired cost and action agreement per L0.

A steward pair is a settled steward cell whose ``StewardCellResult`` loads and
whose L0 has at least one production steward ``invocation_end`` row; that
L0's production figures sum across every production handling of it. One line
per (candidate arm, incumbent mode).

Separate from ``shadow_report.py`` because its subject differs: that report
scores a usable outcome per phase cell (C5), this one compares what two
steward session modes spent and decided on the same L0.
Design: ``plans/live-shadow-eval-prd.md`` (task 5820).
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from orchestrator.evals.paired_stats import PairedDifference, bootstrap_mean_ci
from orchestrator.evals.results import ResultLoadError
from orchestrator.evals.shadow_cell_readings import MissingResult
from orchestrator.evals.shadow_figures import NO_FIGURE, underpowered_wording
from orchestrator.evals.shadow_report import LineTag, RunsDbMissingError
from orchestrator.evals.table_render import optional_float_cell, render_fixed_table
from orchestrator.event_store import EventStore, EventType
from orchestrator.run_store import RunStore, ShadowCell, ShadowCellQuery
from orchestrator.shadow_steward import StewardCellResult, load_steward_result
from orchestrator.shadow_types import ShadowCellState, ShadowShape, StewardAction

__all__ = [
    'ArmFigures',
    'Disagreement',
    'StewardLine',
    'StewardReport',
    'TaskArmFigures',
    'read_steward_report',
    'render_steward_text',
]

CONFOUNDS = (
    'the shadow arm runs under null memory (no memory context, no fused-memory tools)',
    'its escalation tools are a recording escalation stub, so nothing it files takes effect',
    'it runs in a whole-worktree sandbox production does not',
    "its escalation reads answer from production's pending list as captured when production"
    " began the L0: only this task's records, no archived records and no later filings",
    'production caps each invocation at budgets.steward clamped by what remains of its steward'
    ' lifetime budget, while the shadow arm is capped at budgets.steward alone, with no lifetime'
    ' budget',
)
_STEWARD_ROLE = 'steward'
_GIVE_UP_ACTIONS = frozenset({StewardAction.ESCALATE, StewardAction.NONE})
_REPORT_READER = 'steward-shadow-report'
_COLUMNS = (
    'candidate', 'incumbent', 'pairs', 'unpaired', 'cap_excluded', 'expired', 'failed',
    'cost Δ $/L0 [95% CI]', 'turns sh/pr', 'duration s sh/pr', 'budget kills sh/pr',
    'fresh fallbacks sh/pr', 'verify pass/committed', 'agreement', 'tags',
)
_TASK_COLUMNS = ('candidate', 'task', 'spend $ sh/pr', 'give-ups sh/pr')
_DISAGREEMENT_COLUMNS = ('candidate', 'cell', 'task', 'escalation', 'shadow', 'production')


@dataclass(frozen=True)
class ArmFigures:
    """One figure for each arm of a pair: the shadow arm's and production's."""

    shadow: float | None
    production: float | None

    def to_dict(self) -> dict[str, Any]:
        return {'shadow': self.shadow, 'production': self.production}


@dataclass(frozen=True)
class Disagreement:
    cell_id: str
    task_id: str
    escalation_id: str
    shadow_action: StewardAction
    production_action: StewardAction

    def to_dict(self) -> dict[str, Any]:
        return {
            'cell_id': self.cell_id,
            'task_id': self.task_id,
            'escalation_id': self.escalation_id,
            'shadow_action': self.shadow_action.value,
            'production_action': self.production_action.value,
        }


@dataclass(frozen=True)
class TaskArmFigures:
    """One task's paired steward spend and give-ups per arm."""

    task_id: str
    spend_usd: ArmFigures
    give_ups: ArmFigures

    def to_dict(self) -> dict[str, Any]:
        return {
            'task_id': self.task_id,
            'spend_usd': self.spend_usd.to_dict(),
            'give_ups': self.give_ups.to_dict(),
        }


@dataclass(frozen=True)
class _Handlings:
    """Production's steward handlings of one L0, summed."""

    cost_usd: float
    turns: int
    duration_ms: int
    budget_kills: int
    resume_fallbacks: int


@dataclass(frozen=True)
class _Pair:
    cell: ShadowCell
    result: StewardCellResult
    production: _Handlings

    @property
    def production_action(self) -> StewardAction:
        action = None if self.cell.reference_kind is None else self.cell.reference_kind.steward_action
        if action is None:
            raise ValueError(
                f'steward cell {self.cell.cell_id!r} is settled on {self.cell.reference_kind!r}, '
                f'which names no steward action'
            )
        return action

    @property
    def agrees(self) -> bool:
        return self.result.action is self.production_action


@dataclass(frozen=True)
class StewardLine:
    candidate: str
    incumbent: str
    unpaired: int
    cap_excluded: int
    expired: int
    failed: int
    cost_delta: PairedDifference
    mean_turns: ArmFigures
    mean_duration_ms: ArmFigures
    budget_kills: ArmFigures
    fresh_fallbacks: ArmFigures
    verify_passed: int
    committed: int
    agreement_rate: float | None
    disagreements: tuple[Disagreement, ...]
    tasks: tuple[TaskArmFigures, ...]
    result_missing: tuple[MissingResult, ...]
    n_min: int

    @property
    def pairs(self) -> int:
        return self.cost_delta.n

    @property
    def tags(self) -> tuple[LineTag, ...]:
        flagged = (
            (LineTag.UNDERPOWERED, self.pairs < self.n_min),
            (LineTag.RESULT_MISSING, bool(self.result_missing)),
        )
        return tuple(tag for tag, raised in flagged if raised)

    def to_dict(self) -> dict[str, Any]:
        return {
            'candidate': self.candidate,
            'incumbent': self.incumbent,
            'pairs': self.pairs,
            'unpaired': self.unpaired,
            'cap_excluded': self.cap_excluded,
            'expired': self.expired,
            'failed': self.failed,
            'cost_delta': {
                'n': self.cost_delta.n,
                'mean_difference': self.cost_delta.mean,
                'ci95_low': self.cost_delta.ci_low,
                'ci95_high': self.cost_delta.ci_high,
            },
            'mean_turns': self.mean_turns.to_dict(),
            'mean_duration_ms': self.mean_duration_ms.to_dict(),
            'budget_kills': self.budget_kills.to_dict(),
            'fresh_fallbacks': self.fresh_fallbacks.to_dict(),
            'verify_passed': self.verify_passed,
            'committed': self.committed,
            'agreement_rate': self.agreement_rate,
            'disagreements': [entry.to_dict() for entry in self.disagreements],
            'tasks': [task.to_dict() for task in self.tasks],
            'tags': [tag.value for tag in self.tags],
            'result_missing': [gap.to_dict() for gap in self.result_missing],
        }


@dataclass(frozen=True)
class StewardReport:
    project_id: str
    db_path: Path
    n_min: int
    lines: tuple[StewardLine, ...]

    @property
    def complete(self) -> bool:
        return not any(line.result_missing for line in self.lines)

    def to_dict(self) -> dict[str, Any]:
        return {
            'project_id': self.project_id,
            'db_path': str(self.db_path),
            'shape': ShadowShape.STEWARD.value,
            'n_min': self.n_min,
            'complete': self.complete,
            'confounds': list(CONFOUNDS),
            'lines': [line.to_dict() for line in self.lines],
        }


def read_steward_report(
    db_path: Path, *, project_id: str, candidate: str | None, n_min: int,
) -> StewardReport:
    """Report *project_id*'s steward cells in the runs.db at *db_path*, optionally one arm's."""
    if not db_path.is_file():
        raise RunsDbMissingError(db_path)
    cells = RunStore(db_path).find_shadow_cells(
        ShadowCellQuery(project_id, shape=ShadowShape.STEWARD, candidate=candidate),
    )
    handlings = _ProductionHandlings(EventStore(db_path, _REPORT_READER))
    groups: defaultdict[tuple[str, str], list[ShadowCell]] = defaultdict(list)
    for cell in cells:
        groups[(cell.candidate, cell.incumbent)].append(cell)
    return StewardReport(project_id, db_path, n_min, tuple(
        _summarise_line(key, groups[key], handlings, n_min) for key in sorted(groups)
    ))


def _summarise_line(
    key: tuple[str, str], cells: Sequence[ShadowCell], handlings: _ProductionHandlings, n_min: int,
) -> StewardLine:
    states = Counter(cell.state for cell in cells)
    pairs: list[_Pair] = []
    missing: list[MissingResult] = []
    unpaired = 0
    for cell in cells:
        if cell.state is not ShadowCellState.SETTLED:
            continue
        reading = _read_pair(cell, handlings)
        if isinstance(reading, MissingResult):
            missing.append(reading)
        elif reading is None:
            unpaired += 1
        else:
            pairs.append(reading)
    return StewardLine(
        candidate=key[0],
        incumbent=key[1],
        unpaired=unpaired,
        cap_excluded=states[ShadowCellState.CAP_EXCLUDED],
        expired=states[ShadowCellState.EXPIRED],
        failed=states[ShadowCellState.FAILED],
        cost_delta=bootstrap_mean_ci([p.cell.cost_usd - p.production.cost_usd for p in pairs]),
        mean_turns=ArmFigures(
            _mean(p.result.turns for p in pairs), _mean(p.production.turns for p in pairs),
        ),
        mean_duration_ms=ArmFigures(
            _mean(p.result.duration_ms for p in pairs),
            _mean(p.production.duration_ms for p in pairs),
        ),
        budget_kills=ArmFigures(
            sum(p.result.budget_killed for p in pairs), sum(p.production.budget_kills for p in pairs),
        ),
        fresh_fallbacks=ArmFigures(
            sum(p.result.fresh_fallbacks for p in pairs),
            sum(p.production.resume_fallbacks for p in pairs),
        ),
        verify_passed=sum(p.result.verify_passed is True for p in pairs),
        committed=sum(p.result.committed for p in pairs),
        agreement_rate=_mean(float(p.agrees) for p in pairs),
        disagreements=tuple(_disagreement(p) for p in pairs if not p.agrees),
        tasks=_per_task(pairs),
        result_missing=tuple(missing),
        n_min=n_min,
    )


def _read_pair(cell: ShadowCell, handlings: _ProductionHandlings) -> _Pair | MissingResult | None:
    """The cell's pair, its missing result, or None when production never handled its L0."""
    if cell.result_path is None:
        return MissingResult(cell.cell_id, cell.task_id, None, 'the row names no result_path')
    try:
        result = load_steward_result(cell.result_path)
    except ResultLoadError as e:
        return MissingResult(cell.cell_id, cell.task_id, cell.result_path, e.detail)
    production = handlings.of(cell)
    return None if production is None else _Pair(cell, result, production)


_RowsByEscalation = dict[object, list[dict[str, Any]]]


class _ProductionHandlings:
    """Production's steward ``invocation_end`` rows, read once per task and indexed by escalation id."""

    def __init__(self, events: EventStore) -> None:
        self._events = events
        self._by_task: dict[str, _RowsByEscalation] = {}

    def of(self, cell: ShadowCell) -> _Handlings | None:
        rows = self._steward_rows(cell.task_id).get(cell.escalation_id)
        if not rows:
            return None
        data = [row.get('data') or {} for row in rows]
        return _Handlings(
            cost_usd=sum(row.get('cost_usd') or 0.0 for row in rows),
            turns=sum(int(entry.get('turns') or 0) for entry in data),
            duration_ms=sum(int(row.get('duration_ms') or 0) for row in rows),
            budget_kills=sum(entry.get('budget_killed') is True for entry in data),
            resume_fallbacks=sum(int(entry.get('resume_fallbacks') or 0) for entry in data),
        )

    def _steward_rows(self, task_id: str) -> _RowsByEscalation:
        if task_id not in self._by_task:
            by_escalation: defaultdict[object, list[dict[str, Any]]] = defaultdict(list)
            for row in self._events.fetch_events_by_type_all_runs(
                EventType.invocation_end, task_id=task_id,
            ):
                if row.get('role') == _STEWARD_ROLE:
                    by_escalation[(row.get('data') or {}).get('escalation_id')].append(row)
            self._by_task[task_id] = dict(by_escalation)
        return self._by_task[task_id]


def _disagreement(pair: _Pair) -> Disagreement:
    return Disagreement(
        cell_id=pair.cell.cell_id,
        task_id=pair.cell.task_id,
        escalation_id=pair.result.escalation_id,
        shadow_action=pair.result.action,
        production_action=pair.production_action,
    )


def _per_task(pairs: Sequence[_Pair]) -> tuple[TaskArmFigures, ...]:
    by_task: defaultdict[str, list[_Pair]] = defaultdict(list)
    for pair in pairs:
        by_task[pair.cell.task_id].append(pair)
    return tuple(
        TaskArmFigures(
            task_id=task_id,
            spend_usd=ArmFigures(
                sum(p.cell.cost_usd for p in task_pairs),
                sum(p.production.cost_usd for p in task_pairs),
            ),
            give_ups=ArmFigures(
                sum(p.result.action in _GIVE_UP_ACTIONS for p in task_pairs),
                sum(p.production_action in _GIVE_UP_ACTIONS for p in task_pairs),
            ),
        )
        for task_id, task_pairs in sorted(by_task.items())
    )


def _mean(values: Iterable[float]) -> float | None:
    collected = list(values)
    return sum(collected) / len(collected) if collected else None


def render_steward_text(report: StewardReport) -> str:
    """The steward view as a preamble, the per-line table, per-task spend, disagreements and any gaps."""
    sections = [_preamble(report)]
    if not report.lines:
        sections.append('no steward shadow cells match')
    else:
        sections.append('\n'.join(render_fixed_table(_COLUMNS, [_row(line) for line in report.lines])))
        sections.append('\n'.join(render_fixed_table(
            _TASK_COLUMNS, [_task_row(line, task) for line in report.lines for task in line.tasks],
            header='per task',
        )))
        disagreements = [_disagreement_row(line, d) for line in report.lines for d in line.disagreements]
        if disagreements:
            sections.append('\n'.join(render_fixed_table(
                _DISAGREEMENT_COLUMNS, disagreements, header='action disagreements',
            )))
    trailer = _missing_trailer(report)
    if trailer:
        sections.append('\n'.join(trailer))
    return '\n\n'.join(sections) + '\n'


def _preamble(report: StewardReport) -> str:
    return '\n'.join((
        f'shadow-eval steward report: project {report.project_id}, shape {ShadowShape.STEWARD.value}',
        f'runs.db: {report.db_path}',
        underpowered_wording(report.n_min),
        'known confounds of the pair beyond session mode:',
        *(f'- {confound}' for confound in CONFOUNDS),
    ))


def _row(line: StewardLine) -> dict[str, str]:
    seconds = ArmFigures(*(
        None if ms is None else ms / 1000
        for ms in (line.mean_duration_ms.shadow, line.mean_duration_ms.production)
    ))
    cells = (
        line.candidate,
        line.incumbent,
        *(str(count) for count in (
            line.pairs, line.unpaired, line.cap_excluded, line.expired, line.failed,
        )),
        _difference(line.cost_delta),
        _arms(line.mean_turns, precision=1),
        _arms(seconds, precision=1),
        _arms(line.budget_kills, precision=0),
        _arms(line.fresh_fallbacks, precision=0),
        f'{line.verify_passed}/{line.committed}',
        optional_float_cell(line.agreement_rate, precision=2),
        ','.join(tag.value for tag in line.tags) or NO_FIGURE,
    )
    return dict(zip(_COLUMNS, cells, strict=True))


def _task_row(line: StewardLine, task: TaskArmFigures) -> dict[str, str]:
    cells = (
        line.candidate, task.task_id,
        _arms(task.spend_usd, precision=2), _arms(task.give_ups, precision=0),
    )
    return dict(zip(_TASK_COLUMNS, cells, strict=True))


def _disagreement_row(line: StewardLine, entry: Disagreement) -> dict[str, str]:
    cells = (
        line.candidate, entry.cell_id, entry.task_id, entry.escalation_id,
        entry.shadow_action.value, entry.production_action.value,
    )
    return dict(zip(_DISAGREEMENT_COLUMNS, cells, strict=True))


def _arms(figures: ArmFigures, *, precision: int) -> str:
    return '/'.join(
        optional_float_cell(value, precision=precision) for value in (figures.shadow, figures.production)
    )


def _difference(delta: PairedDifference) -> str:
    if delta.mean is None:
        return NO_FIGURE
    if delta.ci_low is None or delta.ci_high is None:
        return f'{delta.mean:+.2f}'
    return f'{delta.mean:+.2f} [{delta.ci_low:+.2f}, {delta.ci_high:+.2f}]'


def _missing_trailer(report: StewardReport) -> list[str]:
    trailer = [
        f'result_missing: cell {gap.cell_id} task {gap.task_id} ({line.candidate}) '
        f'{NO_FIGURE if gap.result_path is None else gap.result_path}: {gap.detail}'
        for line in report.lines
        for gap in line.result_missing
    ]
    if not report.complete:
        trailer.append(
            f'INCOMPLETE: {len(trailer)} settled steward cell(s) have no readable result and are '
            f'counted in no column; this is not a complete measurement'
        )
    return trailer
