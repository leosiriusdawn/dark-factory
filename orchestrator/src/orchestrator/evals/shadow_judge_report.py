"""The side-by-side judging report: each candidate against the control, the two judges side by side.

Every figure is pre-registered in plans/live-shadow-eval-prd.md
§"Blind side-by-side judging (task 11771)". It informs a decision and makes
none: there is no decision rule.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Protocol

from orchestrator.evals.paired_stats import PairedDifference, bootstrap_mean_ci
from orchestrator.evals.shadow_judge_records import (
    FLIP_CEILING,
    JudgementLoadError,
    JudgeName,
    PairJudgement,
    Side,
    SwapOutcome,
    UnjudgedArm,
    UnreadableArm,
    load_judgement,
)
from orchestrator.evals.table_render import render_fixed_table
from orchestrator.run_store import ShadowCell

__all__ = [
    'BOTH_PASSED_TITLE',
    'JUDGING_TITLE',
    'PREREGISTRATION',
    'Agreement',
    'JudgeTag',
    'JudgeTally',
    'JudgingLine',
    'JudgingReport',
    'StoredJudgements',
    'SwapCheck',
    'build_judging_report',
    'read_judgements',
    'render_judging',
]

PREREGISTRATION = 'plans/live-shadow-eval-prd.md §"Blind side-by-side judging (task 11771)"'
JUDGING_TITLE = 'Blind side-by-side judging: each candidate against the control, by opus and by sol'
BOTH_PASSED_TITLE = 'the same, over pairs where both cells were usable (C4)'

_SCORE = MappingProxyType({Side.CANDIDATE: 1.0, Side.TIE: 0.5, Side.CONTROL: 0.0})
"""A task's score for the candidate: win 1, tie one half, loss 0."""

_COLUMNS = (
    'candidate', 'control', 'tasks',
    *(column for judge in JudgeName for column in (f'{judge.value} W/L/T/U', f'{judge.value} win [95% CI]')),
    'opus-sol', 'agree', 'tags',
)


class JudgeTag(StrEnum):
    UNRELIABLE = 'UNRELIABLE'
    """Flips exceed the ceiling's share of the judge's measured swap checks."""
    UNCHECKED = 'UNCHECKED'
    """The judge has verdicts but no measured swap check."""


class SkippedPair(Protocol):
    """A cell the population skipped, as ``shadow_judging.SkippedArm`` names it."""

    @property
    def cell_id(self) -> str: ...
    @property
    def task_id(self) -> str: ...
    @property
    def candidate(self) -> str: ...
    @property
    def reason(self) -> str: ...


@dataclass(frozen=True)
class JudgeTally:
    """One judge's verdicts on a line's pairs, and the candidate's win rate over the measured ones."""

    wins: int
    losses: int
    ties: int
    unmeasured: int
    win_rate: PairedDifference

    def to_dict(self) -> dict[str, Any]:
        rate = self.win_rate
        return {
            'wins': self.wins, 'losses': self.losses, 'ties': self.ties, 'unmeasured': self.unmeasured,
            'win_rate': {'n': rate.n, 'mean': rate.mean, 'ci_low': rate.ci_low, 'ci_high': rate.ci_high},
        }


@dataclass(frozen=True)
class Agreement:
    """How often the two judges named the same winner, over pairs both measured."""

    both_measured: int
    agreed: int

    @property
    def rate(self) -> float | None:
        return self.agreed / self.both_measured if self.both_measured else None

    def to_dict(self) -> dict[str, Any]:
        return {'both_measured': self.both_measured, 'agreed': self.agreed, 'rate': self.rate}


@dataclass(frozen=True)
class SwapCheck:
    """One judge's swap re-judgements: measured checks, flips and shifts among them, against the ceiling."""

    verdicts: int
    checked: int
    flips: int
    shifts: int
    ceiling: float

    @property
    def flip_share(self) -> float | None:
        return self.flips / self.checked if self.checked else None

    @property
    def tag(self) -> JudgeTag | None:
        share = self.flip_share
        if share is not None and share > self.ceiling:
            return JudgeTag.UNRELIABLE
        if self.verdicts and not self.checked:
            return JudgeTag.UNCHECKED
        return None

    def to_dict(self) -> dict[str, Any]:
        return {
            'verdicts': self.verdicts, 'checked': self.checked, 'flips': self.flips, 'shifts': self.shifts,
            'flip_share': self.flip_share, 'tag': None if self.tag is None else self.tag.value,
        }


@dataclass(frozen=True)
class JudgingLine:
    """One candidate against one control: each judge's tally, their agreement, and the opus-minus-sol gap."""

    candidate: str
    control: str
    tasks: int
    tallies: Mapping[JudgeName, JudgeTally]
    agreement: Agreement

    @property
    def gap(self) -> float | None:
        opus = self.tallies[JudgeName.OPUS].win_rate.mean
        sol = self.tallies[JudgeName.SOL].win_rate.mean
        return None if opus is None or sol is None else opus - sol

    def to_dict(self) -> dict[str, Any]:
        return {
            'candidate': self.candidate, 'control': self.control, 'tasks': self.tasks,
            'tallies': {judge.value: tally.to_dict() for judge, tally in self.tallies.items()},
            'agreement': self.agreement.to_dict(), 'gap': self.gap,
        }


@dataclass(frozen=True)
class JudgingReport:
    lines: tuple[JudgingLine, ...]
    both_passed_lines: tuple[JudgingLine, ...]
    swap: Mapping[JudgeName, SwapCheck]
    flip_ceiling: float
    unmeasured: int
    incomplete: int
    unreadable: tuple[UnreadableArm, ...]
    unjudged: tuple[UnjudgedArm, ...]
    skipped: tuple[SkippedPair, ...]

    @property
    def complete(self) -> bool:
        """Every record complete (no unmeasured verdict, no missing swap check), every record read,
        and every judgeable pair given has a record."""
        return not self.incomplete and not self.unreadable and not self.unjudged

    def to_dict(self) -> dict[str, Any]:
        return {
            'lines': [line.to_dict() for line in self.lines],
            'both_passed_lines': [line.to_dict() for line in self.both_passed_lines],
            'swap': {judge.value: check.to_dict() for judge, check in self.swap.items()},
            'flip_ceiling': self.flip_ceiling,
            'unmeasured': self.unmeasured,
            'incomplete': self.incomplete,
            'unreadable': [
                {'cell_id': arm.cell_id, 'task_id': arm.task_id, 'path': str(arm.path), 'detail': arm.detail}
                for arm in self.unreadable
            ],
            'unjudged': [
                {'cell_id': arm.cell_id, 'task_id': arm.task_id, 'candidate': arm.candidate} for arm in self.unjudged
            ],
            'skipped': [
                {'cell_id': arm.cell_id, 'task_id': arm.task_id, 'candidate': arm.candidate, 'reason': str(arm.reason)}
                for arm in self.skipped
            ],
            'complete': self.complete,
        }


def build_judging_report(
    records: Iterable[PairJudgement], *, unreadable: Sequence[UnreadableArm] = (),
    unjudged: Sequence[UnjudgedArm] = (), skipped: Sequence[SkippedPair] = (), flip_ceiling: float = FLIP_CEILING,
) -> JudgingReport:
    """The report over *records*, one line per (candidate, control), and the same over both-usable pairs."""
    groups = _grouped(records)
    every = [record for group in groups.values() for record in group]
    return JudgingReport(
        lines=tuple(_line(key, group) for key, group in groups.items()),
        both_passed_lines=tuple(
            _line(key, usable) for key, group in groups.items()
            if (usable := [record for record in group if record.both_usable])
        ),
        swap=MappingProxyType({judge: _swap_check(every, judge, flip_ceiling) for judge in JudgeName}),
        flip_ceiling=flip_ceiling,
        unmeasured=sum(1 for record in every for judge in JudgeName if not _measured(record, judge)),
        incomplete=sum(1 for record in every if not record.complete),
        unreadable=tuple(unreadable),
        unjudged=tuple(unjudged),
        skipped=tuple(skipped),
    )


def _grouped(records: Iterable[PairJudgement]) -> dict[tuple[str, str], list[PairJudgement]]:
    seen: dict[tuple[str, str, str], PairJudgement] = {}
    groups: dict[tuple[str, str], list[PairJudgement]] = {}
    for record in sorted(records, key=lambda r: (r.candidate, r.control, r.task_id)):
        key = (record.candidate, record.control, record.task_id)
        if key in seen:
            raise ValueError(
                f'two judgement records for candidate {record.candidate!r} on task {record.task_id!r}: '
                f'cells {seen[key].candidate_cell_id!r} and {record.candidate_cell_id!r}'
            )
        seen[key] = record
        groups.setdefault((record.candidate, record.control), []).append(record)
    return groups


def _winner(record: PairJudgement, judge: JudgeName) -> Side | None:
    seat = record.seat(judge)
    return None if seat is None else seat.verdict.winner


def _measured(record: PairJudgement, judge: JudgeName) -> bool:
    return _winner(record, judge) is not None


def _line(key: tuple[str, str], records: list[PairJudgement]) -> JudgingLine:
    candidate, control = key
    both = [(_winner(r, JudgeName.OPUS), _winner(r, JudgeName.SOL)) for r in records]
    measured_by_both = [(opus, sol) for opus, sol in both if opus is not None and sol is not None]
    return JudgingLine(
        candidate=candidate,
        control=control,
        tasks=len(records),
        tallies=MappingProxyType({judge: _tally([_winner(r, judge) for r in records]) for judge in JudgeName}),
        agreement=Agreement(len(measured_by_both), sum(1 for opus, sol in measured_by_both if opus is sol)),
    )


def _tally(winners: list[Side | None]) -> JudgeTally:
    measured = [winner for winner in winners if winner is not None]
    return JudgeTally(
        wins=measured.count(Side.CANDIDATE),
        losses=measured.count(Side.CONTROL),
        ties=measured.count(Side.TIE),
        unmeasured=len(winners) - len(measured),
        win_rate=bootstrap_mean_ci([_SCORE[winner] for winner in measured]),
    )


def _swap_check(records: list[PairJudgement], judge: JudgeName, ceiling: float) -> SwapCheck:
    seats = [seat for record in records if (seat := record.seat(judge)) is not None and seat.verdict.measured]
    outcomes = [outcome for seat in seats if (outcome := seat.swap) is not None]
    return SwapCheck(
        verdicts=len(seats),
        checked=len(outcomes),
        flips=outcomes.count(SwapOutcome.FLIP),
        shifts=outcomes.count(SwapOutcome.SHIFT),
        ceiling=ceiling,
    )


@dataclass(frozen=True)
class StoredJudgements:
    """The judgement records stored beside a set of cells' results, and each that could not be read."""

    records: tuple[PairJudgement, ...]
    unreadable: tuple[UnreadableArm, ...]


def read_judgements(cells: Iterable[ShadowCell]) -> StoredJudgements:
    """The judgement beside each cell's result, for the cells that have one, and each that cannot be read."""
    records: list[PairJudgement] = []
    unreadable: list[UnreadableArm] = []
    for cell in cells:
        if cell.result_path is None:
            continue
        try:
            record = load_judgement(cell.result_path)
        except JudgementLoadError as e:
            unreadable.append(UnreadableArm(cell.cell_id, cell.task_id, e.path, e.detail))
            continue
        if record is not None:
            records.append(record)
    return StoredJudgements(tuple(records), tuple(unreadable))


def render_judging(report: JudgingReport) -> str:
    """The report as a preamble listing every gap, the side-by-side table, and the both-usable table."""
    tags = _tags(report)
    blocks = [
        '\n'.join(_preamble(report)),
        '\n'.join(render_fixed_table(_COLUMNS, [_row(line, tags) for line in report.lines])),
        '\n'.join(render_fixed_table(
            _COLUMNS, [_row(line, tags) for line in report.both_passed_lines], header=BOTH_PASSED_TITLE,
        )),
    ]
    return '\n\n'.join(blocks) + '\n'


def _preamble(report: JudgingReport) -> list[str]:
    lines = [
        JUDGING_TITLE,
        f'Pre-registered: {PREREGISTRATION}',
        'Win rate is the mean task score for the candidate (win 1, tie 0.5, loss 0) with a 95% bootstrap '
        'interval over tasks; agree counts pairs both judges measured. Figures only: no decision rule.',
    ]
    for judge, check in report.swap.items():
        share = '-' if check.flip_share is None else f'{check.flip_share:.0%}'
        lines.append(
            f'swap check {judge.value}: {check.checked} checked, {check.flips} flips, {check.shifts} shifts, '
            f'flip share {share} against a {report.flip_ceiling:.0%} ceiling, '
            f'{"ok" if check.tag is None else check.tag.value}'
        )
    lines.append(f'unmeasured verdicts: {report.unmeasured}; incomplete records: {report.incomplete}')
    lines.extend(f'unreadable: {arm.cell_id} (task {arm.task_id}) {arm.path}: {arm.detail}' for arm in report.unreadable)
    lines.extend(
        f'unjudged: {arm.cell_id} (task {arm.task_id}, {arm.candidate}): no judgement against its control cell'
        for arm in report.unjudged
    )
    lines.extend(
        f'skipped: {arm.cell_id} (task {arm.task_id}, {arm.candidate}): {arm.reason}' for arm in report.skipped
    )
    return lines


def _tags(report: JudgingReport) -> str:
    named = [f'{judge.value}:{check.tag.value}' for judge, check in report.swap.items() if check.tag is not None]
    return ' '.join(named) or '-'


def _row(line: JudgingLine, tags: str) -> dict[str, str]:
    row = {'candidate': line.candidate, 'control': line.control, 'tasks': str(line.tasks)}
    for judge, tally in line.tallies.items():
        row[f'{judge.value} W/L/T/U'] = f'{tally.wins}/{tally.losses}/{tally.ties}/{tally.unmeasured}'
        row[f'{judge.value} win [95% CI]'] = _rate(tally.win_rate)
    row['opus-sol'] = '-' if line.gap is None else f'{line.gap:+.2f}'
    agreement = line.agreement
    row['agree'] = '-' if agreement.rate is None else f'{agreement.agreed}/{agreement.both_measured} ({agreement.rate:.0%})'
    row['tags'] = tags
    return row


def _rate(rate: PairedDifference) -> str:
    if rate.mean is None:
        return '-'
    if rate.ci_low is None or rate.ci_high is None:
        return f'{rate.mean:.2f}'
    return f'{rate.mean:.2f} [{rate.ci_low:.2f}, {rate.ci_high:.2f}]'
