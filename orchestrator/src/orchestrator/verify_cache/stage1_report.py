"""The stage-1 report: four defect tables read from the observation store, filing the first and the third, the
key figures, the cost of observing and the capstone's anchor (plans/verify-result-cache-prd-a7-per-test.md A7.4,
leaves R2 and R3, I19).

Rows are typed values and printing is the last step: every line goes through observed_pass.say, so the
lane's failure parse reads no test id from it. The exit status is EXIT_COULD_NOT_READ only when the
report could not read what the passes wrote; it then files and keys nothing. The figures never change the exit
status and never feed the filing. The run record's reader sits beside its writer, for the report's checks.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import ClassVar, TypeVar

from shared.finding_area import load_area_map
from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.defect_filing import (
    DefectRow,
    Filed,
    Filer,
    FilingNotStarted,
    FilingRun,
    FilingState,
    Instrument,
    check_attempt,
    run_record_path,
)
from orchestrator.verify_cache.definition_graph import GraphBuildError
from orchestrator.verify_cache.graph_parts import PartStoreError
from orchestrator.verify_cache.keyed_pairs import report_directory
from orchestrator.verify_cache.merge_verified_trees import (
    EventsUnreadable,
    MergeVerifies,
    MergeVerifyRead,
    NoEvents,
)
from orchestrator.verify_cache.observation_store import (
    ObservationStore,
    StoredPass,
    StoreMissing,
    TestRef,
    Usable,
    usability,
)
from orchestrator.verify_cache.observed_pass import say
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.source_model import RULE_VERSION
from orchestrator.verify_cache.stage1.capstone_anchor import (
    AnchorAnswer,
    anchor_line,
    find_capstone_anchor,
)
from orchestrator.verify_cache.stage1.defects_table import (
    DefectsTableBuilder,
    DefectsTableRow,
)
from orchestrator.verify_cache.stage1.flagged_seconds import (
    FLAGGED_SECONDS_DIRNAME,
    FlaggedSecondsMemo,
)
from orchestrator.verify_cache.stage1.flags_table import (
    FlagsTableRow,
    flags_table,
    unobserved_too_list,
)
from orchestrator.verify_cache.stage1.gaps_table import (
    GapsTableBuilder,
    GapsTableRow,
)
from orchestrator.verify_cache.stage1.home_switch import HOME_SWITCH_GUARD, holds_home_switch
from orchestrator.verify_cache.stage1.keying_run import KeyingLimits, KeyingProgress
from orchestrator.verify_cache.stage1.observing_cost import (
    OBSERVING_COST_HEADING,
    ObservingCostFigure,
    observing_cost,
    observing_cost_lines,
)
from orchestrator.verify_cache.stage1.passes import (
    ModuleObservations,
    NoProducer,
    ReadFailure,
    ReadPasses,
    StoreRead,
    UnknownSeconds,
    read_store,
)
from orchestrator.verify_cache.stage1_figures import (
    BLOCKED_HEADING,
    KEY_HELD_BY_REASON_HEADING,
    KEY_HELD_HEADING,
    KEYING_HEADING,
    LANDINGS_HEADING,
    LOAD_RECORDS_HEADING,
    SAME_KEY_HEADING,
    TABLE_4_HEADING,
    BlockedAtLoadFigure,
    FigureInputs,
    Figures,
    KeyHeldByReasonFigure,
    KeyHeldFigure,
    KeyVariant,
    LandingsFigure,
    LoadRecordsFigure,
    SameKeyFigure,
    SampleKind,
    WidestKeyTable,
    figure_lines,
    measure_figures,
)
from orchestrator.verify_cache.stage1_report_limits import (
    FILING_CAP,
    KEY_FILES_PER_MODULE_DEFAULT,
    KEY_UNITS_PER_RUN_DEFAULT,
    LANDINGS_PER_RUN_DEFAULT,
)
from orchestrator.verify_cache.stage1_states import (
    STATE_TEXT,
    InputUnreadable,
    SectionState,
    Unproduced,
    section_state,
)
from orchestrator.verify_cache.tree_objects import TreeReadError

EXIT_COULD_NOT_READ = 1
REPORT_RECORD_FORMAT = 4
_DETAILS_SHOWN = 3


def report_record_path(main_checkout: Path) -> Path:
    """Where the report's own run record lives; F1's run record holds the filing cap's stamp."""
    return main_checkout / 'data' / 'verify_cache' / 'report' / 'last-run.json'


DEFAULT_KEYING = KeyingLimits(KEY_UNITS_PER_RUN_DEFAULT, LANDINGS_PER_RUN_DEFAULT, KEY_FILES_PER_MODULE_DEFAULT)


@dataclass(frozen=True)
class ReportInputs:
    """What one report run reads and where it files: the observed tree, its store and main checkout, the
    filer, the filing window, the time it runs at, the user's home for writing a child read's site, the runs.db
    the merge verifies are read from, the ref of main the landings run up to, the keying budgets, and the time
    budget after which the run starts no more work."""

    tree: Path
    store: ObservationStore | StoreMissing
    main_checkout: Path
    filer: Filer
    file_every_hours: float
    now: datetime
    home: Path
    runs_db: Path
    main_ref: str
    keying: KeyingLimits = DEFAULT_KEYING
    budget: RunBudget = field(default_factory=RunBudget.unbounded)


@dataclass(frozen=True)
class Tables:
    defects: tuple[DefectsTableRow, ...] = ()
    gaps: tuple[GapsTableRow, ...] = ()
    flags: tuple[FlagsTableRow, ...] = ()
    unobserved_too: tuple[TestRef, ...] = ()


class FilingKind(StrEnum):
    ATTEMPTED = 'attempted'
    NOT_ATTEMPTED = 'not attempted'
    INTERRUPTED = 'interrupted'


@dataclass(frozen=True)
class FilingAttempted:
    filed: Filed
    kind: ClassVar[FilingKind] = FilingKind.ATTEMPTED

    def to_json(self) -> dict[str, object]:
        return {
            'kind': self.kind.value,
            'why_not': None,
            'interrupted': None,
            'server_answered': self.filed.server_answered,
            'lookup_failure': self.filed.lookup_failure,
            'submitted': self.filed.submitted,
            'unticketed': self.filed.unticketed,
            'counts': {state.value: count for state, count in self.filed.counts().items()},
        }


@dataclass(frozen=True)
class FilingNotAttempted:
    why: str
    kind: ClassVar[FilingKind] = FilingKind.NOT_ATTEMPTED

    def to_json(self) -> dict[str, object]:
        return {
            'kind': self.kind.value, 'why_not': self.why, 'interrupted': None,
            'server_answered': None, 'lookup_failure': None, 'submitted': 0, 'unticketed': 0, 'counts': {},
        }


@dataclass(frozen=True)
class FilingInterrupted:
    """A filing that failed once it began: what it submitted, and how many came back unticketed, are unknown."""

    why: str
    kind: ClassVar[FilingKind] = FilingKind.INTERRUPTED

    def to_json(self) -> dict[str, object]:
        return {
            'kind': self.kind.value, 'why_not': None, 'interrupted': self.why,
            'server_answered': None, 'lookup_failure': None, 'submitted': None, 'unticketed': None, 'counts': {},
        }


FilingOutcome = FilingAttempted | FilingNotAttempted | FilingInterrupted


@dataclass(frozen=True)
class FiguresNotMeasured:
    """Why no figure was measured (*reason*): the passes could not be read, the figures' input could not be, or
    the figures failed otherwise."""

    state: SectionState
    reason: str


ObservingCost = ObservingCostFigure | Unproduced | InputUnreadable | FiguresNotMeasured


@dataclass(frozen=True)
class Report:
    read: StoreRead
    tables: Tables
    filing: FilingOutcome
    figures: Figures | FiguresNotMeasured
    observing_cost: ObservingCost
    anchor: AnchorAnswer


async def run_report(inputs: ReportInputs) -> int:
    """Read the store, build the tables, measure the figures and the cost of observing, find the capstone's
    anchor, file tables 1 and 3, print, and write the run record (I19)."""
    read, tables = await asyncio.to_thread(_read_tables, inputs)
    anchor = await find_capstone_anchor(inputs.main_checkout, inputs.main_ref)
    if isinstance(read, ReadFailure):
        could_not_read = STATE_TEXT[SectionState.COULD_NOT_READ]
        not_measured = FiguresNotMeasured(SectionState.COULD_NOT_READ, could_not_read)
        report = Report(read, tables, FilingNotAttempted(could_not_read), not_measured, not_measured, anchor)
    else:
        figures = await _figures(inputs, read)
        cost = await asyncio.to_thread(_observing_cost, inputs.store, read)
        home_hold = await _home_hold(read, tables, inputs.tree)
        report = Report(read, tables, await _file(inputs, tables, home_hold), figures, cost, anchor)
    _print(report)
    record = ReportRunRecord.of(report, inputs)
    try:
        await asyncio.to_thread(record.write, report_record_path(inputs.main_checkout))
    except OSError as exc:
        say(f'the run record was not written: {type(exc).__name__}: {exc}')
    return EXIT_COULD_NOT_READ if isinstance(read, ReadFailure) else 0


def _read_tables(inputs: ReportInputs) -> tuple[StoreRead, Tables]:
    """Read the store, feeding each module of the tables pass to tables 1 and 2 as it is read."""
    defects = DefectsTableBuilder(tree=inputs.tree, home=inputs.home, main_checkout=inputs.main_checkout)
    gaps = GapsTableBuilder()

    def each_module(module: ModuleObservations) -> None:
        defects.add(module)
        gaps.add(module)

    memo = FlaggedSecondsMemo(report_directory(inputs.main_checkout) / FLAGGED_SECONDS_DIRNAME)
    read = read_store(inputs.store, each_module, memo=memo, budget=inputs.budget)
    if not isinstance(read, ReadPasses):
        return read, Tables()
    return read, Tables(
        defects=defects.rows(read.tables_seconds),
        gaps=gaps.rows(read.tables_seconds),
        flags=flags_table(read, inputs.tree),
        unobserved_too=unobserved_too_list(read),
    )


async def _figures(inputs: ReportInputs, read: NoProducer | ReadPasses) -> Figures | FiguresNotMeasured:
    """The figures, measured off the event loop (INV-8); a failure is a state, never an exit. A git tree that
    could not be read is INPUT_UNREADABLE. Every other read is a typed state inside the figures, so an OSError or
    a graph part store error reaching here is not about reading input: writing what the figures keep, say."""
    figure_inputs = FigureInputs(
        inputs.tree, inputs.main_checkout, inputs.runs_db, inputs.keying, inputs.now, inputs.main_ref, inputs.budget,
    )
    try:
        return await asyncio.to_thread(measure_figures, figure_inputs, read)
    except (GraphBuildError, TreeReadError) as exc:
        return FiguresNotMeasured(SectionState.INPUT_UNREADABLE, f'{type(exc).__name__}: {exc}')
    except (PartStoreError, OSError) as exc:
        return FiguresNotMeasured(SectionState.FIGURES_FAILED, f'{type(exc).__name__}: {exc}')


def _observing_cost(
    store: ObservationStore | StoreMissing, read: NoProducer | ReadPasses,
) -> ObservingCostFigure | Unproduced | InputUnreadable:
    assert isinstance(store, ObservationStore), 'read_store fails on a missing store'
    observed = read.observed if isinstance(read, ReadPasses) else ()
    return observing_cost(observed, store)


async def _home_hold(read: StoreRead, tables: Tables, tree: Path) -> str | None:
    """Why a home-only Table 1 row waits, or None once the tables' pass was taken with the home switch in."""
    if not isinstance(read, ReadPasses) or read.tables_pass is None:
        return None
    if not any(row.home_only and row.fileable for row in tables.defects):
        return None
    head = read.tables_pass.record.head
    try:
        if await holds_home_switch(tree, head):
            return None
    except TreeReadError as exc:
        return f'could not read head {head} to see whether it holds {HOME_SWITCH_GUARD}: {exc}'
    return f'waits for an observed pass taken at a head holding the home switch {HOME_SWITCH_GUARD}'


def _filed_rows(tables: Tables, home_hold: str | None) -> list[DefectRow]:
    """Every fileable row of tables 1 and 3, with its hold; unfileable rows are printed only."""
    defects = [row.to_defect_row(hold=home_hold if row.home_only else None) for row in tables.defects if row.fileable]
    flags = [row.to_defect_row() for row in tables.flags if row.fileable]
    return [*defects, *flags]


async def _file(inputs: ReportInputs, tables: Tables, home_hold: str | None) -> FilingOutcome:
    """File tables 1 and 3, never crashing (I19). A refusal found before any call is a filing not
    attempted; a failure once the attempt began is a filing interrupted, since it may already have submitted."""
    area_rule = await asyncio.to_thread(load_area_map, inputs.tree)
    run = FilingRun(inputs.main_checkout, Instrument.REPORT, _run_id(inputs.now), inputs.now, area_rule)
    try:
        rows = _filed_rows(tables, home_hold)
        check_attempt(rows, FILING_CAP, inputs.file_every_hours, run)
    except ValueError as exc:
        return FilingNotAttempted(f'F1 refused the rows: {exc}')
    return await _attempt(inputs, rows, run)


async def _attempt(inputs: ReportInputs, rows: list[DefectRow], run: FilingRun) -> FilingOutcome:
    """Call the filer on rows it accepts; only F1's typed pre-call failures mean nothing reached the server."""
    try:
        return FilingAttempted(await inputs.filer(rows, FILING_CAP, inputs.file_every_hours, run))
    except FilingNotStarted as exc:
        return FilingNotAttempted(str(exc))
    except (OSError, ValueError) as exc:
        return FilingInterrupted(f'{type(exc).__name__}: {exc}')


def _run_id(now: datetime) -> str:
    return f'verify-cache-report-{now.astimezone(UTC):%Y%m%dT%H%M%S%fZ}'


def _print(report: Report) -> None:
    for line in render(report):
        say(line)


def render(report: Report) -> Iterator[str]:
    """The report's lines, section by section; each becomes one lane-inert comment."""
    read = report.read
    if isinstance(read, ReadFailure):
        yield f'{STATE_TEXT[SectionState.COULD_NOT_READ]}:'
        yield from (f'  {reason}' for reason in read.reasons)
        yield anchor_line(report.anchor)
        return
    yield from _section('Table 1: depends on what it should not', _tables_state(read), read, _from_tables_pass)
    yield from (_defects_line(row) for row in report.tables.defects)
    yield from _section('Table 2: where the observer could not see', _tables_state(read), read, _from_tables_pass)
    yield from (_gaps_line(row) for row in report.tables.gaps)
    yield from _section('Table 3: fails only under observation', _flags_state(read), read, _from_every_pass)
    if isinstance(read, ReadPasses):
        yield from (_unknown_seconds_line(unknown) for unknown in read.unknown_seconds)
        yield from (f'  flagged-seconds memo not kept: {reason}' for reason in read.memo_unkept)
    yield from (_flags_line(row) for row in report.tables.flags)
    yield from _section(
        'Failed unobserved too, in the newest observed pass (not filed)', _flags_state(read), read, _from_newest_pass,
    )
    yield from (f'  {ref.module}: {ref.test}' for ref in report.tables.unobserved_too)
    yield from _figures_lines(report.figures)
    yield from _observing_cost_lines(report.observing_cost)
    yield anchor_line(report.anchor)
    yield from _filing_lines(report.filing)


_FIGURE_HEADINGS = (
    TABLE_4_HEADING, KEY_HELD_HEADING, KEY_HELD_BY_REASON_HEADING, SAME_KEY_HEADING, BLOCKED_HEADING, LOAD_RECORDS_HEADING, LANDINGS_HEADING,
    KEYING_HEADING,
)


def _figures_lines(figures: Figures | FiguresNotMeasured) -> Iterator[str]:
    if isinstance(figures, Figures):
        yield from figure_lines(figures)
        return
    for heading in _FIGURE_HEADINGS:
        yield heading
        yield f'  {STATE_TEXT[figures.state]}: the figures: {figures.reason}'


def _observing_cost_lines(cost: ObservingCost) -> Iterator[str]:
    if not isinstance(cost, FiguresNotMeasured):
        yield from observing_cost_lines(cost)
        return
    yield OBSERVING_COST_HEADING
    yield f'  {STATE_TEXT[cost.state]}: {cost.reason}'


def _unknown_seconds_line(unknown: UnknownSeconds) -> str:
    tests = '; '.join(f'{ref.module}: {ref.test}' for ref in sorted(unknown.tests))
    return f'  seconds unknown, counted 0, for {tests}: {unknown.reason}'


def _tables_state(read: NoProducer | ReadPasses) -> SectionState:
    if isinstance(read, NoProducer):
        return SectionState.NO_PRODUCER
    return SectionState.MEASURED if read.tables_pass is not None else SectionState.NO_USABLE_PASS


def _flags_state(read: NoProducer | ReadPasses) -> SectionState:
    return SectionState.NO_PRODUCER if isinstance(read, NoProducer) else SectionState.MEASURED


def _section(
    heading: str, state: SectionState, read: NoProducer | ReadPasses, provenance: Callable[[ReadPasses], str],
) -> Iterator[str]:
    """A section's heading and its state; a measured section names the passes it read, by *provenance*."""
    yield heading
    match state:
        case SectionState.NO_PRODUCER:
            yield f'  {STATE_TEXT[SectionState.NO_PRODUCER]}'
        case SectionState.NO_USABLE_PASS:
            yield f'  {STATE_TEXT[SectionState.NO_USABLE_PASS]}; the newest observed pass:'
            assert isinstance(read, ReadPasses)
            yield from (f'    {reason}' for reason in read.newest_unusable)
        case SectionState.MEASURED:
            assert isinstance(read, ReadPasses)
            yield f'  from {provenance(read)}'
        case SectionState.COULD_NOT_READ:
            pass


def _from_tables_pass(read: ReadPasses) -> str:
    assert read.tables_pass is not None, 'tables 1 and 2 are measured only from a usable pass'
    return _pass_text(read.tables_pass)


def _from_every_pass(read: ReadPasses) -> str:
    first, last = read.observed[0], read.observed[-1]
    if first is last:
        return _pass_text(first)
    return f'the {len(read.observed)} observed passes, {_pass_text(first)} to {_pass_text(last)}'


def _from_newest_pass(read: ReadPasses) -> str:
    return _pass_text(read.observed[-1])


def _pass_text(stored: StoredPass) -> str:
    record = stored.record
    return f'the observed pass started {record.started_at.astimezone(UTC).isoformat()} at {record.head}'


def _counted(tests: int, seconds: float) -> str:
    return f'{tests} test{"" if tests == 1 else "s"}, {seconds:.1f}s'


def _defects_line(row: DefectsTableRow) -> str:
    home = '; home only' if row.home_only else ''
    unfiled = f'; not filed: {row.unfileable_reason}' if row.unfileable_reason else ''
    return f'  {row.site_text}: {_counted(len(row.tests), row.seconds)}{home}{unfiled}'


def _gaps_line(row: GapsTableRow) -> str:
    details = '; '.join(row.details[:_DETAILS_SHOWN])
    more = f' (and {len(row.details) - _DETAILS_SHOWN} more)' if len(row.details) > _DETAILS_SHOWN else ''
    return f'  {row.gap.value} at {row.site_text}: {_counted(len(row.tests), row.seconds)}; {details}{more}'


def _flags_line(row: FlagsTableRow) -> str:
    per_test = '; '.join(
        f'{test.ref.test} only observed {test.only_observed_passes}, unobserved too {test.unobserved_too_passes}'
        f'{test.window_text}{", more likely a flake" if test.likely_flake else ""}'
        for test in row.tests
    )
    state = f'; held: {row.hold}' if row.hold else ''
    unfiled = f'; not filed: {row.unfileable_reason}' if row.unfileable_reason else ''
    return f'  {row.site_text}: {_counted(len(row.tests), row.seconds)}; {per_test}{state}{unfiled}'


def _filing_lines(filing: FilingOutcome) -> Iterator[str]:
    match filing:
        case FilingNotAttempted(why=why):
            yield f'Filing: not attempted: {why}'
        case FilingInterrupted(why=why):
            yield f'Filing: interrupted after it began; tasks may have been submitted: {why}'
        case FilingAttempted(filed=filed):
            yield from _filed_lines(filed)


def _filed_lines(filed: Filed) -> Iterator[str]:
    answered = 'answered' if filed.server_answered else f'did not answer: {filed.lookup_failure}'
    yield f'Filing: the task server {answered}; submitted {filed.submitted}'
    counts = filed.counts()
    yield '  ' + ', '.join(f'{state.value} {counts[state]}' for state in FilingState)
    for outcome in filed.outcomes:
        reason = f': {outcome.reason}' if outcome.reason else ''
        yield f'  {outcome.state.value}: {outcome.row.site.anchor}{reason}'


# --- the run record ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SectionRecord:
    """A section's state, rows and distinct tests, and their seconds; None tests or seconds were not measured.
    *not_yet_keyed* is a measured figure's work still remaining, None for a section that keys nothing."""

    state: SectionState
    rows: int
    tests: int | None
    seconds: float | None
    not_yet_keyed: int | None = None

    def to_json(self) -> dict[str, object]:
        return {
            'state': self.state.value,
            'rows': self.rows,
            'tests': self.tests,
            'seconds': self.seconds,
            'not_yet_keyed': self.not_yet_keyed,
        }


@dataclass(frozen=True)
class PassSummary:
    """One observed pass the report read: where it is, the head and time it started at, and whether it is usable."""

    directory: Path
    head: str
    started_at: datetime
    usable: bool

    @classmethod
    def of(cls, stored: StoredPass) -> PassSummary:
        record = stored.record
        return cls(stored.directory, record.head, record.started_at, isinstance(usability(record), Usable))

    def to_json(self) -> dict[str, object]:
        return {
            'directory': str(self.directory),
            'head': self.head,
            'started_at': self.started_at.isoformat(),
            'usable': self.usable,
        }


@dataclass(frozen=True)
class ReadSummary:
    """What the report read: the observed passes oldest first, the pass the tables read, why the read
    failed if it did, and the flagged tests whose seconds are unknown."""

    passes: tuple[PassSummary, ...] = ()
    tables_pass: Path | None = None
    failure: tuple[str, ...] | None = None
    unknown_seconds: tuple[UnknownSeconds, ...] = ()

    def __post_init__(self) -> None:
        if self.failure is not None and (self.passes or self.tables_pass is not None or self.unknown_seconds):
            raise ValueError(
                'a failed read holds no passes, tables pass or unknown seconds: '
                f'failure={self.failure!r} passes={self.passes!r} tables_pass={self.tables_pass!r} '
                f'unknown_seconds={self.unknown_seconds!r}'
            )
        usable = [summary.directory for summary in self.passes if summary.usable]
        if self.tables_pass is not None and self.tables_pass not in usable:
            raise ValueError(
                f'the tables pass is one of the usable passes read: tables_pass={self.tables_pass} '
                f'usable={[str(directory) for directory in usable]}'
            )

    @classmethod
    def of(cls, read: StoreRead) -> ReadSummary:
        match read:
            case ReadFailure(reasons=reasons):
                return cls(failure=reasons)
            case NoProducer():
                return cls()
            case ReadPasses():
                return cls(
                    passes=tuple(PassSummary.of(stored) for stored in read.observed),
                    tables_pass=None if read.tables_pass is None else read.tables_pass.directory,
                    unknown_seconds=read.unknown_seconds,
                )

    def to_json(self) -> dict[str, object]:
        return {
            'passes': [summary.to_json() for summary in self.passes],
            'tables_pass': None if self.tables_pass is None else str(self.tables_pass),
            'failure': None if self.failure is None else list(self.failure),
            'unknown_seconds': [
                {'tests': [f'{ref.module}: {ref.test}' for ref in sorted(item.tests)], 'reason': item.reason}
                for item in self.unknown_seconds
            ],
        }


@dataclass(frozen=True)
class KeyingRecord:
    """The figures' keying in one run: its state, the rule version its records are keyed at, the units keyed and
    still due, the landings still due, the state of the merge verifies read, and why the figures failed if they did."""

    state: SectionState
    rule_version: int
    units_keyed: int = 0
    units_remaining: int = 0
    landings_remaining: int = 0
    events: SectionState = SectionState.NO_PRODUCER
    failure: str | None = None

    @classmethod
    def of(cls, figures: Figures | FiguresNotMeasured) -> KeyingRecord:
        if isinstance(figures, FiguresNotMeasured):
            return cls(figures.state, RULE_VERSION, events=figures.state, failure=figures.reason)
        progress = figures.progress
        if not isinstance(progress, KeyingProgress):
            return cls(SectionState.NO_PRODUCER, RULE_VERSION)
        return cls(
            SectionState.MEASURED, RULE_VERSION, progress.units_keyed, progress.units_remaining,
            progress.landings_remaining, _events_state(progress.events),
        )

    def to_json(self) -> dict[str, object]:
        return {
            'state': self.state.value,
            'rule_version': self.rule_version,
            'units_keyed': self.units_keyed,
            'units_remaining': self.units_remaining,
            'landings_remaining': self.landings_remaining,
            'events': self.events.value,
            'failure': self.failure,
        }


def _events_state(events: MergeVerifyRead) -> SectionState:
    match events:
        case MergeVerifies():
            return SectionState.MEASURED
        case NoEvents():
            return SectionState.NO_PRODUCER
        case EventsUnreadable():
            return SectionState.INPUT_UNREADABLE


@dataclass(frozen=True)
class ReportRunRecord:
    """What one run read, each section's state and counts, and the filing outcome. The filing cap's
    stamp lives in F1's run record, which this names and does not copy."""

    at: datetime
    run_id: str
    read: ReadSummary
    sections: Mapping[str, SectionRecord]
    filing: FilingOutcome
    filing_run_record: Path
    keying: KeyingRecord

    @classmethod
    def of(cls, report: Report, inputs: ReportInputs) -> ReportRunRecord:
        return cls(
            at=inputs.now,
            run_id=_run_id(inputs.now),
            read=ReadSummary.of(report.read),
            sections=MappingProxyType(_sections(report)),
            filing=report.filing,
            filing_run_record=run_record_path(inputs.main_checkout, Instrument.REPORT),
            keying=KeyingRecord.of(report.figures),
        )

    def to_json(self) -> dict[str, object]:
        return {
            'format': REPORT_RECORD_FORMAT,
            'at': self.at.isoformat(),
            'run_id': self.run_id,
            'read': self.read.to_json(),
            'sections': {name: section.to_json() for name, section in self.sections.items()},
            'filing': self.filing.to_json(),
            'filing_run_record': str(self.filing_run_record),
            'keying': self.keying.to_json(),
        }

    def write(self, path: Path) -> None:
        atomic_write_text(path, json.dumps(self.to_json(), indent=2) + '\n', mkdir=True)


def _sections(report: Report) -> dict[str, SectionRecord]:
    read, tables = report.read, report.tables
    if isinstance(read, ReadFailure):
        failed = SectionRecord(SectionState.COULD_NOT_READ, 0, 0, 0.0)
        return {
            'table_1': failed,
            'table_2': failed,
            'table_3': failed,
            'failed_unobserved_too': _unobserved_too(SectionState.COULD_NOT_READ, 0),
            'table_4': failed,
            **dict.fromkeys(
                (*FIGURE_SECTION_NAMES, OBSERVING_COST_SECTION),
                SectionRecord(SectionState.COULD_NOT_READ, 0, None, None),
            ),
        }
    flagged = [test for row in tables.flags for test in row.tests]
    seconds = read.tables_seconds if isinstance(read, ReadPasses) else {}
    return {
        'table_1': _counts(_tables_state(read), tables.defects, seconds),
        'table_2': _counts(_tables_state(read), tables.gaps, seconds),
        'table_3': SectionRecord(_flags_state(read), len(tables.flags), len(flagged), sum(test.seconds for test in flagged)),
        'failed_unobserved_too': _unobserved_too(_flags_state(read), len(tables.unobserved_too)),
        **_figure_sections(report.figures),
        OBSERVING_COST_SECTION: _observing_cost_section(report.observing_cost),
    }


def _observing_cost_section(cost: ObservingCost) -> SectionRecord:
    if isinstance(cost, FiguresNotMeasured):
        return SectionRecord(cost.state, 0, None, None)
    rows = len(cost.modules) if isinstance(cost, ObservingCostFigure) else 0
    return SectionRecord(section_state(cost), rows, None, None)


def _key_held_name(variant: KeyVariant) -> str:
    return f'key_held_{variant}'


def _key_held_by_reason_name(variant: KeyVariant) -> str:
    return f'key_held_by_reason_{variant}'


OBSERVING_COST_SECTION = 'observing_cost'
AWAITING_PRODUCER_SECTIONS = (
    OBSERVING_COST_SECTION,
    *(_key_held_by_reason_name(variant) for variant in KeyVariant),
)
"""The sections whose producer may not have written yet: the report's check lets these, and only these, read
'no producer has written here'. Any other state of them is not measured."""


def _same_key_name(variant: KeyVariant, kind: SampleKind) -> str:
    return f'same_key_{variant}_{kind}'


FIGURE_SECTION_NAMES = (
    *(_key_held_name(variant) for variant in KeyVariant),
    *(_key_held_by_reason_name(variant) for variant in KeyVariant),
    *(_same_key_name(variant, kind) for variant in KeyVariant for kind in SampleKind),
    'blocked_at_load',
    'load_records',
    'landings',
)
"""The run record's figure sections besides table_4, by name."""

REPORT_SECTION_NAMES = (
    'table_1',
    'table_2',
    'table_3',
    'failed_unobserved_too',
    'table_4',
    *FIGURE_SECTION_NAMES,
    OBSERVING_COST_SECTION,
)
"""Every section a run record holds, whatever the run could read; the reader refuses a record with any other set."""


def _figure_sections(figures: Figures | FiguresNotMeasured) -> dict[str, SectionRecord]:
    """Table 4 and each figure: its state and the rows it prints; the figures' own lines carry their measures."""
    if isinstance(figures, FiguresNotMeasured):
        return dict.fromkeys(('table_4', *FIGURE_SECTION_NAMES), SectionRecord(figures.state, 0, None, None))
    named: dict[str, object] = {
        'table_4': figures.widest_key_table,
        **{_key_held_name(variant): figure for variant, figure in figures.key_held.items()},
        **{_key_held_by_reason_name(variant): figure for variant, figure in figures.key_held_by_reason.items()},
        **{_same_key_name(variant, kind): figure for (variant, kind), figure in figures.same_key.items()},
        'blocked_at_load': figures.blocked,
        'load_records': figures.load_records,
        'landings': figures.landings,
    }
    return {
        name: SectionRecord(section_state(figure), _figure_rows(figure), None, None, _not_yet_keyed(figure))
        for name, figure in named.items()
    }


def _not_yet_keyed(figure: object) -> int | None:
    """The work a measured figure still has to key; None for a figure that does not count it."""
    match figure:
        case KeyHeldFigure(not_yet_keyed=count) | SameKeyFigure(not_yet_keyed=count) | LandingsFigure(not_yet_keyed=count):
            return count
        case _:
            return None


def _figure_rows(figure: object) -> int:
    """The rows a measured figure prints: places, landings, modules or fields; a figure in a state prints none."""
    match figure:
        case WidestKeyTable(rows=rows) | LandingsFigure(rows=rows):
            return len(rows)
        case KeyHeldFigure(held=shares) | BlockedAtLoadFigure(blocked=shares):
            return len(shares.modules)
        case KeyHeldByReasonFigure(held=by_code):
            return len(by_code)
        case SameKeyFigure(by_field=fields):
            return len(fields)
        case LoadRecordsFigure(summary=summary):
            return len(summary.by_field)
        case _:
            return 0


def _unobserved_too(state: SectionState, count: int) -> SectionRecord:
    """The failed-unobserved-too list's record: one row per test, and seconds the report never measures."""
    return SectionRecord(state, count, count, None)


def _counts(
    state: SectionState,
    rows: tuple[DefectsTableRow, ...] | tuple[GapsTableRow, ...],
    seconds: Mapping[TestRef, float],
) -> SectionRecord:
    """A section's rows, its distinct tests and their seconds, each test counted once however many rows it reaches."""
    tests = {test for row in rows for test in row.tests}
    return SectionRecord(state, len(rows), len(tests), sum(seconds.get(test, 0.0) for test in tests))


# --- reading the newest run record back -----------------------------------------------------------


@dataclass(frozen=True)
class FilingSummary:
    """The newest run's filing as recorded: its kind, whether the lookup answered, what it submitted and how many
    of those came back without a ticket; None where the kind leaves a value unknown."""

    kind: FilingKind
    server_answered: bool | None
    submitted: int | None
    unticketed: int | None


@dataclass(frozen=True)
class NewestReport:
    """The newest report run: when it ran, its run id, each section's state and its filing."""

    at: datetime
    run_id: str
    sections: Mapping[str, SectionState]
    filing: FilingSummary

    def __post_init__(self) -> None:
        object.__setattr__(self, 'sections', MappingProxyType(dict(self.sections)))


@dataclass(frozen=True)
class ReportRecordAbsent:
    path: Path


@dataclass(frozen=True)
class ReportRecordUnreadable:
    path: Path
    reason: str

    def describe(self) -> str:
        return f'the report run record {self.path} could not be read: {self.reason}'


ReportRecordRead = NewestReport | ReportRecordAbsent | ReportRecordUnreadable
_T = TypeVar('_T')


def read_report_record(main_checkout: Path) -> ReportRecordRead:
    """The newest report run, decoded strictly from what ReportRunRecord.to_json writes at this format."""
    path = report_record_path(main_checkout)
    try:
        text = path.read_text()
    except FileNotFoundError:
        return ReportRecordAbsent(path)
    except (OSError, UnicodeDecodeError) as exc:
        return ReportRecordUnreadable(path, f'{type(exc).__name__}: {exc}')
    try:
        return _decode_report_record(json.loads(text))
    except (ValueError, KeyError, TypeError) as exc:
        return ReportRecordUnreadable(path, f'{type(exc).__name__}: {exc}')


def _decode_report_record(record: object) -> NewestReport:
    if not isinstance(record, dict):
        raise TypeError(f'the record is a {type(record).__name__}, not an object')
    if record['format'] != REPORT_RECORD_FORMAT:
        raise ValueError(f'format {record["format"]!r}; this code reads format {REPORT_RECORD_FORMAT}')
    at = datetime.fromisoformat(_typed(record['at'], str, 'at'))
    if at.tzinfo is None:
        raise ValueError(f'at {record["at"]!r} carries no offset')
    sections = _typed(record['sections'], dict, 'sections')
    _check_section_names(sections)
    return NewestReport(
        at=at,
        run_id=_typed(record['run_id'], str, 'run_id'),
        sections={
            _typed(name, str, 'a section name'): SectionState(_typed(section, dict, name)['state'])
            for name, section in sections.items()
        },
        filing=_decode_filing(_typed(record['filing'], dict, 'filing')),
    )


def _check_section_names(sections: Mapping[object, object]) -> None:
    missing = [name for name in REPORT_SECTION_NAMES if name not in sections]
    unexpected = [name for name in sections if name not in REPORT_SECTION_NAMES]
    if missing or unexpected:
        raise ValueError(f'the sections lack {missing} and hold unexpected {unexpected}')


def _decode_filing(filing: dict[str, object]) -> FilingSummary:
    answered = filing['server_answered']
    if answered is not None and not isinstance(answered, bool):
        raise TypeError(f'filing.server_answered is {answered!r}, not a bool or null')
    return FilingSummary(
        kind=FilingKind(filing['kind']),
        server_answered=answered,
        submitted=_count_or_none(filing['submitted'], 'filing.submitted'),
        unticketed=_count_or_none(filing['unticketed'], 'filing.unticketed'),
    )


def _typed(value: object, kind: type[_T], name: str) -> _T:
    if not isinstance(value, kind):
        raise TypeError(f'{name} is {value!r}, not a {kind.__name__}')
    return value


def _count_or_none(value: object, name: str) -> int | None:
    if value is None:
        return None
    if type(value) is not int or value < 0:
        raise ValueError(f'{name} is {value!r}, not a count or null')
    return value
