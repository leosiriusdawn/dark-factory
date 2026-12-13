"""The stage-1 report: four defect tables read from the observation store, filing the first and the third
(plans/verify-result-cache-prd-a7-per-test.md A7.4, I19).

Rows are typed values and printing is the last step: every line goes through observed_pass.say, so the
lane's failure parse reads no test id from it. The exit status is EXIT_COULD_NOT_READ only when the
report could not read what the passes wrote; it then files nothing.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType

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
from orchestrator.verify_cache.observation_store import (
    ObservationStore,
    StoredPass,
    StoreMissing,
    TestRef,
    Usable,
    usability,
)
from orchestrator.verify_cache.observed_pass import say
from orchestrator.verify_cache.stage1.defects_table import (
    DefectsTableBuilder,
    DefectsTableRow,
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
from orchestrator.verify_cache.stage1.passes import (
    ModuleObservations,
    NoProducer,
    ReadFailure,
    ReadPasses,
    StoreRead,
    UnknownSeconds,
    read_store,
)
from orchestrator.verify_cache.stage1_report_limits import FILING_CAP
from orchestrator.verify_cache.tree_objects import TreeReadError

EXIT_COULD_NOT_READ = 1
REPORT_RECORD_FORMAT = 2
_DETAILS_SHOWN = 3


def report_record_path(main_checkout: Path) -> Path:
    """Where the report's own run record lives; F1's run record holds the filing cap's stamp."""
    return main_checkout / 'data' / 'verify_cache' / 'report' / 'last-run.json'


class SectionState(StrEnum):
    """A section's state as the run record holds it; STATE_TEXT is how the report prints it."""

    NO_PRODUCER = 'no_producer'
    NO_USABLE_PASS = 'no_usable_pass'
    MEASURED = 'measured'
    COULD_NOT_READ = 'could_not_read'


STATE_TEXT: Mapping[SectionState, str] = MappingProxyType({
    SectionState.NO_PRODUCER: 'no producer has written here',
    SectionState.NO_USABLE_PASS: 'no observed pass is usable',
    SectionState.MEASURED: 'measured',
    SectionState.COULD_NOT_READ: 'could not read what the passes wrote',
})
_TABLE_4_STATE = SectionState.NO_PRODUCER


@dataclass(frozen=True)
class ReportInputs:
    """What one report run reads and where it files: the observed tree, its store and main checkout, the
    filer, the filing window, the time it runs at, and the user's home for writing a child read's site."""

    tree: Path
    store: ObservationStore | StoreMissing
    main_checkout: Path
    filer: Filer
    file_every_hours: float
    now: datetime
    home: Path


@dataclass(frozen=True)
class Tables:
    defects: tuple[DefectsTableRow, ...] = ()
    gaps: tuple[GapsTableRow, ...] = ()
    flags: tuple[FlagsTableRow, ...] = ()
    unobserved_too: tuple[TestRef, ...] = ()


@dataclass(frozen=True)
class FilingAttempted:
    filed: Filed

    def to_json(self) -> dict[str, object]:
        return {
            'attempted': True,
            'why_not': None,
            'interrupted': None,
            'server_answered': self.filed.server_answered,
            'lookup_failure': self.filed.lookup_failure,
            'submitted': self.filed.submitted,
            'counts': {state.value: count for state, count in self.filed.counts().items()},
        }


@dataclass(frozen=True)
class FilingNotAttempted:
    why: str

    def to_json(self) -> dict[str, object]:
        return {
            'attempted': False, 'why_not': self.why, 'interrupted': None, 'server_answered': None,
            'lookup_failure': None, 'submitted': 0, 'counts': {},
        }


@dataclass(frozen=True)
class FilingInterrupted:
    why: str

    def to_json(self) -> dict[str, object]:
        return {
            'attempted': True, 'why_not': None, 'interrupted': self.why, 'server_answered': None,
            'lookup_failure': None, 'submitted': None, 'counts': {},
        }


FilingOutcome = FilingAttempted | FilingNotAttempted | FilingInterrupted


@dataclass(frozen=True)
class Report:
    read: StoreRead
    tables: Tables
    filing: FilingOutcome


async def run_report(inputs: ReportInputs) -> int:
    """Read the store, build the tables, file tables 1 and 3, print, and write the run record (I19)."""
    read, tables = await asyncio.to_thread(_read_tables, inputs)
    if isinstance(read, ReadFailure):
        report = Report(read, tables, FilingNotAttempted(STATE_TEXT[SectionState.COULD_NOT_READ]))
    else:
        home_hold = await _home_hold(read, tables, inputs.tree)
        report = Report(read, tables, await _file(inputs, tables, home_hold))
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

    read = read_store(inputs.store, each_module)
    if not isinstance(read, ReadPasses):
        return read, Tables()
    return read, Tables(
        defects=defects.rows(read.tables_seconds),
        gaps=gaps.rows(read.tables_seconds),
        flags=flags_table(read, inputs.tree),
        unobserved_too=unobserved_too_list(read),
    )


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
        return
    yield from _section('Table 1: depends on what it should not', _tables_state(read), read, _from_tables_pass)
    yield from (_defects_line(row) for row in report.tables.defects)
    yield from _section('Table 2: where the observer could not see', _tables_state(read), read, _from_tables_pass)
    yield from (_gaps_line(row) for row in report.tables.gaps)
    yield from _section('Table 3: fails only under observation', _flags_state(read), read, _from_every_pass)
    if isinstance(read, ReadPasses):
        yield from (_unknown_seconds_line(unknown) for unknown in read.unknown_seconds)
    yield from (_flags_line(row) for row in report.tables.flags)
    yield from _section(
        'Failed unobserved too, in the newest observed pass (not filed)', _flags_state(read), read, _from_newest_pass,
    )
    yield from (f'  {ref.module}: {ref.test}' for ref in report.tables.unobserved_too)
    yield 'Table 4: On the widest key'
    yield f'  {STATE_TEXT[_TABLE_4_STATE]}'
    yield from _filing_lines(report.filing)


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
    """A section's state, rows and distinct tests, and their seconds; None seconds were not measured."""

    state: SectionState
    rows: int
    tests: int
    seconds: float | None

    def to_json(self) -> dict[str, object]:
        return {'state': self.state.value, 'rows': self.rows, 'tests': self.tests, 'seconds': self.seconds}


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
class ReportRunRecord:
    """What one run read, each section's state and counts, and the filing outcome. The filing cap's
    stamp lives in F1's run record, which this names and does not copy."""

    at: datetime
    run_id: str
    read: ReadSummary
    sections: Mapping[str, SectionRecord]
    filing: FilingOutcome
    filing_run_record: Path

    @classmethod
    def of(cls, report: Report, inputs: ReportInputs) -> ReportRunRecord:
        return cls(
            at=inputs.now,
            run_id=_run_id(inputs.now),
            read=ReadSummary.of(report.read),
            sections=MappingProxyType(_sections(report)),
            filing=report.filing,
            filing_run_record=run_record_path(inputs.main_checkout, Instrument.REPORT),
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
        }
    flagged = [test for row in tables.flags for test in row.tests]
    seconds = read.tables_seconds if isinstance(read, ReadPasses) else {}
    return {
        'table_1': _counts(_tables_state(read), tables.defects, seconds),
        'table_2': _counts(_tables_state(read), tables.gaps, seconds),
        'table_3': SectionRecord(_flags_state(read), len(tables.flags), len(flagged), sum(test.seconds for test in flagged)),
        'failed_unobserved_too': _unobserved_too(_flags_state(read), len(tables.unobserved_too)),
        'table_4': SectionRecord(_TABLE_4_STATE, 0, 0, 0.0),
    }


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
