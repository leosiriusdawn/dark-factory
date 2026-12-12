"""The stage-1 report: four defect tables read from the observation store, filing the first and the third
(plans/verify-result-cache-prd-a7-per-test.md A7.4, I19).

Rows are typed values and printing is the last step: every line goes through observed_pass.say, so the
lane's failure parse reads no test id from it. The exit status is EXIT_COULD_NOT_READ only when the
report could not read what the passes wrote; it then files nothing.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

from shared.finding_area import load_area_map

from orchestrator.verify_cache.defect_filing import (
    DefectRow,
    Filed,
    FilingRun,
    FilingState,
    Instrument,
    file_rows,
)
from orchestrator.verify_cache.observation_store import ObservationStore, StoreMissing, TestRef
from orchestrator.verify_cache.observed_pass import say
from orchestrator.verify_cache.stage1.defects_table import (
    DefectsTableRow,
    LibraryPackage,
    defects_table,
)
from orchestrator.verify_cache.stage1.flags_table import (
    FlagsTableRow,
    flags_table,
    unobserved_too_list,
)
from orchestrator.verify_cache.stage1.gaps_table import (
    GapsTableRow,
    gaps_table,
)
from orchestrator.verify_cache.stage1.passes import (
    NoProducer,
    ReadFailure,
    ReadPasses,
    StoreRead,
    read_store,
)

FILING_CAP = 10
FILE_EVERY_HOURS_DEFAULT = 24.0
EXIT_COULD_NOT_READ = 1
NO_PRODUCER_TEXT = 'no producer has written here'
_DETAILS_SHOWN = 3


class SectionState(StrEnum):
    NO_PRODUCER = NO_PRODUCER_TEXT
    NO_USABLE_PASS = 'no observed pass is usable'
    MEASURED = 'measured'
    COULD_NOT_READ = 'could not read what the passes wrote'


@dataclass(frozen=True)
class ReportInputs:
    """What one report run reads and where it files: the observed tree, its store and main checkout, the
    task server, the filing window, the time it runs at, and the user's home for writing a child read's site."""

    tree: Path
    store: ObservationStore | StoreMissing
    main_checkout: Path
    base_url: str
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
class Report:
    read: StoreRead
    tables: Tables
    filed: Filed | None


async def run_report(inputs: ReportInputs) -> int:
    read = await asyncio.to_thread(read_store, inputs.store)
    if isinstance(read, ReadFailure):
        _print(Report(read, Tables(), None))
        return EXIT_COULD_NOT_READ
    tables = await asyncio.to_thread(_tables, read, inputs)
    filed = await _file(inputs, _fileable_rows(tables))
    _print(Report(read, tables, filed))
    return 0


def _tables(read: StoreRead, inputs: ReportInputs) -> Tables:
    if not isinstance(read, ReadPasses):
        return Tables()
    return Tables(
        defects=defects_table(read, tree=inputs.tree, home=inputs.home),
        gaps=gaps_table(read),
        flags=flags_table(read, inputs.tree),
        unobserved_too=unobserved_too_list(read),
    )


def _fileable_rows(tables: Tables) -> list[DefectRow]:
    defects = [row.to_defect_row(hold=None) for row in tables.defects if row.fileable]
    flags = [row.to_defect_row() for row in tables.flags if row.site is not None]
    return [*defects, *flags]


async def _file(inputs: ReportInputs, rows: list[DefectRow]) -> Filed:
    area_rule = await asyncio.to_thread(load_area_map, inputs.tree)
    run = FilingRun(inputs.main_checkout, Instrument.REPORT, _run_id(inputs.now), inputs.now, area_rule)
    return await file_rows(inputs.base_url, rows, FILING_CAP, inputs.file_every_hours, run)


def _run_id(now: datetime) -> str:
    return f'verify-cache-report-{now.astimezone(UTC):%Y%m%dT%H%M%S%fZ}'


def _print(report: Report) -> None:
    for line in render(report):
        say(line)


def render(report: Report) -> Iterator[str]:
    """The report's lines, section by section; each becomes one lane-inert comment."""
    read = report.read
    if isinstance(read, ReadFailure):
        yield f'{SectionState.COULD_NOT_READ.value}:'
        yield from (f'  {reason}' for reason in read.reasons)
        return
    yield from _section('Table 1: depends on what it should not', _tables_state(read), read)
    yield from (_defects_line(row) for row in report.tables.defects)
    yield from _section('Table 2: where the observer could not see', _tables_state(read), read)
    yield from (_gaps_line(row) for row in report.tables.gaps)
    yield from _section('Table 3: fails only under observation', _flags_state(read), read)
    yield from (_flags_line(row) for row in report.tables.flags)
    yield from _section('Failed unobserved too, in the newest observed pass (not filed)', _flags_state(read), read)
    yield from (f'  {ref.module}: {ref.test}' for ref in report.tables.unobserved_too)
    yield 'Table 4: On the widest key'
    yield f'  {NO_PRODUCER_TEXT}'
    if report.filed is not None:
        yield from _filing_lines(report.filed)


def _tables_state(read: NoProducer | ReadPasses) -> SectionState:
    if isinstance(read, NoProducer):
        return SectionState.NO_PRODUCER
    return SectionState.MEASURED if read.tables_pass is not None else SectionState.NO_USABLE_PASS


def _flags_state(read: NoProducer | ReadPasses) -> SectionState:
    return SectionState.NO_PRODUCER if isinstance(read, NoProducer) else SectionState.MEASURED


def _section(heading: str, state: SectionState, read: NoProducer | ReadPasses) -> Iterator[str]:
    yield heading
    match state:
        case SectionState.NO_PRODUCER:
            yield f'  {NO_PRODUCER_TEXT}'
        case SectionState.NO_USABLE_PASS:
            yield f'  {SectionState.NO_USABLE_PASS.value}; the newest observed pass:'
            assert isinstance(read, ReadPasses)
            yield from (f'    {reason}' for reason in read.newest_unusable)
        case SectionState.MEASURED if isinstance(read, ReadPasses) and read.tables_pass is not None:
            record = read.tables_pass.record
            yield f'  from the observed pass started {record.started_at.astimezone(UTC).isoformat()} at {record.head}'
        case _:
            pass


def _counted(tests: int, seconds: float) -> str:
    return f'{tests} test{"" if tests == 1 else "s"}, {seconds:.1f}s'


def _defects_line(row: DefectsTableRow) -> str:
    site = f'library package {row.site.name}' if isinstance(row.site, LibraryPackage) else row.site.anchor
    home = '; home only' if row.home_only else ''
    unfiled = f'; not filed: {row.unfileable_reason}' if row.unfileable_reason else ''
    return f'  {site}: {_counted(len(row.tests), row.seconds)}{home}{unfiled}'


def _gaps_line(row: GapsTableRow) -> str:
    details = '; '.join(row.details[:_DETAILS_SHOWN])
    more = f' (and {len(row.details) - _DETAILS_SHOWN} more)' if len(row.details) > _DETAILS_SHOWN else ''
    return f'  {row.gap.value} at {row.site_text}: {_counted(len(row.tests), row.seconds)}; {details}{more}'


def _flags_line(row: FlagsTableRow) -> str:
    site = row.site.anchor if row.site is not None else row.tests[0].ref.test
    per_test = '; '.join(
        f'{test.ref.test} only observed {test.only_observed_passes}, unobserved too {test.unobserved_too_passes}'
        f'{_days(test.first_day, test.last_day)}{", more likely a flake" if test.likely_flake else ""}'
        for test in row.tests
    )
    state = f'; held: {row.hold}' if row.hold else ''
    unfiled = f'; not filed: {row.unfileable_reason}' if row.unfileable_reason else ''
    return f'  {site}: {_counted(len(row.tests), row.seconds)}; {per_test}{state}{unfiled}'


def _days(first: object, last: object) -> str:
    return '' if first is None else f', the same days {first} to {last}'


def _filing_lines(filed: Filed) -> Iterator[str]:
    answered = 'answered' if filed.server_answered else f'did not answer: {filed.lookup_failure}'
    yield f'Filing: the task server {answered}; submitted {filed.submitted}'
    counts = filed.counts()
    yield '  ' + ', '.join(f'{state.value} {counts[state]}' for state in FilingState)
