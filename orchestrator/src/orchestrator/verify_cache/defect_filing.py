"""Turn instruments' finding rows into tasks, slowly and never twice for one open site.

Spec: plans/verify-result-cache-prd-a7-per-test.md A7.4 and A7.20;
docs/quality-findings-contract.md §13; docs/test-cost-classes.md for the
cost-class cadence; plans/verify-result-cache-prd-a8-recorded-runs.md A8.6 for
the test-unit cache, whose rows units/filing.py makes.
"""

from __future__ import annotations

import fcntl
import json
from collections.abc import Iterator, Mapping, Sequence, Set
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any, BinaryIO, NamedTuple, Protocol, TypeVar

from shared.filing_origin import FILED_FROM_PROJECT_KEY
from shared.finding_key import finding_key, normalise_anchor
from shared.project_id import project_id_for_root
from shared.safe_io import atomic_write_text, load_json_or_warn
from shared.task_statuses import TERMINAL, TaskStatus

from orchestrator.curator_submit import submit_task_batch
from orchestrator.verify_cache.modes import TestUnitClass
from orchestrator.verify_cache.task_server import (
    CALL_TIMEOUT_SECS,
    NO_REPLY,
    Answer,
    TaskServer,
    open_task_server,
)

HIGH_FROM_SECONDS = 300.0
MEDIUM_FROM_SECONDS = 30.0

#: How long one resolve_ticket waits on the server for an open ticket.
RESOLVE_WAIT_SECS = 5.0
FORMAT = 2
#: Format 1 did not count the unticketed submissions; it is still read, with the count unknown. A record of
#: either format may have been written before a ticket entry kept its row's details.
_READ_FORMATS = (1, FORMAT)
KEY_FIELD = 'x_finding_key'
#: skills/_shared/ticket-failure-handling.md: these failures are resubmitted, at most MAX_SUBMITS in all.
RETRYABLE_FAILURES = frozenset({'server_restart', 'unknown_ticket'})
MAX_SUBMITS = 2
_TASK_TERMINAL = frozenset({'created', 'combined'})
_NO_TASK_TERMINAL = frozenset({'refused', 'cancelled'})
_LISTED_TESTS = 20

_T = TypeVar('_T')

_CHILD_PREFIX = 'child:'
_SLUG_PREFIX = 'slug:'
_TEST_UNIT_PREFIX = 'test-unit:'
_RESERVED_PREFIXES = (_SLUG_PREFIX, _CHILD_PREFIX, _TEST_UNIT_PREFIX)


class TaskStore(StrEnum):
    """Whose task store an instrument's tasks go into: the project it ran for, or dark-factory's."""

    PROJECT = 'project'
    DARK_FACTORY = 'dark_factory'


class Instrument(StrEnum):
    """What files defect rows, a lane command or a dispatcher's verify; the value is its name and the
    tasks' source. A dispatcher files its test-unit divergences by two, one per task store."""

    REPORT = 'verify-cache-report'
    CENSUS = 'verify-cache-env-census'
    COST_CLASS_CADENCE = 'cost-class-cadence'
    TEST_UNITS_CACHE = 'verify-units-cache'
    TEST_UNITS_PROJECT = 'verify-units-project'

    @property
    def files_into(self) -> TaskStore:
        return _INSTRUMENT_FACTS[self].files_into

    @property
    def refiled_after(self) -> frozenset[TaskStatus]:
        """The statuses that free a key: one whose every carrying task has one of them is filed again
        (§8 step 1c). A task of any other status keeps its key (§13 departure 3)."""
        return _INSTRUMENT_FACTS[self].refiled_after

    @property
    def caller_counts(self) -> bool:
        """Whether the caller counts what was filed and gives each attempt what is left as its cap, so a
        filing shuts no window."""
        return _INSTRUMENT_FACTS[self].caller_counts

    @property
    def caller_follows_tasks(self) -> bool:
        """Whether the caller keeps each row's task, reads its status, and offers the row again when that task's
        fix did not hold. So it is told what task a ticket became though that has closed since, and only then
        does the ticket leave the run record. A row of any other instrument is taken for a new measurement,
        and is filed again at once."""
        return _INSTRUMENT_FACTS[self].caller_follows_tasks

    @property
    def unwritten_after(self) -> frozenset[TaskStatus]:
        """The statuses after which no task is written to: a caller that follows its tasks takes a closed one's
        last write for its closing, so a write would hide what came between the two."""
        return self.refiled_after if self.caller_follows_tasks else frozenset()

    @property
    def drops_lapse(self) -> bool:
        """Whether a dropped key is forgotten once a filing interval has passed since the drop, so a later
        measurement may file it; until then a row an earlier attempt dropped is not yet filed, not settled."""
        return _INSTRUMENT_FACTS[self].drops_lapse

    @property
    def spec_doc(self) -> str:
        """The repo-relative path of the instrument's spec."""
        return _INSTRUMENT_FACTS[self].spec_doc

    @property
    def spec(self) -> str:
        """The spec as a filed task cites it: the doc, then its section when one is named."""
        facts = _INSTRUMENT_FACTS[self]
        return facts.spec_doc if facts.spec_section is None else f'{facts.spec_doc} {facts.spec_section}'


class _InstrumentFacts(NamedTuple):
    refiled_after: frozenset[TaskStatus]
    drops_lapse: bool
    spec_doc: str
    spec_section: str | None = None
    files_into: TaskStore = TaskStore.PROJECT
    caller_counts: bool = False
    caller_follows_tasks: bool = False


_VERIFY_CACHE_SPEC_DOC = 'plans/verify-result-cache-prd-a7-per-test.md'
_TEST_UNITS_SPEC_DOC = 'plans/verify-result-cache-prd-a8-recorded-runs.md'
_INSTRUMENT_FACTS = {
    Instrument.REPORT: _InstrumentFacts(
        refiled_after=frozenset(), drops_lapse=False, spec_doc=_VERIFY_CACHE_SPEC_DOC, spec_section='A7.4',
    ),
    Instrument.CENSUS: _InstrumentFacts(
        refiled_after=frozenset(), drops_lapse=False, spec_doc=_VERIFY_CACHE_SPEC_DOC, spec_section='A7.4',
    ),
    Instrument.COST_CLASS_CADENCE: _InstrumentFacts(
        refiled_after=frozenset({TaskStatus.DONE}), drops_lapse=True, spec_doc='docs/test-cost-classes.md',
    ),
    Instrument.TEST_UNITS_CACHE: _InstrumentFacts(
        refiled_after=TERMINAL, drops_lapse=True, spec_doc=_TEST_UNITS_SPEC_DOC, spec_section='A8.6',
        files_into=TaskStore.DARK_FACTORY, caller_counts=True, caller_follows_tasks=True,
    ),
    Instrument.TEST_UNITS_PROJECT: _InstrumentFacts(
        refiled_after=TERMINAL, drops_lapse=True, spec_doc=_TEST_UNITS_SPEC_DOC, spec_section='A8.6',
        caller_counts=True, caller_follows_tasks=True,
    ),
}


class Severity(StrEnum):
    """A filed task's priority (contract §4)."""

    HIGH = 'high'
    MEDIUM = 'medium'
    LOW = 'low'

    @property
    def rank(self) -> int:
        return _SEVERITY_RANK[self]


_SEVERITY_RANK = {Severity.LOW: 0, Severity.MEDIUM: 1, Severity.HIGH: 2}


class DefectTable(StrEnum):
    """A table of defect rows that files tasks; the value is its §1 primary tag."""

    DEPENDS_ON_WHAT_IT_SHOULD_NOT = 'kind:depends-on-what-it-should-not'
    FAILS_ONLY_UNDER_OBSERVATION = 'kind:fails-only-under-observation'
    CENSUS_WORKING_DIRECTORY = 'kind:census-working-directory'
    CENSUS_HOME_AND_GIT = 'kind:census-home-and-git'
    COST_CLASS_GROWTH = 'kind:cost-class-growth'
    TEST_UNIT_MISSED_INPUT = 'kind:test-unit-missed-input'
    TEST_UNIT_UNSTABLE_OBSERVATIONS = 'kind:test-unit-unstable-observations'
    TEST_UNIT_UNCLASSIFIED = 'kind:test-unit-unclassified'
    TEST_UNIT_UNSTABLE_RESULT = 'kind:test-unit-unstable-result'
    TEST_UNIT_WRONG_BUILD = 'kind:test-unit-wrong-build'
    TEST_UNIT_SHARED_PATH = 'kind:test-unit-shared-path'
    TEST_UNIT_CACHE_STORM = 'kind:test-unit-cache-storm'
    TEST_UNIT_PROJECT_STORM = 'kind:test-unit-project-storm'

    @property
    def instrument(self) -> Instrument:
        return _TABLE_FACTS[self].instrument

    @property
    def title(self) -> str:
        return _TABLE_FACTS[self].title

    @property
    def severity_floor(self) -> Severity:
        return _TABLE_FACTS[self].severity_floor

    @property
    def tests_label(self) -> str:
        """What a filed task's description calls the row's tests."""
        return _TABLE_FACTS[self].tests_label

    @property
    def seconds_label(self) -> str | None:
        """What a filed task's description calls the row's seconds; None when its rows measure none."""
        return _TABLE_FACTS[self].seconds_label


class _TableFacts(NamedTuple):
    instrument: Instrument
    title: str
    severity_floor: Severity
    tests_label: str = 'Tests affected'
    seconds_label: str | None = 'summed'


def _divergence_facts(instrument: Instrument, title: str, severity_floor: Severity) -> _TableFacts:
    return _TableFacts(
        instrument, f'Test-unit cache: {title}', severity_floor, tests_label='Pinned', seconds_label=None)


_TABLE_FACTS = {
    DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT: _TableFacts(
        Instrument.REPORT, 'Test depends on what it should not', Severity.LOW,
    ),
    DefectTable.FAILS_ONLY_UNDER_OBSERVATION: _TableFacts(
        Instrument.REPORT, 'Test fails only under observation', Severity.MEDIUM,
    ),
    DefectTable.CENSUS_WORKING_DIRECTORY: _TableFacts(
        Instrument.CENSUS, 'Test fails with its own temp working directory', Severity.HIGH,
    ),
    DefectTable.CENSUS_HOME_AND_GIT: _TableFacts(
        Instrument.CENSUS,
        'Test fails with an empty home and masked git configuration',
        Severity.HIGH,
    ),
    DefectTable.COST_CLASS_GROWTH: _TableFacts(
        Instrument.COST_CLASS_CADENCE, 'Test cost grew', Severity.LOW,
        tests_label='Costliest tests now', seconds_label='of growth per pass',
    ),
    DefectTable.TEST_UNIT_MISSED_INPUT: _divergence_facts(
        Instrument.TEST_UNITS_CACHE, 'missed input', Severity.HIGH),
    DefectTable.TEST_UNIT_UNSTABLE_OBSERVATIONS: _divergence_facts(
        Instrument.TEST_UNITS_CACHE, 'unstable observations', Severity.MEDIUM),
    DefectTable.TEST_UNIT_UNCLASSIFIED: _divergence_facts(
        Instrument.TEST_UNITS_CACHE, 'unclassified failure', Severity.MEDIUM),
    DefectTable.TEST_UNIT_UNSTABLE_RESULT: _divergence_facts(
        Instrument.TEST_UNITS_PROJECT, 'unstable result', Severity.MEDIUM),
    DefectTable.TEST_UNIT_WRONG_BUILD: _divergence_facts(
        Instrument.TEST_UNITS_PROJECT, 'wrong build', Severity.HIGH),
    DefectTable.TEST_UNIT_SHARED_PATH: _divergence_facts(
        Instrument.TEST_UNITS_PROJECT, 'shared path', Severity.MEDIUM),
    DefectTable.TEST_UNIT_CACHE_STORM: _divergence_facts(
        Instrument.TEST_UNITS_CACHE, 'more divergences than the day\'s tasks', Severity.HIGH),
    DefectTable.TEST_UNIT_PROJECT_STORM: _divergence_facts(
        Instrument.TEST_UNITS_PROJECT, 'more divergences than the day\'s tasks', Severity.HIGH),
}


def _refuse_unless_normal(anchor: str) -> None:
    if not anchor or normalise_anchor(anchor) != anchor:
        raise ValueError(
            'a defect site anchor must already be in the finding-key normal form '
            f'(contract §2: no surrounding whitespace, backslash or line pin): {anchor!r}'
        )
    if anchor.count('::') > 1:
        raise ValueError(
            'a defect site anchor must hold at most one "::" '
            f'(contract §2: path::Type.method, every "::" after the first written "."): {anchor!r}'
        )


@dataclass(frozen=True)
class CodeSite:
    """A frame (``path::Type.method``) or a module (``path``), repo-relative."""

    anchor: str

    def __post_init__(self) -> None:
        if self.anchor.startswith(_RESERVED_PREFIXES):
            raise ValueError(
                f'a code site anchor must not carry a prefix of {_RESERVED_PREFIXES}: {self.anchor!r}')
        _refuse_unless_normal(self.anchor)
        path, frame, member = self.anchor.partition('::')
        if frame and not (path and member):
            raise ValueError(f'a code site anchor must name a path and a member either side of "::": {self.anchor!r}')
        if path.startswith('/'):
            raise ValueError(f'a code site anchor must be repo-relative, not absolute: {self.anchor!r}')
        if '..' in path.split('/'):
            raise ValueError(f'a code site anchor must not hold a .. segment: {self.anchor!r}')


@dataclass(frozen=True)
class ChildReadSite:
    """A file a child process reads: the program and the path it reads (open question 16)."""

    program: str
    path: str

    def __post_init__(self) -> None:
        if not self.program or ':' in self.program or any(c.isspace() for c in self.program):
            raise ValueError(
                'a child-read site program must be non-empty, without ":" or whitespace: '
                f'{self.program!r}'
            )
        if self.program.startswith('/'):
            raise ValueError(
                'a child-read site program is written repo-relative when tracked and by its file name '
                f'otherwise, never absolute: {self.program!r}'
            )
        if not self.path:
            raise ValueError(f'a child-read site must name the path its program reads: {self.path!r}')
        home = str(Path.home())
        if self.path == home or self.path.startswith(f'{home}/'):
            raise ValueError(
                "a child-read site path under the user's home is written '~/...', "
                f'the same on every host and session: {self.path!r}'
            )
        _refuse_unless_normal(self.anchor)

    @property
    def anchor(self) -> str:
        return f'{_CHILD_PREFIX}{self.program}:{self.path}'


#: A site in code: what the lane commands' measurements anchor a defect at.
DefectSite = CodeSite | ChildReadSite


@dataclass(frozen=True)
class TestUnitSite:
    """A test program, a test script or a GUI command of *project*, by its name in the test-unit cache."""

    __test__ = False

    project: str
    unit_class: TestUnitClass
    name: str

    def __post_init__(self) -> None:
        if not (self.project and self.name):
            raise ValueError(f'a test-unit site names its project and its program or script: {self!r}')
        _refuse_unless_normal(self.anchor)

    @property
    def anchor(self) -> str:
        """The site in contract §2's normal form, whatever its name: with "/" for a backslash and "." for
        every "::" after the first, and with its class last, so no name ends it like a line pin."""
        first, separator, rest = self.name.replace('\\', '/').partition('::')
        name = first + separator + rest.replace('::', '.')
        return f'{_TEST_UNIT_PREFIX}{self.project}/{name} ({self.unit_class})'


@dataclass(frozen=True)
class TestUnitDaySite:
    """One class of *project*'s test units on one day, whose divergences outnumbered the day's tasks."""

    __test__ = False

    project: str
    unit_class: TestUnitClass
    day: date

    @property
    def anchor(self) -> str:
        return f'{_SLUG_PREFIX}test-units-{self.project}-{self.unit_class}-{self.day.isoformat()}'


@dataclass(frozen=True)
class DefectRow:
    """One site in one table: the tests it reaches, their summed time (0 in a table that measures
    none), and what is wrong. A row that stands for others *covers* their finding keys: its ticket is
    theirs, and so is its task. *details* are its task's, and are added to those of a task the curator
    folds it into."""

    site: DefectSite | TestUnitSite | TestUnitDaySite
    table: DefectTable
    tests: tuple[str, ...]
    seconds: float
    statement: str
    hold: str | None = None
    covers: tuple[str, ...] = ()
    details: str | None = None

    def __post_init__(self) -> None:
        anchor = self.site.anchor
        if not self.tests:
            raise ValueError(f'a defect row must name the tests its site reaches: {anchor!r}')
        if not self.seconds >= 0:
            raise ValueError(f'a defect row cannot have negative summed seconds {self.seconds!r}: {anchor!r}')
        if not self.statement.strip():
            raise ValueError(f'a defect row must carry a statement of the defect: {anchor!r}')
        if self.hold is not None and not self.hold.strip():
            raise ValueError(f'a held defect row must say why it is held: {anchor!r}')


class AreaRule(Protocol):
    """Contract §3's path-to-area rule (shared/src/shared/finding_area.py::AreaMap satisfies it)."""

    def area_of(self, anchor: str) -> str: ...


@dataclass(frozen=True)
class FilingRun:
    """One filing attempt's identity: the project it ran for, which keeps its run record, by which
    instrument, when, the area rule it keys with, and dark-factory's root in *filed_into* when the
    instrument files into it. *awaited* are the keys of every row a caller that follows its tasks offers in
    this attempt or another: one it does not offer in this attempt is not gone, so its ticket and its count
    of submissions stay in the run record."""

    project_root: Path
    instrument: Instrument
    run_id: str
    at: datetime
    area_rule: AreaRule
    filed_into: Path | None = None
    awaited: frozenset[str] = frozenset()

    @property
    def task_root(self) -> Path:
        """The root of the project the tasks go into."""
        return self.project_root if self.filed_into is None else self.filed_into

    def __post_init__(self) -> None:
        if (self.filed_into is None) != (self.instrument.files_into is TaskStore.PROJECT):
            raise ValueError(
                f'a {self.instrument} run files into {self.instrument.files_into}, and filed_into names the '
                f'root of dark-factory alone: {self.filed_into}'
            )
        if self.awaited and not self.instrument.caller_follows_tasks:
            raise ValueError(f'a {self.instrument} run has no awaited keys, since its caller follows no task')
        if not self.run_id.strip():
            raise ValueError(f'a filing run needs a run id: {self.run_id!r}')
        if self.at.tzinfo is None or self.at.utcoffset() is None:
            raise ValueError(f'a filing run time must carry a UTC offset: {self.at!r}')


def row_key(row: DefectRow, area_rule: AreaRule) -> str:
    return site_key(row.site, row.table, area_rule)


def site_key(site: DefectSite | TestUnitSite | TestUnitDaySite, table: DefectTable, area_rule: AreaRule) -> str:
    """The finding key every row of *site* in *table* has."""
    return finding_key(area_rule.area_of(site.anchor), site.anchor, table.value)


def severity_of(row: DefectRow) -> Severity:
    if row.seconds >= HIGH_FROM_SECONDS:
        band = Severity.HIGH
    elif row.seconds >= MEDIUM_FROM_SECONDS:
        band = Severity.MEDIUM
    else:
        band = Severity.LOW
    return max(band, row.table.severity_floor, key=lambda severity: severity.rank)


def run_record_path(project_root: Path, instrument: Instrument) -> Path:
    return project_root / 'data' / 'verify_cache' / 'defect_filing' / f'{instrument.value}.json'


class FilingState(StrEnum):
    FILED = 'filed'
    ALREADY_KEYED = 'already keyed'
    HELD = 'held'
    NOT_YET_FILED = 'not yet filed'
    DROPPED = 'dropped'
    AWAITING_TICKET = 'awaiting ticket'

    @property
    def settled(self) -> bool:
        """No later attempt needs the row, because a task carries its key or the curator dropped it. A row in any
        other state must be offered again until it settles (contract §13)."""
        return self in _SETTLED


_SETTLED = frozenset({FilingState.FILED, FilingState.ALREADY_KEYED, FilingState.DROPPED})


@dataclass(frozen=True)
class RowOutcome:
    row: DefectRow
    key: str
    state: FilingState
    task_id: str | None = None
    ticket: str | None = None
    reason: str | None = None
    over_cap: bool = False
    """Whether nothing but the cap kept this attempt from submitting the row."""


@dataclass(frozen=True)
class Filed:
    """One attempt's outcome per row, whether the task server answered its key lookup, how many rows it submitted,
    and how many of those submissions came back with no ticket."""

    outcomes: tuple[RowOutcome, ...]
    server_answered: bool
    lookup_failure: str | None
    submitted: int
    unticketed: int = 0

    def __post_init__(self) -> None:
        if not 0 <= self.unticketed <= self.submitted:
            raise ValueError(
                f'an attempt has at most its submissions unticketed: unticketed={self.unticketed} '
                f'submitted={self.submitted}'
            )
        keys = [outcome.key for outcome in self.outcomes]
        if len(set(keys)) != len(keys):
            raise ValueError(f'an attempt reports each finding key once: {sorted(keys)}')
        if self.server_answered != (self.lookup_failure is None):
            raise ValueError(
                'an attempt is answered exactly when its lookup has no failure: '
                f'server_answered={self.server_answered} lookup_failure={self.lookup_failure!r}'
            )

    def of(self, state: FilingState) -> tuple[RowOutcome, ...]:
        return tuple(outcome for outcome in self.outcomes if outcome.state is state)

    def counts(self) -> dict[FilingState, int]:
        return {state: len(self.of(state)) for state in FilingState}


# --- the run record ---------------------------------------------------------


@dataclass(frozen=True)
class TicketEntry:
    """A submitted key's live ticket (None once a retryable failure freed it), its submissions so far, and
    the details of its row."""

    ticket: str | None
    submits: int
    details: str | None = None


@dataclass(frozen=True)
class DroppedEntry:
    status: str
    reason: str | None
    ticket: str
    at: datetime


@dataclass(frozen=True)
class AttemptRecord:
    at: datetime
    run_id: str
    lookup_calls: int
    server_answered: bool
    failure: str | None
    submitted: int
    cap: int
    since_last_filing_hours: float
    counts: Mapping[FilingState, int]
    unticketed: int | None
    """None when read from a format-1 record, which did not count them."""


@dataclass(frozen=True)
class RunRecord:
    last_filing_at: datetime | None = None
    last_attempt: AttemptRecord | None = None
    tickets: Mapping[str, TicketEntry] = field(default_factory=dict)
    dropped: Mapping[str, DroppedEntry] = field(default_factory=dict)


class FilingNotStarted(Exception):
    """An attempt that stopped before any call to the task server; it filed and resolved nothing."""


class RunRecordUnreadable(FilingNotStarted):
    def __init__(self, path: Path, why: str) -> None:
        self.path = path
        self.why = why
        super().__init__(f'the defect filing run record {path} is unreadable: {why}')


class FilingInProgress(FilingNotStarted):
    """Another attempt by the same instrument holds its run record; this attempt filed nothing."""

    def __init__(self, lock_path: Path) -> None:
        self.lock_path = lock_path
        super().__init__(f'another defect filing attempt is in progress and holds {lock_path}; this attempt filed nothing')


class FilingLockUnavailable(FilingNotStarted):
    """The instrument's run-record lock could not be taken; raised before any call to the task server."""

    def __init__(self, lock_path: Path, why: str) -> None:
        self.lock_path = lock_path
        self.why = why
        super().__init__(f'the defect filing lock {lock_path} could not be taken: {why}; this attempt called nothing')


def read_run_record(project_root: Path, instrument: Instrument) -> RunRecord:
    path = run_record_path(project_root, instrument)
    absent = object()
    try:
        raw, _ = load_json_or_warn(path, default=absent, on_corrupt='fail_closed')
    except (OSError, ValueError) as exc:
        raise RunRecordUnreadable(path, f'{type(exc).__name__}: {exc}') from exc
    if raw is absent:
        return RunRecord()
    try:
        return _parse_record(raw)
    except KeyError as exc:
        raise RunRecordUnreadable(path, f'missing field {exc}') from exc
    except (TypeError, ValueError) as exc:
        raise RunRecordUnreadable(path, str(exc)) from exc


def _write_record(run: FilingRun, record: RunRecord) -> None:
    atomic_write_text(
        run_record_path(run.project_root, run.instrument), _record_json(record), mkdir=True,
    )


def _record_json(record: RunRecord) -> str:
    attempt = record.last_attempt
    document = {
        'format': FORMAT,
        'last_filing_at': _iso(record.last_filing_at),
        'last_attempt': None if attempt is None else {
            'at': _iso(attempt.at),
            'run_id': attempt.run_id,
            'lookup_calls': attempt.lookup_calls,
            'server_answered': attempt.server_answered,
            'failure': attempt.failure,
            'submitted': attempt.submitted,
            'cap': attempt.cap,
            'since_last_filing_hours': attempt.since_last_filing_hours,
            'counts': {state.value: count for state, count in attempt.counts.items()},
            'unticketed': attempt.unticketed,
        },
        'tickets': {
            key: {'ticket': entry.ticket, 'submits': entry.submits, 'details': entry.details}
            for key, entry in record.tickets.items()
        },
        'dropped': {
            key: {'status': entry.status, 'reason': entry.reason, 'ticket': entry.ticket, 'at': _iso(entry.at)}
            for key, entry in record.dropped.items()
        },
    }
    return json.dumps(document, indent=2, sort_keys=True) + '\n'


def _parse_record(raw: object) -> RunRecord:
    document = _typed(raw, dict, 'the record')
    found = document.get('format')
    if found not in _READ_FORMATS:
        raise ValueError(f'unknown format {found!r}; this code reads formats {_READ_FORMATS}')
    attempt = document['last_attempt']
    return RunRecord(
        last_filing_at=_optional_time(document['last_filing_at'], 'last_filing_at'),
        last_attempt=None if attempt is None else _parse_attempt(_typed(attempt, dict, 'last_attempt'), found),
        tickets={
            _typed(key, str, 'a ticket key'): _parse_ticket(_typed(entry, dict, f'ticket {key}'))
            for key, entry in _typed(document['tickets'], dict, 'tickets').items()
        },
        dropped={
            _typed(key, str, 'a dropped key'): _parse_dropped(_typed(entry, dict, f'dropped {key}'))
            for key, entry in _typed(document['dropped'], dict, 'dropped').items()
        },
    )


def _parse_attempt(attempt: dict, format_read: object) -> AttemptRecord:
    return AttemptRecord(
        at=_time(attempt['at'], 'last_attempt.at'),
        run_id=_typed(attempt['run_id'], str, 'last_attempt.run_id'),
        lookup_calls=_count(attempt['lookup_calls'], 'last_attempt.lookup_calls'),
        server_answered=_typed(attempt['server_answered'], bool, 'last_attempt.server_answered'),
        failure=_optional_str(attempt['failure'], 'last_attempt.failure'),
        submitted=_count(attempt['submitted'], 'last_attempt.submitted'),
        cap=_count(attempt['cap'], 'last_attempt.cap'),
        since_last_filing_hours=_number(attempt['since_last_filing_hours'], 'last_attempt.since_last_filing_hours'),
        counts={
            FilingState(state): _count(count, f'last_attempt.counts.{state}')
            for state, count in _typed(attempt['counts'], dict, 'last_attempt.counts').items()
        },
        unticketed=None if format_read == 1 else _count(attempt['unticketed'], 'last_attempt.unticketed'),
    )


def _parse_ticket(entry: dict) -> TicketEntry:
    return TicketEntry(
        ticket=_optional_str(entry['ticket'], 'a ticket entry ticket'),
        submits=_count(entry['submits'], 'a ticket entry submits'),
        details=_optional_str(entry.get('details'), 'a ticket entry details'),
    )


def _parse_dropped(entry: dict) -> DroppedEntry:
    return DroppedEntry(
        status=_typed(entry['status'], str, 'a dropped status'),
        reason=_optional_str(entry['reason'], 'a dropped reason'),
        ticket=_typed(entry['ticket'], str, 'a dropped ticket'),
        at=_time(entry['at'], 'a dropped time'),
    )


def _typed(value: object, kind: type[_T], what: str) -> _T:
    """*value* when it is exactly a *kind*, so a JSON boolean is never read as a number."""
    if type(value) is not kind:
        raise TypeError(f'{what} must be a {kind.__name__}: {value!r}')
    return value


def _number(value: object, what: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise TypeError(f'{what} must be a number: {value!r}')
    return float(value)


def _count(value: object, what: str) -> int:
    count = _typed(value, int, what)
    if count < 0:
        raise ValueError(f'{what} must not be negative: {count!r}')
    return count


def _optional_str(value: object, what: str) -> str | None:
    return None if value is None else _typed(value, str, what)


def _time(value: object, what: str) -> datetime:
    moment = datetime.fromisoformat(_typed(value, str, what))
    if moment.tzinfo is None:
        raise ValueError(f'{what} must carry a UTC offset: {value!r}')
    return moment


def _optional_time(value: object, what: str) -> datetime | None:
    return None if value is None else _time(value, what)


def _iso(moment: datetime | None) -> str | None:
    return None if moment is None else moment.isoformat()


# --- one filing attempt -----------------------------------------------------


class Filer(Protocol):
    """file_rows with its task server bound: what an instrument calls to file its rows."""

    async def __call__(
        self, rows: Sequence[DefectRow], cap: int, since_last_filing_hours: float, run: FilingRun,
    ) -> Filed: ...


async def file_rows(
    base_url: str,
    rows: Sequence[DefectRow],
    cap: int,
    since_last_filing_hours: float,
    run: FilingRun,
) -> Filed:
    """File the largest fileable rows, at most *cap* per *since_last_filing_hours* window, or in this attempt
    for an instrument whose caller_counts; never a site a task keys, unless its instrument files a key
    again after the status every such task has.

    An attempt whose key lookup the task server did not answer files and
    resolves nothing. Either way the run record says whether it answered.
    Raises FilingNotStarted (FilingInProgress, FilingLockUnavailable or
    RunRecordUnreadable) before any call, when the attempt filed nothing;
    any other error may follow submissions.
    """
    keyed = _checked(rows, cap, since_last_filing_hours, run)
    with _sole_attempt(run):
        record = read_run_record(run.project_root, run.instrument)
        window = _Window(record.last_filing_at, run.at, since_last_filing_hours, cap, run.instrument)
        record = _without_lapsed_drops(record, window)
        async with open_task_server(
            base_url, run.task_root, f'{run.instrument} defect filing, run {run.run_id}',
        ) as server:
            lookup = await _look_up(server, [*keyed, *(key for key in record.tickets if key not in keyed)])
            if lookup.failure is None:
                filed, record = await _file(server, keyed, record, lookup.found, window, run)
            else:
                filed = _unanswered(keyed, record, lookup.failure, window)
        _write_record(run, replace(record, last_attempt=_attempt_record(run, filed, lookup.calls, window)))
    return filed


def _without_lapsed_drops(record: RunRecord, window: _Window) -> RunRecord:
    """*record* without the keys whose drop has lapsed, which a later measurement may file again."""
    kept = {key: entry for key, entry in record.dropped.items() if not window.drop_has_lapsed(entry)}
    return replace(record, dropped=kept)


@contextmanager
def _sole_attempt(run: FilingRun) -> Iterator[None]:
    """Hold the instrument's run-record lock for one attempt, or raise FilingInProgress or
    FilingLockUnavailable at once; an error raised while the lock is held passes through unwrapped."""
    record_path = run_record_path(run.project_root, run.instrument)
    lock_path = record_path.with_name(f'{record_path.name}.lock')
    with _opened_lock(lock_path) as handle:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise FilingInProgress(lock_path) from exc
        except OSError as exc:
            raise FilingLockUnavailable(lock_path, f'{type(exc).__name__}: {exc}') from exc
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _opened_lock(lock_path: Path) -> BinaryIO:
    try:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        return open(lock_path, 'ab')
    except OSError as exc:
        raise FilingLockUnavailable(lock_path, f'{type(exc).__name__}: {exc}') from exc


async def _file(
    server: TaskServer,
    keyed: Mapping[str, DefectRow],
    record: RunRecord,
    found: Mapping[str, tuple[_Carrier, ...]],
    window: _Window,
    run: FilingRun,
) -> tuple[Filed, RunRecord]:
    """Settle recorded tickets, submit under the cap, resolve the new tickets; the record carries the old attempt."""
    refiled_after = run.instrument.refiled_after
    offered = keyed.keys() | {key for row in keyed.values() for key in row.covers}
    untold = run.awaited - offered
    ledger = _Ledger(_in_flight(record.tickets, found, offered, untold, refiled_after), dict(record.dropped))
    await _resolve(server, ledger.open_tickets(), ledger, run, untold)
    if not run.instrument.caller_follows_tasks:
        ledger.forget_filed_and_closed(found, refiled_after)
    standing = {
        key: _standing(key, row, _keeper(found.get(key, ()), refiled_after), ledger, window)
        for key, row in keyed.items()
    }
    selected = window.select([key for key, outcome in standing.items() if outcome is None], keyed)
    submissions = {
        key: _submission(keyed[key], key, run, _superseded(found.get(key, ()), refiled_after)) for key in selected
    }
    submitted = await _submit(server, submissions, keyed, ledger)
    last_filing_at = run.at if submitted.tickets else record.last_filing_at
    _write_record(run, ledger.record(last_filing_at, record.last_attempt))
    await _resolve(server, submitted.tickets, ledger, run, untold)
    outcomes = tuple(
        standing[key] or _after_selection(key, row, submitted, ledger, window)
        for key, row in keyed.items()
    )
    filed = Filed(
        outcomes, server_answered=True, lookup_failure=None, submitted=len(selected),
        unticketed=len(submitted.failures),
    )
    return filed, ledger.record(last_filing_at, record.last_attempt)


def _in_flight(
    tickets: Mapping[str, TicketEntry],
    found: Mapping[str, tuple[_Carrier, ...]],
    offered: Set[str],
    untold: Set[str],
    refiled_after: frozenset[TaskStatus],
) -> dict[str, TicketEntry]:
    """The recorded entries still to follow: every *untold* key's, whose caller cannot be told in this attempt
    what became of it, and each other's that no task keeps and that has a ticket or a row to resubmit."""
    return {
        key: entry for key, entry in tickets.items()
        if key in untold or (
            _keeper(found.get(key, ()), refiled_after) is None and (entry.ticket is not None or key in offered))
    }


def check_attempt(rows: Sequence[DefectRow], cap: int, since_last_filing_hours: float, run: FilingRun) -> None:
    """Raise ValueError when file_rows would refuse these rows or limits; takes no lock and calls nothing."""
    _checked(rows, cap, since_last_filing_hours, run)


def _checked(
    rows: Sequence[DefectRow], cap: int, since_last_filing_hours: float, run: FilingRun,
) -> dict[str, DefectRow]:
    keyed = _keyed_rows(rows, run)
    _check_limits(cap, since_last_filing_hours)
    return keyed


def _keyed_rows(rows: Sequence[DefectRow], run: FilingRun) -> dict[str, DefectRow]:
    keyed: dict[str, DefectRow] = {}
    for row in rows:
        if row.table.instrument is not run.instrument:
            raise ValueError(
                f'a {row.table.value} row belongs to {row.table.instrument}, '
                f'not to this {run.instrument} run: {row.site.anchor!r}'
            )
        key = row_key(row, run.area_rule)
        if key in keyed:
            raise ValueError(
                f'two rows mint the finding key {key}: {keyed[key].site.anchor!r} and {row.site.anchor!r}'
            )
        keyed[key] = row
    if both := {key for row in rows for key in row.covers} & keyed.keys():
        raise ValueError(f'rows offered beside one that covers them would be submitted twice: {sorted(both)}')
    return keyed


def _check_limits(cap: int, since_last_filing_hours: float) -> None:
    if isinstance(cap, bool) or not isinstance(cap, int) or cap < 0:
        raise ValueError(f'the cap must be a whole number of submissions, 0 or more: {cap!r}')
    if not since_last_filing_hours > 0:
        raise ValueError(f'the filing interval must be a positive number of hours: {since_last_filing_hours!r}')


class _Carrier(NamedTuple):
    """A task carrying a finding key, as the lookup returned it; status None when it named none the store knows."""

    task_id: str
    status: TaskStatus | None


@dataclass(frozen=True)
class _Lookup:
    found: Mapping[str, tuple[_Carrier, ...]]
    calls: int
    failure: str | None


async def _look_up(server: TaskServer, keys: Sequence[str]) -> _Lookup:
    """The tasks carrying each key, from every page of its find_tasks_by_metadata (one unpaged probe when none)."""
    if not keys:
        answer = await server.call('find_tasks_by_metadata', {'key': KEY_FIELD, 'limit': 1})
        _carriers, failure = _found_carriers(answer)
        return _Lookup({}, int(answer.delivered), _unanswered_lookups([failure] if failure else [], 1))
    reads, calls = await _read_every_page(server, keys)
    found = {read.key: read.carriers for read in reads if read.carriers and read.failure is None}
    failures = [read.failure for read in reads if read.failure is not None]
    return _Lookup(found, calls, _unanswered_lookups(failures, len(keys)))


def _unanswered_lookups(failures: Sequence[str], asked: int) -> str | None:
    if not failures:
        return None
    return f'{asked - len(failures)} of {asked} lookups answered; first unanswered: {failures[0]}'


class _KeyPages(NamedTuple):
    """One key's lookup so far: its carriers in page order, whether the server has more, and why it failed."""

    key: str
    carriers: tuple[_Carrier, ...] = ()
    more: bool = True
    failure: str | None = None

    def next_query(self) -> dict[str, Any]:
        return {'key': KEY_FIELD, 'value': self.key, 'offset': len(self.carriers)}

    def after(self, answer: Answer) -> _KeyPages:
        carriers, failure = _found_carriers(answer)
        if failure is not None:
            return self._replace(more=False, failure=failure)
        more = _has_more(answer.reply)
        if more and not carriers:
            return self._replace(more=False, failure=(
                f'find_tasks_by_metadata for {self.key} said has_more at offset {len(self.carriers)} '
                'but returned no task'
            ))
        return self._replace(carriers=self.carriers + carriers, more=more)


async def _read_every_page(server: TaskServer, keys: Sequence[str]) -> tuple[tuple[_KeyPages, ...], int]:
    """Each key's lookup read to its last page, in the order of *keys*, and how many answers were delivered."""
    reads = {key: _KeyPages(key) for key in keys}
    calls = 0
    unread = list(keys)
    while unread:
        answers = await server.call_each('find_tasks_by_metadata', [reads[key].next_query() for key in unread])
        calls += sum(answer.delivered for answer in answers)
        for key, answer in zip(unread, answers, strict=True):
            reads[key] = reads[key].after(answer)
        unread = [key for key in unread if reads[key].more]
    return tuple(reads.values()), calls


def _has_more(reply: dict | None) -> bool:
    """Whether a lookup reply's pagination says more carriers follow; a malformed pagination says not."""
    pagination = None if reply is None else reply.get('pagination')
    return isinstance(pagination, dict) and pagination.get('has_more') is True


def _found_carriers(answer: Answer) -> tuple[tuple[_Carrier, ...], str | None]:
    if answer.reply is None:
        return (), answer.failure or NO_REPLY
    results = answer.reply.get('results')
    if not isinstance(results, list) or not all(isinstance(r, dict) and 'task_id' in r for r in results):
        return (), f'find_tasks_by_metadata answered without a results list: {str(answer.reply)[:200]}'
    return tuple(_Carrier(str(result['task_id']), _status(result.get('status'))) for result in results), None


def _status(value: object) -> TaskStatus | None:
    """*value* as a task status; None when it is absent, not a string or unknown, which frees no key."""
    if not isinstance(value, str):
        return None
    try:
        return TaskStatus(value)
    except ValueError:
        return None


def _keeper(carriers: Sequence[_Carrier], refiled_after: frozenset[TaskStatus]) -> str | None:
    """The carrying task that keeps a key from being filed: the first whose status does not free it."""
    return next((carrier.task_id for carrier in carriers if carrier.status not in refiled_after), None)


def _superseded(carriers: Sequence[_Carrier], refiled_after: frozenset[TaskStatus]) -> str | None:
    """The newest freeing task a re-filed key supersedes: the lookup's pages, read in full, list carriers
    by ascending task id."""
    freeing = [carrier.task_id for carrier in carriers if carrier.status in refiled_after]
    return freeing[-1] if freeing else None


def _unanswered(keyed: Mapping[str, DefectRow], record: RunRecord, failure: str, window: _Window) -> Filed:
    """What the record alone says of each row, when the task server did not answer the lookup."""
    ledger = _Ledger(dict(record.tickets), dict(record.dropped))
    outcomes = tuple(
        _standing(key, row, None, ledger, window) or RowOutcome(row, key, FilingState.NOT_YET_FILED, reason=failure)
        for key, row in keyed.items()
    )
    return Filed(outcomes, server_answered=False, lookup_failure=failure, submitted=0)


@dataclass(frozen=True)
class _Settlement:
    """What one resolve answer makes of a submitted key."""

    state: FilingState
    entry: TicketEntry | None
    task_id: str | None = None
    ticket: str | None = None
    reason: str | None = None
    dropped: DroppedEntry | None = None

    @classmethod
    def awaiting(cls, ticket: str, entry: TicketEntry, reason: str | None) -> _Settlement:
        return cls(FilingState.AWAITING_TICKET, entry, ticket=ticket, reason=reason)

    def outcome(self, row: DefectRow, key: str) -> RowOutcome:
        return RowOutcome(row, key, self.state, task_id=self.task_id, ticket=self.ticket, reason=self.reason)


@dataclass
class _Ledger:
    """The run record's tickets and dropped keys, as one attempt changes them."""

    tickets: dict[str, TicketEntry]
    dropped: dict[str, DroppedEntry]
    settled: dict[str, _Settlement] = field(default_factory=dict)

    def apply(self, key: str, settlement: _Settlement) -> None:
        self.settled[key] = settlement
        if settlement.entry is None:
            self.tickets.pop(key, None)
        else:
            self.tickets[key] = settlement.entry
        if settlement.dropped is not None:
            self.dropped[key] = settlement.dropped

    def forget_filed_and_closed(
        self, found: Mapping[str, tuple[_Carrier, ...]], refiled_after: frozenset[TaskStatus],
    ) -> None:
        """Forget each key whose recorded ticket filed a task that has since freed it, so the key may be
        filed again."""
        for key, settlement in list(self.settled.items()):
            freeing = {carrier.task_id for carrier in found.get(key, ()) if carrier.status in refiled_after}
            if settlement.state is FilingState.FILED and settlement.task_id in freeing:
                del self.settled[key]
                self.tickets.pop(key, None)

    def open_tickets(self) -> dict[str, str]:
        return {key: entry.ticket for key, entry in self.tickets.items() if entry.ticket is not None}

    def record(self, last_filing_at: datetime | None, last_attempt: AttemptRecord | None) -> RunRecord:
        return RunRecord(last_filing_at, last_attempt, dict(self.tickets), dict(self.dropped))


def _standing(
    key: str, row: DefectRow, keeper: str | None, ledger: _Ledger, window: _Window,
) -> RowOutcome | None:
    """The row's outcome before any submission, or None when it may be filed; *keeper* is the task keying it."""
    if keeper is not None:
        return RowOutcome(row, key, FilingState.ALREADY_KEYED, task_id=keeper)
    settled = ledger.settled.get(key)
    if settled is not None and settled.state is FilingState.FILED:
        return settled.outcome(row, key)
    dropped = ledger.dropped.get(key)
    if dropped is not None:
        return _under_drop(row, key, dropped, settled, window)
    entry = ledger.tickets.get(key)
    if entry is not None and entry.ticket is not None:
        reason = settled.reason if settled is not None else None
        return RowOutcome(row, key, FilingState.AWAITING_TICKET, ticket=entry.ticket, reason=reason)
    if row.hold:
        return RowOutcome(row, key, FilingState.HELD, reason=row.hold)
    return None


def _under_drop(
    row: DefectRow, key: str, drop: DroppedEntry, settled: _Settlement | None, window: _Window,
) -> RowOutcome:
    """DROPPED when the drop is final or this attempt recorded it. A lapsing drop an earlier attempt recorded
    leaves the row not yet filed, since the curator dropped an earlier measurement: it waits for the lapse."""
    lapses_at = window.drop_lapses_at(drop)
    if lapses_at is None or (settled is not None and settled.state is FilingState.DROPPED):
        return RowOutcome(row, key, FilingState.DROPPED, ticket=drop.ticket, reason=drop.reason)
    return RowOutcome(row, key, FilingState.NOT_YET_FILED, reason=(
        f'ticket {drop.ticket} was {drop.status} ({drop.reason}) at {_iso(drop.at)}; '
        f'the key may be filed again from {_iso(lapses_at)}'
    ))


@dataclass(frozen=True)
class _Window:
    """One attempt's filing limits: at most *cap* submissions, per filing interval unless the instrument's
    caller_counts, and, when its drops_lapse, a dropped key held back for one interval after its drop."""

    last_filing_at: datetime | None
    at: datetime
    since_last_filing_hours: float
    cap: int
    instrument: Instrument

    def _interval_after(self, moment: datetime) -> datetime:
        return moment + timedelta(hours=self.since_last_filing_hours)

    @property
    def reopens_at(self) -> datetime | None:
        return None if self.last_filing_at is None else self._interval_after(self.last_filing_at)

    @property
    def is_open(self) -> bool:
        return (
            self.instrument.caller_counts or self.last_filing_at is None
            or self.a_full_interval_has_passed_since(self.last_filing_at)
        )

    def a_full_interval_has_passed_since(self, moment: datetime) -> bool:
        return self._interval_after(moment) <= self.at

    def drop_lapses_at(self, drop: DroppedEntry) -> datetime | None:
        """When the dropped key may be filed again; None when drops never lapse."""
        return self._interval_after(drop.at) if self.instrument.drops_lapse else None

    def drop_has_lapsed(self, drop: DroppedEntry) -> bool:
        return self.instrument.drops_lapse and self.a_full_interval_has_passed_since(drop.at)

    def select(self, fileable: Sequence[str], keyed: Mapping[str, DefectRow]) -> tuple[str, ...]:
        """Up to the cap of *fileable*, largest summed test time first, while the window is open."""
        if not self.is_open:
            return ()
        return tuple(sorted(fileable, key=lambda key: (-keyed[key].seconds, key))[:self.cap])

    def why_not_filed(self) -> str:
        if not self.is_open:
            return f'the filing window is shut until {_iso(self.reopens_at)}'
        if self.instrument.caller_counts:
            return f'over the cap of {self.cap} submissions left to this attempt'
        return f'over the cap of {self.cap} submissions per {self.since_last_filing_hours:g} h'


@dataclass(frozen=True)
class _Submitted:
    tickets: Mapping[str, str]
    failures: Mapping[str, str]


async def _submit(
    server: TaskServer, submissions: Mapping[str, dict[str, Any]], keyed: Mapping[str, DefectRow], ledger: _Ledger,
) -> _Submitted:
    """Submit each key's task in one batch; *submissions* maps a finding key to its submit_task arguments.
    The ticket is also that of every key the row covers."""
    if not submissions:
        return _Submitted({}, {})
    batch = await submit_task_batch(
        server.base_url, list(submissions.values()),
        context=server.context, deadline_secs=server.seconds_left(),
    )
    tickets: dict[str, str] = {}
    failures: dict[str, str] = {}
    for key, outcome in zip(submissions, batch.outcomes, strict=True):
        if outcome.ticket is None:
            failures[key] = outcome.failure or NO_REPLY
            continue
        for submitted in (key, *keyed[key].covers):
            tickets[submitted] = outcome.ticket
            prior = ledger.tickets.get(submitted)
            ledger.tickets[submitted] = TicketEntry(outcome.ticket, (prior.submits if prior else 0) + 1)
        ledger.tickets[key] = replace(ledger.tickets[key], details=keyed[key].details)
    return _Submitted(tickets, failures)


async def _resolve(
    server: TaskServer, tickets: Mapping[str, str], ledger: _Ledger, run: FilingRun, untold: Set[str],
) -> None:
    """Resolve every ticket once, together; then settle ticket by ticket, each for all of its keys, so no two
    combines race on a task. An *untold* key keeps the ticket that filed it, to be told by a later attempt."""
    keys_of: dict[str, list[str]] = {}
    for key, ticket in tickets.items():
        keys_of.setdefault(ticket, []).append(key)
    answers = await server.call_each(
        'resolve_ticket',
        [{'ticket': ticket, 'timeout_seconds': RESOLVE_WAIT_SECS} for ticket in keys_of],
        timeout=RESOLVE_WAIT_SECS + CALL_TIMEOUT_SECS,
    )
    for (ticket, keys), answer in zip(keys_of.items(), answers, strict=True):
        entries = {key: ledger.tickets[key] for key in keys}
        folded = await _fold(server, entries, answer, run.instrument)
        for key, entry in entries.items():
            kept_once_filed = key in untold or not run.instrument.caller_follows_tasks
            ledger.apply(key, _settle(ticket, entry, folded, run, kept_once_filed=kept_once_filed))


async def _fold(
    server: TaskServer, entries: Mapping[str, TicketEntry], answer: Answer, instrument: Instrument,
) -> Answer:
    """*answer*, once the task the curator folded the ticket of *entries* into, if it did, carries their keys and
    details, or has closed and *instrument* writes to no closed task; when it could not be made to carry them,
    an answer with no reply that says why."""
    reply = answer.reply
    if reply is None or reply.get('status') != 'combined' or reply.get('task_id') is None:
        return answer
    task_id = str(reply['task_id'])
    details = next((entry.details for entry in entries.values() if entry.details is not None), None)
    refusal = await carry_keys(server, task_id, list(entries), instrument, appended=details)
    if refusal is None or refusal.task_closed:
        return answer
    return Answer(None, f'combined into task {task_id}, {refusal.why}', True)


def _settle(
    ticket: str, entry: TicketEntry, answer: Answer, run: FilingRun, *, kept_once_filed: bool,
) -> _Settlement:
    """Map the resolve *answer* for *ticket* to the next state of the *entry* of one of its keys."""
    if answer.reply is None:
        return _Settlement.awaiting(ticket, entry, answer.failure)
    status = str(answer.reply.get('status'))
    given = answer.reply.get('reason')
    reason = None if given is None else str(given)
    task_id = answer.reply.get('task_id')
    if status in _TASK_TERMINAL and task_id is not None:
        kept = entry if kept_once_filed else None
        return _Settlement(FilingState.FILED, kept, task_id=str(task_id), ticket=ticket)
    if status == 'failed' and reason in RETRYABLE_FAILURES and entry.submits < MAX_SUBMITS:
        return _Settlement(FilingState.NOT_YET_FILED, TicketEntry(None, entry.submits), reason=f'failed: {reason}')
    if status in _NO_TASK_TERMINAL or status == 'failed':
        return _Settlement(
            FilingState.DROPPED, None, ticket=ticket, reason=reason,
            dropped=DroppedEntry(status, reason, ticket, run.at),
        )
    return _Settlement.awaiting(ticket, entry, f'{status}: {reason}')


class NotCarried(NamedTuple):
    """Why a task was not given finding keys, and whether that is because it has closed, which no retry changes."""

    why: str
    task_closed: bool = False


async def carry_keys(
    server: TaskServer, task_id: str, keys: Sequence[str], instrument: Instrument, *, appended: str | None = None,
) -> NotCarried | None:
    """Add *keys* to the finding keys of task *task_id* and, in the same write, *appended* to the end of
    its details, whose text it keeps; why not, when it did not. A task that carries them all has their
    text already, so nothing is written, and nor is it to one whose status is in *instrument*'s
    unwritten_after. Never raises."""
    read = await server.call('get_task', {'id': task_id})
    if read.reply is None:
        return NotCarried(f'unreadable: {read.failure}')
    metadata = read.reply.get('metadata')
    carried = _carried_keys(metadata.get(KEY_FIELD) if isinstance(metadata, dict) else None)
    missing = [key for key in dict.fromkeys(keys) if key not in carried]
    if not missing:
        return None
    status = _status(read.reply.get('status'))
    if status in instrument.unwritten_after:
        return NotCarried(f'already {status}', task_closed=True)
    text = {} if appended is None else {'details': appended, 'text_mode': 'append'}
    written = await server.call(
        'update_task',
        {'id': task_id, 'metadata': {KEY_FIELD: [*carried, *missing]}, 'metadata_mode': 'merge', **text},
    )
    return None if written.reply is not None else NotCarried(f'key not written: {written.failure}')


def _carried_keys(existing: object) -> list[Any]:
    """A task's *existing* finding keys (absent, one scalar, or a list) as a list."""
    match existing:
        case list():
            return existing
        case None:
            return []
        case _:
            return [existing]


def _after_selection(
    key: str, row: DefectRow, submitted: _Submitted, ledger: _Ledger, window: _Window,
) -> RowOutcome:
    """The outcome of a row that was fileable when the attempt began."""
    if key in submitted.tickets:
        return ledger.settled[key].outcome(row, key)
    failure = submitted.failures.get(key)
    return RowOutcome(
        row, key, FilingState.NOT_YET_FILED, reason=failure or window.why_not_filed(),
        over_cap=failure is None and window.is_open,
    )


def _attempt_record(run: FilingRun, filed: Filed, lookup_calls: int, window: _Window) -> AttemptRecord:
    return AttemptRecord(
        at=run.at,
        run_id=run.run_id,
        lookup_calls=lookup_calls,
        server_answered=filed.server_answered,
        failure=filed.lookup_failure,
        submitted=filed.submitted,
        cap=window.cap,
        since_last_filing_hours=window.since_last_filing_hours,
        counts=filed.counts(),
        unticketed=filed.unticketed,
    )


def _submission(row: DefectRow, key: str, run: FilingRun, superseded: str | None) -> dict[str, Any]:
    """submit_task's arguments for *row*; a re-filed key names the closed task it *superseded* (§8 step 1c),
    and a task filed into another project the one it came from."""
    metadata: dict[str, Any] = {
        KEY_FIELD: [key, *row.covers], 'x_finding_run': run.run_id, 'source': run.instrument.value}
    if run.task_root != run.project_root:
        metadata[FILED_FROM_PROJECT_KEY] = project_id_for_root(run.project_root)
    title = f'{row.table.title}: {row.site.anchor}'
    if superseded is not None:
        metadata['x_supersedes_task'] = superseded
        title = f'{title} (supersedes task {superseded})'
    return {
        'project_root': str(run.task_root),
        'title': title,
        'description': _description(row, key, run),
        'priority': severity_of(row).value,
        'metadata': metadata,
        **({} if row.details is None else {'details': row.details}),
    }


def _description(row: DefectRow, key: str, run: FilingRun) -> str:
    listed = [f'- `{test}`' for test in row.tests[:_LISTED_TESTS]]
    if len(row.tests) > _LISTED_TESTS:
        listed.append(f'- and {len(row.tests) - _LISTED_TESTS} more')
    label = row.table.seconds_label
    seconds = '' if label is None else f' ({row.seconds:.1f} s {label})'
    return '\n'.join([
        row.statement,
        '',
        f'Site: `{row.site.anchor}`',
        f'Table: {row.table.title} (`{row.table.value}`)',
        f'{row.table.tests_label}: {len(row.tests)}{seconds}',
        *listed,
        '',
        f'Finding key: {key}',
        f'Filed by {run.instrument.value}, run {run.run_id}.',
        f'Contract: docs/quality-findings-contract.md §13. Spec: {run.instrument.spec}. Both are dark-factory\'s.',
    ])
