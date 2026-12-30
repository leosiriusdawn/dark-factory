"""The test-unit cache's durable half: its tables in the verify-cache registry file, beside A7's
and never touching them (plans/verify-result-cache-prd-a8-recorded-runs.md R4, R6, A8.6).

It holds unit recordings and build recordings, pins, and the loop's record of each class and each
host. A recording's command, launch and observation set, and a build's inputs, are kept once each
under the sha256 of their canonical JSON, since the units of one session share most of them. A
recording expires RECORDING_MAX_AGE after its run (R6): no read returns it, and every admitting
write deletes what has expired, as eviction deletes what it evicts. A unit keeps only its
RECORDINGS_PER_UNIT most recent recordings: admitting one deletes the rest in the same transaction.
A recording can be marked of no use to begin, and the mark is deleted with it. snapshot hands a
session every live recording as one df.verify-recordings/1 document.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import sqlite3
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, NamedTuple, TypeVar

from orchestrator.verify_cache.instants import datetime_or_none, iso_or_none, require_aware, utc_now
from orchestrator.verify_cache.recording import RECORDING_MAX_AGE
from orchestrator.verify_cache.registry import in_transaction, read_only, registry_db_path
from orchestrator.verify_cache.units.documents import (
    Citation,
    CitedBuild,
    CitedRun,
    ClassState,
    DivergenceKind,
    RecordedBuild,
    RecordedRun,
    SessionRecordings,
    TestUnitClass,
    require_program_name,
    require_test_unit,
)
from orchestrator.verify_cache.units.fields import canonical_json
from orchestrator.verify_cache.units.parts import (
    ObservationSet,
    RecordedLaunch,
    RecordedOutput,
    TestUnitCommand,
)

logger = logging.getLogger(__name__)

_T = TypeVar('_T')

#: How many names one IN (...) list carries, well under SQLite's variable limit.
_CHUNK = 500
#: How many recordings one unit keeps, the most recent by run (A8.12 item 2): enough for a few
#: hosts with different libraries to keep theirs side by side.
RECORDINGS_PER_UNIT = 4

_SCHEMA = """
CREATE TABLE IF NOT EXISTS test_unit_contents (
    digest TEXT PRIMARY KEY,
    body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS test_unit_recordings (
    recording_id INTEGER PRIMARY KEY AUTOINCREMENT,
    test_unit TEXT NOT NULL,
    unit_class TEXT NOT NULL,
    code TEXT NOT NULL,
    command TEXT NOT NULL,
    launch TEXT NOT NULL,
    observations TEXT NOT NULL,
    outputs TEXT NOT NULL,
    cpu_seconds REAL NOT NULL,
    wall_seconds REAL NOT NULL,
    ran_at TEXT NOT NULL,
    host TEXT NOT NULL,
    evidence_event_id INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS test_unit_recordings_by_unit ON test_unit_recordings (test_unit);
CREATE TABLE IF NOT EXISTS test_unit_of_no_use_to_begin (
    recording_id INTEGER PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS test_unit_builds (
    build_id INTEGER PRIMARY KEY AUTOINCREMENT,
    program TEXT NOT NULL,
    unit_class TEXT NOT NULL,
    selection TEXT NOT NULL,
    identity TEXT NOT NULL,
    tests TEXT NOT NULL,
    inputs TEXT NOT NULL,
    input_env TEXT NOT NULL,
    facts TEXT NOT NULL,
    built_at TEXT NOT NULL,
    host TEXT NOT NULL,
    evidence_event_id INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS test_unit_builds_by_program ON test_unit_builds (program);
CREATE TABLE IF NOT EXISTS test_unit_pins (
    subject_kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    unit_class TEXT NOT NULL,
    divergence TEXT NOT NULL,
    task_project TEXT,
    task_id INTEGER,
    pinned_at TEXT NOT NULL,
    PRIMARY KEY (subject_kind, subject)
);
CREATE TABLE IF NOT EXISTS test_unit_classes (
    unit_class TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    state_since TEXT NOT NULL,
    period_start TEXT NOT NULL,
    merge_verifies INTEGER NOT NULL,
    checks INTEGER NOT NULL,
    missed_inputs TEXT NOT NULL,
    returns_to_log TEXT NOT NULL,
    filings TEXT NOT NULL,
    inhibition TEXT,
    inhibited_since TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS test_unit_hosts (
    host TEXT PRIMARY KEY,
    canary_passed_at TEXT,
    canary_failing_since TEXT,
    unusable_streak INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
"""


@dataclass(frozen=True)
class TestUnitRecording:
    """A recording admitted to the registry: its id, the host, verify event and run that made it, and
    whether it is marked of no use to begin."""

    __test__ = False

    recording_id: int
    run: RecordedRun
    host: str
    evidence_event_id: int
    run_id: str
    recorded_at: datetime
    of_no_use_to_begin: bool = False

    def __post_init__(self) -> None:
        _require_admitted(f'recording {self.recording_id}', self.recording_id, self.host, self.evidence_event_id,
                          self.run_id, self.recorded_at)

    @property
    def citation(self) -> Citation:
        return Citation(self.recording_id, self.evidence_event_id)


@dataclass(frozen=True)
class BuildRecording:
    """A build recording admitted to the registry."""

    build_id: int
    build: RecordedBuild
    host: str
    evidence_event_id: int
    run_id: str
    recorded_at: datetime

    def __post_init__(self) -> None:
        _require_admitted(f'build recording {self.build_id}', self.build_id, self.host, self.evidence_event_id,
                          self.run_id, self.recorded_at)


def _require_provenance(where: str, host: str, evidence_event_id: int, run_id: str, recorded_at: datetime) -> None:
    """ValueError unless an admission names its host and run, a verify event to cite (R2), and an aware time."""
    if not host or not run_id:
        raise ValueError(f'{where} names no host or no run id: host={host!r}, run_id={run_id!r}')
    if evidence_event_id < 1:
        raise ValueError(f'{where}.evidence_event_id must be a verify event id >= 1, got {evidence_event_id}')
    require_aware(f'{where}.recorded_at', recorded_at)


def _require_admitted(
    where: str, row_id: int, host: str, evidence_event_id: int, run_id: str, recorded_at: datetime,
) -> None:
    if row_id < 1:
        raise ValueError(f'{where} has a row id below 1')
    _require_provenance(where, host, evidence_event_id, run_id, recorded_at)


class PinSubject(StrEnum):
    """What a pin holds back: a unit, or for a wrong build the program (A8.6 step 2)."""

    TEST_UNIT = 'test_unit'
    PROGRAM = 'program'


@dataclass(frozen=True)
class TaskRef:
    """A task in the store of the project named by *project* (a project id)."""

    project: str
    task_id: int

    def __post_init__(self) -> None:
        if not self.project or self.task_id < 1:
            raise ValueError(f'a task ref names a project and a task id >= 1, got {self}')


@dataclass(frozen=True)
class Pin:
    """A subject that always builds and runs and never replays, with its task (None until its filing
    succeeds) and its date, never the task's status (A8.6)."""

    subject_kind: PinSubject
    subject: str
    unit_class: TestUnitClass
    divergence: DivergenceKind
    task: TaskRef | None
    pinned_at: datetime

    def __post_init__(self) -> None:
        wrong_build = self.divergence is DivergenceKind.WRONG_BUILD
        if wrong_build != (self.subject_kind is PinSubject.PROGRAM):
            wanted = PinSubject.PROGRAM if wrong_build else PinSubject.TEST_UNIT
            raise ValueError(f'pin {self.subject!r}: a {self.divergence} divergence pins a {wanted}, '
                             f'not a {self.subject_kind}')
        if wrong_build:
            require_program_name(self.subject, 'pin.subject')
        else:
            require_test_unit(self.unit_class, self.subject, 'pin.subject')
        require_aware('pin.pinned_at', self.pinned_at)

    def age(self, now: datetime) -> timedelta:
        return now - self.pinned_at


class InhibitionReason(StrEnum):
    """Why a class may not turn on: it does not pay for itself (A8.5), or a storm (A8.6)."""

    ECONOMICS = 'economics'
    STORM = 'storm'


@dataclass(frozen=True)
class Inhibition:
    reason: InhibitionReason
    since: datetime


@dataclass(frozen=True)
class FilingDay:
    """How many tasks the loop filed for a class on *day*, for the daily cap (A8.6 Storms)."""

    day: date
    filed: int


@dataclass(frozen=True)
class ClassRecord:
    """The loop's record of one class (A8.6): its state and since when, the clean period's start and
    what it has counted since (merge verifies, held recordings checked by a real run), the times of
    missed inputs and wrong builds and of returns to log, the tasks filed per day, and an inhibition."""

    unit_class: TestUnitClass
    state: ClassState
    state_since: datetime
    period_start: datetime
    merge_verifies: int
    checks: int
    missed_inputs: tuple[datetime, ...]
    returns_to_log: tuple[datetime, ...]
    filings: tuple[FilingDay, ...]
    inhibition: Inhibition | None

    def __post_init__(self) -> None:
        for name in ('state_since', 'period_start'):
            require_aware(f'class_record.{name}', getattr(self, name))
        for name in ('missed_inputs', 'returns_to_log'):
            for instant in getattr(self, name):
                require_aware(f'class_record.{name}', instant)
        if self.inhibition is not None:
            require_aware('class_record.inhibition.since', self.inhibition.since)
        for name in ('merge_verifies', 'checks'):
            if getattr(self, name) < 0:
                raise ValueError(f'class_record.{name} must be >= 0, got {getattr(self, name)}')
        days = [filing.day for filing in self.filings]
        if any(filing.filed < 0 for filing in self.filings) or len(set(days)) != len(days):
            raise ValueError(f'class_record.filings must name each day once with a count >= 0, got {self.filings}')


@dataclass(frozen=True)
class HostRecord:
    """The loop's record of one host: when its canary last passed, since when it fails, and how
    many verifies in a row could not use the cache (R1)."""

    host: str
    canary_passed_at: datetime | None
    canary_failing_since: datetime | None
    unusable_streak: int

    def __post_init__(self) -> None:
        if not self.host:
            raise ValueError('host_record.host is empty')
        for name in ('canary_passed_at', 'canary_failing_since'):
            require_aware(f'host_record.{name}', getattr(self, name))
        if self.unusable_streak < 0:
            raise ValueError(f'host_record.unusable_streak must be >= 0, got {self.unusable_streak}')


class PrunedTestUnits(NamedTuple):
    recordings: int
    builds: int


@dataclass(frozen=True)
class ClassSummary:
    """One class as an operator reads it: its record, its live recordings (and the units they are
    of), its live build recordings and its pins. *written* is whether any producer has written for
    the class, expired rows included: unwritten is "nothing recorded yet", not zero (INV-13)."""

    unit_class: TestUnitClass
    record: ClassRecord | None
    recordings: int
    units: int
    builds: int
    pins: tuple[Pin, ...]
    written: bool

    @property
    def state(self) -> ClassState:
        """The class's state; a class the loop has no record of is in log, where every class starts (A8.6)."""
        return ClassState.LOG if self.record is None else self.record.state


@dataclass(frozen=True)
class TestUnitSummary:
    __test__ = False

    path: Path
    exists: bool
    classes: Mapping[TestUnitClass, ClassSummary]
    hosts: tuple[HostRecord, ...]

    @property
    def written(self) -> bool:
        return any(summary.written for summary in self.classes.values())


class TestUnitStore:
    """Async access to the test-unit tables of one registry file; each method is one thread hop
    over one connection, so a dispatcher never blocks its event loop (I7)."""

    __test__ = False

    def __init__(
        self, db_path: Path, *, busy_timeout_ms: int = 5000, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._db_path = db_path
        self._busy_timeout_ms = busy_timeout_ms
        self._clock = clock

    @classmethod
    def of(cls, project_root: Path) -> TestUnitStore:
        """The store in *project_root*'s registry file (R4: one registry, the dispatcher's)."""
        return cls(registry_db_path(project_root))

    @property
    def path(self) -> Path:
        return self._db_path

    async def record_runs(
        self, runs: Iterable[RecordedRun], *, host: str, evidence_event_id: int, run_id: str,
    ) -> tuple[TestUnitRecording, ...]:
        """Admit *runs*, made on *host* by the verify event *evidence_event_id*, in one transaction
        that first deletes every expired recording and last keeps only each admitted unit's
        RECORDINGS_PER_UNIT most recent; their recordings in input order. No runs opens no store."""
        batch = tuple(runs)
        if not batch:
            return ()
        now = self._clock()
        _require_provenance('record_runs', host, evidence_event_id, run_id, now)
        return await self._call(lambda conn: _record_runs(conn, batch, host, evidence_event_id, run_id, now))

    async def record_builds(
        self, builds: Iterable[RecordedBuild], *, host: str, evidence_event_id: int, run_id: str,
    ) -> tuple[BuildRecording, ...]:
        """As record_runs, for build recordings."""
        batch = tuple(builds)
        if not batch:
            return ()
        now = self._clock()
        _require_provenance('record_builds', host, evidence_event_id, run_id, now)
        return await self._call(lambda conn: _record_builds(conn, batch, host, evidence_event_id, run_id, now))

    async def mark_of_no_use_to_begin(self, citations: Iterable[Citation]) -> int:
        """Mark each cited recording the store holds of no use to begin; how many it newly marked. A
        citation marks only the recording with both its id and its verify event, so a citation of no
        recording, or of a recording another store made, marks nothing. No citations opens no store."""
        cited = tuple(dict.fromkeys(citations))
        if not cited:
            return 0
        return await self._call(lambda conn: _mark_of_no_use_to_begin(conn, cited))

    async def recordings(self, test_units: Iterable[str]) -> Mapping[str, tuple[TestUnitRecording, ...]]:
        """The live recordings of each of *test_units* that has one, most recent run first, in one batched read."""
        wanted, cutoff = tuple(dict.fromkeys(test_units)), self._clock() - RECORDING_MAX_AGE
        return await self._call(lambda conn: _recordings(conn, wanted, cutoff))

    async def build_recordings(self, programs: Iterable[str]) -> Mapping[str, tuple[BuildRecording, ...]]:
        """The live build recordings of each of *programs* that has one, under every selection, most recent first."""
        wanted, cutoff = tuple(dict.fromkeys(programs)), self._clock() - RECORDING_MAX_AGE
        return await self._call(lambda conn: _build_recordings(conn, wanted, cutoff))

    async def evict_test_units(self, test_units: Iterable[str], reason: DivergenceKind) -> int:
        """Delete every recording of *test_units*, for the divergence *reason*; the count deleted."""
        wanted = tuple(dict.fromkeys(test_units))
        evicted = await self._call(lambda conn: _delete_where_in(conn, 'test_unit_recordings', 'test_unit', wanted))
        logger.warning('verify_cache.units.evict test_units=%d recordings=%d reason=%s', len(wanted), evicted,
                       reason.value)
        return evicted

    async def evict_programs(self, programs: Iterable[str], reason: DivergenceKind) -> int:
        """Delete every build recording of *programs*, for the divergence *reason*; the count deleted."""
        wanted = tuple(dict.fromkeys(programs))
        evicted = await self._call(lambda conn: _delete_where_in(conn, 'test_unit_builds', 'program', wanted))
        logger.warning('verify_cache.units.evict programs=%d builds=%d reason=%s', len(wanted), evicted, reason.value)
        return evicted

    async def prune(self) -> PrunedTestUnits:
        """Delete every recording and build recording that has expired."""
        cutoff = self._clock() - RECORDING_MAX_AGE
        pruned = await self._call(lambda conn: _prune(conn, cutoff))
        logger.info('verify_cache.units.prune recordings=%d builds=%d', pruned.recordings, pruned.builds)
        return pruned

    async def write_pin(self, pin: Pin) -> None:
        """Write *pin*, replacing any pin of the same subject."""
        await self._call(lambda conn: _write_pin(conn, pin))

    async def remove_pin(self, subject_kind: PinSubject, subject: str) -> bool:
        """Remove the pin of *subject*; whether there was one."""
        return await self._call(lambda conn: conn.execute(
            'DELETE FROM test_unit_pins WHERE subject_kind = ? AND subject = ?', (subject_kind.value, subject),
        ).rowcount > 0)

    async def pins(self) -> tuple[Pin, ...]:
        return await self._call(_pins)

    async def write_class_record(self, record: ClassRecord) -> None:
        """Write *record*, replacing the class's earlier one."""
        now = self._clock()
        await self._call(lambda conn: _write_class_record(conn, record, now))

    async def class_records(self) -> Mapping[TestUnitClass, ClassRecord]:
        return await self._call(_class_records)

    async def write_host_record(self, record: HostRecord) -> None:
        """Write *record*, replacing the host's earlier one."""
        now = self._clock()
        await self._call(lambda conn: _write_host_record(conn, record, now))

    async def host_records(self) -> tuple[HostRecord, ...]:
        return await self._call(_host_records)

    async def backed(self, citations: Iterable[Citation]) -> frozenset[Citation]:
        """Those of *citations* that name a live recording by both its id and its verify event (R2),
        in one read; reads only, so a missing file or table backs none and no citation opens no store."""
        cited = tuple(dict.fromkeys(citations))
        if not cited:
            return frozenset()
        cutoff = self._clock() - RECORDING_MAX_AGE
        return await asyncio.to_thread(self._backed, cited, cutoff)

    async def snapshot(self) -> SessionRecordings:
        """Every live recording and build recording, with what a decision on it cites, in one read;
        reads only, and a missing file or table has none."""
        cutoff = self._clock() - RECORDING_MAX_AGE
        return await asyncio.to_thread(self._snapshot, cutoff)

    async def summary(self) -> TestUnitSummary:
        """Per class, for an operator; reads only, and never creates a missing file or a table."""
        cutoff = self._clock() - RECORDING_MAX_AGE
        return await asyncio.to_thread(self._summary, cutoff)

    async def _call(self, operation: Callable[[sqlite3.Connection], _T]) -> _T:
        return await asyncio.to_thread(in_transaction, self._db_path, self._busy_timeout_ms, _SCHEMA, operation)

    def _snapshot(self, cutoff: datetime) -> SessionRecordings:
        if not self._db_path.exists():
            return SessionRecordings((), ())
        return read_only(self._db_path, self._busy_timeout_ms, lambda conn: _snapshot(conn, cutoff))

    def _backed(self, citations: tuple[Citation, ...], cutoff: datetime) -> frozenset[Citation]:
        if not self._db_path.exists():
            return frozenset()
        return read_only(self._db_path, self._busy_timeout_ms, lambda conn: _backed(conn, citations, cutoff))

    def _summary(self, cutoff: datetime) -> TestUnitSummary:
        if not self._db_path.exists():
            return _summarize(self._db_path, None, cutoff)
        return read_only(self._db_path, self._busy_timeout_ms, lambda conn: _summarize(self._db_path, conn, cutoff))


# --- content-named parts -------------------------------------------------------------------------


class _ContentsWriter:
    """Stores each content of one write under the sha256 of its canonical JSON, and gives the
    digest; a set or a launch many of its recordings share is written out once."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn
        self._digests: dict[ObservationSet | RecordedLaunch, str] = {}

    def command(self, command: TestUnitCommand) -> str:
        return self._keep(canonical_json(command.to_wire()))

    def launch(self, launch: RecordedLaunch) -> str:
        if launch not in self._digests:
            self._digests[launch] = self._keep(canonical_json(launch.to_wire()))
        return self._digests[launch]

    def observations(self, observations: ObservationSet) -> str:
        if observations not in self._digests:
            self._digests[observations] = self._keep(observations.dump())
        return self._digests[observations]

    def _keep(self, body: str) -> str:
        digest = hashlib.sha256(body.encode()).hexdigest()
        self._conn.execute('INSERT OR IGNORE INTO test_unit_contents (digest, body) VALUES (?, ?)', (digest, body))
        return digest


class _ContentsReader:
    """The observation sets and launches one read's rows refer to by digest, each decoded once and
    shared by every row that refers to it."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn
        self._sets: dict[str, ObservationSet] = {}
        self._launches: dict[str, RecordedLaunch] = {}

    def observations(self, digest: str, where: str) -> ObservationSet:
        if digest not in self._sets:
            self._sets[digest] = ObservationSet.load(self._body(digest, where), where)
        return self._sets[digest]

    def launch(self, digest: str, where: str) -> RecordedLaunch:
        if digest not in self._launches:
            self._launches[digest] = RecordedLaunch.from_wire(json.loads(self._body(digest, where)), where)
        return self._launches[digest]

    def _body(self, digest: str, where: str) -> str:
        row = self._conn.execute('SELECT body FROM test_unit_contents WHERE digest = ?', (digest,)).fetchone()
        if row is None:
            raise ValueError(f'{where} refers to a content that is not in test_unit_contents')
        return row[0]


def _drop_unreferenced(conn: sqlite3.Connection) -> None:
    """Deletes every content and every mark that no recording or build recording refers to."""
    conn.execute(
        'DELETE FROM test_unit_contents WHERE digest NOT IN ('
        'SELECT command FROM test_unit_recordings UNION SELECT launch FROM test_unit_recordings '
        'UNION SELECT observations FROM test_unit_recordings UNION SELECT inputs FROM test_unit_builds)',
    )
    conn.execute(
        'DELETE FROM test_unit_of_no_use_to_begin WHERE recording_id NOT IN ('
        'SELECT recording_id FROM test_unit_recordings)',
    )


def _chunks(values: Sequence[_T]) -> Iterator[Sequence[_T]]:
    for start in range(0, len(values), _CHUNK):
        yield values[start:start + _CHUNK]


def _placeholders(values: Sequence[object]) -> str:
    return ', '.join('?' * len(values))


def _inserted_id(cursor: sqlite3.Cursor) -> int:
    if cursor.lastrowid is None:
        raise RuntimeError('an INSERT into a test-unit table returned no row id')
    return cursor.lastrowid


# --- recordings ----------------------------------------------------------------------------------


def _record_runs(
    conn: sqlite3.Connection, runs: tuple[RecordedRun, ...], host: str, evidence_event_id: int, run_id: str,
    now: datetime,
) -> tuple[TestUnitRecording, ...]:
    _prune(conn, now - RECORDING_MAX_AGE)
    contents = _ContentsWriter(conn)
    recorded = []
    for run in runs:
        cursor = conn.execute(
            'INSERT INTO test_unit_recordings (test_unit, unit_class, code, command, launch, observations, '
            'outputs, cpu_seconds, wall_seconds, ran_at, host, evidence_event_id, run_id, recorded_at) '
            'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
            (
                run.test_unit, run.unit_class.value, json.dumps(list(run.code)),
                contents.command(run.command), contents.launch(run.launch), contents.observations(run.observations),
                json.dumps([output.to_wire() for output in run.outputs]), run.cpu_seconds, run.wall_seconds,
                run.ran_at.isoformat(), host, evidence_event_id, run_id, now.isoformat(),
            ),
        )
        recorded.append(TestUnitRecording(_inserted_id(cursor), run, host, evidence_event_id, run_id, now))
    for test_unit in dict.fromkeys(run.test_unit for run in runs):
        conn.execute(
            'DELETE FROM test_unit_recordings WHERE test_unit = ? AND recording_id NOT IN ('
            'SELECT recording_id FROM test_unit_recordings WHERE test_unit = ? '
            'ORDER BY julianday(ran_at) DESC, recording_id DESC LIMIT ?)',
            (test_unit, test_unit, RECORDINGS_PER_UNIT),
        )
    _drop_unreferenced(conn)
    return tuple(recorded)


def _mark_of_no_use_to_begin(conn: sqlite3.Connection, citations: tuple[Citation, ...]) -> int:
    return conn.executemany(
        'INSERT OR IGNORE INTO test_unit_of_no_use_to_begin (recording_id) '
        'SELECT recording_id FROM test_unit_recordings WHERE recording_id = ? AND evidence_event_id = ?',
        [(citation.recording_id, citation.evidence_event_id) for citation in citations],
    ).rowcount


_RECORDING_SELECT = (
    'SELECT r.recording_id, r.test_unit, r.unit_class, r.code, command.body, r.launch, r.observations, '
    'r.outputs, r.cpu_seconds, r.wall_seconds, r.ran_at, r.host, r.evidence_event_id, r.run_id, r.recorded_at, '
    'mark.recording_id IS NOT NULL '
    'FROM test_unit_recordings AS r '
    'LEFT JOIN test_unit_contents AS command ON command.digest = r.command '
    'LEFT JOIN test_unit_of_no_use_to_begin AS mark ON mark.recording_id = r.recording_id '
)


def _recordings(
    conn: sqlite3.Connection, test_units: tuple[str, ...], cutoff: datetime,
) -> Mapping[str, tuple[TestUnitRecording, ...]]:
    contents = _ContentsReader(conn)
    found: dict[str, list[TestUnitRecording]] = {}
    for chunk in _chunks(test_units):
        rows = conn.execute(
            f'{_RECORDING_SELECT} WHERE r.test_unit IN ({_placeholders(chunk)}) '
            'AND julianday(r.ran_at) >= julianday(?) ORDER BY julianday(r.ran_at) DESC, r.recording_id DESC',
            (*chunk, cutoff.isoformat()),
        )
        for row in rows:
            recording = _test_unit_recording(row, contents)
            found.setdefault(recording.run.test_unit, []).append(recording)
    return MappingProxyType({unit: tuple(found[unit]) for unit in test_units if unit in found})


def _backed(conn: sqlite3.Connection, citations: tuple[Citation, ...], cutoff: datetime) -> frozenset[Citation]:
    tables = {name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    if 'test_unit_recordings' not in tables:
        return frozenset()
    live: set[Citation] = set()
    for chunk in _chunks(tuple(dict.fromkeys(citation.recording_id for citation in citations))):
        live.update(
            Citation(recording_id, evidence_event_id) for recording_id, evidence_event_id in conn.execute(
                f'SELECT recording_id, evidence_event_id FROM test_unit_recordings WHERE recording_id IN '
                f'({_placeholders(chunk)}) AND julianday(ran_at) >= julianday(?)',
                (*chunk, cutoff.isoformat()),
            )
        )
    return frozenset(citation for citation in citations if citation in live)


def _test_unit_recording(row: tuple[Any, ...], contents: _ContentsReader) -> TestUnitRecording:
    (
        recording_id, test_unit, unit_class, code, command, launch, observations, outputs,
        cpu_seconds, wall_seconds, ran_at, host, evidence_event_id, run_id, recorded_at, of_no_use_to_begin,
    ) = row
    where = f'recording {recording_id} ({test_unit!r})'
    if command is None:
        raise ValueError(f'{where} refers to a content that is not in test_unit_contents')
    run = RecordedRun(
        test_unit=test_unit,
        unit_class=TestUnitClass(unit_class),
        code=tuple(str(identity) for identity in json.loads(code)),
        command=TestUnitCommand.from_wire(json.loads(command), f'{where}.command'),
        launch=contents.launch(launch, f'{where}.launch'),
        observations=contents.observations(observations, f'{where}.observations'),
        outputs=tuple(RecordedOutput.from_wire(output, f'{where}.outputs') for output in json.loads(outputs)),
        cpu_seconds=float(cpu_seconds),
        wall_seconds=float(wall_seconds),
        ran_at=datetime.fromisoformat(ran_at),
    )
    return TestUnitRecording(
        recording_id, run, host, evidence_event_id, run_id, datetime.fromisoformat(recorded_at), bool(of_no_use_to_begin),
    )


# --- build recordings ----------------------------------------------------------------------------


def _record_builds(
    conn: sqlite3.Connection, builds: tuple[RecordedBuild, ...], host: str, evidence_event_id: int, run_id: str,
    now: datetime,
) -> tuple[BuildRecording, ...]:
    _prune(conn, now - RECORDING_MAX_AGE)
    contents = _ContentsWriter(conn)
    recorded = []
    for build in builds:
        cursor = conn.execute(
            'INSERT INTO test_unit_builds (program, unit_class, selection, identity, tests, inputs, input_env, '
            'facts, built_at, host, evidence_event_id, run_id, recorded_at) '
            'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
            (
                build.program, build.unit_class.value, build.selection, build.identity,
                json.dumps(list(build.tests)), contents.observations(build.inputs),
                json.dumps(dict(build.input_env)), json.dumps(dict(build.facts)), build.built_at.isoformat(),
                host, evidence_event_id, run_id, now.isoformat(),
            ),
        )
        recorded.append(BuildRecording(_inserted_id(cursor), build, host, evidence_event_id, run_id, now))
    return tuple(recorded)


_BUILD_SELECT = (
    'SELECT b.build_id, b.program, b.unit_class, b.selection, b.identity, b.tests, b.inputs, '
    'b.input_env, b.facts, b.built_at, b.host, b.evidence_event_id, b.run_id, b.recorded_at '
    'FROM test_unit_builds AS b '
)


def _build_recordings(
    conn: sqlite3.Connection, programs: tuple[str, ...], cutoff: datetime,
) -> Mapping[str, tuple[BuildRecording, ...]]:
    contents = _ContentsReader(conn)
    found: dict[str, list[BuildRecording]] = {}
    for chunk in _chunks(programs):
        rows = conn.execute(
            f'{_BUILD_SELECT} WHERE b.program IN ({_placeholders(chunk)}) AND julianday(b.built_at) >= julianday(?) '
            'ORDER BY julianday(b.built_at) DESC, b.build_id DESC',
            (*chunk, cutoff.isoformat()),
        )
        for row in rows:
            recording = _build_recording(row, contents)
            found.setdefault(recording.build.program, []).append(recording)
    return MappingProxyType({program: tuple(found[program]) for program in programs if program in found})


def _snapshot(conn: sqlite3.Connection, cutoff: datetime) -> SessionRecordings:
    tables = {name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    if not {'test_unit_recordings', 'test_unit_builds', 'test_unit_contents', 'test_unit_of_no_use_to_begin'} <= tables:
        return SessionRecordings((), ())
    since = cutoff.isoformat()
    contents = _ContentsReader(conn)
    runs = (
        _test_unit_recording(row, contents) for row in conn.execute(
            f'{_RECORDING_SELECT} WHERE julianday(r.ran_at) >= julianday(?) ORDER BY r.recording_id', (since,),
        )
    )
    builds = (
        _build_recording(row, contents) for row in conn.execute(
            f'{_BUILD_SELECT} WHERE julianday(b.built_at) >= julianday(?) ORDER BY b.build_id', (since,),
        )
    )
    return SessionRecordings(
        tuple(CitedRun(recording.citation, recording.run, recording.of_no_use_to_begin) for recording in runs),
        tuple(CitedBuild(recording.build_id, recording.evidence_event_id, recording.build) for recording in builds),
    )


def _build_recording(row: tuple[Any, ...], contents: _ContentsReader) -> BuildRecording:
    (
        build_id, program, unit_class, selection, identity, tests, inputs, input_env, facts, built_at,
        host, evidence_event_id, run_id, recorded_at,
    ) = row
    where = f'build recording {build_id} ({program!r})'
    build = RecordedBuild(
        program=program,
        unit_class=TestUnitClass(unit_class),
        selection=selection,
        identity=identity,
        tests=tuple(str(test) for test in json.loads(tests)),
        inputs=contents.observations(inputs, f'{where}.inputs'),
        input_env=MappingProxyType(dict(json.loads(input_env))),
        facts=MappingProxyType(dict(json.loads(facts))),
        built_at=datetime.fromisoformat(built_at),
    )
    return BuildRecording(build_id, build, host, evidence_event_id, run_id, datetime.fromisoformat(recorded_at))


# --- deletion ------------------------------------------------------------------------------------


def _delete_where_in(conn: sqlite3.Connection, table: str, column: str, values: tuple[str, ...]) -> int:
    deleted = sum(
        conn.execute(f'DELETE FROM {table} WHERE {column} IN ({_placeholders(chunk)})', tuple(chunk)).rowcount
        for chunk in _chunks(values)
    )
    _drop_unreferenced(conn)
    return deleted


def _prune(conn: sqlite3.Connection, cutoff: datetime) -> PrunedTestUnits:
    recordings = conn.execute(
        'DELETE FROM test_unit_recordings WHERE julianday(ran_at) < julianday(?)', (cutoff.isoformat(),),
    ).rowcount
    builds = conn.execute(
        'DELETE FROM test_unit_builds WHERE julianday(built_at) < julianday(?)', (cutoff.isoformat(),),
    ).rowcount
    _drop_unreferenced(conn)
    return PrunedTestUnits(recordings, builds)


# --- pins and the loop's records -----------------------------------------------------------------


def _write_pin(conn: sqlite3.Connection, pin: Pin) -> None:
    conn.execute(
        'INSERT OR REPLACE INTO test_unit_pins '
        '(subject_kind, subject, unit_class, divergence, task_project, task_id, pinned_at) '
        'VALUES (?, ?, ?, ?, ?, ?, ?)',
        (
            pin.subject_kind.value, pin.subject, pin.unit_class.value, pin.divergence.value,
            None if pin.task is None else pin.task.project, None if pin.task is None else pin.task.task_id,
            pin.pinned_at.isoformat(),
        ),
    )


def _pins(conn: sqlite3.Connection) -> tuple[Pin, ...]:
    rows = conn.execute(
        'SELECT subject_kind, subject, unit_class, divergence, task_project, task_id, pinned_at '
        'FROM test_unit_pins ORDER BY julianday(pinned_at), subject',
    )
    return tuple(_pin(row) for row in rows)


def _pin(row: tuple[Any, ...]) -> Pin:
    subject_kind, subject, unit_class, divergence, task_project, task_id, pinned_at = row
    return Pin(
        subject_kind=PinSubject(subject_kind),
        subject=subject,
        unit_class=TestUnitClass(unit_class),
        divergence=DivergenceKind(divergence),
        task=None if task_project is None else TaskRef(task_project, task_id),
        pinned_at=datetime.fromisoformat(pinned_at),
    )


def _write_class_record(conn: sqlite3.Connection, record: ClassRecord, now: datetime) -> None:
    inhibition = record.inhibition
    conn.execute(
        'INSERT OR REPLACE INTO test_unit_classes (unit_class, state, state_since, period_start, merge_verifies, '
        'checks, missed_inputs, returns_to_log, filings, inhibition, inhibited_since, updated_at) '
        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (
            record.unit_class.value, record.state.value, record.state_since.isoformat(),
            record.period_start.isoformat(), record.merge_verifies, record.checks,
            json.dumps([instant.isoformat() for instant in record.missed_inputs]),
            json.dumps([instant.isoformat() for instant in record.returns_to_log]),
            json.dumps([[filing.day.isoformat(), filing.filed] for filing in record.filings]),
            None if inhibition is None else inhibition.reason.value,
            None if inhibition is None else inhibition.since.isoformat(),
            now.isoformat(),
        ),
    )


def _class_records(conn: sqlite3.Connection) -> Mapping[TestUnitClass, ClassRecord]:
    rows = conn.execute(
        'SELECT unit_class, state, state_since, period_start, merge_verifies, checks, missed_inputs, '
        'returns_to_log, filings, inhibition, inhibited_since FROM test_unit_classes ORDER BY unit_class',
    )
    records = (_class_record(row) for row in rows)
    return MappingProxyType({record.unit_class: record for record in records})


def _class_record(row: tuple[Any, ...]) -> ClassRecord:
    (
        unit_class, state, state_since, period_start, merge_verifies, checks, missed_inputs, returns_to_log,
        filings, inhibition, inhibited_since,
    ) = row
    return ClassRecord(
        unit_class=TestUnitClass(unit_class),
        state=ClassState(state),
        state_since=datetime.fromisoformat(state_since),
        period_start=datetime.fromisoformat(period_start),
        merge_verifies=merge_verifies,
        checks=checks,
        missed_inputs=tuple(datetime.fromisoformat(instant) for instant in json.loads(missed_inputs)),
        returns_to_log=tuple(datetime.fromisoformat(instant) for instant in json.loads(returns_to_log)),
        filings=tuple(FilingDay(date.fromisoformat(day), int(filed)) for day, filed in json.loads(filings)),
        inhibition=None if inhibition is None else Inhibition(
            InhibitionReason(inhibition), datetime.fromisoformat(inhibited_since),
        ),
    )


def _write_host_record(conn: sqlite3.Connection, record: HostRecord, now: datetime) -> None:
    conn.execute(
        'INSERT OR REPLACE INTO test_unit_hosts (host, canary_passed_at, canary_failing_since, unusable_streak, '
        'updated_at) VALUES (?, ?, ?, ?, ?)',
        (
            record.host, iso_or_none(record.canary_passed_at), iso_or_none(record.canary_failing_since),
            record.unusable_streak, now.isoformat(),
        ),
    )


def _host_records(conn: sqlite3.Connection) -> tuple[HostRecord, ...]:
    rows = conn.execute(
        'SELECT host, canary_passed_at, canary_failing_since, unusable_streak FROM test_unit_hosts ORDER BY host',
    )
    return tuple(
        HostRecord(host, datetime_or_none(passed), datetime_or_none(failing), streak)
        for host, passed, failing, streak in rows
    )


# --- the summary ---------------------------------------------------------------------------------


def _summarize(path: Path, conn: sqlite3.Connection | None, cutoff: datetime) -> TestUnitSummary:
    """The summary of the tables *conn* has; a missing file (None) or a missing table has no rows."""
    if conn is None:
        return TestUnitSummary(path, False, _class_summaries({}, {}, {}, ()), ())
    tables = {name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}

    def read(table: str, rows: Callable[[sqlite3.Connection], _T], empty: _T) -> _T:
        return rows(conn) if table in tables else empty

    since = cutoff.isoformat()
    recordings = read('test_unit_recordings', lambda conn: {
        TestUnitClass(unit_class): (live, units, total)
        for unit_class, live, units, total in conn.execute(
            'SELECT unit_class, SUM(julianday(ran_at) >= julianday(?)), '
            'COUNT(DISTINCT CASE WHEN julianday(ran_at) >= julianday(?) THEN test_unit END), COUNT(*) '
            'FROM test_unit_recordings GROUP BY unit_class',
            (since, since),
        )
    }, {})
    builds = read('test_unit_builds', lambda conn: {
        TestUnitClass(unit_class): (live, total)
        for unit_class, live, total in conn.execute(
            'SELECT unit_class, SUM(julianday(built_at) >= julianday(?)), COUNT(*) FROM test_unit_builds '
            'GROUP BY unit_class',
            (since,),
        )
    }, {})
    classes = _class_summaries(
        read('test_unit_classes', _class_records, {}), recordings, builds, read('test_unit_pins', _pins, ()),
    )
    return TestUnitSummary(path, True, classes, read('test_unit_hosts', _host_records, ()))


def _class_summaries(
    records: Mapping[TestUnitClass, ClassRecord],
    recordings: Mapping[TestUnitClass, tuple[int, int, int]],
    builds: Mapping[TestUnitClass, tuple[int, int]],
    pins: tuple[Pin, ...],
) -> Mapping[TestUnitClass, ClassSummary]:
    summaries = {}
    for unit_class in TestUnitClass:
        live, units, total = recordings.get(unit_class, (0, 0, 0))
        live_builds, total_builds = builds.get(unit_class, (0, 0))
        class_pins = tuple(pin for pin in pins if pin.unit_class is unit_class)
        record = records.get(unit_class)
        summaries[unit_class] = ClassSummary(
            unit_class=unit_class, record=record, recordings=live, units=units, builds=live_builds, pins=class_pins,
            written=record is not None or bool(total or total_builds or class_pins),
        )
    return MappingProxyType(summaries)
