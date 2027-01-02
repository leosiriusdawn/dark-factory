"""The test-unit cache's durable half: its tables in the verify-cache registry file, beside A7's
and never touching them (plans/verify-result-cache-prd-a8-recorded-runs.md R4, R6, A8.6).

It holds unit recordings and build recordings, pins, the loop's record of each class and each host,
and what each class cost and saved on each day. A recording's command, launch and observation set, and a build's inputs, are kept once each
under the sha256 of their canonical JSON, since the units of one session share most of them. A
recording expires RECORDING_MAX_AGE after its run (R6): no read returns it, and every admitting
write deletes what has expired, as eviction deletes what it evicts. A unit keeps only its
RECORDINGS_PER_UNIT most recent recordings: admitting one deletes the rest in the same transaction.
A recording can be marked of no use to begin, and the mark is deleted with it. snapshot hands a
session every live recording as one df.verify-recordings/1 document.

A divergence evicts and pins its subject, and writes what it does to its class's record, in one
transaction, so nothing is ever evicted and left to replay from its next recording before anyone
looked at it, or without counting against the class (A8.6). What a pin is, what a divergence does to
one and when one lifts are pins.py's.

An admission is several such writes, and no other may come between them, so each runs inside admitting,
which the processes that admit into one registry file take in turns.
"""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import logging
import os
import sqlite3
from collections import Counter
from collections.abc import (
    AsyncIterator,
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final, NamedTuple, TypeVar

from orchestrator.verify_cache.instants import datetime_or_none, iso_or_none, require_aware, utc_now
from orchestrator.verify_cache.recording import RECORDING_MAX_AGE
from orchestrator.verify_cache.registry import in_transaction, read_only, registry_db_path
from orchestrator.verify_cache.units import economics, economics_rows, state, state_rows
from orchestrator.verify_cache.units.documents import (
    BuildCitation,
    Citation,
    CitedBuild,
    CitedRun,
    ClassState,
    Divergence,
    DivergenceKind,
    RecordedBuild,
    RecordedRun,
    ReplayCitation,
    SessionRecordings,
    TestUnitClass,
)
from orchestrator.verify_cache.units.fields import canonical_json
from orchestrator.verify_cache.units.parts import (
    ObservationSet,
    RecordedLaunch,
    RecordedOutput,
    TestUnitCommand,
)
from orchestrator.verify_cache.units.pins import (
    Pin,
    PinHistory,
    PinSubject,
    TaskRef,
    lifts,
    needs_new_filing,
    pinned_by,
    subject_kind_of,
)
from orchestrator.verify_cache.units.state import (
    FILINGS_KEPT,
    ClassFacts,
    ClassRecord,
    ConditionStatus,
    FilingDay,
    HostRecord,
    Sighting,
)
from orchestrator.verify_cache.units.state_rows import PendingNotice
from orchestrator.verify_cache.units.verify_record import CacheUse, TestUnitsRecord

logger = logging.getLogger(__name__)

_T = TypeVar('_T')

#: How many names one IN (...) list carries, well under SQLite's variable limit.
_CHUNK = 500
#: How many recordings one unit keeps, the most recent by run (A8.12 item 2): enough for a few
#: hosts with different libraries to keep theirs side by side.
RECORDINGS_PER_UNIT = 4
_RECORDINGS_SCHEMA = """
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
    diverged_at TEXT,
    held_since TEXT,
    held_at TEXT,
    recorded_at TEXT,
    PRIMARY KEY (subject_kind, subject)
);
"""
_SCHEMA = _RECORDINGS_SCHEMA + state_rows.SCHEMA + economics_rows.SCHEMA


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

    @property
    def citation(self) -> BuildCitation:
        return BuildCitation(self.build_id, self.evidence_event_id)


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


class PrunedTestUnits(NamedTuple):
    recordings: int
    builds: int


@dataclass(frozen=True)
class ClassSummary:
    """One class as an operator reads it: its record, its live recordings and build recordings, what
    it is judged by beside its record, and what was last seen of it on each host. *written* is
    whether any producer has written for the class, expired rows included: unwritten is "nothing
    recorded yet", not zero (INV-13)."""

    unit_class: TestUnitClass
    record: ClassRecord | None
    recordings: int
    builds: int
    facts: ClassFacts
    sightings: tuple[Sighting, ...]
    written: bool

    @property
    def state(self) -> ClassState:
        """The class's state; a class the loop has no record of is in log, where every class starts (A8.6)."""
        return ClassState.LOG if self.record is None else self.record.state

    @property
    def pins(self) -> tuple[Pin, ...]:
        return self.facts.pins

    @property
    def units(self) -> int:
        """How many units its live recordings are of."""
        return len(self.facts.recorded_units)

    def conditions(self, now: datetime) -> tuple[ConditionStatus, ...]:
        """Every condition of its turning on, as the loop would judge it *now*."""
        return state.conditions(self.record or ClassRecord.started(self.unit_class, now), self.facts, now)

    def week(self, now: datetime) -> economics.Week:
        """What it cost and saved in the week that ends *now*, as the loop would judge it."""
        return economics.week(self.facts.days, state.day_of(now))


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


#: How long an admission waits for its turn. A verify's caller waits for it, so it is bounded.
ADMISSION_WAIT_SECONDS: Final = 120.0
_ADMISSION_RETRY_SECONDS: Final = 0.05
#: What the lock file beside a registry file is called after that file's name.
_ADMITTING_SUFFIX: Final = '.admitting'


class AdmissionBusy(TimeoutError):
    """Another admission into the registry held the turn for as long as this one would wait."""


class TestUnitStore:
    """Async access to the test-unit tables of one registry file; each method is one thread hop
    over one connection, so a dispatcher never blocks its event loop (I7)."""

    __test__ = False

    def __init__(
        self, db_path: Path, *, busy_timeout_ms: int = 5000, clock: Callable[[], datetime] = utc_now,
        admission_wait_seconds: float = ADMISSION_WAIT_SECONDS,
    ) -> None:
        self._db_path = db_path
        self._busy_timeout_ms = busy_timeout_ms
        self._clock = clock
        self._admission_wait_seconds = admission_wait_seconds

    @classmethod
    def of(cls, project_root: Path) -> TestUnitStore:
        """The store in *project_root*'s registry file (R4: one registry, the dispatcher's)."""
        return cls(registry_db_path(project_root))

    @property
    def path(self) -> Path:
        return self._db_path

    @asynccontextmanager
    async def admitting(self) -> AsyncIterator[None]:
        """This store's turn to admit into its registry file, which one admission has at a time, whichever
        process or access makes it; AdmissionBusy once it waited its admission wait."""
        lock = self._db_path.with_name(self._db_path.name + _ADMITTING_SUFFIX)
        lock.parent.mkdir(parents=True, exist_ok=True)
        descriptor = os.open(lock, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            await self._take_turn(descriptor, lock)
            yield
        finally:
            os.close(descriptor)

    async def _take_turn(self, descriptor: int, lock: Path) -> None:
        now = asyncio.get_running_loop().time
        give_up_at = now() + self._admission_wait_seconds
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return
            except BlockingIOError:
                if now() >= give_up_at:
                    raise AdmissionBusy(
                        f'another admission held {lock} for the {self._admission_wait_seconds:g} s this one waits') from None
            await asyncio.sleep(_ADMISSION_RETRY_SECONDS)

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

    async def record_divergences(self, divergences: Iterable[Divergence]) -> None:
        """Evict and pin the subject of each of *divergences* in one transaction: every recording of the
        unit, or for a wrong build every build recording of the program under every selection. Each of
        state.RESTARTS_THE_PERIOD also starts its class's clean period again. No divergences opens no
        store."""
        diverged = tuple(divergences)
        if not diverged:
            return
        now = self._clock()
        evicted = await self._call(lambda conn: _record_divergences(conn, diverged, now))
        kinds = Counter(divergence.kind.value for divergence in diverged)
        logger.warning('verify_cache.units.divergences %s evicted recordings=%d builds=%d',
                       ' '.join(f'{kind}={count}' for kind, count in sorted(kinds.items())),
                       evicted.recordings, evicted.builds)

    async def note_held(self, subject_kind: PinSubject, subjects: Iterable[str]) -> None:
        """Note, on the pin of each of *subjects* that has one, that a run checked its recording now and
        it held. No subjects opens no store."""
        held = frozenset(subjects)
        if not held:
            return
        now = self._clock()
        await self._call(lambda conn: _note_on_pins(conn, subject_kind, held, lambda history: replace(
            history, held_since=history.held_since or now, held_at=now)))

    async def refer_pins(self, task: TaskRef, pins: Iterable[Pin]) -> None:
        """Give *task* to each of *pins* that is still there, of the kind it was read as and unfiled. No
        pins opens no store."""
        read = {(pin.subject_kind, pin.subject, pin.divergence) for pin in pins}
        if read:
            await self._call(lambda conn: _refer_pins(conn, task, read))

    async def release_pins(self, closed_at: Mapping[TaskRef, datetime]) -> tuple[Pin, ...]:
        """Clear the task of every pin that needs a new filing, *closed_at* giving the instant each closed
        task closed; those pins, now unfiled."""
        released = await self._call(lambda conn: _release_pins(conn, closed_at))
        if released:
            logger.info('verify_cache.units.release %s', ' '.join(pin.subject for pin in released))
        return released

    async def lift_pins(self, closed_at: Mapping[TaskRef, datetime]) -> tuple[Pin, ...]:
        """Remove and return every pin that lifts now, *closed_at* giving the instant each closed task
        closed; a pin with no task, or whose task it does not name, stays."""
        now = self._clock()
        lifted = await self._call(lambda conn: _lift_pins(conn, closed_at, now))
        if lifted:
            logger.info('verify_cache.units.lift %s', ' '.join(pin.subject for pin in lifted))
        return lifted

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
        return await self._call(lambda conn: _remove_pin(conn, subject_kind, subject))

    async def pins(self) -> tuple[Pin, ...]:
        return await self._call(_pins)

    async def write_class_record(self, record: ClassRecord) -> None:
        """Write *record*, replacing the class's earlier one."""
        now = self._clock()
        await self._call(lambda conn: state_rows.write_class_record(conn, record, now))

    async def count_filed(self, unit_class: TestUnitClass, day: date, filed: int) -> None:
        """Add *filed* tasks to those *unit_class* filed on *day*, and drop the days FILINGS_KEPT before it.
        A class with no record starts one, in log, whose clean period begins now."""
        now = self._clock()
        await self._call(lambda conn: _count_filed(conn, unit_class, day, filed, now))

    async def class_records(self) -> Mapping[TestUnitClass, ClassRecord]:
        return await self._call(state_rows.class_records)

    async def write_host_record(self, record: HostRecord) -> None:
        """Write *record*, replacing the host's earlier one."""
        now = self._clock()
        await self._call(lambda conn: state_rows.write_host_record(conn, record, now))

    async def host_records(self) -> tuple[HostRecord, ...]:
        return await self._call(state_rows.host_records)

    async def host_record(self, host: str) -> HostRecord | None:
        """The record of *host*, None when no verify of it has asked anything of the cache."""
        return {record.host: record for record in await self.host_records()}.get(host)

    async def note_hosts(self, verify: TestUnitsRecord) -> None:
        """Write what *verify* says of the host it ran on: what its sessions' canaries found, and, of
        a verify and not an offline recording, whether it could use the cache. A failed canary evicts every recording the host made since
        state.suspect_since, since they serve other hosts too. A verify that asked nothing of the cache opens no store."""
        host = verify.host
        if host is None or verify.cache_use is CacheUse.NOT_ASKED:
            return
        now = self._clock()
        evicted = await self._call(lambda conn: _note_hosts(conn, verify, host, now))
        if evicted is not None:
            logger.warning('verify_cache.units.canary_failed host=%s evicted recordings=%d builds=%d',
                           host, evicted.recordings, evicted.builds)

    async def count_verify(self, verify: TestUnitsRecord, *, evidence_event_id: int) -> None:
        """Add what *verify*, event *evidence_event_id*, brought to the clean period of each class it
        allowed, and what it spent on each to the class's day, and keep what it showed of them on its host.
        With no report it opens no store."""
        host = verify.host
        if host is None or not verify.reports:
            return
        now = self._clock()
        await self._call(lambda conn: _count_verify(conn, verify, host, evidence_event_id, now))

    async def sightings(self) -> tuple[Sighting, ...]:
        """What was last seen of each class on each host."""
        return await self._call(state_rows.sightings)

    async def decide_states(self, classes: Collection[TestUnitClass]) -> None:
        """Put each of *classes* in the state the loop's rows give it now, with the notices of its change."""
        now = self._clock()
        notices = await self._call(lambda conn: _decide_states(conn, sorted(classes), now))
        for notice in notices:
            logger.info('verify_cache.units.%s %s', notice.kind, notice.headline)

    async def pending_notices(self) -> tuple[PendingNotice, ...]:
        """What there is to tell somebody, in the order it happened."""
        return await self._call(state_rows.pending_notices)

    async def notice_filed(self, notice_id: int) -> None:
        """Forget the notice *notice_id*, which has been filed."""
        await self._call(lambda conn: state_rows.remove_notice(conn, notice_id))

    async def backed(self, citations: Iterable[ReplayCitation]) -> frozenset[ReplayCitation]:
        """Those of *citations* that name a live recording, or a live build recording, by both its id and its
        verify event (R2), in one read; reads only, so a missing file or table backs none and no citation opens no store."""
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
        return await asyncio.to_thread(self._summary, self._clock())

    async def _call(self, operation: Callable[[sqlite3.Connection], _T]) -> _T:
        return await asyncio.to_thread(in_transaction, self._db_path, self._busy_timeout_ms, _SCHEMA, operation)

    def _snapshot(self, cutoff: datetime) -> SessionRecordings:
        if not self._db_path.exists():
            return SessionRecordings((), ())
        return read_only(self._db_path, self._busy_timeout_ms, lambda conn: _snapshot(conn, cutoff))

    def _backed(self, citations: tuple[ReplayCitation, ...], cutoff: datetime) -> frozenset[ReplayCitation]:
        if not self._db_path.exists():
            return frozenset()
        return read_only(self._db_path, self._busy_timeout_ms, lambda conn: _backed(conn, citations, cutoff))

    def _summary(self, now: datetime) -> TestUnitSummary:
        if not self._db_path.exists():
            return _summarize(self._db_path, None, now)
        return read_only(self._db_path, self._busy_timeout_ms, lambda conn: _summarize(self._db_path, conn, now))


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
    _note_recorded(conn, PinSubject.TEST_UNIT, {run.test_unit for run in runs}, now)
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


def _backed(
    conn: sqlite3.Connection, citations: tuple[ReplayCitation, ...], cutoff: datetime,
) -> frozenset[ReplayCitation]:
    runs = [cited.recording_id for cited in citations if isinstance(cited, Citation)]
    builds = [cited.build_id for cited in citations if isinstance(cited, BuildCitation)]
    live = {
        *(Citation(*row) for row in _live_rows(conn, PinSubject.TEST_UNIT, runs, cutoff)),
        *(BuildCitation(*row) for row in _live_rows(conn, PinSubject.PROGRAM, builds, cutoff)),
    }
    return frozenset(cited for cited in citations if cited in live)


def _live_rows(
    conn: sqlite3.Connection, subject_kind: PinSubject, row_ids: Iterable[int], cutoff: datetime,
) -> Iterator[tuple[int, int]]:
    """The id and verify event of each of *row_ids* that is a live recording of a *subject_kind*; none in a
    registry without their table."""
    where = _RECORDED_IN[subject_kind]
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (where.table,)).fetchone() is None:
        return
    for chunk in _chunks(tuple(dict.fromkeys(row_ids))):
        yield from conn.execute(
            f'SELECT {where.row_id}, evidence_event_id FROM {where.table} WHERE {where.row_id} IN '
            f'({_placeholders(chunk)}) AND julianday({where.made_at}) >= julianday(?)',
            (*chunk, cutoff.isoformat()),
        )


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
    _note_recorded(conn, PinSubject.PROGRAM, {build.program for build in builds}, now)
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


class _RecordedIn(NamedTuple):
    """Where the recordings of one kind of pinned subject are: the table, the column of their ids, the
    column naming the subject, and the column of the instant they were made at."""

    table: str
    row_id: str
    subject: str
    made_at: str


_RECORDED_IN: Final[Mapping[PinSubject, _RecordedIn]] = MappingProxyType({
    PinSubject.TEST_UNIT: _RecordedIn('test_unit_recordings', 'recording_id', 'test_unit', 'ran_at'),
    PinSubject.PROGRAM: _RecordedIn('test_unit_builds', 'build_id', 'program', 'built_at'),
})


def _evict(conn: sqlite3.Connection, subject_kind: PinSubject, divergences: tuple[Divergence, ...]) -> int:
    """Deletes every recording of the subjects of *divergences* that are of *subject_kind*; the count."""
    subjects = tuple(dict.fromkeys(
        divergence.subject for divergence in divergences if subject_kind_of(divergence.kind) is subject_kind
    ))
    where = _RECORDED_IN[subject_kind]
    return sum(
        conn.execute(f'DELETE FROM {where.table} WHERE {where.subject} IN ({_placeholders(chunk)})', tuple(chunk)).rowcount
        for chunk in _chunks(subjects)
    )


def _evict_from_host(conn: sqlite3.Connection, host: str, since: datetime | None) -> PrunedTestUnits:
    """Deletes what *host* recorded and had admitted from *since* on (None: ever); the counts."""
    counts = {
        kind: conn.execute(
            f'DELETE FROM {where.table} WHERE host = ? AND (? IS NULL OR julianday(recorded_at) >= julianday(?))',
            (host, iso_or_none(since), iso_or_none(since)),
        ).rowcount
        for kind, where in _RECORDED_IN.items()
    }
    _drop_unreferenced(conn)
    return PrunedTestUnits(counts[PinSubject.TEST_UNIT], counts[PinSubject.PROGRAM])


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


def _record_divergences(conn: sqlite3.Connection, divergences: tuple[Divergence, ...], now: datetime) -> PrunedTestUnits:
    evicted = PrunedTestUnits(_evict(conn, PinSubject.TEST_UNIT, divergences), _evict(conn, PinSubject.PROGRAM, divergences))
    _drop_unreferenced(conn)
    pins = {(pin.subject_kind, pin.subject): pin for pin in _pins(conn)}
    for divergence in divergences:
        subject = subject_kind_of(divergence.kind), divergence.subject
        pins[subject] = pinned_by(divergence, pins.get(subject), now)
        _write_pin(conn, pins[subject])
    _start_periods_again(conn, divergences, now)
    return evicted


def _start_periods_again(conn: sqlite3.Connection, divergences: tuple[Divergence, ...], now: datetime) -> None:
    spoiled = Counter(divergence.unit_class for divergence in divergences if divergence.kind in state.RESTARTS_THE_PERIOD)
    for unit_class, count in spoiled.items():
        record = _class_record(conn, unit_class, now)
        state_rows.write_class_record(conn, state.missed(record, count, now), now)


def _class_record(conn: sqlite3.Connection, unit_class: TestUnitClass, now: datetime) -> ClassRecord:
    """The record of *unit_class*, or the one it starts with *now*."""
    return state_rows.class_records(conn).get(unit_class) or ClassRecord.started(unit_class, now)


def _note_hosts(conn: sqlite3.Connection, verify: TestUnitsRecord, name: str, now: datetime) -> PrunedTestUnits | None:
    """Writes *verify* into the record of its host *name*; what a failed canary evicted, None when none failed."""
    host = state_rows.host_record(conn, name)
    evicted = _evict_from_host(conn, name, state.suspect_since(host, verify)) if verify.canary_failed else None
    noted = state.canaries_noted(host, verify, now)
    asked = state.asked_the_cache(
        noted.record, could_use_it=verify.cache_use is CacheUse.USED, merge=verify.role == 'merge', now=now,
    ) if verify.of_a_verify else state.HostMoved(noted.record)
    state_rows.write_host_record(conn, asked.record, now)
    state_rows.add_notices(conn, [*noted.notices, *asked.notices])
    return evicted


def _count_verify(
    conn: sqlite3.Connection, verify: TestUnitsRecord, host: str, evidence_event_id: int, now: datetime,
) -> None:
    recorded = _recorded_units(conn, now - RECORDING_MAX_AGE)
    for unit_class in sorted(verify.classes):
        state_rows.write_class_record(conn, state.counted(_class_record(conn, unit_class, now), verify), now)
        spent = economics.spent(verify, unit_class)
        if spent is not None:
            economics_rows.add_to_day(
                conn, unit_class, spent, recorded_units=len(recorded.get(unit_class, ())),
                misses=economics.changed_misses(
                    verify, unit_class, lambda program: _facts_built_before(conn, program, evidence_event_id)),
                began=economics.began(verify, now), admitted_at=now,
            )
    state_rows.write_sightings(conn, state.seen(verify, host, evidence_event_id, now))


def _facts_built_before(conn: sqlite3.Connection, program: str, evidence_event_id: int) -> tuple[Mapping[str, str], ...]:
    """The facts of the last RECORDINGS_PER_UNIT build recordings of *program* that the verify event
    *evidence_event_id* did not make: a unit of it keeps no recording of an earlier build."""
    rows = conn.execute(
        'SELECT facts FROM test_unit_builds WHERE program = ? AND evidence_event_id <> ? ORDER BY build_id DESC LIMIT ?',
        (program, evidence_event_id, RECORDINGS_PER_UNIT),
    )
    return tuple(json.loads(facts) for (facts,) in rows)


def _decide_states(
    conn: sqlite3.Connection, classes: Sequence[TestUnitClass], now: datetime,
) -> tuple[state.Notice, ...]:
    pins, hosts = _pins(conn), state_rows.host_records(conn)
    days = economics_rows.class_days(conn, state.day_of(now))
    recorded = _recorded_units(conn, now - RECORDING_MAX_AGE)
    notices: list[state.Notice] = []
    for unit_class in classes:
        facts = _class_facts(unit_class, pins, hosts, recorded, days)
        record = _class_record(conn, unit_class, now)
        moved = state.moved(record, facts, now)
        if moved.record != record:
            state_rows.write_class_record(conn, moved.record, now)
        notices.extend(moved.notices)
    state_rows.add_notices(conn, notices)
    return tuple(notices)


def _class_facts(
    unit_class: TestUnitClass, pins: tuple[Pin, ...], hosts: tuple[HostRecord, ...],
    recorded: Mapping[TestUnitClass, frozenset[str]], days: Mapping[TestUnitClass, tuple[economics.ClassDay, ...]],
) -> ClassFacts:
    """What *unit_class* is judged by: its own of *pins*, every one of *hosts*, and its *recorded* units and *days*."""
    return ClassFacts(
        tuple(pin for pin in pins if pin.unit_class is unit_class), hosts, recorded.get(unit_class, frozenset()),
        days.get(unit_class, ()),
    )


def _recorded_units(conn: sqlite3.Connection, cutoff: datetime) -> Mapping[TestUnitClass, frozenset[str]]:
    """The units of each class that have a live recording."""
    units: dict[TestUnitClass, set[str]] = {}
    for unit_class, test_unit in conn.execute(
        'SELECT DISTINCT unit_class, test_unit FROM test_unit_recordings WHERE julianday(ran_at) >= julianday(?)',
        (cutoff.isoformat(),),
    ):
        units.setdefault(TestUnitClass(unit_class), set()).add(test_unit)
    return {unit_class: frozenset(names) for unit_class, names in units.items()}


def _note_recorded(conn: sqlite3.Connection, subject_kind: PinSubject, subjects: Collection[str], now: datetime) -> None:
    """Notes, on the pin of each of *subjects* that has one, that a recording of it was admitted."""
    _note_on_pins(conn, subject_kind, subjects, lambda history: replace(history, recorded_at=now))


def _note_on_pins(
    conn: sqlite3.Connection, subject_kind: PinSubject, subjects: Collection[str],
    change: Callable[[PinHistory], PinHistory],
) -> None:
    for pin in _pins(conn):
        if pin.subject_kind is subject_kind and pin.subject in subjects:
            _write_pin(conn, replace(pin, history=change(pin.history)))


def _refer_pins(
    conn: sqlite3.Connection, task: TaskRef, read: Collection[tuple[PinSubject, str, DivergenceKind]],
) -> None:
    for pin in _pins(conn):
        if pin.task is None and (pin.subject_kind, pin.subject, pin.divergence) in read:
            _write_pin(conn, replace(pin, task=task))


def _release_pins(conn: sqlite3.Connection, closed_at: Mapping[TaskRef, datetime]) -> tuple[Pin, ...]:
    released = tuple(
        replace(pin, task=None) for pin in _pins(conn)
        if pin.task is not None and needs_new_filing(pin, closed_at.get(pin.task))
    )
    for pin in released:
        _write_pin(conn, pin)
    return released


def _lift_pins(conn: sqlite3.Connection, closed_at: Mapping[TaskRef, datetime], now: datetime) -> tuple[Pin, ...]:
    cutoff = now - RECORDING_MAX_AGE
    lifted = tuple(
        pin for pin in _pins(conn)
        if pin.task is not None
        and lifts(pin, closed_at.get(pin.task), has_recording=_has_recording(conn, pin, cutoff), now=now)
    )
    for pin in lifted:
        _remove_pin(conn, pin.subject_kind, pin.subject)
    return lifted


def _has_recording(conn: sqlite3.Connection, pin: Pin, cutoff: datetime) -> bool:
    """Whether *pin*'s subject has a live recording: a unit's, or for a program a build recording."""
    where = _RECORDED_IN[pin.subject_kind]
    return conn.execute(
        f'SELECT 1 FROM {where.table} WHERE {where.subject} = ? AND julianday({where.made_at}) >= julianday(?) LIMIT 1',
        (pin.subject, cutoff.isoformat()),
    ).fetchone() is not None


def _remove_pin(conn: sqlite3.Connection, subject_kind: PinSubject, subject: str) -> bool:
    return conn.execute(
        'DELETE FROM test_unit_pins WHERE subject_kind = ? AND subject = ?', (subject_kind.value, subject),
    ).rowcount > 0


def _write_pin(conn: sqlite3.Connection, pin: Pin) -> None:
    conn.execute(
        'INSERT OR REPLACE INTO test_unit_pins '
        '(subject_kind, subject, unit_class, divergence, task_project, task_id, pinned_at, diverged_at, held_since, '
        'held_at, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (
            pin.subject_kind.value, pin.subject, pin.unit_class.value, pin.divergence.value,
            None if pin.task is None else pin.task.project, None if pin.task is None else pin.task.task_id,
            pin.pinned_at.isoformat(), iso_or_none(pin.history.diverged_at), iso_or_none(pin.history.held_since),
            iso_or_none(pin.history.held_at), iso_or_none(pin.history.recorded_at),
        ),
    )


def _pins(conn: sqlite3.Connection) -> tuple[Pin, ...]:
    rows = conn.execute(
        'SELECT subject_kind, subject, unit_class, divergence, task_project, task_id, pinned_at, diverged_at, '
        'held_since, held_at, recorded_at FROM test_unit_pins ORDER BY julianday(pinned_at), subject',
    )
    return tuple(_pin(row) for row in rows)


def _pin(row: tuple[Any, ...]) -> Pin:
    subject_kind, subject, unit_class, divergence, task_project, task_id, pinned_at, *history = row
    return Pin(
        subject_kind=PinSubject(subject_kind),
        subject=subject,
        unit_class=TestUnitClass(unit_class),
        divergence=DivergenceKind(divergence),
        task=None if task_project is None else TaskRef(task_project, task_id),
        pinned_at=datetime.fromisoformat(pinned_at),
        history=PinHistory(*(datetime_or_none(instant) for instant in history)),
    )


def _count_filed(
    conn: sqlite3.Connection, unit_class: TestUnitClass, day: date, filed: int, now: datetime,
) -> None:
    record = _class_record(conn, unit_class, now)
    counts = {filing.day: filing.filed for filing in record.filings if filing.day >= day - FILINGS_KEPT}
    counts[day] = counts.get(day, 0) + filed
    filings = tuple(FilingDay(on, counts[on]) for on in sorted(counts))
    state_rows.write_class_record(conn, replace(record, filings=filings), now)


# --- the summary ---------------------------------------------------------------------------------


def _summarize(path: Path, conn: sqlite3.Connection | None, now: datetime) -> TestUnitSummary:
    """The summary, as of *now*, of the tables *conn* has; a missing file (None) or a missing table has no rows."""
    cutoff = now - RECORDING_MAX_AGE
    if conn is None:
        return TestUnitSummary(path, False, _class_summaries(_Rows()), ())
    tables = {name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}

    def read(table: str, rows: Callable[[sqlite3.Connection], _T], empty: _T) -> _T:
        return rows(conn) if table in tables else empty

    def counts(table: str, made_at: str) -> Mapping[TestUnitClass, _Counts]:
        return read(table, lambda conn: {
            TestUnitClass(unit_class): _Counts(live, total)
            for unit_class, live, total in conn.execute(
                f'SELECT unit_class, SUM(julianday({made_at}) >= julianday(?)), COUNT(*) FROM {table} GROUP BY unit_class',
                (cutoff.isoformat(),),
            )
        }, {})

    rows = _Rows(
        records=read('test_unit_classes', state_rows.class_records, {}),
        recordings=counts('test_unit_recordings', 'ran_at'),
        builds=counts('test_unit_builds', 'built_at'),
        pins=read('test_unit_pins', _pins, ()),
        hosts=read('test_unit_hosts', state_rows.host_records, ()),
        recorded=read('test_unit_recordings', lambda conn: _recorded_units(conn, cutoff), {}),
        sightings=read('test_unit_sightings', state_rows.sightings, ()),
        days=read('test_unit_days', lambda conn: economics_rows.class_days(conn, state.day_of(now)), {}),
    )
    return TestUnitSummary(path, True, _class_summaries(rows), rows.hosts)


class _Counts(NamedTuple):
    """How many rows of a class a table has, and how many of them are live."""

    live: int = 0
    total: int = 0


@dataclass(frozen=True)
class _Rows:
    """What one read of the tables a summary is made of gave; the defaults are a missing table's."""

    records: Mapping[TestUnitClass, ClassRecord] = field(default_factory=dict)
    recordings: Mapping[TestUnitClass, _Counts] = field(default_factory=dict)
    builds: Mapping[TestUnitClass, _Counts] = field(default_factory=dict)
    pins: tuple[Pin, ...] = ()
    hosts: tuple[HostRecord, ...] = ()
    recorded: Mapping[TestUnitClass, frozenset[str]] = field(default_factory=dict)
    sightings: tuple[Sighting, ...] = ()
    days: Mapping[TestUnitClass, tuple[economics.ClassDay, ...]] = field(default_factory=dict)


def _class_summaries(rows: _Rows) -> Mapping[TestUnitClass, ClassSummary]:
    summaries = {}
    for unit_class in TestUnitClass:
        recordings = rows.recordings.get(unit_class, _Counts())
        builds = rows.builds.get(unit_class, _Counts())
        facts = _class_facts(unit_class, rows.pins, rows.hosts, rows.recorded, rows.days)
        record = rows.records.get(unit_class)
        summaries[unit_class] = ClassSummary(
            unit_class=unit_class, record=record, recordings=recordings.live, builds=builds.live, facts=facts,
            sightings=tuple(seen for seen in rows.sightings if seen.unit_class is unit_class),
            written=record is not None or bool(recordings.total or builds.total or facts.pins),
        )
    return MappingProxyType(summaries)
