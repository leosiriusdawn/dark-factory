"""One test-unit session's journal, and the names of everything in a session directory
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf B).

The journal is JSON lines, one record per line, its kind under the key ``record``. Every append is a
single O_APPEND write of one whole line, so concurrent writers never interleave and a reader that
meets a partial last line (a writer killed mid-write) stops before it. Python appends FirstUse
records, a Begun record for what ``begin`` hands on of a pass, an Opened record for each pass
``open`` decides, a LaterRunGranted for each later run of a failed unit it grants, and Fault records
for faults it meets itself; the C client df_verify_units_client.c writes Preparing, Entered, Ended,
Replayed, LaterRunEnded and Fault records in this same format, with the same append discipline. The
host tests in
tests/scripts/test_df_verify_units_run.py and test_df_verify_units_later_runs.py pin that agreement.
Both writers put the record key first, by which later_run_records passes over a line of another kind
without parsing it. read_lines keeps a complete
line that is no record as its JournalError and reads on, so one damaged line costs only itself;
read_journal raises it.

Every path the other units modules and the client use inside a session derives from the name
constants below; collector_running says whether a collector holds the session's lock.
"""
from __future__ import annotations

import fcntl
import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar, Final, TypeAlias

from orchestrator.verify_cache.instants import require_aware
from orchestrator.verify_cache.units.documents import TestUnitClass
from orchestrator.verify_cache.wire import optional_field, typed_field, wire_fields

SESSION_FILE: Final = 'session.json'
JOURNAL: Final = 'journal.jsonl'
UNITS_DIR: Final = 'units'
CLIENT_DIR: Final = 'client'
#: Where a session's canaries run, each in a directory of its own that holds everything it makes.
CANARY_DIR: Final = 'canary'
COLLECTOR_LOCK: Final = 'collector.lock'
COLLECTOR_STOP: Final = 'collector.stop'
COLLECTOR_STATE: Final = 'collector.json'
DRAIN_REQUEST: Final = 'drain.request'
DRAIN_DONE: Final = 'drain.done'
#: What begin handed on of each pass (leave_out.py), each document named as its Begun record says.
BEGUN_DIR: Final = 'begun'
#: open's saved pass documents, each named as its Opened record says.
PASSES_DIR: Final = 'passes'
#: One directory per decided unit, named by its key: Python's decision, and for a held unit the
#: client's descriptor, the expected command bytes and the recorded outputs (under OUTPUTS_DIR).
DECIDED_DIR: Final = 'decided'
DECISION: Final = 'decision.json'
HELD: Final = 'held'
HELD_COMMAND: Final = 'command'
REPORT: Final = 'report.json'
#: What the collected units observed: one file per distinct set, named by its digest.
OBSERVATION_SETS_DIR: Final = 'observations'
#: What a grant of a later run holds while it reads what is left of the session's time and takes a share.
LATER_RUNS_LOCK: Final = 'later-runs.lock'
#: The mark new_session leaves in a session whose store is the caller's own.
PRIVATE_STORE: Final = 'private-store'

#: The names inside one unit's directory, <session>/units/<unit_dir>.
COMMAND: Final = 'command'
TRACE: Final = 'trace'
TRACE_LOCK: Final = 'trace.lock'
TRACER_CPU: Final = 'tracer.cpu'
OUTPUTS_DIR: Final = 'outputs'
COLLECTED: Final = 'collected.json'
UNTRACED_MARK: Final = 'untraced'
#: What the name of a later run's own directory starts with, before its number (later_run_directory).
#: It holds the run's trace, trace lock and tracer CPU line under a unit's names, and the two below:
#: how long the run may take, in seconds as text, and what it printed.
LATER_RUN_PREFIX: Final = 'later-'
LATER_LIMIT: Final = 'limit'
LATER_OUTPUT: Final = 'output'
#: The name every unit's own temporary directory starts with, under the TMPDIR the client inherited.
UNIT_TEMP_PREFIX: Final = 'df-unit-'

_RECORD_KEY: Final = 'record'
_NEWLINE: Final = b'\n'


class JournalError(ValueError):
    """A complete journal line this module cannot read, naming the byte offset it starts at."""


class UntracedReason(StrEnum):
    """Why the client ran a unit without the tracer: no recording could be made of it."""

    CLASS_OFF = 'class_off'
    LATER_ATTEMPT = 'later_attempt'
    RETRY = 'retry'
    CANARY_FAILED = 'canary_failed'
    NEVER_TRACE = 'never_trace'
    OFFLINE = 'offline'
    NO_TRACER = 'no_tracer'


@dataclass(frozen=True)
class FirstUse:
    """The session's first use on this host: the process that prepared it, the session id of its
    process tree (the collector ends when no live process carries it), its directory and the instant."""

    kind: ClassVar[str] = 'first_use'
    keys: ClassVar[frozenset[str]] = frozenset({'host', 'pid', 'sid', 'cwd', 'at'})

    host: str
    pid: int
    sid: int
    cwd: str
    at: datetime

    def __post_init__(self) -> None:
        require_aware('first_use.at', self.at)

    def to_wire(self) -> dict[str, Any]:
        return {_RECORD_KEY: self.kind, 'host': self.host, 'pid': self.pid, 'sid': self.sid, 'cwd': self.cwd,
                'at': self.at.isoformat()}

    @classmethod
    def from_wire(cls, fields: Mapping[str, object]) -> FirstUse:
        at = datetime.fromisoformat(typed_field(fields, 'at', str, cls.kind))
        return cls(_text(fields, 'host', cls.kind), _integer(fields, 'pid', cls.kind), _integer(fields, 'sid', cls.kind),
                   _text(fields, 'cwd', cls.kind), at)


@dataclass(frozen=True)
class Preparing:
    """A `run` of *test_unit* that found no conf and waits for prepare, and so for the session's canary
    when one is due (client_setup.py): what is left of a `run` its runner stops meanwhile."""

    kind: ClassVar[str] = 'preparing'
    keys: ClassVar[frozenset[str]] = frozenset({'test_unit'})

    test_unit: str

    def to_wire(self) -> dict[str, Any]:
        return {_RECORD_KEY: self.kind, 'test_unit': self.test_unit}

    @classmethod
    def from_wire(cls, fields: Mapping[str, object]) -> Preparing:
        return cls(_text(fields, 'test_unit', cls.kind))


@dataclass(frozen=True)
class Entered:
    """A unit the client started: its id and class, which attempt, its time limit, its directory's
    name under units/, the conf it ran under, why it ran untraced (None: traced), the instant it
    started (CLOCK_REALTIME_COARSE, ns, taken before the fork), the client's pid, the directory the
    test started in, the unit's own temporary directory, each --output path in the order given
    (the copy of the n-th is <unit_dir>/outputs/<n>), and whether the command it rendered was the
    held recording's byte for byte (None: no recording was held for it)."""

    kind: ClassVar[str] = 'entered'
    keys: ClassVar[frozenset[str]] = frozenset({
        'test_unit', 'class', 'attempt', 'limit_seconds', 'unit_dir', 'policy_key', 'untraced_reason', 'started_ns',
        'pid', 'cwd', 'unit_temp', 'outputs', 'command_matched',
    })

    test_unit: str
    unit_class: TestUnitClass
    attempt: int
    limit_seconds: float | None
    unit_dir: str
    policy_key: str
    untraced_reason: UntracedReason | None
    started_ns: int
    pid: int
    cwd: str
    unit_temp: str
    outputs: tuple[str, ...] = ()
    command_matched: bool | None = None

    def __post_init__(self) -> None:
        if self.attempt < 1:
            raise ValueError(f'entered.attempt must be >= 1, got {self.attempt}')
        _require_unit_dir(self.unit_dir)

    @property
    def traced(self) -> bool:
        return self.untraced_reason is None

    def to_wire(self) -> dict[str, Any]:
        return {
            _RECORD_KEY: self.kind, 'test_unit': self.test_unit, 'class': self.unit_class.value,
            'attempt': self.attempt, 'limit_seconds': self.limit_seconds, 'unit_dir': self.unit_dir,
            'policy_key': self.policy_key,
            'untraced_reason': None if self.untraced_reason is None else self.untraced_reason.value,
            'started_ns': self.started_ns, 'pid': self.pid, 'cwd': self.cwd, 'unit_temp': self.unit_temp,
            'outputs': list(self.outputs), 'command_matched': self.command_matched,
        }

    @classmethod
    def from_wire(cls, fields: Mapping[str, object]) -> Entered:
        where = cls.kind
        untraced = optional_field(fields, 'untraced_reason', str, where)
        return cls(
            test_unit=_text(fields, 'test_unit', where),
            unit_class=TestUnitClass(_text(fields, 'class', where)),
            attempt=_integer(fields, 'attempt', where),
            limit_seconds=_optional_seconds(fields, 'limit_seconds', where),
            unit_dir=_text(fields, 'unit_dir', where),
            policy_key=_text(fields, 'policy_key', where),
            untraced_reason=None if untraced is None else UntracedReason(untraced),
            started_ns=_integer(fields, 'started_ns', where),
            pid=_integer(fields, 'pid', where),
            cwd=_text(fields, 'cwd', where),
            unit_temp=_text(fields, 'unit_temp', where),
            outputs=_texts(fields, 'outputs', where),
            command_matched=optional_field(fields, 'command_matched', bool, where),
        )


@dataclass(frozen=True)
class Ended:
    """How the unit in *unit_dir* ended: its exit code, or the signal that killed it; whether the
    client was stopped by a signal it passed on; the test's CPU (its rusage, the descendants it
    reaped included) and the wall time."""

    kind: ClassVar[str] = 'ended'
    keys: ClassVar[frozenset[str]] = frozenset({
        'unit_dir', 'exit_code', 'signal', 'stopped', 'cpu_seconds', 'wall_seconds',
    })

    unit_dir: str
    exit_code: int | None
    signal: int | None
    stopped: bool
    cpu_seconds: float
    wall_seconds: float

    def __post_init__(self) -> None:
        _require_unit_dir(self.unit_dir)
        _require_one_ending(f'ended {self.unit_dir}', self.exit_code, self.signal)

    def to_wire(self) -> dict[str, Any]:
        return {_RECORD_KEY: self.kind, 'unit_dir': self.unit_dir, 'exit_code': self.exit_code, 'signal': self.signal,
                'stopped': self.stopped, 'cpu_seconds': self.cpu_seconds, 'wall_seconds': self.wall_seconds}

    @classmethod
    def from_wire(cls, fields: Mapping[str, object]) -> Ended:
        where = cls.kind
        return cls(
            unit_dir=_text(fields, 'unit_dir', where),
            exit_code=_optional_integer(fields, 'exit_code', where),
            signal=_optional_integer(fields, 'signal', where),
            stopped=typed_field(fields, 'stopped', bool, where),
            cpu_seconds=_seconds(fields, 'cpu_seconds', where),
            wall_seconds=_seconds(fields, 'wall_seconds', where),
        )


@dataclass(frozen=True)
class Fault:
    """A fault of the cache's own, for the unit it concerns (None: before one was known), said for a reader."""

    kind: ClassVar[str] = 'fault'
    keys: ClassVar[frozenset[str]] = frozenset({'test_unit', 'reason'})

    test_unit: str | None
    reason: str

    def to_wire(self) -> dict[str, Any]:
        return {_RECORD_KEY: self.kind, 'test_unit': self.test_unit, 'reason': self.reason}

    @classmethod
    def from_wire(cls, fields: Mapping[str, object]) -> Fault:
        return cls(optional_field(fields, 'test_unit', str, cls.kind), typed_field(fields, 'reason', str, cls.kind))


@dataclass(frozen=True)
class Begun:
    """What ``begin`` handed on of a pass before it answered, by its document's name under BEGUN_DIR."""

    kind: ClassVar[str] = 'begun'
    keys: ClassVar[frozenset[str]] = frozenset({'document'})

    document: str

    def __post_init__(self) -> None:
        _require_plain_name('begun.document', self.document)

    def to_wire(self) -> dict[str, Any]:
        return {_RECORD_KEY: self.kind, 'document': self.document}

    @classmethod
    def from_wire(cls, fields: Mapping[str, object]) -> Begun:
        return cls(_text(fields, 'document', cls.kind))


@dataclass(frozen=True)
class Opened:
    """A pass ``open`` decided: the instant, its document's name under PASSES_DIR, and the absolute
    path of each program the pass built."""

    kind: ClassVar[str] = 'opened'
    keys: ClassVar[frozenset[str]] = frozenset({'at', 'pass_name', 'programs'})

    at: datetime
    pass_name: str
    programs: tuple[str, ...]

    def __post_init__(self) -> None:
        require_aware('opened.at', self.at)
        _require_plain_name('opened.pass_name', self.pass_name)
        relative = [program for program in self.programs if not program.startswith('/')]
        if relative:
            raise ValueError(f'opened.programs must be absolute paths, got {relative!r}')

    def to_wire(self) -> dict[str, Any]:
        return {_RECORD_KEY: self.kind, 'at': self.at.isoformat(), 'pass_name': self.pass_name,
                'programs': list(self.programs)}

    @classmethod
    def from_wire(cls, fields: Mapping[str, object]) -> Opened:
        at = datetime.fromisoformat(typed_field(fields, 'at', str, cls.kind))
        return cls(at, _text(fields, 'pass_name', cls.kind), _texts(fields, 'programs', cls.kind))


@dataclass(frozen=True)
class Replayed:
    """A unit the client replayed from its held recording instead of starting it: its id and class,
    which attempt, the instant (CLOCK_REALTIME_COARSE, ns), the client's pid, and the conf it ran
    under, whose checkout close asks the replayed recording's shared observations in."""

    kind: ClassVar[str] = 'replayed'
    keys: ClassVar[frozenset[str]] = frozenset({'test_unit', 'class', 'attempt', 'started_ns', 'pid', 'policy_key'})

    test_unit: str
    unit_class: TestUnitClass
    attempt: int
    started_ns: int
    pid: int
    policy_key: str

    def __post_init__(self) -> None:
        if self.attempt < 1:
            raise ValueError(f'replayed.attempt must be >= 1, got {self.attempt}')

    def to_wire(self) -> dict[str, Any]:
        return {_RECORD_KEY: self.kind, 'test_unit': self.test_unit, 'class': self.unit_class.value,
                'attempt': self.attempt, 'started_ns': self.started_ns, 'pid': self.pid,
                'policy_key': self.policy_key}

    @classmethod
    def from_wire(cls, fields: Mapping[str, object]) -> Replayed:
        where = cls.kind
        return cls(
            test_unit=_text(fields, 'test_unit', where),
            unit_class=TestUnitClass(_text(fields, 'class', where)),
            attempt=_integer(fields, 'attempt', where),
            started_ns=_integer(fields, 'started_ns', where),
            pid=_integer(fields, 'pid', where),
            policy_key=_text(fields, 'policy_key', where),
        )


#: What the kinds of the two later-run records start with, and no other kind does.
_LATER_RUN_KINDS: Final = 'later_run_'


@dataclass(frozen=True)
class LaterRunGranted:
    """A later run of the unit in *unit_dir*, which failed although its recording held (A8.6 The later
    runs), granted: its number from 1, how long it may take, and its own temporary directory. Its files
    are in later_run_directory."""

    kind: ClassVar[str] = f'{_LATER_RUN_KINDS}granted'
    keys: ClassVar[frozenset[str]] = frozenset({'unit_dir', 'number', 'limit_seconds', 'unit_temp'})

    unit_dir: str
    number: int
    limit_seconds: float
    unit_temp: str

    def __post_init__(self) -> None:
        _require_unit_dir(self.unit_dir)
        _require_later_run_number(self.kind, self.number)

    def to_wire(self) -> dict[str, Any]:
        return {_RECORD_KEY: self.kind, 'unit_dir': self.unit_dir, 'number': self.number,
                'limit_seconds': self.limit_seconds, 'unit_temp': self.unit_temp}

    @classmethod
    def from_wire(cls, fields: Mapping[str, object]) -> LaterRunGranted:
        where = cls.kind
        return cls(_text(fields, 'unit_dir', where), _integer(fields, 'number', where),
                   _seconds(fields, 'limit_seconds', where), _text(fields, 'unit_temp', where))


@dataclass(frozen=True)
class LaterRunEnded:
    """How the later run *number* of the unit in *unit_dir* ended: as Ended says it, *stopped* being a stop
    by the client, at the run's limit or for a signal the client was sent; and the wall time."""

    kind: ClassVar[str] = f'{_LATER_RUN_KINDS}ended'
    keys: ClassVar[frozenset[str]] = frozenset({
        'unit_dir', 'number', 'exit_code', 'signal', 'stopped', 'wall_seconds',
    })

    unit_dir: str
    number: int
    exit_code: int | None
    signal: int | None
    stopped: bool
    wall_seconds: float

    def __post_init__(self) -> None:
        _require_unit_dir(self.unit_dir)
        _require_later_run_number(self.kind, self.number)
        _require_one_ending(f'{self.kind} {self.unit_dir}', self.exit_code, self.signal)

    def to_wire(self) -> dict[str, Any]:
        return {_RECORD_KEY: self.kind, 'unit_dir': self.unit_dir, 'number': self.number,
                'exit_code': self.exit_code, 'signal': self.signal, 'stopped': self.stopped,
                'wall_seconds': self.wall_seconds}

    @classmethod
    def from_wire(cls, fields: Mapping[str, object]) -> LaterRunEnded:
        where = cls.kind
        return cls(
            unit_dir=_text(fields, 'unit_dir', where),
            number=_integer(fields, 'number', where),
            exit_code=_optional_integer(fields, 'exit_code', where),
            signal=_optional_integer(fields, 'signal', where),
            stopped=typed_field(fields, 'stopped', bool, where),
            wall_seconds=_seconds(fields, 'wall_seconds', where),
        )


LaterRun: TypeAlias = LaterRunGranted | LaterRunEnded
Record: TypeAlias = FirstUse | Preparing | Entered | Ended | Fault | Begun | Opened | Replayed | LaterRun
_KINDS: Final[Mapping[str, type[Record]]] = {
    record.kind: record
    for record in (
        FirstUse, Preparing, Entered, Ended, Fault, Begun, Opened, Replayed, LaterRunGranted, LaterRunEnded,
    )
}


def unit_directory(session_dir: Path, unit_dir: str) -> Path:
    """The directory of the unit journalled as *unit_dir*."""
    _require_unit_dir(unit_dir)
    return session_dir / UNITS_DIR / unit_dir


def later_run_directory(session_dir: Path, unit_dir: str, number: int) -> Path:
    """The directory of the later run *number* of the unit journalled as *unit_dir*, inside the unit's own."""
    return unit_directory(session_dir, unit_dir) / f'{LATER_RUN_PREFIX}{number}'


def collector_running(session_dir: Path) -> bool:
    """Whether a collector holds the session's collector lock now."""
    try:
        descriptor = os.open(session_dir / COLLECTOR_LOCK, os.O_RDONLY | os.O_CLOEXEC)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(descriptor)
    return False


def append(session_dir: Path, record: Record) -> None:
    """Appends *record* to the session's journal in one write."""
    line = json.dumps(record.to_wire(), separators=(',', ':'), ensure_ascii=False).encode() + _NEWLINE
    descriptor = os.open(session_dir / JOURNAL, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_CLOEXEC, 0o644)
    try:
        written = os.write(descriptor, line)
    finally:
        os.close(descriptor)
    if written != len(line):
        raise OSError(f'appended {written} of {len(line)} bytes to {session_dir / JOURNAL}')


@dataclass(frozen=True)
class JournalLine:
    """One complete journal line: the byte offset it starts at, and its record, or why it is none."""

    offset: int
    record: Record | JournalError


def read_lines(session_dir: Path, offset: int = 0) -> tuple[tuple[JournalLine, ...], int]:
    """Every complete line from byte *offset* on, and the offset after the last of them; a
    session with no journal yet has none."""
    try:
        with open(session_dir / JOURNAL, 'rb') as handle:
            handle.seek(offset)
            data = handle.read()
    except FileNotFoundError:
        return (), offset
    complete = data[:data.rfind(_NEWLINE) + 1]
    lines: list[JournalLine] = []
    at = offset
    for line in complete.splitlines(keepends=True):
        lines.append(JournalLine(at, _record(line, at, session_dir / JOURNAL)))
        at += len(line)
    return tuple(lines), offset + len(complete)


def ends_partway(session_dir: Path, offset: int) -> bool:
    """Whether the journal goes on past *offset*, where read_lines stopped: a partial last line."""
    try:
        return (session_dir / JOURNAL).stat().st_size > offset
    except FileNotFoundError:
        return False


def read_journal(session_dir: Path, offset: int = 0) -> tuple[tuple[Record, ...], int]:
    """Every complete record from byte *offset* on, and the offset after the last of them; the
    first line that is no record raises its JournalError."""
    lines, after = read_lines(session_dir, offset)
    records: list[Record] = []
    for line in lines:
        if isinstance(line.record, JournalError):
            raise line.record
        records.append(line.record)
    return tuple(records), after


def readable_records(session_dir: Path) -> tuple[Record, ...]:
    """Every record of the session's journal, in order; a line that is no record is passed over."""
    return tuple(line.record for line in read_lines(session_dir)[0] if not isinstance(line.record, JournalError))


def later_run_records(session_dir: Path) -> tuple[LaterRun, ...]:
    """The records of the session's later runs, in order; a line that is no record is passed over. Each
    failed unit asks for its runs one call at a time, and the journal of one pass can hold tens of
    thousands of units, so a line of another kind is never parsed."""
    path = session_dir / JOURNAL
    start = f'{{"{_RECORD_KEY}":"{_LATER_RUN_KINDS}'.encode()
    try:
        with open(path, 'rb') as handle:
            lines = [line for line in handle if line.startswith(start) and line.endswith(_NEWLINE)]
    except FileNotFoundError:
        return ()
    records = (_record(line, 0, path) for line in lines)
    return tuple(record for record in records if isinstance(record, (LaterRunGranted, LaterRunEnded)))


def units_without_end(records: Sequence[Record]) -> tuple[Entered, ...]:
    """Each unit entered and never ended: the mark a killed client leaves (R1)."""
    ended = {record.unit_dir for record in records if isinstance(record, Ended)}
    return tuple(record for record in records if isinstance(record, Entered) and record.unit_dir not in ended)


def units_given_up(records: Sequence[Record]) -> tuple[str, ...]:
    """Each unit whose every `run` was stopped while it waited for prepare (R1): named by a Preparing
    record, and by none of what comes of the wait, which is an Entered, a Replayed or a Fault."""
    came = {record.test_unit for record in records if isinstance(record, (Entered, Replayed, Fault))}
    waited = (record.test_unit for record in records if isinstance(record, Preparing))
    return tuple(dict.fromkeys(unit for unit in waited if unit not in came))


def units_entered_or_replayed(records: Sequence[Record]) -> frozenset[str]:
    """Each unit the client entered or replayed."""
    return frozenset(record.test_unit for record in records if isinstance(record, (Entered, Replayed)))


def units_fell_back(records: Sequence[Record]) -> tuple[str, ...]:
    """Each unit whose every `run` met a fault before the client entered or replayed it and so started the
    test itself, untraced (R1): named by a fault and by no Entered or Replayed record."""
    begun = units_entered_or_replayed(records)
    faulted = (record.test_unit for record in records if isinstance(record, Fault) and record.test_unit is not None)
    return tuple(dict.fromkeys(unit for unit in faulted if unit not in begun))


def units_started(records: Sequence[Record]) -> frozenset[str]:
    """Each unit that has its result from a `run` of this session: entered, replayed or fallen back."""
    return units_entered_or_replayed(records) | frozenset(units_fell_back(records))


def _record(line: bytes, offset: int, path: Path) -> Record | JournalError:
    try:
        raw = json.loads(line)
        kind = raw.get(_RECORD_KEY) if isinstance(raw, dict) else None
        record = _KINDS.get(kind) if isinstance(kind, str) else None
        if record is None:
            raise ValueError(f'no record kind {kind!r}; the kinds are {sorted(_KINDS)}')
        fields = {name: value for name, value in raw.items() if name != _RECORD_KEY}
        return record.from_wire(wire_fields(fields, record.keys, record.kind))
    except (TypeError, ValueError, KeyError) as exc:
        return JournalError(f'{path} at byte {offset}: {exc}')


def _require_unit_dir(unit_dir: str) -> None:
    _require_plain_name('unit_dir', unit_dir)


def _require_later_run_number(what: str, number: int) -> None:
    if number < 1:
        raise ValueError(f'{what}.number must be >= 1, got {number}')


def _require_one_ending(what: str, exit_code: int | None, signal: int | None) -> None:
    if (exit_code is None) == (signal is None):
        raise ValueError(f'{what}: exactly one of exit_code and signal, got {exit_code} and {signal}')


def _require_plain_name(what: str, name: str) -> None:
    if name in ('', '.', '..') or '/' in name or '\0' in name:
        raise ValueError(f'{what} must be one plain name, got {name!r}')


def _text(fields: Mapping[str, object], name: str, where: str) -> str:
    value = typed_field(fields, name, str, where)
    if not value:
        raise ValueError(f'{where}.{name} is empty')
    return value


def _texts(fields: Mapping[str, object], name: str, where: str) -> tuple[str, ...]:
    values = typed_field(fields, name, list, where)
    if not all(isinstance(value, str) and value for value in values):
        raise TypeError(f'{where}.{name} must be a list of non-empty strings, got {values!r}')
    return tuple(values)


def _integer(fields: Mapping[str, object], name: str, where: str) -> int:
    return typed_field(fields, name, int, where)


def _optional_integer(fields: Mapping[str, object], name: str, where: str) -> int | None:
    return None if fields[name] is None else _integer(fields, name, where)


def _seconds(fields: Mapping[str, object], name: str, where: str) -> float:
    value = fields[name]
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
        raise TypeError(f'{where}.{name} must be seconds >= 0, got {value!r}')
    return float(value)


def _optional_seconds(fields: Mapping[str, object], name: str, where: str) -> float | None:
    return None if fields[name] is None else _seconds(fields, name, where)
