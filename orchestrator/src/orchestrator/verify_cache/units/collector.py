"""The test-unit collector: each ended unit's files turned into a CollectedUnit, with R3's verdict on
whether it can be recorded (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf B).

This module is the one definition of the files df_verify_units_client.c writes into a unit's
directory, besides the journal: the canonical command file (tagged_fields.py's framing; render_command
and read_command), the --output copies, and the untraced mark. The tracer CPU line is the shim's,
read by df_child_trace.read_tracer_cpu. A collected unit is kept as <unit_dir>/collected.json; leaf
C2 builds the session report from those documents.

The collector's life: ``df_verify_units.py collect`` serves one session, detached, holding an flock
on collector.lock for its life (a dead collector releases it). drain answers C1's begin through
the drain request and done files, or collects in-process while the lock is free; stop, for close,
ends the serving collector and sweeps once more. A serving collector ends by itself, recording
SessionEnding.ABANDONED, when no live process carries the session id journalled at first use or
the session's stop_at has passed.
"""
from __future__ import annotations

import fcntl
import json
import os
import shutil
import subprocess
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path, PurePosixPath
from types import MappingProxyType
from typing import Any, Final

from df_access_classes import TrackedTree, tracked_tree_from_ls_files
from df_child_trace import FINAL_WAIT_SECONDS as DEFAULT_FINAL_WAIT_SECONDS
from df_child_trace import lock_released, read_tracer_cpu
from df_child_trace_writes import read_unit_trace

from orchestrator.verify_cache.instants import utc_now
from orchestrator.verify_cache.units import journal, tagged_fields
from orchestrator.verify_cache.units.client_setup import read_client_conf
from orchestrator.verify_cache.units.documents import (
    NotRecordedReason,
    Observation,
    ProcessStart,
    RecordedOutput,
    Session,
    SessionEnding,
    TestUnitClass,
    TestUnitCommand,
    TestUnitEnding,
    load_policy,
    load_session,
)
from orchestrator.verify_cache.units.observations import (
    Asker,
    Live,
    UnitContext,
    UnitWrite,
    observe,
)
from orchestrator.verify_cache.wire import optional_field, typed_field, wire_fields

#: What the client writes in the command file for the unit's own temporary directory.
UNIT_TEMP_PLACEHOLDER: Final = '@DF_UNIT_TEMP@'
COMMAND_VERSION: Final = b'df-verify-units-command/1\n'
_ARG, _ENV, _CPUS, _CPU, _LIMIT = 'arg', 'env', 'cpus', 'cpu', 'limit'
_COMMAND_ARITY: Final = {_ARG: 1, _ENV: 2, _CPUS: 1, _CPU: 1, _LIMIT: 3}
_UNLIMITED: Final = b'unlimited'
_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_UNTRACED: Final = MappingProxyType({
    journal.UntracedReason.LATER_ATTEMPT: NotRecordedReason.LATER_ATTEMPT,
    journal.UntracedReason.RETRY: NotRecordedReason.RETRY,
    journal.UntracedReason.NEVER_TRACE: NotRecordedReason.NEVER_TRACE,
    journal.UntracedReason.NO_TRACER: NotRecordedReason.UNTRACED,
})
#: Every fault reading a unit's own files: it costs that unit's recording, never the collector.
_UNIT_FAULTS: Final = (OSError, ValueError, TypeError, LookupError)


def output_placeholder(index: int) -> str:
    """What the client writes in the command file for the *index*-th --output path, from 1."""
    return f'@DF_OUTPUT_{index}@'


@dataclass(frozen=True)
class Checkout:
    """The checkout a policy names, as observe sees it: its root, the git store it shares, what it
    tracks and in which object format, the policy's ignore rows and the checkout's second roots."""

    root: PurePosixPath
    git_common_dir: PurePosixPath
    tree: TrackedTree
    object_format: str
    ignore: tuple[str, ...]
    second_roots: tuple[PurePosixPath, ...]


@dataclass(frozen=True)
class CollectedUnit:
    """One unit as the collector read it: who it was, how it ended, its CPU and the tracer's, the
    command and outputs a recording would keep, what it observed and wrote and what made it live,
    and every reason it cannot be recorded (FAULT with *fault* saying what could not be read)."""

    test_unit: str
    unit_class: TestUnitClass
    unit_dir: str
    attempt: int
    ended: TestUnitEnding
    exit_code: int | None
    signal: int | None
    started_at: datetime
    wall_seconds: float
    cpu_seconds: float
    tracer_cpu_seconds: float | None
    command: TestUnitCommand | None
    outputs: tuple[RecordedOutput, ...]
    observations: tuple[Observation, ...]
    writes: tuple[UnitWrite, ...]
    live: tuple[Live, ...]
    reasons: frozenset[NotRecordedReason]
    fault: str | None

    @property
    def recorded(self) -> bool:
        return not self.reasons

    def to_wire(self) -> dict[str, Any]:
        return {
            'test_unit': self.test_unit, 'class': self.unit_class.value, 'unit_dir': self.unit_dir,
            'attempt': self.attempt, 'ended': self.ended.value, 'exit_code': self.exit_code, 'signal': self.signal,
            'started_at': self.started_at.isoformat(), 'wall_seconds': self.wall_seconds,
            'cpu_seconds': self.cpu_seconds, 'tracer_cpu_seconds': self.tracer_cpu_seconds,
            'command': None if self.command is None else self.command.to_wire(),
            'outputs': [output.to_wire() for output in self.outputs],
            'observations': [observation.to_wire() for observation in self.observations],
            'writes': [write.to_wire() for write in self.writes],
            'live': [item.to_wire() for item in self.live],
            'reasons': sorted(reason.value for reason in self.reasons), 'fault': self.fault,
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'collected') -> CollectedUnit:
        fields = wire_fields(raw, _COLLECTED_KEYS, where)

        def items(name: str) -> list[object]:
            return typed_field(fields, name, list, where)

        command = optional_field(fields, 'command', dict, where)
        tracer_cpu = fields['tracer_cpu_seconds']
        return cls(
            test_unit=typed_field(fields, 'test_unit', str, where),
            unit_class=TestUnitClass(typed_field(fields, 'class', str, where)),
            unit_dir=typed_field(fields, 'unit_dir', str, where),
            attempt=typed_field(fields, 'attempt', int, where),
            ended=TestUnitEnding(typed_field(fields, 'ended', str, where)),
            exit_code=optional_field(fields, 'exit_code', int, where),
            signal=optional_field(fields, 'signal', int, where),
            started_at=datetime.fromisoformat(typed_field(fields, 'started_at', str, where)),
            wall_seconds=_seconds(fields['wall_seconds'], f'{where}.wall_seconds'),
            cpu_seconds=_seconds(fields['cpu_seconds'], f'{where}.cpu_seconds'),
            tracer_cpu_seconds=None if tracer_cpu is None else _seconds(tracer_cpu, f'{where}.tracer_cpu_seconds'),
            command=None if command is None else TestUnitCommand.from_wire(command, f'{where}.command'),
            outputs=tuple(RecordedOutput.from_wire(item, f'{where}.outputs') for item in items('outputs')),
            observations=tuple(Observation.from_wire(item, f'{where}.observations') for item in items('observations')),
            writes=tuple(UnitWrite.from_wire(item, f'{where}.writes') for item in items('writes')),
            live=tuple(Live.from_wire(item, f'{where}.live') for item in items('live')),
            reasons=frozenset(NotRecordedReason(_text(item, f'{where}.reasons')) for item in items('reasons')),
            fault=optional_field(fields, 'fault', str, where),
        )


_COLLECTED_KEYS: Final = frozenset({
    'test_unit', 'class', 'unit_dir', 'attempt', 'ended', 'exit_code', 'signal', 'started_at', 'wall_seconds',
    'cpu_seconds', 'tracer_cpu_seconds', 'command', 'outputs', 'observations', 'writes', 'live', 'reasons', 'fault',
})


def collect_unit(
    session_dir: Path, entered: journal.Entered, ended: journal.Ended, session: Session, checkout: Checkout,
    asker: Asker,
) -> CollectedUnit:
    """The unit *entered* and *ended* journal, read from its directory now. Its trace counts only
    when final: its lock released and every pid in it ended. Any fault reading the unit's own files
    gives FAULT, and nothing else is read."""
    directory = journal.unit_directory(session_dir, entered.unit_dir)
    run = _run_reasons(entered, ended, session)
    try:
        command = read_command((directory / journal.COMMAND).read_bytes())
        outputs = _outputs(directory, entered.outputs)
        traced = _traced(directory, entered, checkout, asker)
    except _UNIT_FAULTS as exc:
        return _faulted(entered, ended, session, f'{type(exc).__name__}: {exc}')
    return _collected(entered, ended, command, outputs, replace(traced, reasons=traced.reasons | run), None)


def _faulted(entered: journal.Entered, ended: journal.Ended, session: Session, fault: str) -> CollectedUnit:
    reasons = _run_reasons(entered, ended, session) | {NotRecordedReason.FAULT}
    return _collected(entered, ended, None, (), _Traced(None, (), (), (), reasons), fault)


def dump_collected(session_dir: Path, collected: CollectedUnit) -> None:
    """Keeps *collected* in its unit's directory, renamed into place whole."""
    target = journal.unit_directory(session_dir, collected.unit_dir) / journal.COLLECTED
    temporary = target.with_name(f'.{target.name}.{os.getpid()}')
    temporary.write_text(json.dumps(collected.to_wire(), sort_keys=True))
    os.replace(temporary, target)


def load_collected(session_dir: Path) -> tuple[CollectedUnit, ...]:
    """Every unit of the session collected so far, by start and directory name."""
    units = session_dir / journal.UNITS_DIR
    documents = sorted(units.glob(f'*/{journal.COLLECTED}')) if units.is_dir() else []
    collected = (CollectedUnit.from_wire(json.loads(path.read_text()), str(path)) for path in documents)
    return tuple(sorted(collected, key=lambda unit: (unit.started_at, unit.unit_dir)))


def render_command(command: TestUnitCommand) -> bytes:
    """The canonical command file: argv, the environment sorted by name, the processor count, the
    affinity and the limits sorted by name, an unlimited bound as 'unlimited'."""
    start = command.start
    fields: list[tuple[str, Sequence[bytes]]] = [
        *((_ARG, [os.fsencode(arg)]) for arg in command.argv),
        *((_ENV, [name.encode(), os.fsencode(value)]) for name, value in sorted(start.env.items())),
        (_CPUS, [str(start.cpus).encode()]),
        *((_CPU, [str(cpu).encode()]) for cpu in start.affinity),
        *((_LIMIT, [name.encode(), _bound(soft), _bound(hard)]) for name, (soft, hard) in sorted(start.limits.items())),
    ]
    return tagged_fields.encode(COMMAND_VERSION, fields)


def read_command(data: bytes) -> TestUnitCommand:
    """The command a command file holds; tagged_fields.FieldsError or ValueError when it is not one."""
    argv: list[str] = []
    env: dict[str, str] = {}
    cpus: list[int] = []
    affinity: list[int] = []
    limits: dict[str, tuple[int | None, int | None]] = {}
    for tag, values in tagged_fields.decode(data, COMMAND_VERSION, _COMMAND_ARITY, 'the command file'):
        if tag == _ARG:
            argv.append(os.fsdecode(values[0]))
        elif tag == _ENV:
            env[values[0].decode()] = os.fsdecode(values[1])
        elif tag == _CPUS:
            cpus.append(int(values[0]))
        elif tag == _CPU:
            affinity.append(int(values[0]))
        else:
            limits[values[0].decode()] = (_read_bound(values[1]), _read_bound(values[2]))
    if len(cpus) != 1:
        raise tagged_fields.FieldsError(f'the command file names the processor count {len(cpus)} times')
    return TestUnitCommand(
        tuple(argv), ProcessStart(MappingProxyType(env), cpus[0], tuple(affinity), MappingProxyType(limits)),
    )


@dataclass(frozen=True)
class _Traced:
    """What the unit's trace, or its absence, gives a collected unit."""

    tracer_cpu_seconds: float | None
    observations: tuple[Observation, ...]
    writes: tuple[UnitWrite, ...]
    live: tuple[Live, ...]
    reasons: frozenset[NotRecordedReason]


def _traced(directory: Path, entered: journal.Entered, checkout: Checkout, asker: Asker) -> _Traced:
    if entered.untraced_reason is not None:
        return _Traced(None, (), (), (), frozenset({_UNTRACED[entered.untraced_reason]}))
    if (directory / journal.UNTRACED_MARK).exists():
        return _Traced(None, (), (), (), frozenset({NotRecordedReason.UNTRACED}))
    tracer_cpu = read_tracer_cpu(directory / journal.TRACER_CPU)
    if not lock_released(directory / journal.TRACE_LOCK):
        return _Traced(tracer_cpu, (), (), (), frozenset({NotRecordedReason.INCOMPLETE}))
    trace = read_unit_trace((directory / journal.TRACE).read_bytes(), PurePosixPath(entered.cwd))
    context = UnitContext(
        root=checkout.root, git_common_dir=checkout.git_common_dir, tree=checkout.tree,
        unit_temp=PurePosixPath(entered.unit_temp), started_ns=entered.started_ns,
        outputs=frozenset(PurePosixPath(output) for output in entered.outputs), ignore=checkout.ignore,
        second_roots=checkout.second_roots,
    )
    observed = observe(trace, context, asker)
    final = bool(trace.pids) and trace.pids <= trace.ended
    reasons = observed.reasons if final else observed.reasons | {NotRecordedReason.INCOMPLETE}
    return _Traced(tracer_cpu, observed.observations, observed.writes, observed.live, reasons)


def _run_reasons(entered: journal.Entered, ended: journal.Ended, session: Session) -> frozenset[NotRecordedReason]:
    """R3's reasons that need no trace: how the run ended, its attempt and the session's retry."""
    reasons: set[NotRecordedReason] = set()
    if ended.stopped:
        reasons.add(NotRecordedReason.INCOMPLETE)
    elif ended.exit_code != 0:
        reasons.add(NotRecordedReason.FAILED)
    if entered.attempt > 1:
        reasons.add(NotRecordedReason.LATER_ATTEMPT)
    if session.retry:
        reasons.add(NotRecordedReason.RETRY)
    return frozenset(reasons)


def _collected(
    entered: journal.Entered, ended: journal.Ended, command: TestUnitCommand | None,
    outputs: tuple[RecordedOutput, ...], traced: _Traced, fault: str | None,
) -> CollectedUnit:
    return CollectedUnit(
        test_unit=entered.test_unit, unit_class=entered.unit_class, unit_dir=entered.unit_dir,
        attempt=entered.attempt, ended=_ending(ended), exit_code=ended.exit_code, signal=ended.signal,
        started_at=_EPOCH + timedelta(microseconds=entered.started_ns // 1000), wall_seconds=ended.wall_seconds,
        cpu_seconds=ended.cpu_seconds, tracer_cpu_seconds=traced.tracer_cpu_seconds, command=command,
        outputs=outputs, observations=traced.observations, writes=traced.writes, live=traced.live,
        reasons=traced.reasons, fault=fault,
    )


def _ending(ended: journal.Ended) -> TestUnitEnding:
    if ended.stopped:
        return TestUnitEnding.STOPPED
    return TestUnitEnding.PASSED if ended.exit_code == 0 else TestUnitEnding.FAILED


def _outputs(directory: Path, paths: Iterable[str]) -> tuple[RecordedOutput, ...]:
    """The copy of each --output the unit wrote; one it never wrote has no copy and is not recorded."""
    copies = ((index, directory / journal.OUTPUTS_DIR / str(index)) for index, _ in enumerate(paths, start=1))
    return tuple(RecordedOutput(output_placeholder(index), copy.read_bytes()) for index, copy in copies if copy.exists())


def _bound(value: int | None) -> bytes:
    return _UNLIMITED if value is None else str(value).encode()


def _read_bound(value: bytes) -> int | None:
    return None if value == _UNLIMITED else int(value)


def _seconds(value: object, where: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
        raise TypeError(f'{where} must be seconds >= 0, got {value!r}')
    return float(value)


def _text(value: object, where: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f'{where} must hold strings, got {value!r}')
    return value


# --- the collector's life ----------------------------------------------------------------------------

#: How often a serving collector sweeps, and a drain or stop looks again.
POLL_SECONDS: Final = 0.05
#: How long after a unit's end, as the collector first saw it, its tracer may keep its lock.
FINAL_WAIT_SECONDS: Final = DEFAULT_FINAL_WAIT_SECONDS
_LOCK_ATTEMPTS: Final = 20
_LOCK_RETRY_SECONDS: Final = 0.005
_ENDING_KEY: Final = 'ending'
_CHECKOUT_FAULTS: Final = (OSError, ValueError, subprocess.SubprocessError)


class Served(StrEnum):
    """How serve() returned: another collector held the lock, it was told to stop, or it ended by itself."""

    HELD = 'held'
    STOPPED = 'stopped'
    ABANDONED = 'abandoned'


@dataclass(frozen=True)
class Swept:
    """One sweep: the units it collected, and the ended units whose trace it is still waiting for."""

    collected: int
    pending: int


@dataclass(frozen=True)
class Drained:
    """Every unit that ended before the call is collected."""


@dataclass(frozen=True)
class Late:
    """The deadline passed first, and why."""

    reason: str


def _pause(seconds: float) -> None:
    threading.Event().wait(seconds)


def session_alive(sid: int) -> bool:
    """Whether any process on this host is in session *sid* (field 6 of /proc/<pid>/stat)."""
    wanted = str(sid)
    for entry in os.scandir('/proc'):
        if not entry.name.isdigit():
            continue
        try:
            text = Path(entry.path, 'stat').read_text()
        except OSError:
            continue
        after_name = text[text.rfind(')') + 2:].split()
        if len(after_name) > 3 and after_name[3] == wanted:
            return True
    return False


def checkout_from_conf(session_dir: Path, policy_key: str) -> Checkout:
    """The checkout a session's conf for *policy_key* names, as git sees it now."""
    conf = read_client_conf(session_dir / journal.CLIENT_DIR / policy_key)
    policy = load_policy(conf.policy.decode())
    root = Path(conf.root)
    return Checkout(
        root=PurePosixPath(root),
        git_common_dir=PurePosixPath(_git(root, 'rev-parse', '--path-format=absolute', '--git-common-dir').strip()),
        tree=tracked_tree_from_ls_files(_git(root, 'ls-files', '-s', '-z')),
        object_format=_git(root, 'rev-parse', '--show-object-format').strip(),
        ignore=tuple(row.path for row in policy.ignore),
        second_roots=tuple(PurePosixPath(second) for second in conf.second_roots),
    )


def _git(root: Path, *arguments: str) -> str:
    return subprocess.run(['git', '-C', str(root), *arguments], capture_output=True, text=True, check=True).stdout


@dataclass(frozen=True)
class Seams:
    """What a collector asks of the world: a monotonic clock and a pause on it, whether a session
    id is alive, the wall clock, and the checkout a session's policy names."""

    clock: Callable[[], float] = time.monotonic
    pause: Callable[[float], None] = _pause
    alive: Callable[[int], bool] = session_alive
    now: Callable[[], datetime] = utc_now
    checkout_of: Callable[[Path, str], Checkout] = checkout_from_conf


REAL_SEAMS: Final = Seams()


class Collector:
    """One session's collector: it reads the journal as it grows and collects each ended unit once
    its trace is final, keeping each policy's checkout and each object format's asker for its life."""

    def __init__(self, session_dir: Path, seams: Seams = REAL_SEAMS) -> None:
        self._session_dir = session_dir
        self._seams = seams
        self._session = load_session((session_dir / journal.SESSION_FILE).read_bytes())
        self._offset = 0
        self._entered: dict[str, journal.Entered] = {}
        self._ended: dict[str, journal.Ended] = {}
        self._first_use: journal.FirstUse | None = None
        self._first_seen: dict[str, float] = {}
        self._done: set[str] = set()
        self._checkouts: dict[str, Checkout | str] = {}
        self._askers: dict[str, Asker] = {}

    @property
    def offset(self) -> int:
        """The journal offset this collector has read to."""
        return self._offset

    def sweep(self) -> Swept:
        """Collects every ended unit whose trace is final, or whose tracer kept its lock
        FINAL_WAIT_SECONDS past the end; then deletes its trace and its temporary directory."""
        self._read()
        collected = pending = 0
        for unit_dir, ended in self._ended.items():
            entered = self._entered.get(unit_dir)
            if unit_dir in self._done or entered is None:
                continue
            directory = journal.unit_directory(self._session_dir, unit_dir)
            if (directory / journal.COLLECTED).exists():
                self._done.add(unit_dir)
                continue
            if self._waiting(entered, directory):
                pending += 1
                continue
            dump_collected(self._session_dir, self._collect(entered, ended))
            _clear(directory, entered)
            self._done.add(unit_dir)
            collected += 1
        return Swept(collected, pending)

    def serve(self) -> Served:
        """Holds collector.lock and sweeps until told to stop, or until the session's process tree
        is gone or its stop_at has passed, which it records as ABANDONED; returns HELD at once while
        another collector holds the lock."""
        descriptor = os.open(self._session_dir / journal.COLLECTOR_LOCK, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            if not self._lock(descriptor):
                return Served.HELD
            while not (self._session_dir / journal.COLLECTOR_STOP).exists():
                swept = self.sweep()
                if swept.pending == 0:
                    _answer_drain(self._session_dir, self._offset)
                if self._abandoned():
                    _write_whole(self._session_dir / journal.COLLECTOR_STATE,
                                 json.dumps({_ENDING_KEY: SessionEnding.ABANDONED.value}))
                    return Served.ABANDONED
                self._seams.pause(POLL_SECONDS)
            return Served.STOPPED
        finally:
            os.close(descriptor)

    def _read(self) -> None:
        records, self._offset = journal.read_journal(self._session_dir, self._offset)
        for record in records:
            if isinstance(record, journal.Entered):
                self._entered[record.unit_dir] = record
            elif isinstance(record, journal.Ended):
                self._ended[record.unit_dir] = record
            elif isinstance(record, journal.FirstUse) and self._first_use is None:
                self._first_use = record

    def _waiting(self, entered: journal.Entered, directory: Path) -> bool:
        first_seen = self._first_seen.setdefault(entered.unit_dir, self._seams.clock())
        tracing = entered.traced and not (directory / journal.UNTRACED_MARK).exists()
        return (tracing and not lock_released(directory / journal.TRACE_LOCK)
                and self._seams.clock() - first_seen < FINAL_WAIT_SECONDS)

    def _collect(self, entered: journal.Entered, ended: journal.Ended) -> CollectedUnit:
        checkout = self._checkouts.get(entered.policy_key)
        if checkout is None:
            try:
                checkout = self._seams.checkout_of(self._session_dir, entered.policy_key)
            except _CHECKOUT_FAULTS as exc:
                checkout = f'the checkout of policy {entered.policy_key}: {type(exc).__name__}: {exc}'
            self._checkouts[entered.policy_key] = checkout
        if isinstance(checkout, str):
            return _faulted(entered, ended, self._session, checkout)
        asker = self._askers.setdefault(checkout.object_format, Asker(object_format=checkout.object_format))
        return collect_unit(self._session_dir, entered, ended, self._session, checkout, asker)

    def _lock(self, descriptor: int) -> bool:
        """Takes the lock, retrying briefly, since a drain or prepare may probe it for a moment."""
        for _ in range(_LOCK_ATTEMPTS):
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                self._seams.pause(_LOCK_RETRY_SECONDS)
            else:
                return True
        return False

    def _abandoned(self) -> bool:
        if self._seams.now() >= self._session.stop_at:
            return True
        return self._first_use is not None and not self._seams.alive(self._first_use.sid)


def drain(session_dir: Path, deadline: float, seams: Seams = REAL_SEAMS) -> Drained | Late:
    """Returns once every unit that ended before the call is collected: by the serving collector,
    through the drain request and done files, or in-process while no collector holds the lock.
    *deadline* is on *seams*.clock."""
    _, offset = journal.read_journal(session_dir)
    requested = False
    while True:
        with _lock_if_free(session_dir) as free:
            if free:
                return _settle(Collector(session_dir, seams), deadline, seams)
        if not requested:
            _write_whole(session_dir / journal.DRAIN_REQUEST, str(offset))
            requested = True
        if _drained_to(session_dir) >= offset:
            return Drained()
        if seams.clock() >= deadline:
            return Late(f'the collector has not drained the journal to byte {offset}')
        seams.pause(POLL_SECONDS)


def stop(session_dir: Path, deadline: float, seams: Seams = REAL_SEAMS) -> Drained | Late:
    """Tells the serving collector to stop, waits for its lock, then sweeps in-process for what
    ended after its last sweep."""
    (session_dir / journal.COLLECTOR_STOP).touch()
    while True:
        with _lock_if_free(session_dir) as free:
            if free:
                return _settle(Collector(session_dir, seams), deadline, seams)
        if seams.clock() >= deadline:
            return Late('the collector did not stop before the deadline')
        seams.pause(POLL_SECONDS)


def read_ending(session_dir: Path) -> SessionEnding | None:
    """How the collector ended the session by itself, if it did."""
    try:
        state = json.loads((session_dir / journal.COLLECTOR_STATE).read_text())
    except FileNotFoundError:
        return None
    return SessionEnding(state[_ENDING_KEY])


def _settle(collector: Collector, deadline: float, seams: Seams) -> Drained | Late:
    while True:
        swept = collector.sweep()
        if swept.pending == 0:
            return Drained()
        if seams.clock() >= deadline:
            return Late(f'{swept.pending} ended units still had no final trace')
        seams.pause(POLL_SECONDS)


@contextmanager
def _lock_if_free(session_dir: Path) -> Iterator[bool]:
    """Holds collector.lock for the block when nobody else does, and says whether it does."""
    descriptor = os.open(session_dir / journal.COLLECTOR_LOCK, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True
    finally:
        os.close(descriptor)


def _answer_drain(session_dir: Path, offset: int) -> None:
    try:
        requested = int((session_dir / journal.DRAIN_REQUEST).read_text())
    except FileNotFoundError:
        return
    if offset >= requested and _drained_to(session_dir) < offset:
        _write_whole(session_dir / journal.DRAIN_DONE, str(offset))


def _drained_to(session_dir: Path) -> int:
    try:
        return int((session_dir / journal.DRAIN_DONE).read_text())
    except FileNotFoundError:
        return -1


def _write_whole(target: Path, text: str) -> None:
    temporary = target.with_name(f'.{target.name}.{os.getpid()}.{threading.get_ident()}')
    temporary.write_text(text)
    os.replace(temporary, target)


def _clear(directory: Path, entered: journal.Entered) -> None:
    """Deletes a collected unit's trace and its own temporary directory, which the client named
    with UNIT_TEMP_PREFIX; the collected document and the output copies stay."""
    (directory / journal.TRACE).unlink(missing_ok=True)
    temporary = Path(entered.unit_temp)
    if temporary.is_absolute() and temporary.name.startswith(journal.UNIT_TEMP_PREFIX):
        shutil.rmtree(temporary, ignore_errors=True)
