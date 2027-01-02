"""The test-unit collector: each ended unit's files turned into a CollectedUnit, with R3's verdict on
whether it can be recorded (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf B).

This module is the one definition of the files df_verify_units_client.c writes into a unit's
directory, besides the journal: the canonical command file (tagged_fields.py's framing; render_command
and read_command), the --output copies, and the untraced mark. In the command file the client writes
the unit's temporary directory, each --output path and the checkout as placeholders. A value (an
argv element, the start directory, an environment value) that is the checkout's root or a second
root, or lies beneath one, is written as CHECKOUT_PLACEHOLDER plus the rest, so one command compares
equal in every checkout. The tracer CPU line is the shim's,
read by df_child_trace.read_tracer_cpu. A collected unit is kept as <unit_dir>/collected.json, which names
what it observed by digest, since most units of one binary observe the same; leaf C2 builds the
session report from those documents.

The collector's life: ``df_verify_units.py collect`` serves one session, detached, holding an flock
on collector.lock for its life (a dead collector releases it). drain answers C1's begin through
the drain request and done files, or collects in-process while the lock is free; either way it
returns once every unit whose end the journal held at the call is collected, whatever ended
since. stop, for close, tells the serving collector to stop, which then gives up its lock after the
unit in hand, and sweeps until the same holds. A journal line that is no record is skipped; close
prints it. A serving collector ends by itself, recording SessionEnding.ABANDONED, when no live
process carries the session id journalled at first use (asked every ALIVE_CHECK_SECONDS), the
session's stop_at has passed, or its directory is gone.

A collected unit's trace is deleted, except that of a unit that failed with the command of a
recording it held: a divergence rests on it (A8.5), and it stays while the session directory does.

A session's end, by stop, by a collector that ends by itself, or by delete_unit_temps when the
collector was killed with the command, deletes the temporary directories of the units nobody
collected, since nothing observes them and only the units ran in them. Their traces stay with the
session directory, as evidence of why they were not read. A later run of a failed unit
(later_runs.py) is not collected; its temporary directory is deleted once it ended, and at the
session's end when it never did.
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
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path, PurePosixPath
from types import MappingProxyType
from typing import Any, Final

from df_access_classes import tracked_tree_from_ls_files
from df_child_trace import FINAL_WAIT_SECONDS as DEFAULT_FINAL_WAIT_SECONDS
from df_child_trace import lock_released, read_given, read_tracer_cpu
from df_child_trace_writes import read_unit_trace
from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.instants import utc_now
from orchestrator.verify_cache.units import journal, tagged_fields
from orchestrator.verify_cache.units.client_setup import read_client_conf
from orchestrator.verify_cache.units.documents import (
    DocumentError,
    NotRecordedReason,
    Session,
    SessionEnding,
    TestUnitClass,
    TestUnitEnding,
    load_policy,
    load_session,
    loaded,
)
from orchestrator.verify_cache.units.observations import (
    Asker,
    Checkout,
    Live,
    Moment,
    UnitContext,
    UnitWrite,
    new_asker,
    observe,
)
from orchestrator.verify_cache.units.parts import (
    ObservationSet,
    ProcessStart,
    RecordedOutput,
    TestUnitCommand,
)
from orchestrator.verify_cache.wire import optional_field, typed_field, wire_fields

#: What the client writes in the command file for the unit's own temporary directory.
UNIT_TEMP_PLACEHOLDER: Final = '@DF_UNIT_TEMP@'
#: What it writes for the n-th --output path, from 1: the prefix, n in decimal, then the suffix.
OUTPUT_PLACEHOLDER_PREFIX: Final = '@DF_OUTPUT_'
OUTPUT_PLACEHOLDER_SUFFIX: Final = '@'
#: What it writes for the checkout's root, or a second root, at the start of a value.
CHECKOUT_PLACEHOLDER: Final = '@DF_CHECKOUT@'
COMMAND_VERSION: Final = b'df-verify-units-command/1\n'
_ARG, _CWD, _ENV, _CPUS, _CPU, _LIMIT = 'arg', 'cwd', 'env', 'cpus', 'cpu', 'limit'
_COMMAND_ARITY: Final = {_ARG: 1, _CWD: 1, _ENV: 2, _CPUS: 1, _CPU: 1, _LIMIT: 3}
_UNLIMITED: Final = b'unlimited'
_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_UNTRACED: Final = MappingProxyType({
    journal.UntracedReason.CLASS_OFF: NotRecordedReason.CLASS_OFF,
    journal.UntracedReason.LATER_ATTEMPT: NotRecordedReason.LATER_ATTEMPT,
    journal.UntracedReason.RETRY: NotRecordedReason.RETRY,
    journal.UntracedReason.CANARY_FAILED: NotRecordedReason.CANARY_FAILED,
    journal.UntracedReason.NEVER_TRACE: NotRecordedReason.NEVER_TRACE,
    journal.UntracedReason.OFFLINE: NotRecordedReason.OFFLINE,
    journal.UntracedReason.NO_TRACER: NotRecordedReason.UNTRACED,
})
#: Every fault reading a unit's own files: it costs that unit's recording, never the collector.
_UNIT_FAULTS: Final = (OSError, ValueError)


def output_placeholder(index: int) -> str:
    """What the client writes in the command file for the *index*-th --output path, from 1."""
    return f'{OUTPUT_PLACEHOLDER_PREFIX}{index}{OUTPUT_PLACEHOLDER_SUFFIX}'


def output_index(placeholder: str) -> int:
    """The index *placeholder* is output_placeholder of; ValueError when it is none."""
    digits = placeholder.removeprefix(OUTPUT_PLACEHOLDER_PREFIX).removesuffix(OUTPUT_PLACEHOLDER_SUFFIX)
    if not (digits.isascii() and digits.isdigit()) or output_placeholder(int(digits)) != placeholder:
        raise ValueError(f'{placeholder!r} is no output placeholder')
    return int(digits)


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
    observations: ObservationSet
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
            'observations': self.observations.digest,
            'writes': [write.to_wire() for write in self.writes],
            'live': [item.to_wire() for item in self.live],
            'reasons': sorted(reason.value for reason in self.reasons), 'fault': self.fault,
        }

    @classmethod
    def from_wire(cls, raw: object, set_of: Callable[[str], ObservationSet], where: str = 'collected') -> CollectedUnit:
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
            observations=set_of(typed_field(fields, 'observations', str, where)),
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
    session_dir: Path, entered: journal.Entered, ended: journal.Ended, session: Session, moment: Moment,
) -> CollectedUnit:
    """The unit *entered* and *ended* journal, read from its directory now and observed at *moment*.
    Its trace counts only when final: its lock released and every pid in it ended. Any fault reading
    the unit's own files gives FAULT, and nothing else is read; what observing the files read
    raises is not a fault of the unit's, and is raised."""
    directory = journal.unit_directory(session_dir, entered.unit_dir)
    run = _run_reasons(entered, ended, session)
    try:
        files = _read_unit_files(directory, entered)
    except _UNIT_FAULTS as exc:
        return _faulted(entered, ended, session, f'{type(exc).__name__}: {exc}')
    traced = _traced(files.trace, entered, moment)
    return _collected(entered, ended, files.command, files.outputs, replace(traced, reasons=traced.reasons | run), None)


def _faulted(entered: journal.Entered, ended: journal.Ended, session: Session, fault: str) -> CollectedUnit:
    reasons = _run_reasons(entered, ended, session) | {NotRecordedReason.FAULT}
    return _collected(entered, ended, None, (), _Traced(None, ObservationSet(), (), (), reasons), fault)


def dump_collected(session_dir: Path, collected: CollectedUnit) -> None:
    """Keeps *collected* in its unit's directory, and what it observed, unless an equal set is there
    already, among the session's observation sets; each renamed into place whole."""
    kept = session_dir / journal.OBSERVATION_SETS_DIR / collected.observations.digest
    if not kept.exists():
        kept.parent.mkdir(exist_ok=True)
        atomic_write_text(kept, collected.observations.dump())
    target = journal.unit_directory(session_dir, collected.unit_dir) / journal.COLLECTED
    atomic_write_text(target, json.dumps(collected.to_wire(), sort_keys=True))


def load_collected(session_dir: Path) -> tuple[CollectedUnit, ...]:
    """Every unit of the session collected so far, by start and directory name; those that observed
    equal sets share one. DocumentError for a document, or an observation set, that cannot be read."""
    units = session_dir / journal.UNITS_DIR
    documents = sorted(units.glob(f'*/{journal.COLLECTED}')) if units.is_dir() else []
    sets = _KeptSets(session_dir / journal.OBSERVATION_SETS_DIR)
    collected = (_load_unit(path, sets) for path in documents)
    return tuple(sorted(collected, key=lambda unit: (unit.started_at, unit.unit_dir)))


class _KeptSets:
    """A session's observation sets by digest, each read once."""

    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._read: dict[str, ObservationSet] = {}

    def of(self, digest: str) -> ObservationSet:
        if digest not in self._read:
            where = f'observation set {digest}'
            try:
                text = (self._directory / digest).read_text()
            except OSError as exc:
                raise DocumentError(f'{where}: {exc}') from exc
            self._read[digest] = loaded(where, lambda: ObservationSet.load(text, where))
        return self._read[digest]


def _load_unit(path: Path, sets: _KeptSets) -> CollectedUnit:
    text = path.read_text()
    return loaded(f'collected {path}', lambda: CollectedUnit.from_wire(json.loads(text), sets.of))


def render_command(command: TestUnitCommand) -> bytes:
    """The canonical command file: argv, the start directory, the environment sorted by name, the
    processor count, the affinity and the limits sorted by name, an unlimited bound as 'unlimited'."""
    start = command.start
    fields: list[tuple[str, Sequence[bytes]]] = [
        *((_ARG, [os.fsencode(arg)]) for arg in command.argv),
        (_CWD, [os.fsencode(command.cwd)]),
        *((_ENV, [name.encode(), os.fsencode(value)]) for name, value in sorted(start.env.items())),
        (_CPUS, [str(start.cpus).encode()]),
        *((_CPU, [str(cpu).encode()]) for cpu in start.affinity),
        *((_LIMIT, [name.encode(), _bound(soft), _bound(hard)]) for name, (soft, hard) in sorted(start.limits.items())),
    ]
    return tagged_fields.encode(COMMAND_VERSION, fields)


def read_command(data: bytes) -> TestUnitCommand:
    """The command a command file holds; tagged_fields.FieldsError or ValueError when it is not one."""
    argv: list[str] = []
    cwds: list[str] = []
    env: dict[str, str] = {}
    cpus: list[int] = []
    affinity: list[int] = []
    limits: dict[str, tuple[int | None, int | None]] = {}
    for tag, values in tagged_fields.decode(data, COMMAND_VERSION, _COMMAND_ARITY, 'the command file'):
        if tag == _ARG:
            argv.append(os.fsdecode(values[0]))
        elif tag == _CWD:
            cwds.append(os.fsdecode(values[0]))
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
    if len(cwds) != 1:
        raise tagged_fields.FieldsError(f'the command file names the start directory (cwd) {len(cwds)} times')
    return TestUnitCommand(
        tuple(argv), cwds[0], ProcessStart(MappingProxyType(env), cpus[0], tuple(affinity), MappingProxyType(limits)),
    )


@dataclass(frozen=True)
class _Traced:
    """What the unit's trace, or its absence, gives a collected unit."""

    tracer_cpu_seconds: float | None
    observations: ObservationSet
    writes: tuple[UnitWrite, ...]
    live: tuple[Live, ...]
    reasons: frozenset[NotRecordedReason]


@dataclass(frozen=True)
class _Untraced:
    """A unit with no trace to read: its tracer's CPU, if any, and why there is none."""

    tracer_cpu_seconds: float | None
    reason: NotRecordedReason


@dataclass(frozen=True)
class _FinalTrace:
    """A unit's whole trace, its tracer gone: the tracer's CPU and the trace's bytes."""

    tracer_cpu_seconds: float | None
    data: bytes


@dataclass(frozen=True)
class _UnitFiles:
    """Everything collect_unit reads from a unit's own directory."""

    command: TestUnitCommand
    outputs: tuple[RecordedOutput, ...]
    trace: _Untraced | _FinalTrace


def _read_unit_files(directory: Path, entered: journal.Entered) -> _UnitFiles:
    command = read_command((directory / journal.COMMAND).read_bytes())
    return _UnitFiles(command, _outputs(directory, entered.outputs), _read_trace(directory, entered))


def _read_trace(directory: Path, entered: journal.Entered) -> _Untraced | _FinalTrace:
    if entered.untraced_reason is not None:
        return _Untraced(None, _UNTRACED[entered.untraced_reason])
    if (directory / journal.UNTRACED_MARK).exists():
        return _Untraced(None, NotRecordedReason.UNTRACED)
    tracer_cpu = read_tracer_cpu(directory / journal.TRACER_CPU)
    if not lock_released(directory / journal.TRACE_LOCK):
        return _Untraced(tracer_cpu, NotRecordedReason.INCOMPLETE)
    return _FinalTrace(tracer_cpu, (directory / journal.TRACE).read_bytes())


def _traced(read: _Untraced | _FinalTrace, entered: journal.Entered, moment: Moment) -> _Traced:
    if isinstance(read, _Untraced):
        return _Traced(read.tracer_cpu_seconds, ObservationSet(), (), (), frozenset({read.reason}))
    tracer_cpu = read.tracer_cpu_seconds
    trace = read_unit_trace(read.data, PurePosixPath(entered.cwd))
    unit = UnitContext(
        unit_temp=PurePosixPath(entered.unit_temp), started_ns=entered.started_ns,
        outputs=frozenset(PurePosixPath(output) for output in entered.outputs),
    )
    observed = observe(trace, unit, moment)
    final = bool(trace.pids) and trace.pids <= trace.ended
    reasons = observed.reasons if final else observed.reasons | {NotRecordedReason.INCOMPLETE}
    return _Traced(tracer_cpu, observed.observations, observed.writes, observed.live, reasons)


def _run_reasons(entered: journal.Entered, ended: journal.Ended, session: Session) -> frozenset[NotRecordedReason]:
    """R3's reasons that need no trace: how the run ended, its attempt, why the session runs everything,
    and a class the session does not list, whatever the client journalled."""
    reasons: set[NotRecordedReason] = set()
    if entered.unit_class not in session.classes:
        reasons.add(NotRecordedReason.CLASS_OFF)
    if ended.stopped:
        reasons.add(NotRecordedReason.INCOMPLETE)
    elif ended.exit_code != 0:
        reasons.add(NotRecordedReason.FAILED)
    if entered.attempt > 1:
        reasons.add(NotRecordedReason.LATER_ATTEMPT)
    if session.runs_everything is not None:
        reasons.add(NotRecordedReason(session.runs_everything.value))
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
#: How often a serving collector asks whether the session's process tree is still alive.
ALIVE_CHECK_SECONDS: Final = 5.0
#: How long after a unit's end, as the collector first saw it, its tracer may keep its lock while
#: the unit's trace names a process still running; a tracer with nothing left to trace is waited
#: for until it lets go.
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


#: Where this host's processes are listed, one directory per pid.
PROC: Final = Path('/proc')


def session_alive(sid: int, *, proc: Path = PROC) -> bool:
    """Whether any process listed in *proc* is in session *sid* (field 6 of <pid>/stat): its
    leader, whose pid is *sid*, when that still lives, else any process a scan of *proc* finds."""
    if _session_of(proc / str(sid)) == sid:
        return True
    return any(_session_of(Path(entry.path)) == sid for entry in os.scandir(proc) if entry.name.isdigit())


def running_in_session(sid: int, *, proc: Path = PROC) -> tuple[int, ...]:
    """The pid of every process listed in *proc* that is in session *sid* and running."""
    pids = (int(entry.name) for entry in os.scandir(proc) if entry.name.isdigit())
    return tuple(pid for pid in pids if _session_of(proc / str(pid)) == sid and process_running(pid, proc=proc))


def process_running(pid: int, *, proc: Path = PROC) -> bool:
    """Whether *pid* is listed in *proc* in a state other than zombie (Z) or dead (X)."""
    fields = _stat_after_name(proc / str(pid))
    return fields is not None and len(fields) > 0 and fields[0] not in ('Z', 'X')


def _session_of(process: Path) -> int | None:
    """The session id of the process whose /proc directory is *process*; None once it is gone."""
    fields = _stat_after_name(process)
    return int(fields[3]) if fields is not None and len(fields) > 3 else None


def _stat_after_name(process: Path) -> list[str] | None:
    """The fields of <process>/stat after the ') ' that ends the process's name, from its state
    on; None once the process is gone."""
    try:
        text = (process / 'stat').read_text()
    except OSError:
        return None
    return text[text.rfind(')') + 2:].split()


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
    id is alive, whether a pid is still running, the wall clock, the checkout a session's policy
    names, and the asker of an object format."""

    clock: Callable[[], float] = time.monotonic
    pause: Callable[[float], None] = _pause
    alive: Callable[[int], bool] = session_alive
    running: Callable[[int], bool] = process_running
    now: Callable[[], datetime] = utc_now
    checkout_of: Callable[[Path, str], Checkout] = checkout_from_conf
    make_asker: Callable[[str], Asker] = new_asker


REAL_SEAMS: Final = Seams()


def _never() -> bool:
    return False


@dataclass(frozen=True)
class _End:
    """A unit's end, and the byte offset of its journal line."""

    record: journal.Ended
    offset: int


@dataclass(frozen=True)
class _Uncollected:
    """A unit the journal entered and nobody has collected yet, and its end, if it ended."""

    entered: journal.Entered
    end: _End | None = None


@dataclass(frozen=True)
class _Unended:
    """The pids a unit's trace leaves unended, as read from its first *size* bytes."""

    size: int
    pids: frozenset[int]


class Collector:
    """One session's collector: it reads the journal as it grows and collects each ended unit once
    its trace is final, keeping each policy's checkout and each object format's asker for its life, so a
    content digest is worked out once."""

    def __init__(self, session_dir: Path, seams: Seams = REAL_SEAMS) -> None:
        self._session_dir = session_dir
        self._seams = seams
        self._session = load_session((session_dir / journal.SESSION_FILE).read_bytes())
        self._offset = 0
        self._uncollected: dict[str, _Uncollected] = {}
        self._later_runs: dict[tuple[str, int], journal.LaterRunGranted] = {}
        self._first_use: journal.FirstUse | None = None
        self._programs: frozenset[PurePosixPath] = frozenset()
        self._alive_asked_at: float | None = None
        self._first_seen: dict[str, float] = {}
        self._unended: dict[str, _Unended] = {}
        self._checkouts: dict[str, Checkout | str] = {}
        self._askers: dict[str, Asker] = {}
        self._sets: dict[ObservationSet, ObservationSet] = {}

    @property
    def offset(self) -> int:
        """The journal offset this collector has read to."""
        return self._offset

    def sweep(self, stopping: Callable[[], bool] = _never) -> Swept:
        """Collects every ended unit whose trace is final, or whose tracer kept its lock
        FINAL_WAIT_SECONDS past the end while its trace names a process still running, then clears
        what it left (_clear). A tracer with nothing left to trace is waited for
        until it lets go. The units are chosen first and share one Moment per policy, so no answer
        is older than the unit it is used for; one that becomes final meanwhile is left to the next
        sweep. *stopping* is asked before each unit, and ends the sweep there."""
        self._read()
        ready, pending = self._ready()
        moments: dict[str, Moment | str] = {}
        collected = 0
        for entered, ended in ready:
            if stopping():
                break
            if entered.policy_key not in moments:
                moments[entered.policy_key] = self._moment(entered.policy_key)
            dump_collected(self._session_dir, self._collect(entered, ended, moments[entered.policy_key]))
            _clear(journal.unit_directory(self._session_dir, entered.unit_dir), entered, ended)
            self._forget(entered.unit_dir)
            collected += 1
        return Swept(collected, pending)

    def _ready(self) -> tuple[list[tuple[journal.Entered, journal.Ended]], int]:
        """The ended units to collect now, in journal order, and how many are still waited for."""
        ready: list[tuple[journal.Entered, journal.Ended]] = []
        pending = 0
        for unit_dir, unit in tuple(self._uncollected.items()):
            if unit.end is None:
                continue
            directory = journal.unit_directory(self._session_dir, unit_dir)
            if (directory / journal.COLLECTED).exists():
                self._forget(unit_dir)
            elif self._waiting(unit.entered, directory):
                pending += 1
            else:
                ready.append((unit.entered, unit.end.record))
        return ready, pending

    def _forget(self, unit_dir: str) -> None:
        """Drops what this collector keeps of a unit that is collected."""
        del self._uncollected[unit_dir]
        self._first_seen.pop(unit_dir, None)
        self._unended.pop(unit_dir, None)

    def drained(self, offset: int) -> bool:
        """Whether every unit whose end the journal holds before byte *offset* is collected: this
        collector has read that far, and collected each of them; an end with no entry is none."""
        return self._offset >= offset and not self._uncollected_before(offset)

    def _uncollected_before(self, offset: int) -> int:
        return sum(1 for unit in self._uncollected.values() if unit.end is not None and unit.end.offset < offset)

    def settle(self, offset: int, deadline: float) -> Drained | Late:
        """Sweeps until drained to *offset*, or until *deadline* on the seams' clock."""
        while True:
            self.sweep()
            if self.drained(offset):
                return Drained()
            if self._seams.clock() >= deadline:
                return Late(f'{self._uncollected_before(offset)} units that ended before byte {offset} '
                            'still had no final trace')
            self._seams.pause(POLL_SECONDS)

    def serve(self) -> Served:
        """Holds collector.lock and sweeps until told to stop, which it looks for before each unit
        it collects, or until the session ended without it: its process tree or its directory is
        gone, or its stop_at has passed. Then it deletes the temporary directory of every unit it has
        not collected and records ABANDONED. Returns HELD at once while another collector holds the
        lock. An error while the session is still there is raised, and deletes nothing, as a stop
        does: a unit may still be running in its directory."""
        descriptor = os.open(self._session_dir / journal.COLLECTOR_LOCK, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            if not self._lock(descriptor):
                return Served.HELD
            stop = self._session_dir / journal.COLLECTOR_STOP
            while not stop.exists():
                try:
                    self.sweep(lambda: stop.exists() or self._gone())
                    self._answer_drain()
                except OSError:
                    if not self._gone():
                        raise
                if self._abandoned():
                    self._end_abandoned()
                    return Served.ABANDONED
                self._seams.pause(POLL_SECONDS)
            return Served.STOPPED
        finally:
            os.close(descriptor)

    def _read(self) -> None:
        lines, self._offset = journal.read_lines(self._session_dir, self._offset)
        for line in lines:
            record = line.record
            if isinstance(record, journal.Entered):
                self._uncollected[record.unit_dir] = _Uncollected(record)
            elif isinstance(record, journal.Ended):
                unit = self._uncollected.get(record.unit_dir)
                if unit is not None:
                    self._uncollected[record.unit_dir] = replace(unit, end=_End(record, line.offset))
            elif isinstance(record, journal.LaterRunGranted):
                self._later_runs[record.unit_dir, record.number] = record
            elif isinstance(record, journal.LaterRunEnded):
                granted = self._later_runs.pop((record.unit_dir, record.number), None)
                if granted is not None:
                    _delete_unit_temp(granted.unit_temp)
            elif isinstance(record, journal.FirstUse) and self._first_use is None:
                self._first_use = record
            elif isinstance(record, journal.Opened):
                self._programs |= {PurePosixPath(program) for program in record.programs}

    def _answer_drain(self) -> None:
        """Answers the drain request once this collector has drained the journal to its offset."""
        try:
            requested = int((self._session_dir / journal.DRAIN_REQUEST).read_text())
        except FileNotFoundError:
            return
        if self.drained(requested) and _drained_to(self._session_dir) < requested:
            atomic_write_text(self._session_dir / journal.DRAIN_DONE, str(requested))

    def _waiting(self, entered: journal.Entered, directory: Path) -> bool:
        """Whether the unit's tracer still holds its lock and may yet let go of a final trace:
        within FINAL_WAIT_SECONDS of the end as this collector first saw it, or past that for as
        long as no process its trace names still runs."""
        first_seen = self._first_seen.setdefault(entered.unit_dir, self._seams.clock())
        tracing = entered.traced and not (directory / journal.UNTRACED_MARK).exists()
        if not tracing or lock_released(directory / journal.TRACE_LOCK):
            return False
        return self._seams.clock() - first_seen < FINAL_WAIT_SECONDS or not self._tree_running(entered, directory)

    def _tree_running(self, entered: journal.Entered, directory: Path) -> bool:
        """Whether some process the unit's trace names, on a line of its own or as a clone's result,
        and does not show ending still runs; a trace that cannot be read answers yes, so
        FINAL_WAIT_SECONDS bounds the wait as for a live process."""
        try:
            unended = self._unended_in(entered.unit_dir, directory / journal.TRACE, PurePosixPath(entered.cwd))
        except _UNIT_FAULTS:
            return True
        return any(self._seams.running(pid) for pid in unended)

    def _unended_in(self, unit_dir: str, trace: Path, cwd: PurePosixPath) -> frozenset[int]:
        """The pids *trace* leaves unended, *cwd* being where its tree started; read again only once
        the trace has grown since this collector last read it."""
        known = self._unended.get(unit_dir)
        if known is None or known.size != trace.stat().st_size:
            data = trace.read_bytes()
            known = self._unended[unit_dir] = _Unended(len(data), read_given(data, cwd).unended)
        return known.pids

    def _collect(self, entered: journal.Entered, ended: journal.Ended, moment: Moment | str) -> CollectedUnit:
        """The unit at *moment*, or faulted with why there is none."""
        if isinstance(moment, str):
            return _faulted(entered, ended, self._session, moment)
        collected = collect_unit(self._session_dir, entered, ended, self._session, moment)
        return replace(collected, observations=self._shared(collected.observations))

    def _shared(self, observations: ObservationSet) -> ObservationSet:
        """The set equal to *observations* this collector saw first, so its digest is worked out once."""
        return self._sets.setdefault(observations, observations)

    def _moment(self, policy_key: str) -> Moment | str:
        """*policy_key*'s checkout from now on, or why it cannot be read."""
        checkout = self._checkout(policy_key)
        if isinstance(checkout, str):
            return checkout
        if checkout.object_format not in self._askers:
            self._askers[checkout.object_format] = self._seams.make_asker(checkout.object_format)
        return Moment(checkout, self._askers[checkout.object_format], self._programs)

    def _checkout(self, policy_key: str) -> Checkout | str:
        """The checkout *policy_key* names, read once, or why it cannot be read."""
        if policy_key not in self._checkouts:
            try:
                self._checkouts[policy_key] = self._seams.checkout_of(self._session_dir, policy_key)
            except _CHECKOUT_FAULTS as exc:
                self._checkouts[policy_key] = f'the checkout of policy {policy_key}: {type(exc).__name__}: {exc}'
        return self._checkouts[policy_key]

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

    def _gone(self) -> bool:
        """Whether the session's directory was removed under this collector."""
        return not self._session_dir.exists()

    def _end_abandoned(self) -> None:
        """Deletes what the uncollected units and the later runs with no end left, by the records kept here
        since the journal may be gone, and records the ending where a session directory is left to hold it."""
        for left in (*(unit.entered for unit in self._uncollected.values()), *self._later_runs.values()):
            _delete_unit_temp(left.unit_temp)
        with suppress(FileNotFoundError):
            atomic_write_text(self._session_dir / journal.COLLECTOR_STATE,
                              json.dumps({_ENDING_KEY: SessionEnding.ABANDONED.value}))

    def _abandoned(self) -> bool:
        if self._gone() or self._seams.now() >= self._session.stop_at:
            return True
        if self._first_use is None:
            return False
        at = self._seams.clock()
        if self._alive_asked_at is not None and at - self._alive_asked_at < ALIVE_CHECK_SECONDS:
            return False
        self._alive_asked_at = at
        return not self._seams.alive(self._first_use.sid)


def drain(session_dir: Path, deadline: float, seams: Seams = REAL_SEAMS) -> Drained | Late:
    """Returns once every unit that ended before the call is collected: by the serving collector,
    through the drain request and done files, or in-process while no collector holds the lock.
    *deadline* is on *seams*.clock."""
    _, offset = journal.read_lines(session_dir)
    requested = False
    while True:
        with _lock_if_free(session_dir) as free:
            if free:
                return Collector(session_dir, seams).settle(offset, deadline)
        if not requested:
            atomic_write_text(session_dir / journal.DRAIN_REQUEST, str(offset))
            requested = True
        if _drained_to(session_dir) >= offset:
            return Drained()
        if seams.clock() >= deadline:
            return Late(f'the collector has not drained the journal to byte {offset}')
        seams.pause(POLL_SECONDS)


def stop(session_dir: Path, deadline: float, seams: Seams = REAL_SEAMS) -> Drained | Late:
    """Ends the session: tells the serving collector to stop, waits for its lock, then sweeps
    in-process until every unit that ended before the call is collected. Whether or not that was in
    time, it then deletes the temporary directory of every unit and later run of the session."""
    stopped = _stopped(session_dir, deadline, seams)
    delete_unit_temps(session_dir)
    return stopped


def delete_unit_temps(session_dir: Path) -> None:
    """Deletes the temporary directory of every unit the session entered and of every later run it
    granted, for a session no collector reads any longer."""
    for line in journal.read_lines(session_dir)[0]:
        if isinstance(line.record, (journal.Entered, journal.LaterRunGranted)):
            _delete_unit_temp(line.record.unit_temp)


def _stopped(session_dir: Path, deadline: float, seams: Seams) -> Drained | Late:
    _, offset = journal.read_lines(session_dir)
    (session_dir / journal.COLLECTOR_STOP).touch()
    while True:
        with _lock_if_free(session_dir) as free:
            if free:
                return Collector(session_dir, seams).settle(offset, deadline)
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


def _drained_to(session_dir: Path) -> int:
    try:
        return int((session_dir / journal.DRAIN_DONE).read_text())
    except FileNotFoundError:
        return -1


def _clear(directory: Path, entered: journal.Entered, ended: journal.Ended) -> None:
    """Deletes a collected unit's own temporary directory, and its trace unless a divergence needs it;
    the collected document and the output copies stay."""
    if not (entered.command_matched and _ending(ended) is TestUnitEnding.FAILED):
        (directory / journal.TRACE).unlink(missing_ok=True)
    _delete_unit_temp(entered.unit_temp)


def _delete_unit_temp(unit_temp: str) -> None:
    """Deletes the temporary directory of a unit or of a later run, when the journalled path is one the
    client makes: absolute, and named with UNIT_TEMP_PREFIX."""
    temporary = Path(unit_temp)
    if temporary.is_absolute() and temporary.name.startswith(journal.UNIT_TEMP_PREFIX):
        shutil.rmtree(temporary, ignore_errors=True)
