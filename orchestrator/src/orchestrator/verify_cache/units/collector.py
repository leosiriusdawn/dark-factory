"""The test-unit collector: each ended unit's files turned into a CollectedUnit, with R3's verdict on
whether it can be recorded (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf B).

This module is the one definition of the files df_verify_units_client.c writes into a unit's
directory, besides the journal: the canonical command file (tagged_fields.py's framing; render_command
and read_command), the --output copies, and the untraced mark. The tracer CPU line is the shim's,
read by df_child_trace.read_tracer_cpu. A collected unit is kept as <unit_dir>/collected.json; leaf
C2 builds the session report from those documents.
"""
from __future__ import annotations

import json
import os
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath
from types import MappingProxyType
from typing import Any, Final

from df_access_classes import TrackedTree
from df_child_trace import lock_released, read_tracer_cpu
from df_child_trace_writes import read_unit_trace

from orchestrator.verify_cache.units import journal, tagged_fields
from orchestrator.verify_cache.units.documents import (
    NotRecordedReason,
    Observation,
    ProcessStart,
    RecordedOutput,
    Session,
    TestUnitClass,
    TestUnitCommand,
    TestUnitEnding,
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
        faulted = _Traced(None, (), (), (), run | {NotRecordedReason.FAULT})
        return _collected(entered, ended, None, (), faulted, f'{type(exc).__name__}: {exc}')
    return _collected(entered, ended, command, outputs, replace(traced, reasons=traced.reasons | run), None)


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
