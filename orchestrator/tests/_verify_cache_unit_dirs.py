"""Test-unit directories laid out as df_verify_units_client.c lays them out, for the collector's small tests.

write_unit makes <session>/units/<unit_dir> with the canonical command file, the trace text, the trace lock,
the shim's tracer CPU line, the output copies and, when asked, the untraced mark, and appends the unit's
Entered and Ended records through journal.append. The host tests in tests/scripts/test_df_verify_units_run.py
pin that the client really writes these files this way.
"""
from __future__ import annotations

import fcntl
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

from orchestrator.verify_cache.units import collector, journal
from orchestrator.verify_cache.units.documents import TestUnitClass
from orchestrator.verify_cache.units.parts import ProcessStart, TestUnitCommand

TRACED_PID = 200
TRACER_CPU_LINE = b'201 0.010000 0.020000\n'
COMMAND = TestUnitCommand(
    argv=('sh', 'scripts/probe.sh', collector.output_placeholder(1)),
    cwd=f'{collector.CHECKOUT_PLACEHOLDER}/sub',
    start=ProcessStart(
        env=MappingProxyType({
            'PATH': '/usr/bin:/bin', 'PYTHONDONTWRITEBYTECODE': '1', 'TMPDIR': collector.UNIT_TEMP_PLACEHOLDER,
        }),
        cpus=4, affinity=(0, 1, 2, 3),
        limits=MappingProxyType({'nofile': (1024, 4096), 'stack': (8_388_608, None)}),
    ),
)


def ended_trace(*calls: str, pid: int = TRACED_PID, exit_code: int = 0) -> bytes:
    """strace -f text of one pid making *calls*, then exiting."""
    lines = [f'{pid} {call}' for call in calls] + [f'{pid} exit_group({exit_code}) = ?',
                                                   f'{pid} +++ exited with {exit_code} +++']
    return ('\n'.join(lines) + '\n').encode()


@dataclass(frozen=True)
class UnitSpec:
    """One unit as the client would have run it; every field has a passing, traced default."""

    unit_dir: str = 'u-000001'
    test_unit: str = 'scripts/probe.sh'
    unit_class: TestUnitClass = TestUnitClass.INFRA
    attempt: int = 1
    untraced_reason: journal.UntracedReason | None = None
    command: bytes | None = None
    trace: bytes | None = field(default_factory=ended_trace)
    lock: bool = True
    tracer_cpu: bytes | None = TRACER_CPU_LINE
    outputs: Mapping[str, bytes | None] = field(default_factory=dict)
    untraced_mark: bool = False
    exit_code: int | None = 0
    signal: int | None = None
    stopped: bool = False
    cpu_seconds: float = 0.5
    wall_seconds: float = 1.25
    policy_key: str = '0123456789abcdef'
    command_matched: bool | None = None


def write_unit(
    session_dir: Path, spec: UnitSpec, *, started_ns: int, cwd: Path, unit_temp: Path, ended: bool = True,
) -> tuple[journal.Entered, journal.Ended | None]:
    """Lays *spec* out in *session_dir* and journals it; an output whose content is None was never written."""
    directory = journal.unit_directory(session_dir, spec.unit_dir)
    directory.mkdir(parents=True)
    unit_temp.mkdir(parents=True, exist_ok=True)
    command = spec.command if spec.command is not None else collector.render_command(COMMAND)
    (directory / journal.COMMAND).write_bytes(command)
    if spec.trace is not None:
        (directory / journal.TRACE).write_bytes(spec.trace)
    if spec.lock:
        (directory / journal.TRACE_LOCK).touch()
    if spec.tracer_cpu is not None:
        (directory / journal.TRACER_CPU).write_bytes(spec.tracer_cpu)
    if spec.untraced_mark:
        (directory / journal.UNTRACED_MARK).touch()
    (directory / journal.OUTPUTS_DIR).mkdir()
    for index, content in enumerate(spec.outputs.values(), start=1):
        if content is not None:
            (directory / journal.OUTPUTS_DIR / str(index)).write_bytes(content)
    entered = journal.Entered(
        test_unit=spec.test_unit, unit_class=spec.unit_class, attempt=spec.attempt, limit_seconds=None,
        unit_dir=spec.unit_dir, policy_key=spec.policy_key, untraced_reason=spec.untraced_reason,
        started_ns=started_ns, pid=4200, cwd=str(cwd), unit_temp=str(unit_temp), outputs=tuple(spec.outputs),
        command_matched=spec.command_matched,
    )
    journal.append(session_dir, entered)
    if not ended:
        return entered, None
    end = journal.Ended(
        unit_dir=spec.unit_dir, exit_code=spec.exit_code, signal=spec.signal, stopped=spec.stopped,
        cpu_seconds=spec.cpu_seconds, wall_seconds=spec.wall_seconds,
    )
    journal.append(session_dir, end)
    return entered, end


#: The first line of the trace of a program that started, and the trace of one strace could not start.
STARTED_LINE = b'200 execve("/usr/bin/sh", ["sh", "-c", "exit 3"], 0x7ffd2427ab60 /* 100 vars */) = 0\n'
NOT_STARTED_TRACE = (
    b'200 execve("./bad", ["./bad"], 0x7ffc7bb76720 /* 100 vars */) = -1 ENOEXEC (Exec format error)\n'
    b'200 +++ exited with 1 +++\n'
)


def write_later_run(
    session_dir: Path, unit_dir: str, number: int, *, exit_code: int | None = 0, signal: int | None = None,
    stopped: bool = False, started: bool = True, ended: bool = True, limit_seconds: float = 20.0,
    wall_seconds: float = 2.0, unit_temp: str = '/nonexistent/df-unit-later',
) -> None:
    """One later run of the unit in *unit_dir* as its grant and the client leave it: its journal records
    and its trace."""
    journal.append(session_dir, journal.LaterRunGranted(unit_dir, number, limit_seconds, unit_temp))
    directory = journal.later_run_directory(session_dir, unit_dir, number)
    directory.mkdir(parents=True)
    (directory / journal.TRACE).write_bytes(STARTED_LINE if started else NOT_STARTED_TRACE)
    if ended:
        journal.append(session_dir, journal.LaterRunEnded(
            unit_dir, number, None if signal is not None else exit_code, signal, stopped, wall_seconds))


@contextmanager
def held(lock: Path) -> Iterator[None]:
    """Holds *lock* as a running tracer or collector does."""
    with open(lock, 'a') as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield
