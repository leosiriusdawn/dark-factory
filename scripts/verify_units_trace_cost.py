"""The harness of plans/verify-result-cache-prd-a8-recorded-runs.md A8.5 (leaf P): what tracing costs one
class of test units, and whether two builds of one tree made the same test programs.

Run it with dark-factory's interpreter, by its absolute path, from the checkout of the project measured;
it needs nothing of that project's own virtualenv:

    <df>/.venv/bin/python <df>/scripts/verify_units_trace_cost.py <command> ...

- ``units nextest --list FILE --pass PASS`` prints a units document (UNITS_SCHEMA) from the JSON of
  ``cargo nextest list --message-format json``: one Rust unit per test the listing's filter matches,
  started as nextest starts it, by argv and working directory. None of nextest's variables is added;
  a project whose tests need them adds them to each unit's ``env``.
- ``units scripts --class C --start CMD PATH...`` prints one unit per script, started by CMD.
- ``measure --units FILE --policy FILE`` runs each unit twice through the compiled client
  (df_verify_units.py) in a session of its own on a private store: first traced, with the production
  tracing options, then untraced, as the client runs any later attempt. The policy file must lie in
  the checkout. It prints each unit's outcome both ways with the test's CPU, the tracer's and the wall
  time, the class's totals, and the units whose outcome changed under tracing; a unit that changed
  is run once more under a diagnostic trace that adds ptrace, and named as using ptrace when its own
  processes call it, which a traced process cannot do.
- ``compare-builds A B`` compares every ELF file in ``<profile>/deps`` and ``<triple>/<profile>/deps``
  of two target directories by content identity (units/content_identity.py), paired by relative path,
  and names those whose contents differ, with the sections that differ.

``measure`` and ``compare-builds`` print a table, and with ``--json FILE`` also write their JSON document.
"""
from __future__ import annotations

import argparse
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path, PurePosixPath
from types import MappingProxyType
from typing import IO, Any, Final, TypeVar

import _checkout as _checkout
import _repo_root as _repo_root
from orchestrator.verify_cache.units import collector, journal
from orchestrator.verify_cache.units.content_identity import (
    ContentIdentity,
    ElfError,
    content_identity,
    differing_sections,
    is_elf,
)
from orchestrator.verify_cache.units.documents import (
    SESSION_VARIABLE_PREFIX,
    DocumentError,
    NotRecordedReason,
    TestUnitClass,
    TestUnitEnding,
    rust_unit_id,
)
from orchestrator.verify_cache.wire import typed_field, wire_fields
from shared.python_env import without_python_env_selection

import df_verify_units
from df_child_trace import (
    NotCompiled,
    NotTracing,
    ShimNotBuilt,
    TracePaths,
    Tracer,
    build_shim,
    lock_released,
    probe_tracer,
    read_given,
    strace_command,
)
from df_child_trace_writes import UNIT_TRACE_CALLS

UNITS_SCHEMA: Final = 'df.verify-trace-cost-units/1'
REPORT_SCHEMA: Final = 'df.verify-trace-cost/1'
BUILDS_SCHEMA: Final = 'df.verify-build-identity/1'
_UNITS_KEYS: Final = frozenset({'schema', 'class', 'units'})
_UNIT_KEYS: Final = frozenset({'unit', 'argv', 'cwd', 'env'})
#: nextest's listing: the suites, and the filter-match status of a test a run would start.
_SUITES: Final = 'rust-suites'
_MATCHES: Final = 'matches'
#: Where cargo puts test programs in a target directory: per profile, and per target triple and profile.
_DEPS_PATTERNS: Final = ('*/deps/*', '*/*/deps/*')
#: The client traces a unit's first attempt and runs any later one untraced.
TRACED_ATTEMPT: Final = 1
UNTRACED_ATTEMPT: Final = 2
#: How long one run may take, by default; how long a stopped run has to end before it is killed; how
#: long the collector has, at the end, to collect every run; how long a diagnostic tracer has to finish.
RUN_LIMIT_SECONDS: Final = 600.0
STOP_GRACE_SECONDS: Final = 10.0
COLLECT_WAIT_SECONDS: Final = 600.0
TRACER_WAIT_SECONDS: Final = 60.0
_POLL_SECONDS: Final = 0.01
#: The call a diagnostic trace adds, and the reasons a first attempt was not traced after all.
_PTRACE: Final = 'ptrace'
_NOT_TRACED: Final = frozenset({NotRecordedReason.UNTRACED, NotRecordedReason.NEVER_TRACE})

_T = TypeVar('_T')


@dataclass(frozen=True)
class HarnessUnit:
    """One unit and how to start it: its id, its argv, its working directory (absolute, or relative to
    the checkout) and the variables added to the harness's environment for it."""

    unit: str
    argv: tuple[str, ...]
    cwd: str
    env: Mapping[str, str]

    def to_wire(self) -> dict[str, Any]:
        return {'unit': self.unit, 'argv': list(self.argv), 'cwd': self.cwd, 'env': dict(self.env)}


@dataclass(frozen=True)
class UnitsDocument:
    """A class and its units, each named once."""

    unit_class: TestUnitClass
    units: tuple[HarnessUnit, ...]

    def __post_init__(self) -> None:
        seen: set[str] = set()
        for unit in self.units:
            if unit.unit in seen:
                raise DocumentError(f'the units document names {unit.unit!r} twice')
            seen.add(unit.unit)

    def to_wire(self) -> dict[str, Any]:
        return {'schema': UNITS_SCHEMA, 'class': self.unit_class.value, 'units': [unit.to_wire() for unit in self.units]}


def load_units(text: str, where: str) -> UnitsDocument:
    """The units document in *text*; DocumentError naming *where* and the field it refuses."""
    try:
        fields = wire_fields(json.loads(text), _UNITS_KEYS, where)
        if fields['schema'] != UNITS_SCHEMA:
            raise DocumentError(f'{where}.schema is {fields["schema"]!r}, not {UNITS_SCHEMA!r}')
        unit_class = _unit_class(typed_field(fields, 'class', str, where), f'{where}.class')
        units = typed_field(fields, 'units', list, where)
        return UnitsDocument(unit_class, tuple(_unit(raw, f'{where}.units[{index}]') for index, raw in enumerate(units)))
    except DocumentError:
        raise
    except (TypeError, ValueError) as exc:
        raise DocumentError(f'{where}: {exc}') from exc


def _unit_class(text: str, where: str) -> TestUnitClass:
    try:
        return TestUnitClass(text)
    except ValueError:
        raise DocumentError(f'{where} is {text!r}, not one of {[member.value for member in TestUnitClass]}') from None


def _unit(raw: object, where: str) -> HarnessUnit:
    fields = wire_fields(raw, _UNIT_KEYS, where)
    unit = typed_field(fields, 'unit', str, where)
    argv = typed_field(fields, 'argv', list, where)
    env = typed_field(fields, 'env', dict, where)
    if not unit:
        raise DocumentError(f'{where}.unit is empty')
    if not argv or not all(isinstance(word, str) for word in argv):
        raise DocumentError(f'{where}.argv must be a non-empty list of strings, got {argv!r}')
    if not all(isinstance(name, str) and isinstance(value, str) for name, value in env.items()):
        raise DocumentError(f'{where}.env must map names to strings, got {env!r}')
    return HarnessUnit(unit, tuple(argv), typed_field(fields, 'cwd', str, where), MappingProxyType(dict(env)))


def units_from_nextest(listing: str, build_pass: str, where: str) -> UnitsDocument:
    """One Rust unit, ``<binary id>@<pass>$<test>``, per test whose filter-match is ``matches`` in the
    JSON *listing* of ``cargo nextest list``, started as nextest starts it: ``<binary> --exact <test>
    --nocapture`` in the suite's working directory."""
    try:
        suites = _member(json.loads(listing), _SUITES, dict, where)
        units = [
            HarnessUnit(
                rust_unit_id(f'{binary_id}@{build_pass}', test),
                (_member(suite, 'binary-path', str, f'{where}.{binary_id}'), '--exact', test, '--nocapture'),
                _member(suite, 'cwd', str, f'{where}.{binary_id}'), MappingProxyType({}),
            )
            for binary_id, suite in suites.items()
            for test, case in _member(suite, 'testcases', dict, f'{where}.{binary_id}').items()
            if _member(_member(case, 'filter-match', dict, f'{where}.{binary_id}.{test}'), 'status', str,
                       f'{where}.{binary_id}.{test}') == _MATCHES
        ]
        return UnitsDocument(TestUnitClass.RUST, tuple(units))
    except DocumentError:
        raise
    except ValueError as exc:
        raise DocumentError(f'{where}: {exc}') from exc


def _member(raw: object, key: str, kind: type[_T], where: str) -> _T:
    """*raw*[*key*] when *raw* is an object holding a *kind* there: nextest's listing grows keys, so
    only the ones read are checked."""
    value = raw.get(key) if isinstance(raw, dict) else None
    if not isinstance(value, kind):
        raise DocumentError(f'{where} has no {kind.__name__} {key!r}')
    return value


def units_from_scripts(unit_class: TestUnitClass, start: Sequence[str], scripts: Sequence[str]) -> UnitsDocument:
    """One unit per script path, its id the path, started by *start* in the checkout."""
    return UnitsDocument(unit_class, tuple(
        HarnessUnit(script, (*start, script), '.', MappingProxyType({})) for script in scripts
    ))


class Ending(StrEnum):
    """How one run of a unit ended, or that it gave no measurement."""

    PASSED = 'passed'
    FAILED = 'failed'
    STOPPED = 'stopped'
    NOT_MEASURED = 'not_measured'


_ENDINGS: Final = MappingProxyType({
    TestUnitEnding.PASSED: Ending.PASSED, TestUnitEnding.FAILED: Ending.FAILED, TestUnitEnding.STOPPED: Ending.STOPPED,
})


@dataclass(frozen=True)
class Run:
    """One run of a unit: its ending and exit status, the test's CPU and the tracer's, its wall time,
    and, when it gave no measurement, why. A run not measured has a note and no numbers; a measured
    run has no note."""

    ending: Ending
    exit_code: int | None
    signal: int | None
    cpu_seconds: float | None
    tracer_cpu_seconds: float | None
    wall_seconds: float | None
    note: str | None

    def __post_init__(self) -> None:
        numbers = (self.exit_code, self.signal, self.cpu_seconds, self.tracer_cpu_seconds, self.wall_seconds)
        if self.measured and self.note is not None:
            raise ValueError(f'a run that ended {self.ending.value} has no note, got {self.note!r}')
        if not self.measured and (self.note is None or any(number is not None for number in numbers)):
            raise ValueError(f'a run not measured has a note and no numbers, got note {self.note!r} and '
                             f'exit code, signal, cpu, tracer cpu and wall {numbers}')

    @classmethod
    def not_measured(cls, note: str) -> Run:
        return cls(Ending.NOT_MEASURED, None, None, None, None, None, note)

    @property
    def measured(self) -> bool:
        return self.ending is not Ending.NOT_MEASURED

    def describe(self) -> str:
        if not self.measured:
            return f'not measured: {self.note}'
        if self.signal is not None:
            return f'{self.ending.value} (signal {self.signal})'
        if self.exit_code not in (None, 0):
            return f'{self.ending.value} (exit {self.exit_code})'
        return self.ending.value

    def to_wire(self) -> dict[str, Any]:
        return {
            'ending': self.ending.value, 'exit_code': self.exit_code, 'signal': self.signal,
            'cpu_seconds': self.cpu_seconds, 'tracer_cpu_seconds': self.tracer_cpu_seconds,
            'wall_seconds': self.wall_seconds, 'note': self.note,
        }


class Change(StrEnum):
    """What tracing did to a unit's outcome. ``uses_ptrace``: it changed, and a diagnostic trace saw the
    unit's own processes call ptrace, which a traced process cannot do."""

    SAME = 'same'
    CHANGED = 'changed'
    USES_PTRACE = 'uses_ptrace'
    NOT_MEASURED = 'not_measured'


_CHANGED: Final = frozenset({Change.CHANGED, Change.USES_PTRACE})


def change_of(traced: Run, untraced: Run) -> Change:
    """SAME when both runs ended alike with the same exit status or signal; NOT_MEASURED when either gave
    no measurement; CHANGED otherwise."""
    if not (traced.measured and untraced.measured):
        return Change.NOT_MEASURED
    same = (traced.ending, traced.exit_code, traced.signal) == (untraced.ending, untraced.exit_code, untraced.signal)
    return Change.SAME if same else Change.CHANGED


@dataclass(frozen=True)
class UnitMeasurement:
    """One unit measured both ways, what tracing did to its outcome, and, for a change the diagnostic
    trace could not explain either way, why."""

    unit: str
    traced: Run
    untraced: Run
    change: Change
    note: str | None = None

    def to_wire(self) -> dict[str, Any]:
        return {'unit': self.unit, 'traced': self.traced.to_wire(), 'untraced': self.untraced.to_wire(),
                'change': self.change.value, 'note': self.note}


@dataclass(frozen=True)
class Totals:
    """Sums over the units measured both ways."""

    cpu_seconds: float
    tracer_cpu_seconds: float
    wall_seconds: float

    def to_wire(self) -> dict[str, float]:
        return {'cpu_seconds': self.cpu_seconds, 'tracer_cpu_seconds': self.tracer_cpu_seconds,
                'wall_seconds': self.wall_seconds}


def _totals(runs: Iterable[Run]) -> Totals:
    listed = tuple(runs)
    return Totals(sum(run.cpu_seconds or 0.0 for run in listed), sum(run.tracer_cpu_seconds or 0.0 for run in listed),
                  sum(run.wall_seconds or 0.0 for run in listed))


def _overhead(traced: float, untraced: float) -> float | None:
    return traced / untraced - 1 if untraced > 0 else None


@dataclass(frozen=True)
class ClassMeasurement:
    """Every unit of one class, measured traced and untraced."""

    unit_class: TestUnitClass
    units: tuple[UnitMeasurement, ...]

    def measured(self) -> tuple[UnitMeasurement, ...]:
        return tuple(unit for unit in self.units if unit.change is not Change.NOT_MEASURED)

    def traced_totals(self) -> Totals:
        return _totals(unit.traced for unit in self.measured())

    def untraced_totals(self) -> Totals:
        return _totals(unit.untraced for unit in self.measured())

    def wall_overhead(self) -> float | None:
        return _overhead(self.traced_totals().wall_seconds, self.untraced_totals().wall_seconds)

    def cpu_overhead(self) -> float | None:
        traced = self.traced_totals()
        return _overhead(traced.cpu_seconds + traced.tracer_cpu_seconds, self.untraced_totals().cpu_seconds)

    def named(self, *changes: Change) -> list[str]:
        return [unit.unit for unit in self.units if unit.change in changes]

    def tracer_cpu_unknown(self) -> list[str]:
        """The units measured both ways whose traced run reported no tracer CPU: the totals count it as
        none, so they understate tracing's cost by whatever those runs spent."""
        return [unit.unit for unit in self.measured() if unit.traced.tracer_cpu_seconds is None]

    def to_wire(self) -> dict[str, Any]:
        return {
            'schema': REPORT_SCHEMA, 'class': self.unit_class.value,
            'units': [unit.to_wire() for unit in self.units],
            'totals': {
                'units': len(self.units), 'measured': len(self.measured()),
                'changed': self.named(*_CHANGED), 'uses_ptrace': self.named(Change.USES_PTRACE),
                'not_measured': self.named(Change.NOT_MEASURED), 'tracer_cpu_unknown': self.tracer_cpu_unknown(),
                'traced': self.traced_totals().to_wire(), 'untraced': self.untraced_totals().to_wire(),
                'wall_overhead': self.wall_overhead(), 'cpu_overhead': self.cpu_overhead(),
            },
        }


def _seconds(value: float | None) -> str:
    return '-' if value is None else f'{value:.3f}s'


def _percent(value: float | None) -> str:
    return 'no untraced time to compare' if value is None else f'{value:+.0%}'


def _table(header: Sequence[str], rows: Sequence[Sequence[str]]) -> list[str]:
    widths = [max(len(row[index]) for row in (header, *rows)) for index in range(len(header))]
    return ['  '.join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
            for row in (header, *rows)]


def render_measurement(measurement: ClassMeasurement) -> str:
    """A row per unit, then the class's totals and the units whose outcome changed under tracing."""
    rows = [
        (unit.unit, unit.traced.describe(), unit.untraced.describe(), _seconds(unit.traced.cpu_seconds),
         _seconds(unit.traced.tracer_cpu_seconds), _seconds(unit.untraced.cpu_seconds),
         _seconds(unit.traced.wall_seconds), _seconds(unit.untraced.wall_seconds), _change(unit))
        for unit in measurement.units
    ]
    header = ('unit', 'traced', 'untraced', 'cpu traced', 'tracer cpu', 'cpu untraced', 'wall traced',
              'wall untraced', 'change')
    traced, untraced = measurement.traced_totals(), measurement.untraced_totals()
    changed = [f'{unit.unit} (uses ptrace)' if unit.change is Change.USES_PTRACE else unit.unit
               for unit in measurement.units if unit.change in _CHANGED]
    unknown = len(measurement.tracer_cpu_unknown())
    return '\n'.join([
        *_table(header, rows),
        '',
        f'class {measurement.unit_class.value}: {len(measurement.units)} units, {len(measurement.measured())} '
        f'measured both ways; cpu {traced.cpu_seconds:.3f}s and tracer cpu {traced.tracer_cpu_seconds:.3f}s traced '
        f'against {untraced.cpu_seconds:.3f}s untraced ({_percent(measurement.cpu_overhead())}); wall '
        f'{traced.wall_seconds:.3f}s traced against {untraced.wall_seconds:.3f}s untraced '
        f'({_percent(measurement.wall_overhead())}); tracer cpu unknown for {unknown} units',
        f'changed under tracing: {", ".join(changed) or "none"}',
    ]) + '\n'


def _change(unit: UnitMeasurement) -> str:
    return unit.change.value if unit.note is None else f'{unit.change.value}: {unit.note}'


class HarnessError(RuntimeError):
    """The harness cannot measure here, and why."""


@dataclass(frozen=True)
class Measuring:
    """Where and how a measurement runs: the checkout, the policy file, a work directory outside the
    checkout, each run's time limit, and where each run's output goes (None: nowhere)."""

    checkout: Path
    policy: Path
    work: Path
    limit_seconds: float
    logs: Path | None


@dataclass(frozen=True)
class _Ran:
    """What the harness saw of one client call: its exit status, and whether it was stopped at the limit."""

    returncode: int
    timed_out: bool


@dataclass(frozen=True)
class _NotStarted:
    """A call the harness could not start, and why: its working directory is missing, say."""

    reason: str


@dataclass(frozen=True)
class _Undiagnosed:
    """Why a diagnostic trace cannot say whether a unit calls ptrace."""

    reason: str


def measure(document: UnitsDocument, measuring: Measuring) -> ClassMeasurement:
    """Every unit of *document*, traced then untraced through the client in one session. The session's
    collector is stopped whatever happens while the units run."""
    tracer = _tracer(measuring.work / 'bin')
    built = df_verify_units.build(measuring.work / 'bin')
    if isinstance(built, NotCompiled):
        raise HarnessError(f'the client did not build: {built.reason}')
    session = df_verify_units.new_session(measuring.work / 'store', str(built.path), on=frozenset(), role='task')
    base = _unit_environment(os.environ, measuring.work / 'tmp')
    try:
        ran = {
            (unit.unit, attempt): _run_client(built.path, document.unit_class, unit, attempt, measuring,
                                              {**base, **session.exports})
            for unit in document.units for attempt in (TRACED_ATTEMPT, UNTRACED_ATTEMPT)
        }
    finally:
        stopped = collector.stop(session.directory, collector.REAL_SEAMS.clock() + COLLECT_WAIT_SECONDS)
    if isinstance(stopped, collector.Late):
        print(f'measure: {stopped.reason}; units it had not collected are not measured', file=sys.stderr)
    collected = {(unit.test_unit, unit.attempt): unit for unit in collector.load_collected(session.directory)}
    faults = _faults(session.directory)
    measured: list[UnitMeasurement] = []
    for unit in document.units:
        traced, untraced = (
            _run_of(collected.get((unit.unit, attempt)), ran[unit.unit, attempt], faults.get(unit.unit))
            for attempt in (TRACED_ATTEMPT, UNTRACED_ATTEMPT)
        )
        measured.append(_compared_runs(unit, traced, untraced, tracer, base, measuring))
    return ClassMeasurement(document.unit_class, tuple(measured))


def _compared_runs(unit: HarnessUnit, traced: Run, untraced: Run, tracer: Tracer, base: Mapping[str, str],
                   measuring: Measuring) -> UnitMeasurement:
    change = change_of(traced, untraced)
    if change is not Change.CHANGED:
        return UnitMeasurement(unit.unit, traced, untraced, change)
    uses = _uses_ptrace(unit, tracer, base, measuring)
    if isinstance(uses, _Undiagnosed):
        return UnitMeasurement(unit.unit, traced, untraced, change, f'not diagnosed: {uses.reason}')
    return UnitMeasurement(unit.unit, traced, untraced, Change.USES_PTRACE if uses else change)


def _tracer(directory: Path) -> Tracer:
    shim = build_shim(directory)
    if isinstance(shim, ShimNotBuilt):
        raise HarnessError(f'the tracer shim did not build: {shim.reason}')
    tracer = probe_tracer(shim.path)
    if isinstance(tracer, NotTracing):
        raise HarnessError(f'no tracer on this host: {tracer.reason}')
    return tracer


def _unit_environment(environ: Mapping[str, str], temp: Path) -> dict[str, str]:
    """What a unit starts with: this process's environment without dark-factory's Python environment
    or any session's variables, and its own TMPDIR."""
    temp.mkdir(parents=True, exist_ok=True)
    kept = without_python_env_selection(environ)
    return {**{name: value for name, value in kept.items() if not name.startswith(SESSION_VARIABLE_PREFIX)},
            'TMPDIR': str(temp)}


def _cwd(unit: HarnessUnit, checkout: Path) -> Path:
    return checkout / unit.cwd


def _run_client(client: Path, unit_class: TestUnitClass, unit: HarnessUnit, attempt: int, measuring: Measuring,
                env: Mapping[str, str]) -> _Ran | _NotStarted:
    argv = [str(client), 'run', '--class', unit_class.value, '--unit', unit.unit, '--attempt', str(attempt),
            '--policy', str(measuring.policy), '--', *unit.argv]
    try:
        with _output(measuring.logs, unit, attempt) as output:
            return _bounded(argv, _cwd(unit, measuring.checkout), {**env, **unit.env}, output, measuring.limit_seconds)
    except OSError as exc:
        return _NotStarted(f'the run could not start its output: {exc}')


@contextmanager
def _output(logs: Path | None, unit: HarnessUnit, attempt: int) -> Iterator[IO[bytes] | int]:
    """The file one run's output goes to under *logs*, or /dev/null."""
    if logs is None:
        yield subprocess.DEVNULL
        return
    logs.mkdir(parents=True, exist_ok=True)
    with (logs / f'{unit.unit.replace("/", "_")}.{attempt}.log').open('wb') as handle:
        yield handle


def _bounded(argv: Sequence[str | bytes], cwd: Path, env: Mapping[str, str] | Mapping[bytes, bytes],
             output: IO[bytes] | int, limit: float) -> _Ran | _NotStarted:
    """Runs *argv* in a process group of its own; past *limit*, or when the harness itself is
    interrupted, the group is stopped (_stop_group)."""
    try:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=output,
                                   stderr=subprocess.STDOUT, process_group=0)
    except OSError as exc:
        return _NotStarted(f'the run did not start: {exc}')
    try:
        return _Ran(process.wait(timeout=limit), timed_out=False)
    except subprocess.TimeoutExpired:
        return _Ran(_stop_group(process), timed_out=True)
    except BaseException:
        _stop_group(process)
        raise


def _stop_group(process: subprocess.Popen[bytes]) -> int:
    """Sends the process group SIGTERM, which the client passes on to its test, and SIGKILL
    STOP_GRACE_SECONDS later; the exit status."""
    os.killpg(process.pid, signal.SIGTERM)
    try:
        return process.wait(timeout=STOP_GRACE_SECONDS)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        return process.wait()


def _faults(session_dir: Path) -> dict[str, str]:
    """Each unit's journalled faults, joined."""
    faults: dict[str, list[str]] = {}
    for line in journal.read_lines(session_dir)[0]:
        if isinstance(line.record, journal.Fault) and line.record.test_unit is not None:
            faults.setdefault(line.record.test_unit, []).append(line.record.reason)
    return {unit: '; '.join(reasons) for unit, reasons in faults.items()}


def _run_of(collected: collector.CollectedUnit | None, ran: _Ran | _NotStarted, fault: str | None) -> Run:
    """One run as the collector read it from the journal and the unit's files; not measured when it
    did not start, when it left no end there, or when a first attempt ran untraced after all."""
    if isinstance(ran, _NotStarted):
        return Run.not_measured(ran.reason)
    if collected is None:
        stopped = 'stopped at the time limit; ' if ran.timed_out else ''
        why = f'{stopped}no end in the journal, the client exited {ran.returncode}'
        return Run.not_measured(why if fault is None else f'{why}: {fault}')
    untraced = collected.reasons & _NOT_TRACED if collected.attempt == TRACED_ATTEMPT else frozenset()
    ending = _ENDINGS.get(collected.ended)
    if untraced or ending is None:
        why = ', '.join(sorted(reason.value for reason in untraced)) or collected.ended.value
        return Run.not_measured(f'ran {why}')
    return Run(ending, collected.exit_code, collected.signal, collected.cpu_seconds, collected.tracer_cpu_seconds,
               collected.wall_seconds, None)


def _uses_ptrace(unit: HarnessUnit, tracer: Tracer, base: Mapping[str, str],
                 measuring: Measuring) -> bool | _Undiagnosed:
    """Whether *unit*'s own processes call ptrace, read from one more run of it under the production
    trace with ptrace added; _Undiagnosed when that run left no trace to read."""
    scratch = Path(tempfile.mkdtemp(prefix='ptrace-', dir=measuring.work))
    paths = TracePaths(scratch / 'trace', scratch / 'lock')
    env = {**base, **unit.env, 'TMPDIR': str(scratch)}
    preload = env.get('LD_PRELOAD')
    argv, added = strace_command(
        tracer, paths, [os.fsencode(word) for word in unit.argv],
        preload=None if preload is None else os.fsencode(preload), also_trace=(*UNIT_TRACE_CALLS, _PTRACE),
    )
    cwd = _cwd(unit, measuring.checkout)
    ran = _bounded(argv, cwd, {**{os.fsencode(name): os.fsencode(value) for name, value in env.items()}, **added},
                   subprocess.DEVNULL, measuring.limit_seconds)
    if isinstance(ran, _NotStarted):
        return _Undiagnosed(ran.reason)
    if not _tracer_finished(paths.lock, time.monotonic() + TRACER_WAIT_SECONDS):
        return _Undiagnosed(f'the diagnostic tracer still held {paths.lock} after {TRACER_WAIT_SECONDS:.0f}s')
    try:
        trace = paths.trace.read_bytes()
    except FileNotFoundError:
        return _Undiagnosed(f'the diagnostic trace left no trace file, its tracer exited {ran.returncode}')
    given = read_given(trace, PurePosixPath(cwd), also=frozenset({_PTRACE}))
    return any(traced.call.name == _PTRACE for traced in given.other_calls)


def _tracer_finished(lock: Path, deadline: float) -> bool:
    """Whether the diagnostic tracer is gone by *deadline*, once the traced command has been reaped: at
    once when it never created its lock, else when the lock is free."""
    while lock.exists() and not lock_released(lock):
        if time.monotonic() >= deadline:
            return False
        threading.Event().wait(_POLL_SECONDS)
    return True


@dataclass(frozen=True)
class Unreadable:
    """A file that starts as an ELF file and that the content-identity reader refused, and why."""

    reason: str


class Verdict(StrEnum):
    SAME = 'same'
    DIFFERS = 'differs'
    ONLY_IN_FIRST = 'only_in_first'
    ONLY_IN_SECOND = 'only_in_second'
    UNREADABLE = 'unreadable'


@dataclass(frozen=True)
class ProgramComparison:
    """One program of two builds: the verdict, the sections that differ, and why it could not be read."""

    program: str
    verdict: Verdict
    sections: tuple[str, ...]
    reason: str | None

    def to_wire(self) -> dict[str, Any]:
        return {'program': self.program, 'verdict': self.verdict.value, 'sections': list(self.sections),
                'reason': self.reason}


@dataclass(frozen=True)
class BuildComparison:
    """Two target directories and every program either holds."""

    first: str
    second: str
    programs: tuple[ProgramComparison, ...]

    def differ(self) -> list[str]:
        return [program.program for program in self.programs if program.verdict is Verdict.DIFFERS]

    def to_wire(self) -> dict[str, Any]:
        return {'schema': BUILDS_SCHEMA, 'first': self.first, 'second': self.second,
                'programs': [program.to_wire() for program in self.programs], 'differ': self.differ()}


def scan_programs(target: Path) -> dict[str, ContentIdentity | Unreadable]:
    """Every ELF file in a deps directory of the target directory *target*, by its path relative to it."""
    found: dict[str, ContentIdentity | Unreadable] = {}
    for pattern in _DEPS_PATTERNS:
        for path in target.glob(pattern):
            if not (path.is_file() and is_elf(path)):
                continue
            try:
                found[path.relative_to(target).as_posix()] = content_identity(path)
            except (ElfError, OSError) as exc:
                found[path.relative_to(target).as_posix()] = Unreadable(str(exc))
    return dict(sorted(found.items()))


def compare_identities(
    first: Mapping[str, ContentIdentity | Unreadable], second: Mapping[str, ContentIdentity | Unreadable],
) -> tuple[ProgramComparison, ...]:
    """A comparison per program either build holds, by program."""
    return tuple(_compared(program, first.get(program), second.get(program))
                 for program in sorted(first.keys() | second.keys()))


def _compared(program: str, first: ContentIdentity | Unreadable | None,
              second: ContentIdentity | Unreadable | None) -> ProgramComparison:
    if first is None:
        return ProgramComparison(program, Verdict.ONLY_IN_SECOND, (), None)
    if second is None:
        return ProgramComparison(program, Verdict.ONLY_IN_FIRST, (), None)
    if isinstance(first, Unreadable):
        return ProgramComparison(program, Verdict.UNREADABLE, (), first.reason)
    if isinstance(second, Unreadable):
        return ProgramComparison(program, Verdict.UNREADABLE, (), second.reason)
    if first.digest == second.digest:
        return ProgramComparison(program, Verdict.SAME, (), None)
    return ProgramComparison(program, Verdict.DIFFERS, differing_sections(first, second), None)


def compare_builds(first: Path, second: Path) -> BuildComparison:
    return BuildComparison(str(first), str(second), compare_identities(scan_programs(first), scan_programs(second)))


def render_comparison(comparison: BuildComparison) -> str:
    """A row per program, then the counts and the programs whose contents differ."""
    def verdict(program: ProgramComparison) -> str:
        if program.verdict is Verdict.DIFFERS:
            return f'differs: {", ".join(program.sections) or "the ELF header"}'
        if program.verdict is Verdict.UNREADABLE:
            return f'unreadable: {program.reason}'
        named = {Verdict.ONLY_IN_FIRST: comparison.first, Verdict.ONLY_IN_SECOND: comparison.second}
        return f'only in {named[program.verdict]}' if program.verdict in named else program.verdict.value

    counts = {member: sum(program.verdict is member for program in comparison.programs) for member in Verdict}
    return '\n'.join([
        *_table(('program', 'verdict'), [(program.program, verdict(program)) for program in comparison.programs]),
        '',
        f'{len(comparison.programs)} programs: {counts[Verdict.SAME]} same, {counts[Verdict.DIFFERS]} differ, '
        f'{counts[Verdict.ONLY_IN_FIRST] + counts[Verdict.ONLY_IN_SECOND]} in one build only, '
        f'{counts[Verdict.UNREADABLE]} unreadable',
        f'contents differ: {", ".join(comparison.differ()) or "none"}',
    ]) + '\n'


def main(argv: Sequence[str]) -> int:
    parser = _parser()
    arguments = parser.parse_args(argv)
    try:
        if arguments.command == 'units':
            return _units(arguments)
        if arguments.command == 'measure':
            return _measure(parser, arguments)
        return _compare_builds(parser, arguments)
    except (DocumentError, HarnessError) as exc:
        print(exc, file=sys.stderr)
        return 1


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='verify_units_trace_cost.py', description='What tracing costs a class of test units (A8.5).')
    commands = parser.add_subparsers(dest='command', required=True)
    units = commands.add_parser('units', help='print a units document').add_subparsers(dest='source', required=True)
    nextest = units.add_parser('nextest', help='from the JSON of cargo nextest list --message-format json')
    nextest.add_argument('--list', required=True, metavar='FILE', help="the listing, or '-' for stdin")
    nextest.add_argument('--pass', dest='build_pass', required=True, metavar='PASS', help='e.g. debug or release')
    scripts = units.add_parser('scripts', help='one unit per script path')
    scripts.add_argument('--class', dest='unit_class', required=True, choices=[member.value for member in TestUnitClass])
    scripts.add_argument('--start', required=True, metavar='CMD', help="the command a script is given to, e.g. 'bash'")
    scripts.add_argument('paths', nargs='+', metavar='PATH')
    measuring = commands.add_parser('measure', help='run each unit traced and untraced, and compare')
    measuring.add_argument('--units', required=True, metavar='FILE', help="a units document, or '-' for stdin")
    measuring.add_argument('--policy', required=True, type=Path, metavar='FILE', help="the project's policy file")
    measuring.add_argument('--checkout', type=Path, default=Path.cwd(), metavar='DIR',
                           help='what relative unit directories are joined to (default: here)')
    measuring.add_argument('--limit', type=float, default=RUN_LIMIT_SECONDS, metavar='SECONDS', help='per run')
    measuring.add_argument('--logs', type=Path, metavar='DIR', help="keep each run's output here")
    measuring.add_argument('--work', type=Path, metavar='DIR',
                           help='keep the client, store and session here (default: a temporary directory, removed)')
    measuring.add_argument('--json', type=Path, metavar='FILE', help='also write the JSON document here')
    builds = commands.add_parser('compare-builds', help='compare the test programs of two target directories')
    builds.add_argument('first', type=Path, metavar='A')
    builds.add_argument('second', type=Path, metavar='B')
    builds.add_argument('--json', type=Path, metavar='FILE', help='also write the JSON document here')
    return parser


def _units(arguments: argparse.Namespace) -> int:
    if arguments.source == 'nextest':
        listing = sys.stdin.read() if arguments.list == '-' else Path(arguments.list).read_text()
        document = units_from_nextest(listing, arguments.build_pass, arguments.list)
    else:
        document = units_from_scripts(TestUnitClass(arguments.unit_class), shlex.split(arguments.start),
                                      arguments.paths)
    print(json.dumps(document.to_wire(), indent=2))
    return 0


def _measure(parser: argparse.ArgumentParser, arguments: argparse.Namespace) -> int:
    text = sys.stdin.read() if arguments.units == '-' else Path(arguments.units).read_text()
    document = load_units(text, arguments.units)
    checkout: Path = arguments.checkout.absolute()
    policy: Path = arguments.policy.absolute()
    if not policy.is_file():
        parser.error(f'the policy {policy} is not a file')
    work = Path(tempfile.mkdtemp(prefix='df-trace-cost-')) if arguments.work is None else arguments.work.absolute()
    try:
        if work.resolve().is_relative_to(checkout.resolve()):
            parser.error(f'the work directory {work} lies in the checkout {checkout}; units would see it')
        measured = measure(document, Measuring(checkout, policy, work, arguments.limit, arguments.logs))
    finally:
        if arguments.work is None:
            shutil.rmtree(work, ignore_errors=True)
    if arguments.json is not None:
        arguments.json.write_text(json.dumps(measured.to_wire(), indent=2) + '\n')
    print(render_measurement(measured), end='')
    return 0


def _compare_builds(parser: argparse.ArgumentParser, arguments: argparse.Namespace) -> int:
    for directory in (arguments.first, arguments.second):
        if not directory.is_dir():
            parser.error(f'{directory} is not a directory')
    comparison = compare_builds(arguments.first, arguments.second)
    if arguments.json is not None:
        arguments.json.write_text(json.dumps(comparison.to_wire(), indent=2) + '\n')
    print(render_comparison(comparison), end='')
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
