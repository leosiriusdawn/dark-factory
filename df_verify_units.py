"""The test-unit cache's entry: the calls of plans/verify-result-cache-prd-a8-recorded-runs.md A8.4,
each handed over to the module under orchestrator/verify_cache/units/ that owns it.

$DF_VERIFY_UNITS is the compiled client df_verify_units_client.c, which ``--build DIR`` makes. The
client runs ``run`` itself, so no interpreter starts for each test, and it execs every other call to
this file: ``prepare`` once per session and policy (units/client_setup.py) and ``collect``, the
session's detached collector (units/collector.py). The first of ``prepare``, ``begin`` and ``open`` in a
session the canary is due in runs it before anything else (units/canary.py). ``begin`` answers, before a pass's build,
which of its programs to build (units/begin.py), and with ``--show`` why for each; a late collector
exits 1 as an unreadable document does. ``open`` decides every unit of a built pass and prints the
build answer (units/open_pass.py); a document it cannot read exits 1, and the caller then builds and
runs everything. ``decide`` decides one unit of a class decided at run and writes its
decision (units/decide.py::decide_at_run); the client calls it once before such a unit's first
attempt, and runs the unit when it fails. ``later-run`` says whether a unit that failed although its
recording held is run again, and for how long (units/later_runs.py::grant); the client calls it
before each such run and makes none when no limit file is left or the call fails. ``session --store`` prepares a session on a
private store, for use by hand or by a fixture; new_session is that call for a caller in Python.
``close`` stops the collector, builds the session's report and writes it as report.json
(units/session.py), and prints one line per unit from it, with ``--show`` everything each of its
collected attempts observed and wrote, and one line per divergence. It names on stderr each journal Fault, and each journal line
that is no record, for which it exits 1, as it does for a late collector or a report it cannot build.
A session ``session --store`` prepared carries the PRIVATE_STORE mark naming its store, and its
recordings file is that store's snapshot; close of such a session admits the report into the store
as the dispatcher admits a verify's (units/admit.py). ``run`` given to this file execs the client, so both answer
the same calls.
"""
from __future__ import annotations

import argparse
import asyncio
import os
import shlex
import socket
import sqlite3
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Final, NoReturn

from orchestrator.verify_cache.instants import utc_now
from orchestrator.verify_cache.modes import VERIFY_ROLES, VerifyRole
from orchestrator.verify_cache.units import (
    admit,
    begin,
    canary,
    client_setup,
    collector,
    decide,
    journal,
    later_runs,
    open_pass,
    tagged_fields,
)
from orchestrator.verify_cache.units import session as session_report
from orchestrator.verify_cache.units.documents import (
    CLIENT_VARIABLE,
    ON_VARIABLE,
    SESSION_VARIABLE,
    SESSION_VARIABLE_PREFIX,
    STARTER_VARIABLE,
    BuildAnswer,
    CanaryState,
    ClassState,
    Divergence,
    DocumentError,
    FlakeDebt,
    Session,
    SessionReport,
    SpotCheck,
    TestUnitClass,
    TestUnitDecision,
    TestUnitEnding,
    TestUnitReport,
    dump_build_answer,
    dump_session,
)
from orchestrator.verify_cache.units.pins import PinSubject
from orchestrator.verify_cache.units.store import TestUnitStore

from df_child_trace import (
    COMMAND_TOKEN,
    CPU_TOKEN,
    FINAL_WAIT_SECONDS,
    LOCK_TOKEN,
    PRELOAD_ENV,
    PRELOAD_TOKEN,
    TRACE_TOKEN,
    Compiled,
    NotCompiled,
    NotTracing,
    ShimNotBuilt,
    Tracer,
    build_shim,
    compile_c,
    probe_tracer,
)

#: Inside a private store: the sessions ``session --store`` prepares, the store and the built client.
SESSIONS_DIR: Final = 'sessions'
STORE_FILE: Final = 'verify_cache.db'
BIN_DIR: Final = 'bin'
RECORDINGS_FILE: Final = 'recordings'
#: How long a session prepared by hand lasts before its collector ends by itself.
SESSION_LIFETIME: Final = timedelta(hours=24)
#: How long close waits for the collector to stop and every ended unit's trace to be final.
CLOSE_WAIT_SECONDS: Final = 60.0
#: The verify event a private store's admissions cite: a private store records no verify events,
#: yet every admission must cite one (R2), so each cites this one.
PRIVATE_STORE_EVENT_ID: Final = 1
CLIENT_SOURCE: Final = Path(__file__).with_name('df_verify_units_client.c')
#: This file, as the client is built to exec it and prepare starts the collector through it.
ENTRY: Final = Path(__file__).absolute()
_CLIENT_FLAGS: Final = ('-std=c99', '-O2', '-Wall', '-Wextra')
_RUN: Final = 'run'


def spawn_collector(session_dir: Path) -> None:
    """Starts the session's collector through ENTRY, the file this prepare runs as."""
    client_setup.spawn_collector(session_dir, entry=ENTRY)


def run_canary(directory: Path, shim: Path) -> client_setup.CanaryRun:
    """The canary run in *directory* through the client built beside *shim*, which a session's first
    call finds built already."""
    built = build(shim.parent)
    if isinstance(built, NotCompiled):
        return client_setup.CanaryRun(CanaryState.FAILED, built.reason)
    return canary.run_canary(directory, built.path, canary.Seams(shim=shim))


@dataclass(frozen=True)
class Seams:
    """What the calls ask of the world: the wall clock, the host's name, the tracer probe, the
    collector's spawn, a directory's git top level, the canary of a directory and a shim, the
    collector's and the report's own seams and exec."""

    clock: Callable[[], datetime] = utc_now
    host: Callable[[], str] = socket.gethostname
    probe: Callable[[Path], Tracer | NotTracing] = probe_tracer
    spawn_collector: Callable[[Path], None] = spawn_collector
    top_level: Callable[[Path], Path] = client_setup.git_top_level
    canary: Callable[[Path, Path], client_setup.CanaryRun] = run_canary
    collector: collector.Seams = collector.REAL_SEAMS
    report: session_report.Seams = session_report.REAL_SEAMS
    execv: Callable[[str, list[str]], NoReturn] = os.execv


REAL_SEAMS: Final = Seams()


def build(directory: Path) -> Compiled | NotCompiled:
    """The shim, then the client, compiled into *directory* (each reused when already built), with
    client_defines baked in, so a changed name builds a new client."""
    shim = build_shim(directory)
    if isinstance(shim, ShimNotBuilt):
        return NotCompiled(shim.reason)
    return compile_c(CLIENT_SOURCE, directory, flags=_CLIENT_FLAGS, defines=client_defines(shim.path), suffix='')


def client_defines(shim: Path) -> dict[str, str | int]:
    """What the client is compiled with: this interpreter, this file and *shim*, and every name,
    token and constant it shares with Python, each taken from its one home here. DF_VU_CLASSES is
    the TestUnitClass values, each ended by a NUL."""
    reasons = journal.UntracedReason
    return {
        'DF_VU_PYTHON': sys.executable, 'DF_VU_ENTRY': str(ENTRY), 'DF_VU_SHIM': str(shim),
        'DF_VU_VARIABLE_PREFIX': SESSION_VARIABLE_PREFIX, 'DF_VU_SESSION_VARIABLE': SESSION_VARIABLE,
        'DF_VU_STARTER_VARIABLE': STARTER_VARIABLE,
        'DF_VU_JOURNAL': journal.JOURNAL, 'DF_VU_UNITS_DIR': journal.UNITS_DIR, 'DF_VU_CLIENT_DIR': journal.CLIENT_DIR,
        'DF_VU_COMMAND_FILE': journal.COMMAND, 'DF_VU_TRACE_FILE': journal.TRACE,
        'DF_VU_TRACE_LOCK': journal.TRACE_LOCK, 'DF_VU_TRACER_CPU': journal.TRACER_CPU,
        'DF_VU_OUTPUTS_DIR': journal.OUTPUTS_DIR, 'DF_VU_UNTRACED_MARK': journal.UNTRACED_MARK,
        'DF_VU_UNIT_TEMP_PREFIX': journal.UNIT_TEMP_PREFIX,
        'DF_VU_LATER_RUN_PREFIX': journal.LATER_RUN_PREFIX, 'DF_VU_LATER_LIMIT': journal.LATER_LIMIT,
        'DF_VU_LATER_OUTPUT': journal.LATER_OUTPUT, 'DF_VU_LATER_RUNS': later_runs.MAX_LATER_RUNS,
        'DF_VU_LATER_OVERHEAD_MS': round(later_runs.OVERHEAD_SECONDS * 1000),
        'DF_VU_TRACER_WAIT_MS': round(FINAL_WAIT_SECONDS * 1000),
        'DF_VU_CLASS_OFF': reasons.CLASS_OFF.value,
        'DF_VU_LATER_ATTEMPT': reasons.LATER_ATTEMPT.value, 'DF_VU_RETRY': reasons.RETRY.value,
        'DF_VU_CANARY_FAILED': reasons.CANARY_FAILED.value,
        'DF_VU_NEVER_TRACE': reasons.NEVER_TRACE.value, 'DF_VU_OFFLINE': reasons.OFFLINE.value,
        'DF_VU_NO_TRACER': reasons.NO_TRACER.value,
        'DF_VU_CLASSES': ''.join(f'{member.value}\0' for member in TestUnitClass),
        'DF_VU_CONF_VERSION': client_setup.CONF_VERSION.decode(),
        'DF_VU_COMMAND_VERSION': collector.COMMAND_VERSION.decode(), 'DF_VU_FIELDS_END': tagged_fields.END,
        'DF_VU_FNV_OFFSET': client_setup.FNV_OFFSET, 'DF_VU_FNV_PRIME': client_setup.FNV_PRIME,
        'DF_VU_UNIT_TEMP_PLACEHOLDER': collector.UNIT_TEMP_PLACEHOLDER,
        'DF_VU_CHECKOUT_PLACEHOLDER': collector.CHECKOUT_PLACEHOLDER,
        'DF_VU_OUTPUT_PLACEHOLDER_PREFIX': collector.OUTPUT_PLACEHOLDER_PREFIX,
        'DF_VU_OUTPUT_PLACEHOLDER_SUFFIX': collector.OUTPUT_PLACEHOLDER_SUFFIX,
        'DF_VU_DECIDED_DIR': journal.DECIDED_DIR, 'DF_VU_HELD': journal.HELD,
        'DF_VU_HELD_COMMAND': journal.HELD_COMMAND, 'DF_VU_HELD_VERSION': decide.HELD_VERSION.decode(),
        'DF_VU_REPLAY': TestUnitDecision.REPLAY.value, 'DF_VU_DECIDED_AT_OPEN': decide.DECIDED_AT_OPEN.value,
        'DF_VU_CALL_DEADLINE_SECONDS': open_pass.CALL_DEADLINE_SECONDS,
        'DF_VU_TRACE_TOKEN': TRACE_TOKEN, 'DF_VU_PRELOAD_TOKEN': PRELOAD_TOKEN, 'DF_VU_LOCK_TOKEN': LOCK_TOKEN,
        'DF_VU_CPU_TOKEN': CPU_TOKEN, 'DF_VU_COMMAND_TOKEN': COMMAND_TOKEN, 'DF_VU_PRELOAD_ENV': PRELOAD_ENV,
    }


def main(argv: Sequence[str], *, seams: Seams = REAL_SEAMS) -> int:
    if list(argv[:1]) == [_RUN]:
        return _run(argv, seams)
    parser = _parser()
    arguments = parser.parse_args(argv)
    if (arguments.build is None) == (arguments.call is None):
        parser.error('give either --build DIR or one call')
    if arguments.build is not None:
        return _build(arguments.build)
    calls: dict[str, Callable[[argparse.Namespace, Seams], int]] = {
        'session': _session, 'prepare': _prepare, 'collect': _collect, 'begin': _begin, 'open': _open,
        'decide': _decide, 'later-run': _later_run, 'close': _close,
    }
    return calls[arguments.call](arguments, seams)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='df_verify_units.py', description='The test-unit cache (A8.4 The calls).')
    parser.add_argument('--build', type=Path, metavar='DIR', help='compile the client and shim into DIR and print the client')
    calls = parser.add_subparsers(dest='call')
    session = calls.add_parser('session', help='prepare a session on a private store and print its exports')
    session.add_argument('--store', type=Path, required=True, metavar='DIR')
    session.add_argument('--on', action='append', default=[], choices=[member.value for member in TestUnitClass],
                         help='a class whose state is on (repeatable); every other class is in log')
    session.add_argument('--client', metavar='PATH', help='the built client (default: build it into DIR/bin)')
    session.add_argument('--role', choices=VERIFY_ROLES, default='task')
    prepare = calls.add_parser('prepare', help="write the client's conf for one policy (the client calls this)")
    prepare.add_argument('--session', type=Path, required=True, metavar='DIR')
    prepare.add_argument('--policy', required=True, metavar='FILE')
    prepare.add_argument('--shim', type=Path, required=True, metavar='FILE')
    collect = calls.add_parser('collect', help="serve as the session's collector (prepare starts it)")
    collect.add_argument('--session', type=Path, required=True, metavar='DIR')
    begun = calls.add_parser('begin', help="answer which programs a pass has to build, before its build")
    _pass_arguments(begun)
    begun.add_argument('--show', action='store_true', help='also print, on stderr, why each program is built')
    _pass_arguments(calls.add_parser('open', help="decide every unit of a built pass and print the build answer"))
    decided = calls.add_parser('decide', help='decide one unit of a class decided at run (the client calls this)')
    decided.add_argument('--session', type=Path, required=True, metavar='DIR')
    decided.add_argument('--class', dest='unit_class', required=True,
                         choices=[member.value for member in TestUnitClass if member is not decide.DECIDED_AT_OPEN])
    decided.add_argument('--unit', required=True)
    decided.add_argument('--policy', required=True, metavar='FILE', help='the absolute path the client was given')
    later = calls.add_parser('later-run', help='say whether a failed unit is run again (the client calls this)')
    later.add_argument('--session', type=Path, required=True, metavar='DIR')
    later.add_argument('--unit', required=True)
    later.add_argument('--unit-dir', required=True, metavar='NAME', help="the first attempt's directory under units/")
    later.add_argument('--unit-temp', required=True, metavar='DIR', help="the run's own temporary directory")
    later.add_argument('--number', type=int, required=True, help='which later run, from 1')
    later.add_argument('--first-seconds', type=float, required=True, help='how long the first attempt took')
    later.add_argument('--elapsed', type=float, required=True, help='how long ago run was called for the unit')
    later.add_argument('--limit', type=float, help='the seconds the runner gives the unit (default: unlimited)')
    close = calls.add_parser('close', help='stop the collector and print each collected unit')
    close.add_argument('--session', type=Path, metavar='DIR', help=f'default: ${SESSION_VARIABLE}')
    close.add_argument('--show', action='store_true', help='also print every observation, write and live item')
    return parser


def _pass_arguments(call: argparse.ArgumentParser) -> None:
    """The arguments of a call made once per pass, begin's and open's."""
    call.add_argument('--programs', type=Path, required=True, metavar='FILE')
    call.add_argument('--policy', type=Path, required=True, metavar='FILE')
    call.add_argument('--session', type=Path, metavar='DIR', help=f'default: ${SESSION_VARIABLE}')
    call.add_argument('--shim', type=Path, metavar='FILE', help=f'default: the shim built beside ${CLIENT_VARIABLE}')


def _build(directory: Path) -> int:
    built = build(directory)
    if isinstance(built, NotCompiled):
        print(built.reason, file=sys.stderr)
        return 1
    print(built.path)
    return 0


def _session(arguments: argparse.Namespace, seams: Seams) -> int:
    store: Path = arguments.store
    client: str | None = arguments.client
    if client is None:
        built = build(store / BIN_DIR)
        if isinstance(built, NotCompiled):
            print(built.reason, file=sys.stderr)
            return 1
        client = str(built.path)
    on = frozenset(member for member in TestUnitClass if member.value in arguments.on)
    prepared = new_session(store, client, on=on, role=_role(arguments.role), seams=seams)
    for name, value in prepared.exports.items():
        print(f'export {name}={shlex.quote(value)}')
    return 0


@dataclass(frozen=True)
class PreparedSession:
    """A session prepared on a private store: its directory, and the variables it hands a command,
    in the order they are printed."""

    directory: Path
    exports: Mapping[str, str]


def new_session(
    store: Path, client: str, *, on: frozenset[TestUnitClass], role: VerifyRole, seams: Seams = REAL_SEAMS,
) -> PreparedSession:
    """A new session directory under *store*, its session.json written: the classes in *on* are on and
    every other in log, the store's pins pinned, nothing else known (no retry, no warm base, no flake
    debt, no spot check, no canary), lasting SESSION_LIFETIME. *client* is the built client it names.
    Its recordings file is the store's snapshot, and its PRIVATE_STORE mark names *store*."""
    registry = TestUnitStore(store / STORE_FILE)
    pins = asyncio.run(registry.pins())
    recordings = asyncio.run(registry.snapshot())
    now = seams.clock()
    sessions = store / SESSIONS_DIR
    sessions.mkdir(parents=True, exist_ok=True)
    session_dir = Path(tempfile.mkdtemp(prefix=f'{now:%Y%m%dT%H%M%S}-', dir=sessions)).absolute()
    session = Session(
        role=role, retry=False, warm_base=False,
        classes=MappingProxyType({
            member: ClassState.ON if member in on else ClassState.LOG for member in TestUnitClass
        }),
        pinned_units=frozenset(pin.subject for pin in pins if pin.subject_kind is PinSubject.TEST_UNIT),
        pinned_programs=frozenset(pin.subject for pin in pins if pin.subject_kind is PinSubject.PROGRAM),
        flake_debt=FlakeDebt(readable=True, units=frozenset()), spot_check=SpotCheck(0.0, session_dir.name),
        canary=CanaryState.NOT_DUE, stop_at=now + SESSION_LIFETIME, recordings=str(session_dir / RECORDINGS_FILE),
    )
    decide.write_recordings(session_dir / RECORDINGS_FILE, recordings)
    (session_dir / journal.PRIVATE_STORE).write_text(str(store.absolute()))
    (session_dir / journal.SESSION_FILE).write_text(dump_session(session))
    return PreparedSession(session_dir, MappingProxyType({
        CLIENT_VARIABLE: client, SESSION_VARIABLE: str(session_dir),
        ON_VARIABLE: ','.join(member.value for member in TestUnitClass if member in on),
    }))


def _role(text: str) -> VerifyRole:
    return next(role for role in VERIFY_ROLES if role == text)


def _prepare(arguments: argparse.Namespace, seams: Seams) -> int:
    try:
        client_setup.prepare(
            arguments.session, arguments.policy, shim=arguments.shim, probe=seams.probe,
            spawn_collector=seams.spawn_collector, host=seams.host(), clock=seams.clock, top_level=seams.top_level,
            canary=lambda directory: seams.canary(directory, arguments.shim),
        )
    except (client_setup.PolicyRefused, DocumentError, OSError) as exc:
        print(f'prepare {arguments.policy}: {exc}', file=sys.stderr)
        return 1
    return 0


def _collect(arguments: argparse.Namespace, seams: Seams) -> int:
    collector.Collector(arguments.session, seams.collector).serve()
    return 0


#: The faults a call made once per pass reports on one line and exits 1 on: a refused policy, a
#: document that cannot be read, a file it cannot reach, and git failing on the checkout.
_PASS_FAULTS: Final = (client_setup.PolicyRefused, DocumentError, OSError, subprocess.CalledProcessError)


def _begin(arguments: argparse.Namespace, seams: Seams) -> int:
    located = _pass_session(arguments)
    if located is None:
        return 2
    session_dir, shim = located

    def prepare(session: Path, policy: Path) -> Path:
        return client_setup.prepare(
            session, policy, shim=shim, probe=seams.probe, spawn_collector=seams.spawn_collector, host=seams.host(),
            clock=seams.clock, top_level=seams.top_level, canary=lambda directory: seams.canary(directory, shim),
        )

    try:
        begun = begin.begin_pass(
            session_dir, arguments.programs, arguments.policy, begin.Seams(prepare, seams.collector), environ=os.environ,
        )
    except _PASS_FAULTS as exc:
        print(f'begin {arguments.programs}: {exc}', file=sys.stderr)
        return 1
    if isinstance(begun, collector.Late):
        print(f'begin: the collector was late: {begun.reason}', file=sys.stderr)
        return 1
    if arguments.show:
        for verdict in begun.verdicts:
            print(_verdict_line(verdict, begun.answer), file=sys.stderr)
    print(dump_build_answer(begun.answer))
    return 0


def _verdict_line(verdict: begin.Verdict, answer: BuildAnswer) -> str:
    if isinstance(verdict, begin.LeftOut):
        how = 'left out' if verdict.program not in answer.build else 'would be left out'
        return f'begin: {verdict.program} {how}, {len(verdict.units)} tests'
    line = f'begin: {verdict.program} built: {verdict.reason.value}'
    if verdict.unit is not None:
        line += f' {verdict.unit}'
    if verdict.unit_reason is not None:
        line += f' {verdict.unit_reason.value}'
    if verdict.differed:
        line += ', the launch differs in ' + ' '.join(verdict.differed)
    return line


def _pass_session(arguments: argparse.Namespace) -> tuple[Path, Path] | None:
    """The session directory and shim a call made once per pass names; None, said on stderr, when
    it names either nowhere."""
    named = arguments.session or os.environ.get(SESSION_VARIABLE)
    shim = arguments.shim or _shim_beside_client()
    if not named or shim is None:
        print(f'{arguments.call} needs --session or ${SESSION_VARIABLE}, and --shim or a built ${CLIENT_VARIABLE}',
              file=sys.stderr)
        return None
    return Path(named), shim


def _open(arguments: argparse.Namespace, seams: Seams) -> int:
    located = _pass_session(arguments)
    if located is None:
        return 2
    session_dir, shim = located
    open_seams = open_pass.Seams(
        shim=shim, probe=seams.probe, spawn_collector=seams.spawn_collector, host=seams.host(), clock=seams.clock,
        top_level=seams.top_level, canary=lambda directory: seams.canary(directory, shim),
    )
    try:
        answer = open_pass.open_pass(session_dir, arguments.programs, arguments.policy, open_seams)
    except _PASS_FAULTS as exc:
        print(f'open {arguments.programs}: {exc}', file=sys.stderr)
        return 1
    print(dump_build_answer(answer))
    return 0


def _decide(arguments: argparse.Namespace, seams: Seams) -> int:
    session_dir: Path = arguments.session
    try:
        checkout = collector.checkout_from_conf(session_dir, client_setup.policy_key(arguments.policy))
        decide.decide_at_run(session_dir, TestUnitClass(arguments.unit_class), arguments.unit, checkout)
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        print(f'decide {arguments.unit}: {exc}', file=sys.stderr)
        return 1
    return 0


def _later_run(arguments: argparse.Namespace, seams: Seams) -> int:
    attempt = later_runs.FirstAttempt(
        test_unit=arguments.unit, unit_dir=arguments.unit_dir, seconds=arguments.first_seconds,
        limit_seconds=arguments.limit, elapsed_seconds=arguments.elapsed, unit_temp=arguments.unit_temp,
    )
    try:
        answer = later_runs.grant(arguments.session, attempt, arguments.number, seams.clock())
    except (ValueError, OSError) as exc:
        print(f'later-run {arguments.unit}: {exc}', file=sys.stderr)
        return 1
    if isinstance(answer, later_runs.Refused):
        print(f'later-run {arguments.unit}: run {arguments.number} is not made: {answer.reason}', file=sys.stderr)
    return 0


def _shim_beside_client() -> Path | None:
    """The shim build made beside $DF_VERIFY_UNITS, compiled again only if it is missing."""
    client = os.environ.get(CLIENT_VARIABLE)
    if not client:
        return None
    shim = build_shim(Path(client).parent)
    return None if isinstance(shim, ShimNotBuilt) else shim.path


def _close(arguments: argparse.Namespace, seams: Seams) -> int:
    named = arguments.session or os.environ.get(SESSION_VARIABLE)
    if not named:
        print(f'close needs --session or ${SESSION_VARIABLE}', file=sys.stderr)
        return 2
    session_dir = Path(named)
    stopped = collector.stop(session_dir, seams.collector.clock() + CLOSE_WAIT_SECONDS, seams.collector)
    reported = _report(session_dir, seams)
    if reported is not None:
        _print_units(reported, collector.load_collected(session_dir), show=arguments.show)
        for divergence in reported.divergences:
            print(_divergence_line(divergence))
    records = [line.record for line in journal.read_lines(session_dir)[0]]
    for fault in (record for record in records if isinstance(record, journal.Fault)):
        print(f'close: fault for {fault.test_unit or "the session"}: {fault.reason}', file=sys.stderr)
    unreadable = [record for record in records if isinstance(record, journal.JournalError)]
    for error in unreadable:
        print(f'close: skipped a journal line that is no record: {error}', file=sys.stderr)
    if isinstance(stopped, collector.Late):
        print(f'close: {stopped.reason}', file=sys.stderr)
    return 1 if reported is None or unreadable or isinstance(stopped, collector.Late) else 0


def _report(session_dir: Path, seams: Seams) -> SessionReport | None:
    """The session's report, written as report.json and admitted into its private store if it has
    one; None, named on stderr, when it cannot be built, written or admitted."""
    try:
        report = session_report.build_report(session_dir, seams.report)
        session_report.write_report(session_dir, report)
        mark = session_dir / journal.PRIVATE_STORE
        if mark.exists():
            asyncio.run(_admit(TestUnitStore(Path(mark.read_text()) / STORE_FILE), report, session_dir.name))
    except (ValueError, OSError, sqlite3.Error) as exc:
        print(f'close: no report for {session_dir}: {exc}', file=sys.stderr)
        return None
    return report


async def _admit(store: TestUnitStore, report: SessionReport, run_id: str) -> None:
    """Admits *report*, every class of it, into the private store as the dispatcher admits a verify's
    reports (admit.py), citing PRIVATE_STORE_EVENT_ID."""
    await admit.admit_reports(
        store, [report], evidence_event_id=PRIVATE_STORE_EVENT_ID, run_id=run_id, classes=frozenset(TestUnitClass),
    )


def _print_units(report: SessionReport, collected: Sequence[collector.CollectedUnit], *, show: bool) -> None:
    recorded = {run.test_unit for run in report.recordings}
    attempts_of: dict[str, list[collector.CollectedUnit]] = {}
    for attempt in collected:
        attempts_of.setdefault(attempt.test_unit, []).append(attempt)
    for unit in report.units:
        attempts = attempts_of.get(unit.test_unit, [])
        first = next((attempt for attempt in attempts if attempt.attempt == 1), attempts[0] if attempts else None)
        print(_unit_line(unit, first, recorded=unit.test_unit in recorded))
        for attempt in attempts:
            if attempt.fault is not None:
                print(f'  fault {attempt.fault}')
            if show:
                for line in _shown(attempt):
                    print(f'  {line}')


def _unit_line(unit: TestUnitReport, first: collector.CollectedUnit | None, *, recorded: bool) -> str:
    """*unit*'s decision and reason, its ending, its CPU and the tracer's, the variables that differed
    from its recording's, what of its recording no longer answered, and for a unit that ran
    whether it was recorded: the collector's reasons against it, or "at close" when only the
    report's checks refused it (report.json's not_recorded counts them)."""
    how = unit.ended.value
    if first is not None and first.signal is not None:
        how += f' (signal {first.signal})'
    elif first is not None and first.exit_code not in (None, 0):
        how += f' (exit {first.exit_code})'
    line = (f'{unit.test_unit} {unit.decision.value} {unit.reason.value}, {how}, cpu {_seconds(unit.cpu_seconds)}, '
            f'tracer cpu {_seconds(unit.tracer_cpu_seconds)}')
    if unit.differed:
        line += ', differed ' + ' '.join(unit.differed)
    if unit.unheld is not None:
        line += f', no longer answers: {unit.unheld.kind.value} {unit.unheld.path}'
    if unit.ended is TestUnitEnding.REPLAYED:
        return line
    if recorded:
        return f'{line}, recorded'
    if first is None:
        return f'{line}, not recorded'
    if not first.reasons:
        return f'{line}, not recorded at close'
    return f'{line}, not recorded: ' + ', '.join(sorted(reason.value for reason in first.reasons))


def _divergence_line(divergence: Divergence) -> str:
    line = f'divergence {divergence.kind.value} {divergence.subject}'
    if not divergence.later_runs:
        return line
    return f'{line}, later runs: ' + ' '.join(outcome.value for outcome in divergence.later_runs)


def _seconds(seconds: float | None) -> str:
    return '-' if seconds is None else f'{seconds:.3f}s'


def _shown(unit: collector.CollectedUnit) -> list[str]:
    return [
        *(f'observation {item.kind.value} {item.path} {item.answer}' for item in unit.observations),
        *(f'write {item.call} {item.path}' for item in unit.writes),
        *(f'live {item.cause.value} {item.target}' for item in unit.live),
    ]


def _run(argv: Sequence[str], seams: Seams) -> int:
    client = os.environ.get(CLIENT_VARIABLE)
    if not client:
        print(f'run needs ${CLIENT_VARIABLE}, the client --build made', file=sys.stderr)
        return 2
    seams.execv(client, [client, *argv])


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
