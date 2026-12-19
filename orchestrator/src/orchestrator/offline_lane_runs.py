"""How the offline lane runs its children: one streaming launcher, the three detection seams, the outage probe, the worktree provision.

Every sub-run, detection or confirm, streams its child's combined output
straight to a file in its pass directory and leaves a run record beside it
(``orchestrator/src/orchestrator/offline_lane_records.py::RunRecordStore``).
The outage probe (PRD ``plans/offline-lane-red-path-prd.md`` D7) is not a sub-run:
:func:`run_probe` answers a ``ProbeResult``, which the pass writes onto its detect record.
Nor is the provision: :func:`provision_worktree` rebuilds what a reset deleted
from the worktree before any sub-run, and only logs what it did.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple, Protocol, TypeAlias, TypeVar

from shared.lane_probe import LANE_ROLE_VARIABLE, OFFLINE_LANE_ROLE, OUTAGE_EXIT_STATUS
from shared.proc_group import (
    reap_process_groups,
    scan_process_groups_under_path,
    snapshot_process_group,
    spawn_group_leader,
    terminate_process_group,
)
from shared.secret_env import without_account_pool
from shared.verify_admission import nice_prefix

from orchestrator.build_canon import UNPREFIXED, LegLauncher
from orchestrator.offline_lane_names import LEGACY_INFRA_COMMAND, LEGACY_NUMERIC_COMMAND
from orchestrator.offline_lane_nextest import nextest_failures
from orchestrator.offline_lane_records import (
    FIRST_LINE_MAX_CHARS,
    EndedBy,
    FailureRecord,
    LanePass,
    Phase,
    ProbeKind,
    ProbeResult,
    RunRecord,
    RunRecordStore,
    classify_exit,
)
from orchestrator.offline_lane_starvation import (
    HostStallSnapshot,
    PressureMeter,
    host_pressure_totals,
    window_pressure,
)
from orchestrator.pytest_temp_root import private_pytest_temp_root
from orchestrator.verify import (
    _extract_failing_test_ids_from_junit,
    extract_test_outcomes_from_junit,
    parse_pytest_failures,
)
from orchestrator.verify_cmd import parse_config_command, render, with_junitxml

if TYPE_CHECKING:
    from orchestrator.config import LaneCommand
    from orchestrator.offline_lane import CommandRunner, SuiteRunner

logger = logging.getLogger(__name__)

_T = TypeVar('_T')

ProbeSeam: TypeAlias = 'Callable[[LaneCommand, Path], Awaitable[ProbeResult]]'
# The wall-clock bound, in seconds, of one lane run; read at each launch, so a reload reaches the next run.
RunBound: TypeAlias = Callable[[], float]
# The launcher a lane run in a worktree starts through; resolved at each launch, so a reload reaches the next run.
LauncherResolver: TypeAlias = Callable[[Path], Awaitable[LegLauncher]]


async def unprefixed(worktree: Path) -> LegLauncher:
    """The resolver that never starts a run through the build primitive."""
    return UNPREFIXED


# Provisions a reset worktree with a shell command, bounded in seconds; true if it did.
Provisioner: TypeAlias = Callable[[Path, str, float], Awaitable[bool]]

RUN_OFFLINE_DEEP_SCRIPT = 'scripts/run-offline-deep.sh'
# reify's --confirm-failed exit for 'still-failing ids printed, one per line' (reify scripts/reify_verify/confirm.py module docstring).
NUMERIC_CONFIRM_IDS_EXIT = 100
# The first line of a test reify's confirm printed as still failing: its nextest output goes to reify's own log.
UNREPORTED_KIND_LINE = "still failing in reify's confirm, which reports no failure kind"

# reify's H9 host-exclusive runner; `--scope host-infra` takes the H8 Lane-X
# flock itself, so the lane takes none.
RUN_ALL_INFRA_SCRIPT = 'tests/infra/run_all.sh'
INFRA_SCOPE = 'host-infra'

# One H9 per-test verdict line, e.g. '  RESULT: FAIL (test_x.sh)' or
# '  RESULT: PASS (test_y.sh) [flaky: passed on serial retry]'.
INFRA_RESULT_RE = re.compile(r'^\s*RESULT:\s*(?P<verdict>PASS|FAIL|SKIP)\s*\((?P<name>[^)]+)\)')

_INFRA_OUTCOMES = {'PASS': 'passed', 'SKIP': 'skipped'}

_TAIL_CHARS = 2000
_KILL_GRACE_SECS = 2.0
_REAPED = 'reaped'

_PYTEST_OUTCOME = r'\d+ (?:failed|passed|skipped|deselected|xfailed|xpassed|warnings?|errors?|rerun)'
_PYTEST_FINAL_SUMMARY_RE = re.compile(
    rf'^(?:=+ )?(?:no tests ran|{_PYTEST_OUTCOME}(?:, {_PYTEST_OUTCOME})*)'
    r' in \d+(?:\.\d+)?s(?: \(\d+:\d{2}:\d{2}\))?(?: =+)?[ \t]*$',
    re.MULTILINE,
)


class OutputFormat(StrEnum):
    """How a sub-run's output is parsed into failures and ``session_complete``.

    PYTEST: ``session_complete`` is pytest's final summary line being present. Every generic
    command is PYTEST whatever its parse, so a non-pytest one records ``session_complete=False``.
    NEXTEST: the failures are ``orchestrator/src/orchestrator/offline_lane_nextest.py::nextest_failures``.
    PRINTED_IDS: the failures are the ids printed on NUMERIC_CONFIRM_IDS_EXIT, each with UNREPORTED_KIND_LINE.
    INFRA, NEXTEST and PRINTED_IDS: ``session_complete`` is the run having ended by exit, not by signal.
    """

    PYTEST = 'pytest'
    INFRA = 'infra'
    NEXTEST = 'nextest'
    PRINTED_IDS = 'printed_ids'


class Launched(NamedTuple):
    record: RunRecord
    tail: str
    text: str


def _pytest_failures(text: str) -> tuple[FailureRecord, ...]:
    return tuple(
        FailureRecord(failure.node_id, failure.kind.value, failure.first_line[:FIRST_LINE_MAX_CHARS])
        for failure in parse_pytest_failures(text)
    )


def _infra_verdicts(text: str) -> list[tuple[str, str, str]]:
    return [
        (match.group('verdict'), match.group('name'), line.strip())
        for line in text.splitlines()
        if (match := INFRA_RESULT_RE.match(line))
    ]


def _infra_failures(text: str) -> tuple[FailureRecord, ...]:
    return tuple(
        FailureRecord(name, 'failed', line[:FIRST_LINE_MAX_CHARS])
        for verdict, name, line in _infra_verdicts(text)
        if verdict == 'FAIL'
    )


def _infra_outcomes(text: str) -> dict[str, str]:
    return {
        name: _INFRA_OUTCOMES[verdict]
        for verdict, name, _ in _infra_verdicts(text)
        if verdict in _INFRA_OUTCOMES
    }


def printed_ids(text: str) -> tuple[str, ...]:
    """The ids reify's numeric confirm printed: its non-blank lines, stripped."""
    return tuple(line.strip() for line in text.splitlines() if line.strip())


def _printed_failures(text: str, returncode: int) -> tuple[FailureRecord, ...]:
    if returncode != NUMERIC_CONFIRM_IDS_EXIT:
        return ()
    return tuple(FailureRecord(node, 'failed', UNREPORTED_KIND_LINE) for node in printed_ids(text))


def _failures(text: str, output_format: OutputFormat, returncode: int) -> tuple[FailureRecord, ...]:
    match output_format:
        case OutputFormat.PYTEST:
            return _pytest_failures(text)
        case OutputFormat.INFRA:
            return _infra_failures(text)
        case OutputFormat.NEXTEST:
            return nextest_failures(text)
        case OutputFormat.PRINTED_IDS:
            return _printed_failures(text, returncode)


def _session_complete(text: str, output_format: OutputFormat, ended_by: EndedBy) -> bool:
    if output_format is OutputFormat.PYTEST:
        return _PYTEST_FINAL_SUMMARY_RE.search(text) is not None
    return ended_by is EndedBy.EXIT


def _node_prefix(classname: str, cwd: Path) -> str | None:
    if '/' in classname:
        return None
    parts = classname.split('.')
    for end in range(len(parts), 0, -1):
        module = '/'.join(parts[:end]) + '.py'
        if (cwd / module).is_file():
            return '::'.join([module, *parts[end:]])
    return None


def _node_id_resolver(cwd: Path) -> Callable[[str], str | None]:
    """Maps one report's junit ids to pytest node ids under *cwd*, caching each classname's resolution.

    A junit id is ``<dotted classname>::<name>``; the classname's longest dotted
    prefix naming a ``.py`` file under *cwd* is the module, the rest its class
    nesting.  A bare id is a module that failed to collect.  ``None`` for an id
    whose classname resolves to no file.
    """
    prefixes: dict[str, str | None] = {}

    def node_id(junit_id: str) -> str | None:
        classname, separator, name = junit_id.partition('::')
        if classname not in prefixes:
            prefixes[classname] = _node_prefix(classname, cwd)
        prefix = prefixes[classname]
        if prefix is None or not separator:
            return prefix
        return f'{prefix}::{name}'

    return node_id


def junit_node_outcomes(junit_path: Path, cwd: Path) -> dict[str, str] | None:
    """The junit report's per-test outcomes keyed by pytest node id, resolved against *cwd*.

    A test whose classname resolves to no file has no entry.  ``None`` when no report could be read.
    """
    outcomes = extract_test_outcomes_from_junit(junit_path)
    if outcomes is None:
        return None
    resolve = _node_id_resolver(cwd)
    node_outcomes: dict[str, str] = {}
    for junit_id, verdict in outcomes.items():
        node_id = resolve(junit_id)
        if node_id is not None:
            node_outcomes[node_id] = verdict
    return node_outcomes


def junit_failing_node_ids(junit_path: Path, cwd: Path) -> frozenset[str] | None:
    """The pytest node ids the junit report names as failing, resolved against *cwd*.

    ``None`` when no report could be read, or when any failing test's classname
    resolves to no file: such a report cannot say which node ids failed.
    """
    failing = _extract_failing_test_ids_from_junit(junit_path)
    if failing is None:
        return None
    resolve = _node_id_resolver(cwd)
    node_ids: set[str] = set()
    for junit_id in failing:
        node_id = resolve(junit_id)
        if node_id is None:
            return None
        node_ids.add(node_id)
    return frozenset(node_ids)


def _outcomes(
    text: str, output_format: OutputFormat, junit_path: Path | None, cwd: Path,
) -> dict[str, str] | None:
    if junit_path is not None and junit_path.is_file():
        return junit_node_outcomes(junit_path, cwd)
    if output_format is OutputFormat.INFRA:
        return _infra_outcomes(text)
    return None


def _read_text(path: Path) -> str:
    return path.read_bytes().decode(errors='replace')


def _reap_strays(cwd: Path) -> dict[int, str]:
    """Kill every process group still at work under *cwd*, once a cut-off child's own group is gone.

    A child that started its own session escapes the group kill, and *cwd* is where it would still be at work.
    """
    strays = scan_process_groups_under_path(cwd, exclude_pgids=frozenset({os.getpgrp()}))
    if not strays:
        return {}
    logger.warning(
        'offline-lane: killing %d process group(s) still under %s after its child was cut off:\n%s',
        len(strays), cwd, '\n'.join(snapshot_process_group(pgid) for pgid in sorted(strays)),
    )
    return reap_process_groups(strays, grace_secs=_KILL_GRACE_SECS)


def _reap_cut_off(pgid: int, cwd: Path) -> dict[int, str]:
    return {**reap_process_groups([pgid], grace_secs=_KILL_GRACE_SECS), **_reap_strays(cwd)}


async def _reap_group(proc: asyncio.subprocess.Process, cwd: Path) -> bool:
    """Kill *proc*'s group, even after *proc* itself has exited, then any group left under *cwd*; true if all died.

    A background child can hold the group's output open past its shell, so the shell's exit proves nothing
    about the group; ``terminate_process_group`` returns at once in that case.  The wait for *proc* is
    bounded too: a leader that outlives SIGKILL must not wedge the lane.
    """
    outcomes = await asyncio.to_thread(_reap_cut_off, proc.pid, cwd)
    unkilled = {pgid: outcome for pgid, outcome in outcomes.items() if outcome != _REAPED}
    if unkilled:
        logger.error('offline-lane: process groups under %s outlived their kill: %s', cwd, unkilled)
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(proc.wait(), timeout=_KILL_GRACE_SECS)
    return not unkilled


@dataclass(frozen=True)
class _Overran:
    """The child outlived its bound; ``killed`` says whether every process group it left then died."""

    killed: bool

    @property
    def aftermath(self) -> str:
        return 'its process group was killed' if self.killed else 'not every process it left could be killed'


async def _terminate_group(proc: asyncio.subprocess.Process) -> None:
    await terminate_process_group(proc, proc.pid)


async def _within_bound(
    proc: asyncio.subprocess.Process, waited: Awaitable[_T], timeout_secs: float, cwd: Path,
) -> _T | _Overran:
    """*waited*'s answer, or ``_Overran`` once *proc*, a new session's leader, outlives *timeout_secs*.

    An overrun reaps *proc*'s group and every group left under *cwd*, where *proc* runs.  Any other way
    out, a cancellation included, takes the group down too: in its own session, the child has no other owner.
    """
    try:
        return await asyncio.wait_for(waited, timeout=timeout_secs)
    except TimeoutError:
        return _Overran(killed=await _reap_group(proc, cwd))
    finally:
        if proc.returncode is None:
            await _terminate_group(proc)


def _pressure_reading(meter: PressureMeter, lane_pass: LanePass, phase: Phase) -> HostStallSnapshot | None:
    """One reading of *meter*; a meter that fails is logged and reads as none, never failing the sub-run."""
    try:
        return meter()
    except Exception as exc:
        logger.warning(
            'offline-lane: %s %s run head=%s: no pressure reading: %s',
            lane_pass.command, phase.value, lane_pass.head[:12], exc,
        )
        return None


def _log_overrun(lane_pass: LanePass, phase: Phase, timeout_secs: float, overran: _Overran) -> None:
    logger.warning(
        'offline-lane: %s %s run head=%s timed out after %ss; %s',
        lane_pass.command, phase.value, lane_pass.head[:12], timeout_secs, overran.aftermath,
    )


async def launch(
    argv: Sequence[str],
    *,
    cwd: Path,
    env: Mapping[str, str],
    store: RunRecordStore,
    lane_pass: LanePass,
    phase: Phase,
    output_format: OutputFormat,
    timeout_secs: float,
    launcher: LegLauncher,
    nice: Sequence[str],
    junit_path: Path | None = None,
    meter: PressureMeter = host_pressure_totals,
) -> Launched:
    """Run *argv* with its output streamed to *lane_pass*'s *phase* log, then record it.

    The child runs under a private pytest temp root that is removed when it exits;
    cancelled, its whole process group is killed before the root goes.
    Nothing of the output is held in memory while the child runs; the read,
    the parse, the junit read and the record write happen in one hop off the event loop.
    The whole output comes back as ``text``; ``tail`` is its last ``_TAIL_CHARS`` characters.
    A child still running after *timeout_secs* has its process group killed, and any other group still
    under *cwd* with it, and its run is recorded ``ended_by`` timeout.
    The record's ``pressure`` is the window between *meter*'s readings just before the spawn and after the end.
    *nice* is the run's priority tier; a prefixed *launcher* starts *argv* through the tree's build primitive inside it.
    """
    output_path = lane_pass.output_path(phase)
    started_at = store.now()
    async with private_pytest_temp_root() as temp_root:
        with output_path.open('wb') as output:
            before = _pressure_reading(meter, lane_pass, phase)
            proc = await spawn_group_leader(
                *launcher.argv(argv, nice), kill_group=_terminate_group, cwd=str(cwd), env=temp_root.export_into(env),
                stdout=output.fileno(), stderr=asyncio.subprocess.STDOUT,
            )
            ended = await _within_bound(proc, proc.wait(), timeout_secs, cwd)
            after = _pressure_reading(meter, lane_pass, phase)
        ended_at = store.now()
    returncode = proc.returncode or 0
    ended_by = EndedBy.TIMEOUT if isinstance(ended, _Overran) else classify_exit(returncode)
    if isinstance(ended, _Overran):
        _log_overrun(lane_pass, phase, timeout_secs, ended)

    def record_run() -> Launched:
        text = _read_text(output_path)
        failures = _failures(text, output_format, returncode)
        record = RunRecord(
            command=lane_pass.command,
            leg=lane_pass.leg,
            head=lane_pass.head,
            phase=phase.value,
            started_at=started_at,
            ended_at=ended_at,
            returncode=returncode,
            ended_by=ended_by.value,
            output_path=str(output_path),
            junit_path=None if junit_path is None else str(junit_path),
            failures=failures,
            ids_available=bool(failures),
            outcomes=_outcomes(text, output_format, junit_path, cwd),
            session_complete=_session_complete(text, output_format, ended_by),
            probe=None,
            pressure=window_pressure(before, after),
        )
        store.write_run(lane_pass, record)
        return Launched(record, text[-_TAIL_CHARS:], text)

    return await asyncio.to_thread(record_run)


def _lane_env() -> dict[str, str]:
    return {**without_account_pool(os.environ), LANE_ROLE_VARIABLE: OFFLINE_LANE_ROLE}


def command_cwd(worktree: Path, command: LaneCommand) -> Path:
    """Where *command*'s sub-runs and its outage probe run: ``<worktree>/<cwd>``, refused if it resolves outside.

    Resolving reads the filesystem, so an async caller runs it in a thread.
    """
    run_cwd = worktree / command.cwd
    resolved, root = run_cwd.resolve(), worktree.resolve()
    if not resolved.is_relative_to(root):
        raise ValueError(
            f'offline-lane: {command.name}: cwd {command.cwd!r} resolves to {resolved}, outside the '
            f'offline-deep worktree {root}; LaneCommand.cwd must stay inside it'
        )
    return run_cwd


def probe_result(returncode: int | None, stdout: str, duration: float) -> ProbeResult:
    """D7's mapping of one probe's exit to up, outage or broken; pure.

    Only stdout's first line counts: exit 0 is up, ``OUTAGE_EXIT_STATUS`` with a
    non-empty first line is an outage naming that line, and anything else is broken.
    """
    lines = stdout.splitlines()
    first_line = lines[0].strip()[:FIRST_LINE_MAX_CHARS] if lines else ''
    if returncode == 0:
        return ProbeResult(ProbeKind.UP, returncode, None, first_line, duration)
    if returncode == OUTAGE_EXIT_STATUS and first_line:
        return ProbeResult(ProbeKind.OUTAGE, returncode, first_line, first_line, duration)
    return ProbeResult(ProbeKind.BROKEN, returncode, None, first_line, duration)


def _no_exit(started: float) -> ProbeResult:
    return ProbeResult(ProbeKind.BROKEN, None, None, '', time.monotonic() - started)


class _Captured(NamedTuple):
    """A bounded child's exit status and decoded output; ``stderr`` is empty when it was merged into ``stdout``."""

    returncode: int | None
    stdout: str
    stderr: str


async def _run_captured(
    argv: Sequence[str], *, cwd: Path, timeout_secs: float, stderr: int, what: str,
) -> _Captured | None:
    """Run *argv* as a new session's leader in *cwd* under the lane env, bounded by *timeout_secs*, capturing its output.

    *stderr* is where its stderr goes: ``asyncio.subprocess.PIPE`` apart, ``asyncio.subprocess.STDOUT`` merged.
    None if it never exited, because it could not start or outlived its bound; the log names *what* and says which.
    """
    try:
        proc = await spawn_group_leader(
            *argv,
            kill_group=_terminate_group,
            cwd=str(cwd),
            env=_lane_env(),
            stdout=asyncio.subprocess.PIPE,
            stderr=stderr,
        )
    except OSError:
        logger.exception('offline-lane: %s could not start', what)
        return None
    answer = await _within_bound(proc, proc.communicate(), timeout_secs, cwd)
    if isinstance(answer, _Overran):
        logger.error('offline-lane: %s timed out after %ss; %s', what, timeout_secs, answer.aftermath)
        return None
    out, err = answer
    return _Captured(proc.returncode, out.decode(errors='replace'), (err or b'').decode(errors='replace'))


async def run_probe(command: LaneCommand, worktree: Path) -> ProbeResult:
    """Run *command*'s ``outage_probe`` once in its cwd, at normal priority, bounded by its timeout.

    A probe that times out or cannot start is broken with no exit status; the log says which.
    """
    if command.outage_probe is None:
        raise ValueError(f'{command.name}: declares no outage_probe')
    started = time.monotonic()
    cwd = await asyncio.to_thread(command_cwd, worktree, command)
    captured = await _run_captured(
        ('sh', '-c', command.outage_probe),
        cwd=cwd,
        timeout_secs=command.outage_probe_timeout_secs,
        stderr=asyncio.subprocess.PIPE,
        what=f'{command.name}: outage probe',
    )
    if captured is None:
        return _no_exit(started)
    result = probe_result(captured.returncode, captured.stdout, time.monotonic() - started)
    if result.result == ProbeKind.BROKEN:
        logger.warning(
            'offline-lane: %s: outage probe is broken (exit %s); stderr tail: %s',
            command.name, captured.returncode, captured.stderr[-_TAIL_CHARS:],
        )
    return result


async def provision_worktree(worktree: Path, command: str, timeout_secs: float) -> bool:
    """Run *command* through ``sh -c`` in *worktree* at background nice, bounded by *timeout_secs*; true if it exited 0.

    An empty *command* provisions nothing and is true.  Fail-open: a command that cannot start,
    times out or exits non-zero is logged and answers false, and the lane's legs run anyway.
    """
    if not command:
        return True
    started = time.monotonic()
    captured = await _run_captured(
        (*nice_prefix('background'), 'sh', '-c', command),
        cwd=worktree,
        timeout_secs=timeout_secs,
        stderr=asyncio.subprocess.STDOUT,
        what=f'provision {command!r} in {worktree}',
    )
    if captured is None:
        return False
    if captured.returncode != 0:
        logger.warning(
            'offline-lane: provision %r in %s failed (exit %s); the legs run anyway; output tail: %s',
            command, worktree, captured.returncode, captured.stdout[-_TAIL_CHARS:],
        )
        return False
    logger.info('offline-lane: provisioned %s in %.1fs', worktree, time.monotonic() - started)
    return True


class ConfirmRunner(Protocol):
    """Runs one confirm sub-run of a bound pass at the *nice* tier; a junit-producing confirm writes to ``junit_path``."""

    @property
    def junit_path(self) -> Path: ...

    async def __call__(
        self,
        argv: Sequence[str],
        *,
        cwd: Path,
        output_format: OutputFormat,
        junit_path: Path | None,
        nice: Sequence[str],
    ) -> Launched: ...


@dataclass(frozen=True)
class _PassConfirmRunner:
    store: RunRecordStore
    lane_pass: LanePass
    junit_path: Path
    run_bound: RunBound
    launcher: LegLauncher
    meter: PressureMeter

    async def __call__(
        self,
        argv: Sequence[str],
        *,
        cwd: Path,
        output_format: OutputFormat,
        junit_path: Path | None,
        nice: Sequence[str],
    ) -> Launched:
        return await launch(
            argv,
            cwd=cwd,
            env=_lane_env(),
            store=self.store,
            lane_pass=self.lane_pass,
            phase=Phase.CONFIRM,
            output_format=output_format,
            timeout_secs=self.run_bound(),
            launcher=self.launcher,
            nice=nice,
            junit_path=junit_path,
            meter=self.meter,
        )


def confirm_runner(
    store: RunRecordStore,
    lane_pass: LanePass,
    run_bound: RunBound,
    *,
    launcher: LegLauncher = UNPREFIXED,
    meter: PressureMeter = host_pressure_totals,
) -> ConfirmRunner:
    """*lane_pass*'s confirm seam: ``launch`` in the confirm phase with the lane's environment, bounded by *run_bound*."""
    return _PassConfirmRunner(store, lane_pass, lane_pass.junit_path(Phase.CONFIRM), run_bound, launcher, meter)


def require_current_pass(store: RunRecordStore, command: str) -> LanePass:
    lane_pass = store.current_pass(command)
    if lane_pass is None:
        raise RuntimeError(f'offline-lane: no open pass for {command}')
    return lane_pass


def _with_junit(command: str, junit_path: Path) -> tuple[str, Path | None]:
    parsed = parse_config_command(command)
    rewritten = with_junitxml(parsed, str(junit_path))
    if rewritten is parsed:
        return command, None
    return render(rewritten), junit_path


def suite_runner(
    store: RunRecordStore,
    run_bound: RunBound,
    *,
    launcher_for: LauncherResolver = unprefixed,
    meter: PressureMeter = host_pressure_totals,
) -> SuiteRunner:
    """The numeric leg's detect seam: reify's offline-deep script, which self-nices.

    The detect's failures are read from nextest's per-test status lines in its output.
    """

    async def run_suite(wt_path: Path, head: str, threads: int) -> tuple[int, str]:
        launched = await launch(
            [RUN_OFFLINE_DEEP_SCRIPT, f'--test-threads={threads}'],
            nice=nice_prefix('background'),
            cwd=wt_path,
            env=_lane_env(),
            store=store,
            lane_pass=require_current_pass(store, LEGACY_NUMERIC_COMMAND),
            phase=Phase.DETECT,
            output_format=OutputFormat.NEXTEST,
            timeout_secs=run_bound(),
            launcher=await launcher_for(wt_path),
            meter=meter,
        )
        return launched.record.returncode, launched.tail

    return run_suite


def infra_runner(
    store: RunRecordStore,
    run_bound: RunBound,
    *,
    launcher_for: LauncherResolver = unprefixed,
    meter: PressureMeter = host_pressure_totals,
) -> SuiteRunner:
    """The infra leg's detect seam: H9's host-infra scope, serial under its own flock."""

    async def run_infra(wt_path: Path, head: str, threads: int) -> tuple[int, str]:
        launched = await launch(
            [RUN_ALL_INFRA_SCRIPT, '--scope', INFRA_SCOPE],
            nice=(),
            cwd=wt_path,
            env=_lane_env(),
            store=store,
            lane_pass=require_current_pass(store, LEGACY_INFRA_COMMAND),
            phase=Phase.DETECT,
            output_format=OutputFormat.INFRA,
            timeout_secs=run_bound(),
            launcher=await launcher_for(wt_path),
            meter=meter,
        )
        return launched.record.returncode, launched.tail

    return run_infra


def command_runner(
    store: RunRecordStore,
    run_bound: RunBound,
    *,
    launcher_for: LauncherResolver = unprefixed,
    meter: PressureMeter = host_pressure_totals,
) -> CommandRunner:
    """A generic command's detect seam: ``sh -c`` at idle nice/ionice in ``<wt>/<cmd.cwd>``.

    A structured pytest command also writes a junit report into the pass directory.
    """

    async def run_command(cmd: LaneCommand, wt_path: Path, head: str) -> tuple[int, str]:
        lane_pass = require_current_pass(store, cmd.name)
        command, junit_path = _with_junit(cmd.command, lane_pass.junit_path(Phase.DETECT))
        launched = await launch(
            ['sh', '-c', command],
            nice=nice_prefix('background'),
            cwd=await asyncio.to_thread(command_cwd, wt_path, cmd),
            env=_lane_env(),
            store=store,
            lane_pass=lane_pass,
            phase=Phase.DETECT,
            output_format=OutputFormat.PYTEST,
            timeout_secs=run_bound(),
            launcher=await launcher_for(wt_path),
            junit_path=junit_path,
            meter=meter,
        )
        return launched.record.returncode, launched.tail

    return run_command
