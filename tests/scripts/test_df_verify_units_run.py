"""The test-unit cache by hand, through the compiled client (``df_verify_units_client.c``) and the real
tracer: ``session --store``, then ``$DF_VERIFY_UNITS run ... -- argv`` per test process, then
``close --show`` (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf B; boundary rows 6, 7,
8, 24 and the capture half of 28), and leaf C2's held replay, decision at run and sessions on one
private store whose close reports and admits.

These cases also pin that the client and the Python modules agree on every file they share: the
client conf it reads (units/client_setup.py), the journal records and unit directory it writes
(units/journal.py, units/collector.py).

Every case needs cc and a working ptrace, so the whole file is cost class host. A host with no C
compiler, or with ptrace refused, FAILS here, naming why: it never skips.
"""
from __future__ import annotations

import contextlib
import fcntl
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

import pytest
from orchestrator.verify_cache.units import client_setup, collector, decide, journal, parts
from orchestrator.verify_cache.units import documents as docs
from verify_units_scene import (
    CALL_TIMEOUT_SECONDS,
    WAIT_SECONDS,
    Built,
    Scene,
    build_client,
    collected_of,
    entered_of,
    entries_of,
    faults_of,
    recording_of,
    records_of,
    replays_of,
    report_of,
    run_arguments,
    scene_over,
    session_dir_of,
    stored,
    unit_report_of,
    until_the_coarse_clock_passes_the_change_of,
)

import df_child_trace
import df_verify_units

pytestmark = [pytest.mark.host, pytest.mark.whole_tree_guard]

R = docs.NotRecordedReason


@pytest.fixture(scope='module')
def built(tmp_path_factory: pytest.TempPathFactory) -> Built:
    return build_client(tmp_path_factory.mktemp('bin'))


@pytest.fixture
def scene(tmp_path: Path, built: Built) -> Iterator[Scene]:
    with scene_over(tmp_path, built) as made:
        yield made


def _unit_block(shown: str, unit: str) -> list[str]:
    """The line close prints for *unit*, and the indented lines --show prints under it."""
    lines = shown.splitlines()
    start = next(index for index, line in enumerate(lines) if line.startswith(f'{unit} '))
    end = next((index for index in range(start + 1, len(lines)) if not lines[index].startswith('  ')), len(lines))
    return lines[start:end]


def test_a_script_run_by_hand_prints_its_observations_its_writes_and_why_it_was_not_recorded(scene: Scene) -> None:
    session = scene.session()

    probed = scene.call(run_arguments('scripts/probe.sh', 'sh', 'scripts/probe.sh'), session)
    read = scene.call(run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session)
    closed = scene.call(['close', '--show'], session)

    assert probed.returncode == 0, probed.stderr
    assert read.returncode == 0, read.stderr
    assert closed.returncode == 0, closed.stderr
    probe = _unit_block(closed.stdout, 'scripts/probe.sh')
    assert 'not recorded: ' in probe[0] and 'wrote_outside' in probe[0], probe[0]
    shown = probe[1:]
    for kind, path in (('tracked', 'data.txt'), ('directory', 'sub'), ('asked', 'scripts/probe.sh'),
                       ('absent', 'absent.txt')):
        assert any(line.startswith(f'  observation {kind} {path} ') for line in shown), (kind, path, shown)
    assert any(line.startswith('  write rename') and line.endswith(' moved.txt') for line in shown), shown
    assert collected_of(session)['scripts/reads.sh'].recorded
    reads = _unit_block(closed.stdout, 'scripts/reads.sh')
    assert reads[0].endswith(', not recorded at close'), reads
    assert report_of(session).not_recorded[R.SHARED_PATH] == 1, 'reads.sh listed the checkout after probe.sh wrote it'


def test_the_exit_status_is_the_tests_and_the_tracers_cpu_is_reported_apart(scene: Scene) -> None:
    session = scene.session()

    exited = scene.call(run_arguments('scripts/exits.sh', 'sh', 'scripts/exits.sh'), session)
    read = scene.call(run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session)
    closed = scene.call(['close'], session)

    assert exited.returncode == 7, exited.stderr
    assert read.returncode == 0, read.stderr
    assert closed.returncode == 0, closed.stderr
    units = collected_of(session)
    assert units['scripts/exits.sh'].exit_code == 7
    reads = units['scripts/reads.sh']
    assert reads.tracer_cpu_seconds is not None and reads.tracer_cpu_seconds > 0, reads
    assert reads.cpu_seconds > 0, reads
    [line] = _unit_block(closed.stdout, 'scripts/reads.sh')
    assert 'tracer cpu -' not in line and ', cpu ' in line, line


RUST_UNIT = 'fixture::reads@debug$reads'


def test_a_second_rust_unit_in_a_prepared_session_starts_no_python(scene: Scene, tmp_path: Path) -> None:
    session = scene.session()
    first = scene.call(run_arguments(RUST_UNIT, 'sh', 'scripts/reads.sh', unit_class='rust'), session)
    assert first.returncode == 0, first.stderr
    execs = tmp_path / 'execs.trace'

    watched = subprocess.run(
        ['strace', '-f', '-qq', '-e', 'trace=execve', '-o', str(execs), str(scene.built.client),
         *run_arguments(f'{RUST_UNIT}2', 'sh', 'scripts/reads.sh', unit_class='rust')],
        cwd=scene.checkout, env=scene.env(session), capture_output=True, text=True, timeout=CALL_TIMEOUT_SECONDS,
        check=False,
    )

    scene.call(['close'], session)
    assert watched.returncode == 0, watched.stderr
    executed = [line for line in execs.read_text().splitlines() if 'execve(' in line]
    assert any(str(scene.built.client) in line for line in executed), (watched.stderr, executed)
    interpreters = {sys.executable, os.path.realpath(sys.executable)}
    assert not [line for line in executed if any(f'execve("{python}"' in line for python in interpreters)], executed


# --- robustness -------------------------------------------------------------------------------------


ENV_SCRIPT = ('sh', '-c', 'env; exit 3')


def _printed_env(stdout: str) -> dict[str, str]:
    return dict(line.split('=', 1) for line in stdout.splitlines() if '=' in line)


def _ran_untraced(result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode == 3, result.stderr
    printed = _printed_env(result.stdout)
    assert printed, result.stdout
    assert not [name for name in printed if name.startswith(df_verify_units.CLIENT_VARIABLE)], printed


class TestAFaultBeforeTheTestStarts:
    def test_a_removed_session_directory_still_runs_the_test_untraced(self, scene: Scene) -> None:
        session = scene.session()
        shutil.rmtree(session[df_verify_units.SESSION_VARIABLE])

        _ran_untraced(scene.call(run_arguments('scripts/env.sh', *ENV_SCRIPT), session))

    def test_an_invalid_policy_still_runs_the_test_untraced_and_is_journalled(self, scene: Scene) -> None:
        (scene.checkout / 'policy.toml').write_text('schema = "df.verify-policy/0"\n')
        session = scene.session()

        _ran_untraced(scene.call(run_arguments('scripts/env.sh', *ENV_SCRIPT), session))

        assert faults_of(session, 'scripts/env.sh'), records_of(session)

    def test_an_unwritable_journal_still_runs_the_test_untraced(self, scene: Scene) -> None:
        session = scene.session()
        assert scene.call(run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session).returncode == 0
        journal_file = session_dir_of(session) / journal.JOURNAL
        journal_file.chmod(0o444)
        try:
            _ran_untraced(scene.call(run_arguments('scripts/env.sh', *ENV_SCRIPT), session))
        finally:
            journal_file.chmod(0o644)

        assert not [record for record in records_of(session)
                    if isinstance(record, journal.Entered) and record.test_unit == 'scripts/env.sh']


def test_a_failed_exec_of_strace_runs_the_test_untraced_and_is_collected_untraced(scene: Scene, tmp_path: Path) -> None:
    session = scene.session()
    assert scene.call(run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session).returncode == 0
    conf_path = (session_dir_of(session) / journal.CLIENT_DIR
                 / client_setup.policy_key(str(scene.checkout / 'policy.toml')))
    conf = client_setup.read_client_conf(conf_path)
    assert isinstance(conf.tracer, df_child_trace.StraceTemplate), conf.tracer
    missing = replace(conf.tracer, argv=(str(tmp_path / 'no-strace'), *conf.tracer.argv[1:]))
    client_setup.write_client_conf(conf_path, replace(conf, tracer=missing))

    ran = scene.call(run_arguments('scripts/untraced.sh', 'sh', '-c', 'exit 5'), session)
    assert scene.call(['close'], session).returncode == 0

    assert ran.returncode == 5, ran.stderr
    assert collected_of(session)['scripts/untraced.sh'].reasons == {R.UNTRACED, R.FAILED}


#: A unit that says it is running, from under the tracer, then sleeps until it is signalled.
READY_THEN_SLEEP = ('sh', '-c', 'echo ready; exec sleep 30')


def _await_ready(client: subprocess.Popen[str]) -> None:
    """Blocks until the client's unit prints that it is running."""
    assert client.stdout is not None
    assert client.stdout.readline() == 'ready\n'


@contextlib.contextmanager
def _lock_held(directory: Path) -> Iterator[None]:
    """Holds the lock on *directory* under which a session's calls prepare it, one at a time."""
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        os.close(descriptor)


def _until(holds: Callable[[], bool]) -> None:
    """Returns once *holds* does; an AssertionError after WAIT_SECONDS."""
    deadline = time.monotonic() + WAIT_SECONDS
    while not holds():
        assert time.monotonic() < deadline, 'it did not come to hold'
        time.sleep(0.01)


@pytest.mark.defect('review:15453:bf283015ceee')
@pytest.mark.parametrize('broken', [
    {'TMPDIR': '/nonexistent/df-verify-units'}, {'GIT_TEST_ASSUME_DIFFERENT_OWNER': '1'},
], ids=['no-temporary-directory', 'git-refuses-the-checkout'])
def test_a_unit_whose_run_faults_before_it_starts_still_runs_and_only_the_journal_names_it(
    scene: Scene, broken: Mapping[str, str],
) -> None:
    session = scene.session()

    ran = scene.call(run_arguments('scripts/exits.sh', 'sh', 'scripts/exits.sh'), session, broken)
    closed = scene.call(['close'], session)

    assert (ran.returncode, closed.returncode) == (7, 0), (ran.stderr, closed.stderr)
    assert report_of(session).units == ()
    assert journal.units_fell_back(records_of(session)) == ('scripts/exits.sh',), records_of(session)


def test_sigterm_to_the_client_alone_reaches_the_test_and_the_client_dies_of_it(scene: Scene) -> None:
    session = scene.session()
    client = scene.start(run_arguments('scripts/sleeps.sh', *READY_THEN_SLEEP), session)
    try:
        _await_ready(client)
        client.send_signal(signal.SIGTERM)
        client.wait(timeout=WAIT_SECONDS)
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(client.pid, signal.SIGKILL)
        client.communicate()

    assert client.returncode == -signal.SIGTERM
    [ended] = [record for record in records_of(session) if isinstance(record, journal.Ended)]
    assert (ended.stopped, ended.signal) == (True, signal.SIGTERM), ended


def test_sigkill_of_the_client_leaves_an_entered_unit_with_no_end(scene: Scene) -> None:
    session = scene.session()
    client = scene.start(run_arguments('scripts/sleeps.sh', *READY_THEN_SLEEP), session)
    try:
        _await_ready(client)
        client.kill()
        client.wait(timeout=WAIT_SECONDS)
        records = records_of(session)
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(client.pid, signal.SIGKILL)
        client.communicate()

    assert [entered.test_unit for entered in journal.units_without_end(records)] == ['scripts/sleeps.sh']


def test_sigkill_of_a_run_that_waits_for_the_first_call_leaves_a_unit_given_up(scene: Scene) -> None:
    session = scene.session()
    client_dir = session_dir_of(session) / journal.CLIENT_DIR
    client_dir.mkdir()
    with _lock_held(client_dir):  # as the call that runs the session's canary holds it
        client = scene.start(run_arguments('scripts/exits.sh', 'sh', 'scripts/exits.sh'), session)
        try:
            _until(lambda: journal.units_given_up(records_of(session)) == ('scripts/exits.sh',))
        finally:
            os.killpg(client.pid, signal.SIGKILL)
            client.communicate()

    other = scene.call(run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session)

    assert other.returncode == 0, other.stderr
    assert journal.units_given_up(records_of(session)) == ('scripts/exits.sh',), records_of(session)


#: Starts the client in its arguments as the canary does, naming itself in the variable given first.
_STARTS_A_CLIENT = '''
import os, subprocess, sys
subprocess.run(sys.argv[2:], env={**os.environ, sys.argv[1]: str(os.getpid())}, start_new_session=True)
'''


def test_a_client_that_was_named_its_starter_ends_with_it_and_so_does_its_unit(scene: Scene) -> None:
    session = scene.session()
    unit = run_arguments('scripts/sleeps.sh', 'sh', '-c', 'echo ready; exec sleep 600')
    starter = subprocess.Popen(
        [sys.executable, '-c', _STARTS_A_CLIENT, docs.STARTER_VARIABLE, str(scene.built.client), *unit],
        cwd=scene.checkout, env=scene.env(session), stdout=subprocess.PIPE, text=True,
    )
    try:
        _await_ready(starter)
        starter.kill()
        starter.communicate(timeout=WAIT_SECONDS)  # which ends once the client, its unit and the tracer have
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(entered_of(session, 'scripts/sleeps.sh').pid, signal.SIGKILL)


NEVER_TRACE_POLICY = """schema = "df.verify-policy/1"

[[never_trace]]
unit = "scripts/never.sh"
reason = "it runs strace itself"
owner = { task = 12935 }
"""


def test_a_later_attempt_and_a_never_trace_unit_run_untraced(scene: Scene) -> None:
    (scene.checkout / 'policy.toml').write_text(NEVER_TRACE_POLICY)
    session = scene.session()

    later = scene.call(run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh', attempt=2), session)
    never = scene.call(run_arguments('scripts/never.sh', 'sh', '-c', 'exit 4'), session)
    assert scene.call(['close'], session).returncode == 0

    assert (later.returncode, never.returncode) == (0, 4), (later.stderr, never.stderr)
    assert entered_of(session, 'scripts/reads.sh').untraced_reason is journal.UntracedReason.LATER_ATTEMPT
    assert entered_of(session, 'scripts/never.sh').untraced_reason is journal.UntracedReason.NEVER_TRACE
    units = collected_of(session)
    assert units['scripts/reads.sh'].reasons == {R.LATER_ATTEMPT}
    assert units['scripts/never.sh'].reasons == {R.NEVER_TRACE, R.FAILED}


def test_outputs_are_captured_as_placeholders_and_writing_them_is_not_writing_outside(
    scene: Scene, tmp_path: Path,
) -> None:
    outputs = tmp_path / 'outputs'
    outputs.mkdir()
    first, second = outputs / 'one.txt', outputs / 'two.txt'
    session = scene.session()
    script = ('sh', '-c', 'echo one > "$1"; echo two > "$2"', 'sh', str(first), str(second))

    ran = scene.call(
        run_arguments('scripts/outputs.sh', *script, extra=('--output', str(first), '--output', str(second))),
        session,
    )
    assert scene.call(['close'], session).returncode == 0

    assert ran.returncode == 0, ran.stderr
    unit = collected_of(session)['scripts/outputs.sh']
    assert unit.outputs == (parts.RecordedOutput(collector.output_placeholder(1), b'one\n'),
                            parts.RecordedOutput(collector.output_placeholder(2), b'two\n'))
    assert unit.command is not None
    assert unit.command.argv[-2:] == (collector.output_placeholder(1), collector.output_placeholder(2))
    assert unit.writes == () and R.WROTE_OUTSIDE not in unit.reasons, unit


FIX_POLICY = """schema = "df.verify-policy/1"

[[fix]]
name = "LANG"
value = "C.UTF-8"
reason = "messages in one language"

[[remove]]
name = "DF_TEST_REMOVED"
reason = "new for every run"
"""


def test_the_test_starts_with_the_policys_variables_and_a_temporary_directory_of_its_own(scene: Scene) -> None:
    (scene.checkout / 'policy.toml').write_text(FIX_POLICY)
    session = scene.session()

    ran = scene.call(run_arguments('scripts/env.sh', 'env', extra=('--limit', '2.5')), session,
                     extra={'DF_TEST_REMOVED': 'x', 'LANG': 'de_DE.UTF-8'})

    assert ran.returncode == 0, ran.stderr
    printed = _printed_env(ran.stdout)
    entered = entered_of(session, 'scripts/env.sh')
    assert printed['LANG'] == 'C.UTF-8'
    assert 'DF_TEST_REMOVED' not in printed
    assert printed['TMPDIR'] == entered.unit_temp
    assert Path(entered.unit_temp).parent == scene.temp
    assert Path(entered.unit_temp).name.startswith(journal.UNIT_TEMP_PREFIX)
    assert printed['PYTHONDONTWRITEBYTECODE'] == '1'
    assert not [name for name in printed if name.startswith(df_verify_units.CLIENT_VARIABLE)], printed
    assert entered.limit_seconds == 2.5


#: python3 -I leaves the script's directory off sys.path, so the script puts it there itself.
MAIN_IMPORTING_MOD = 'import os, sys\nsys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))\nimport mod\n'


def test_row_23_bytecode_read_is_observed_and_bytecode_written_is_a_write(scene: Scene) -> None:
    (scene.checkout / 'mod.py').write_text('VALUE = 1\n')
    (scene.checkout / 'main.py').write_text(MAIN_IMPORTING_MOD)
    subprocess.run(['git', 'add', 'mod.py', 'main.py'], cwd=scene.checkout, check=True, capture_output=True)
    subprocess.run(['python3', '-m', 'py_compile', 'mod.py'], cwd=scene.checkout, check=True, capture_output=True)
    session = scene.session()

    plain = scene.call(run_arguments('scripts/plain.py', 'python3', 'main.py'), session)
    shutil.rmtree(scene.checkout / '__pycache__')
    isolated = scene.call(run_arguments('scripts/isolated.py', 'python3', '-I', 'main.py'), session)
    assert scene.call(['close'], session).returncode == 0

    assert (plain.returncode, isolated.returncode) == (0, 0), (plain.stderr, isolated.stderr)
    units = collected_of(session)
    assert any(item.kind is parts.ObservationKind.BYTECODE and item.path.startswith('__pycache__/mod.')
               for item in units['scripts/plain.py'].observations), units['scripts/plain.py'].observations
    assert not [write for write in units['scripts/plain.py'].writes if write.path.startswith('__pycache__')]
    assert any(write.path.startswith('__pycache__/mod.') for write in units['scripts/isolated.py'].writes), (
        units['scripts/isolated.py'].writes)


# --- the start directory and the checkout placeholder (esc-15445-1) --------------------------------

CHECKOUT = collector.CHECKOUT_PLACEHOLDER


def _command(session: Mapping[str, str], unit: str) -> parts.TestUnitCommand:
    command = collected_of(session)[unit].command
    assert command is not None, unit
    return command


def _run_from(scene: Scene, session: Mapping[str, str], unit: str, checkout: Path, relative: str, **kwargs) -> None:
    ran = scene.call(run_arguments(unit, 'sh', '-c', 'true', policy=str(checkout / 'policy.toml')), session,
                     cwd=checkout / relative, **kwargs)
    assert ran.returncode == 0, ran.stderr


def test_the_start_directory_is_kept_beneath_the_checkout_placeholder(scene: Scene) -> None:
    session = scene.session()

    _run_from(scene, session, 'scripts/in-sub.sh', scene.checkout, 'sub')
    _run_from(scene, session, 'scripts/at-root.sh', scene.checkout, '.')
    assert scene.call(['close'], session).returncode == 0

    assert _command(session, 'scripts/in-sub.sh').cwd == f'{CHECKOUT}/sub'
    assert _command(session, 'scripts/at-root.sh').cwd == CHECKOUT


def test_values_beneath_the_checkout_or_a_second_root_are_kept_as_the_placeholder(
    scene: Scene, tmp_path: Path,
) -> None:
    second = (tmp_path / 'canon').resolve()
    (scene.checkout / 'policy.toml').write_text(f'schema = "df.verify-policy/1"\nsecond_roots = ["{second}"]\n')
    session = scene.session()
    beneath, alongside = str(scene.checkout / 'sub' / 'a.txt'), f'{scene.checkout}-other/a.txt'

    ran = scene.call(
        run_arguments('scripts/values.sh', 'sh', '-c', 'true', beneath, alongside), session,
        extra={'DF_TEST_BENEATH': beneath, 'DF_TEST_SECOND': f'{second}/ws/x', 'DF_TEST_ROOT': str(scene.checkout),
               'DF_TEST_ALONGSIDE': alongside},
    )
    assert ran.returncode == 0, ran.stderr
    assert scene.call(['close'], session).returncode == 0

    command = _command(session, 'scripts/values.sh')
    assert command.argv[-2:] == (f'{CHECKOUT}/sub/a.txt', alongside)
    env = command.start.env
    assert env['DF_TEST_BENEATH'] == f'{CHECKOUT}/sub/a.txt'
    assert env['DF_TEST_SECOND'] == f'{CHECKOUT}/ws/x'
    assert env['DF_TEST_ROOT'] == CHECKOUT
    assert env['DF_TEST_ALONGSIDE'] == alongside


def test_one_script_started_alike_in_two_checkouts_collects_equal_commands(scene: Scene, tmp_path: Path) -> None:
    other = tmp_path / 'another-checkout'
    shutil.copytree(scene.checkout, other, symlinks=True)
    other = other.resolve()
    session = scene.session()

    _run_from(scene, session, 'scripts/here.sh', scene.checkout, 'sub')
    _run_from(scene, session, 'scripts/there.sh', other, 'sub')
    assert scene.call(['close'], session).returncode == 0

    assert _command(session, 'scripts/here.sh') == _command(session, 'scripts/there.sh')


def test_the_clients_command_file_is_the_one_python_renders(scene: Scene) -> None:
    session = scene.session()

    _run_from(scene, session, 'scripts/in-sub.sh', scene.checkout, 'sub', extra={'DF_TEST_AT': str(scene.checkout)})
    entered = entered_of(session, 'scripts/in-sub.sh')
    written = (journal.unit_directory(session_dir_of(session), entered.unit_dir)
               / journal.COMMAND).read_bytes()

    assert collector.render_command(collector.read_command(written)) == written


# --- the replay, and the decision at run (A8.4 Which process does this; leaf C2) ---------------------


#: A unit that writes its --output and leaves a mark that it started: "$1" the output, "$2" the mark.
OUTPUT_AND_MARK = ('sh', '-c', 'echo recorded > "$1"; echo started >> "$2"', 'sh')


@dataclass(frozen=True)
class Replayable:
    """A script run once traced, its output path, the mark it leaves when it starts, and its recording."""

    unit: str
    output: Path
    mark: Path
    recorded: docs.RecordedRun

    def arguments(self, *, attempt: int = 1) -> list[str]:
        return run_arguments(self.unit, *OUTPUT_AND_MARK, str(self.output), str(self.mark), attempt=attempt,
                              extra=('--output', str(self.output)))


def _recorded_once(scene: Scene, tmp_path: Path, unit: str, extra: Mapping[str, str] | None = None) -> Replayable:
    output, mark = tmp_path / 'out.txt', tmp_path / 'started.txt'
    arguments = run_arguments(unit, *OUTPUT_AND_MARK, str(output), str(mark), extra=('--output', str(output)))
    session = scene.session()
    ran = scene.call(arguments, session, extra=extra)
    assert ran.returncode == 0, ran.stderr
    assert scene.call(['close'], session).returncode == 0
    output.unlink()
    mark.unlink()
    return Replayable(unit, output, mark, recording_of(collected_of(session)[unit]))


def _decided(replayable: Replayable, decision: docs.TestUnitDecision) -> decide.Decided:
    return decide.Decided(
        replayable.unit, docs.TestUnitClass.INFRA, decision, docs.DecisionReason.HELD,
        docs.CitedRun(docs.Citation(1, 1), replayable.recorded),
    )


def _decision(session: Mapping[str, str], unit: str) -> decide.Decided:
    directory = session_dir_of(session)
    recordings = docs.load_session((directory / journal.SESSION_FILE).read_bytes()).recordings
    return decide.read_decision(directory, unit, docs.load_recordings(Path(recordings).read_bytes()).cited_run)


def _started(replayable: Replayable) -> bool:
    return replayable.mark.exists()


class TestAHeldReplay:
    def test_a_replay_with_the_same_command_writes_the_output_and_does_not_start_the_script(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        replayable = _recorded_once(scene, tmp_path, 'scripts/replays.sh')
        session = scene.session()
        decide.write_decision(session_dir_of(session), _decided(replayable, docs.TestUnitDecision.REPLAY))

        replayed = scene.call(replayable.arguments(), session)

        assert replayed.returncode == 0, replayed.stderr
        assert not _started(replayable)
        assert replayable.output.read_bytes() == b'recorded\n'
        [record] = replays_of(session, replayable.unit)
        assert (record.unit_class, record.attempt) == (docs.TestUnitClass.INFRA, 1), record
        assert entries_of(session, replayable.unit) == []

    def test_a_changed_variable_starts_the_script_and_says_the_command_did_not_match(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        replayable = _recorded_once(scene, tmp_path, 'scripts/changed.sh', extra={'DF_TEST_VARIABLE': 'one'})
        session = scene.session()
        decide.write_decision(session_dir_of(session), _decided(replayable, docs.TestUnitDecision.REPLAY))

        ran = scene.call(replayable.arguments(), session, extra={'DF_TEST_VARIABLE': 'two'})

        assert ran.returncode == 0, ran.stderr
        assert _started(replayable)
        assert replays_of(session, replayable.unit) == []
        [entered] = entries_of(session, replayable.unit)
        assert entered.command_matched is False

    def test_a_would_be_replay_starts_the_script_and_says_the_command_matched(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        replayable = _recorded_once(scene, tmp_path, 'scripts/would.sh')
        session = scene.session()
        decide.write_decision(session_dir_of(session), _decided(replayable, docs.TestUnitDecision.WOULD_REPLAY))

        ran = scene.call(replayable.arguments(), session)

        assert ran.returncode == 0, ran.stderr
        assert _started(replayable)
        [entered] = entries_of(session, replayable.unit)
        assert entered.command_matched is True

    def test_a_unit_with_no_held_recording_says_nothing_of_its_command(self, scene: Scene) -> None:
        session = scene.session()

        ran = scene.call(run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session)

        assert ran.returncode == 0, ran.stderr
        assert entered_of(session, 'scripts/reads.sh').command_matched is None

    def test_a_later_attempt_with_a_replay_decision_starts_the_script_untraced(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        replayable = _recorded_once(scene, tmp_path, 'scripts/later.sh')
        session = scene.session()
        decide.write_decision(session_dir_of(session), _decided(replayable, docs.TestUnitDecision.REPLAY))

        ran = scene.call(replayable.arguments(attempt=2), session)

        assert ran.returncode == 0, ran.stderr
        assert _started(replayable)
        [entered] = entries_of(session, replayable.unit)
        assert entered.untraced_reason is journal.UntracedReason.LATER_ATTEMPT
        assert entered.command_matched is None


def _with_recording(session: Mapping[str, str], replayable: Replayable) -> None:
    cited = docs.CitedRun(docs.Citation(1, 1), replayable.recorded)
    recordings = Path(docs.load_session((session_dir_of(session) / journal.SESSION_FILE).read_bytes()).recordings)
    decide.write_recordings(recordings, docs.SessionRecordings(runs=(cited,), builds=()))


class TestADecisionAtRun:
    def test_an_infra_unit_whose_recording_holds_replays_when_its_class_is_on(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        replayable = _recorded_once(scene, tmp_path, 'scripts/on.sh')
        session = scene.session(on=['infra'])
        _with_recording(session, replayable)

        replayed = scene.call(replayable.arguments(), session)

        assert replayed.returncode == 0, replayed.stderr
        assert _decision(session, replayable.unit).decision is docs.TestUnitDecision.REPLAY
        assert not _started(replayable)
        assert replayable.output.read_bytes() == b'recorded\n'
        assert len(replays_of(session, replayable.unit)) == 1

    def test_in_log_it_runs_and_its_decision_says_it_would_have_replayed(self, scene: Scene, tmp_path: Path) -> None:
        replayable = _recorded_once(scene, tmp_path, 'scripts/log.sh')
        session = scene.session()
        _with_recording(session, replayable)

        ran = scene.call(replayable.arguments(), session)

        assert ran.returncode == 0, ran.stderr
        assert _started(replayable)
        decided = _decision(session, replayable.unit)
        assert decided.decision is docs.TestUnitDecision.WOULD_REPLAY
        [entered] = entries_of(session, replayable.unit)
        assert entered.command_matched is True

    def test_an_unreadable_slice_of_the_recordings_runs_the_unit_as_a_fault(self, scene: Scene, tmp_path: Path) -> None:
        replayable = _recorded_once(scene, tmp_path, 'scripts/unreadable.sh')
        session = scene.session(on=['infra'])
        recordings = docs.load_session((session_dir_of(session) / journal.SESSION_FILE).read_bytes()).recordings
        unit_slice = Path(f'{recordings}{decide.SLICES_SUFFIX}') / decide.decision_key(replayable.unit)
        unit_slice.write_text('not a recordings document')

        ran = scene.call(replayable.arguments(), session)

        assert ran.returncode == 0, ran.stderr
        assert _started(replayable)
        decided = _decision(session, replayable.unit)
        assert (decided.decision, decided.reason) == (docs.TestUnitDecision.RUN, docs.DecisionReason.FAULT)

    def test_a_decide_call_that_fails_journals_a_fault_and_the_unit_still_runs(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        replayable = _recorded_once(scene, tmp_path, 'scripts/failed.sh')
        session = scene.session(on=['infra'])
        _with_recording(session, replayable)
        session_file = session_dir_of(session) / journal.SESSION_FILE
        kept = session_file.read_bytes()
        assert scene.call(run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session).returncode == 0
        session_file.write_text('not a session document')
        try:
            ran = scene.call(replayable.arguments(), session)
        finally:
            session_file.write_bytes(kept)

        assert ran.returncode == 0, ran.stderr
        assert _started(replayable)
        assert faults_of(session, replayable.unit), records_of(session)
        assert replays_of(session, replayable.unit) == []


def test_every_entered_line_the_client_writes_says_whether_its_command_matched(scene: Scene) -> None:
    session = scene.session()
    assert scene.call(run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session).returncode == 0
    assert scene.call(run_arguments('scripts/later.sh', 'sh', 'scripts/reads.sh', attempt=2), session).returncode == 0

    lines = [json.loads(line) for line in (session_dir_of(session) / journal.JOURNAL).read_text().splitlines()]

    entered = [line for line in lines if line['record'] == journal.Entered.kind]
    assert len(entered) == 2 and all('command_matched' in line for line in entered), entered


READS = 'scripts/reads.sh'


class TestSessionsOnOnePrivateStore:
    def _session_running(
        self, scene: Scene, unit: str, *argv: str, on: Sequence[str] = (),
    ) -> tuple[dict[str, str], subprocess.CompletedProcess[str]]:
        session = scene.session(on=on)
        ran = scene.call(run_arguments(unit, *argv), session)
        assert ran.returncode == 0, ran.stderr
        closed = scene.call(['close'], session)
        assert closed.returncode == 0, closed.stderr
        return session, closed

    def _session_running_reads(
        self, scene: Scene, on: Sequence[str] = (),
    ) -> tuple[dict[str, str], subprocess.CompletedProcess[str]]:
        return self._session_running(scene, READS, 'sh', READS, on=on)

    def test_close_reports_admits_then_would_replay_then_replays_then_runs_what_no_longer_holds(
        self, scene: Scene,
    ) -> None:
        first, closed = self._session_running_reads(scene)
        report = report_of(first)
        assert report.complete, report
        assert [run.test_unit for run in report.recordings] == [READS]
        [admitted] = stored(scene, READS)
        assert admitted.run_id == session_dir_of(first).name
        assert admitted.evidence_event_id == df_verify_units.PRIVATE_STORE_EVENT_ID
        line = _unit_block(closed.stdout, READS)[0]
        assert line.startswith(f'{READS} run no_recording, passed, cpu '), line
        assert ', tracer cpu ' in line and line.endswith(', recorded'), line

        second, closed = self._session_running_reads(scene)
        unit = unit_report_of(second, READS)
        assert (unit.decision, unit.reason, unit.ended) == (
            docs.TestUnitDecision.WOULD_REPLAY, docs.DecisionReason.HELD, docs.TestUnitEnding.PASSED,
        ), unit
        assert unit.cites == admitted.citation
        assert _unit_block(closed.stdout, READS)[0].startswith(f'{READS} would_replay held, passed, cpu '), closed.stdout

        third, closed = self._session_running_reads(scene, on=['infra'])
        assert len(replays_of(third, READS)) == 1 and entries_of(third, READS) == []
        assert unit_report_of(third, READS).ended is docs.TestUnitEnding.REPLAYED
        assert _unit_block(closed.stdout, READS)[0] == f'{READS} replay held, replayed, cpu -, tracer cpu -'

        (scene.checkout / 'data.txt').write_text('the data, edited\n')
        fourth, closed = self._session_running_reads(scene, on=['infra'])
        unit = unit_report_of(fourth, READS)
        assert (unit.decision, unit.reason) == (docs.TestUnitDecision.RUN, docs.DecisionReason.NOT_HELD), unit
        assert entries_of(fourth, READS) and replays_of(fourth, READS) == []
        assert _unit_block(closed.stdout, READS)[0].startswith(f'{READS} run not_held, passed, cpu '), closed.stdout

    def test_a_unit_that_reads_the_kernels_moving_files_is_recorded_and_replays(self, scene: Scene) -> None:
        """What every test that loads hwloc reads: how fast the processors run, how much memory is
        free, and a '..' behind a directory /proc or /sys does not have."""
        unit = 'scripts/kernel_files.sh'
        reads = 'cat /proc/cpuinfo /proc/meminfo > /dev/null; test -e /proc/sys/df-missing/.. || true'

        first, _ = self._session_running(scene, unit, 'sh', '-c', reads)
        assert [run.test_unit for run in report_of(first).recordings] == [unit], unit_report_of(first, unit)

        second, _ = self._session_running(scene, unit, 'sh', '-c', reads, on=['infra'])
        assert len(replays_of(second, unit)) == 1 and entries_of(second, unit) == [], unit_report_of(second, unit)
        assert unit_report_of(second, unit).ended is docs.TestUnitEnding.REPLAYED

    def test_a_replay_voided_by_a_shared_path_is_evicted_from_the_private_store(self, scene: Scene) -> None:
        unit = 'scripts/shared.sh'
        (scene.checkout / 'untracked.txt').write_text('before\n')
        until_the_coarse_clock_passes_the_change_of(scene.checkout / 'untracked.txt')
        arguments = run_arguments(unit, 'sh', '-c', 'cat data.txt untracked.txt > /dev/null')
        first = scene.session()
        assert scene.call(arguments, first).returncode == 0
        assert scene.call(['close'], first).returncode == 0
        assert len(stored(scene, unit)) == 1, report_of(first)

        second = scene.session(on=['infra'])
        assert scene.call(arguments, second).returncode == 0
        assert len(replays_of(second, unit)) == 1
        (scene.checkout / 'untracked.txt').write_text('after\n')
        closed = scene.call(['close'], second)

        assert closed.returncode == 0, closed.stderr
        report = report_of(second)
        assert report.void
        assert [(divergence.kind, divergence.subject) for divergence in report.divergences] == [
            (docs.DivergenceKind.SHARED_PATH, unit),
        ]
        assert stored(scene, unit) == ()


@pytest.mark.defect('review:15447:1c39b008daf8')
def test_an_infra_unit_in_a_retry_session_is_reported_run_for_retry(scene: Scene) -> None:
    session = scene.session()
    session_file = session_dir_of(session) / journal.SESSION_FILE
    session_file.write_text(docs.dump_session(replace(docs.load_session(session_file.read_bytes()), retry=True)))

    ran = scene.call(run_arguments(READS, 'sh', READS), session)
    assert ran.returncode == 0, ran.stderr
    closed = scene.call(['close'], session)
    assert closed.returncode == 0, closed.stderr

    assert entered_of(session, READS).untraced_reason is journal.UntracedReason.RETRY
    with pytest.raises(OSError):
        _decision(session, READS)
    unit = unit_report_of(session, READS)
    assert (unit.decision, unit.reason) == (docs.TestUnitDecision.RUN, docs.DecisionReason.RETRY), unit
    line = _unit_block(closed.stdout, READS)[0]
    assert line.startswith(f'{READS} run retry, '), line


def test_a_unit_of_a_class_the_session_does_not_list_runs_untraced_and_is_not_recorded(scene: Scene) -> None:
    session = scene.session()
    session_file = session_dir_of(session) / journal.SESSION_FILE
    only_rust = {docs.TestUnitClass.RUST: docs.ClassState.LOG}
    session_file.write_text(docs.dump_session(replace(docs.load_session(session_file.read_bytes()), classes=only_rust)))

    infra = scene.call(run_arguments(READS, 'sh', READS), session)
    rust = scene.call(run_arguments(RUST_UNIT, 'sh', READS, unit_class='rust'), session)
    closed = scene.call(['close'], session)

    assert (infra.returncode, rust.returncode, closed.returncode) == (0, 0, 0), (infra.stderr, rust.stderr, closed.stderr)
    assert entered_of(session, READS).untraced_reason is journal.UntracedReason.CLASS_OFF
    assert entered_of(session, RUST_UNIT).untraced_reason is None
    with pytest.raises(OSError):
        decide.read_decision(session_dir_of(session), READS, lambda _recording_id: None)
    unit = unit_report_of(session, READS)
    assert (unit.decision, unit.reason) == (docs.TestUnitDecision.RUN, docs.DecisionReason.CLASS_OFF), unit
    assert collected_of(session)[READS].reasons == {R.CLASS_OFF}
    report = report_of(session)
    assert report.not_recorded.get(R.CLASS_OFF) == 1, report.not_recorded
    assert READS not in {run.test_unit for run in report.recordings}
    assert stored(scene, READS) == ()


class TestAnUnobservedClass:
    """A session whose infra units the offline lane records (A8.5): they run untraced, and are decided."""

    @pytest.fixture(autouse=True)
    def _own_scene(self, scene: Scene) -> None:
        self.scene = scene

    def _session(self, *, on: Sequence[str] = ()) -> dict[str, str]:
        session = self.scene.session(on=on)
        session_file = session_dir_of(session) / journal.SESSION_FILE
        handed = docs.load_session(session_file.read_bytes())
        assert docs.TestUnitClass.RUST in handed.classes, handed
        session_file.write_text(docs.dump_session(
            replace(handed, unobserved_classes=frozenset({docs.TestUnitClass.INFRA}))))
        return session

    def _ran_and_closed(self, session: Mapping[str, str], *runs: list[str]) -> None:
        for arguments in runs:
            ran = self.scene.call(arguments, session)
            assert ran.returncode == 0, ran.stderr
        closed = self.scene.call(['close'], session)
        assert closed.returncode == 0, closed.stderr

    def _recorded(self) -> None:
        self._ran_and_closed(self.scene.session(), run_arguments(READS, 'sh', READS))
        assert len(stored(self.scene, READS)) == 1

    def test_its_unit_with_no_recording_runs_untraced_beside_a_traced_rust_unit(self) -> None:
        session = self._session()

        self._ran_and_closed(session, run_arguments(READS, 'sh', READS),
                             run_arguments(RUST_UNIT, 'sh', READS, unit_class='rust'))

        assert entered_of(session, READS).untraced_reason is journal.UntracedReason.OFFLINE
        assert entered_of(session, RUST_UNIT).untraced_reason is None
        unit = unit_report_of(session, READS)
        assert (unit.decision, unit.reason) == (docs.TestUnitDecision.RUN, docs.DecisionReason.NO_RECORDING), unit
        assert unit.tracer_cpu_seconds is None, unit
        assert report_of(session).not_recorded.get(R.OFFLINE) == 1, report_of(session).not_recorded
        assert stored(self.scene, READS) == ()

    def test_its_held_unit_in_log_runs_untraced_and_is_checked_by_its_outcome(self) -> None:
        self._recorded()
        session = self._session()

        self._ran_and_closed(session, run_arguments(READS, 'sh', READS))

        assert entered_of(session, READS).untraced_reason is journal.UntracedReason.OFFLINE
        unit = unit_report_of(session, READS)
        assert (unit.decision, unit.reason) == (docs.TestUnitDecision.WOULD_REPLAY, docs.DecisionReason.HELD), unit
        assert unit.checked
        assert report_of(session).divergences == ()
        assert len(stored(self.scene, READS)) == 1

    def test_its_held_unit_replays_when_the_class_is_on(self) -> None:
        self._recorded()
        session = self._session(on=['infra'])

        self._ran_and_closed(session, run_arguments(READS, 'sh', READS))

        assert len(replays_of(session, READS)) == 1
        assert entries_of(session, READS) == []

    def test_its_unit_the_policy_never_traces_says_so(self) -> None:
        (self.scene.checkout / 'policy.toml').write_text(NEVER_TRACE_POLICY)
        session = self._session()

        self._ran_and_closed(session, run_arguments('scripts/never.sh', 'true'))

        assert entered_of(session, 'scripts/never.sh').untraced_reason is journal.UntracedReason.NEVER_TRACE


_BY_SIZE = 'scripts/by_size.sh'


def test_once_its_canary_failed_a_session_runs_a_held_unit_as_if_there_were_no_cache(scene: Scene) -> None:
    hidden = scene.checkout / 'hidden.txt'
    hidden.write_text('12345')
    (scene.checkout / _BY_SIZE).write_text('test "$(stat -c %s hidden.txt)" = 5 || exit 3\n')
    recording = scene.session()
    assert scene.call(run_arguments(_BY_SIZE, 'sh', _BY_SIZE), recording).returncode == 0
    assert scene.call(['close'], recording).returncode == 0
    held = docs.CitedRun(docs.Citation(1, 1), recording_of(collected_of(recording)[_BY_SIZE]))
    hidden.write_text('longer than it was')
    session = scene.session(on=['infra'])
    session_file = session_dir_of(session) / journal.SESSION_FILE
    handed = docs.load_session(session_file.read_bytes())
    decide.write_recordings(Path(handed.recordings), docs.SessionRecordings(runs=(held,), builds=()))
    session_file.write_text(docs.dump_session(replace(handed, canary=docs.CanaryState.FAILED)))

    ran = scene.call(run_arguments(_BY_SIZE, 'sh', _BY_SIZE), session)
    closed = scene.call(['close'], session)

    assert (ran.returncode, closed.returncode) == (3, 0), (ran.stderr, closed.stderr)
    assert entered_of(session, _BY_SIZE).untraced_reason is journal.UntracedReason.CANARY_FAILED
    with pytest.raises(OSError):
        _decision(session, _BY_SIZE)
    assert not any(isinstance(record, journal.LaterRunEnded) for record in records_of(session))
    report = report_of(session)
    unit = unit_report_of(session, _BY_SIZE)
    assert (unit.decision, unit.reason) == (docs.TestUnitDecision.RUN, docs.DecisionReason.CANARY_FAILED), unit
    assert report.not_recorded.get(R.CANARY_FAILED) == 1, report.not_recorded
    assert (report.canary, report.divergences) == (docs.CanaryState.FAILED, ())
