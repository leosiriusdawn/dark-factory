"""The test-unit cache by hand, through the compiled client (``df_verify_units_client.c``) and the real
tracer: ``session --store``, then ``$DF_VERIFY_UNITS run ... -- argv`` per test process, then
``close --show`` (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf B; boundary rows 6, 7,
8, 24 and the capture half of 28).

These cases also pin that the client and the Python modules agree on every file they share: the
client conf it reads (units/client_setup.py), the journal records and unit directory it writes
(units/journal.py, units/collector.py).

Every case needs cc and a working ptrace, so the whole file is cost class host. A host with no C
compiler, or with ptrace refused, FAILS here, naming why: it never skips.
"""
from __future__ import annotations

import contextlib
import io
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path

import pytest
from orchestrator.verify_cache.units import client_setup, collector, journal
from orchestrator.verify_cache.units import documents as docs

import df_child_trace
import df_verify_units

pytestmark = [pytest.mark.host, pytest.mark.whole_tree_guard]

#: How long one client call may take before the case calls it hung.
CALL_TIMEOUT_SECONDS = 120
#: How long a case waits for a running unit to reach a state it polls for.
WAIT_SECONDS = 60
POLL_SECONDS = 0.05
R = docs.NotRecordedReason

PROBE_SCRIPT = '''\
cat data.txt > /dev/null
ls sub > /dev/null
test -x scripts/probe.sh
test -e absent.txt || true
echo staged > "$TMPDIR/staged"
mv "$TMPDIR/staged" moved.txt
'''
READ_SCRIPT = 'cat data.txt sub/a.txt > /dev/null\n'


@dataclass(frozen=True)
class Built:
    client: Path
    shim: Path


@pytest.fixture(scope='module')
def built(tmp_path_factory: pytest.TempPathFactory) -> Built:
    directory = tmp_path_factory.mktemp('bin')
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        status = df_verify_units.main(['--build', str(directory)])
    assert status == 0, f'the client did not build here: {printed.getvalue()}'
    client = Path(printed.getvalue().strip())
    shim = df_child_trace.build_shim(directory)
    assert isinstance(shim, df_child_trace.BuiltShim), f'the shim did not build here: {shim}'
    tracer = df_child_trace.probe_tracer(shim.path)
    assert isinstance(tracer, df_child_trace.Tracer), f'no tracer on this host: {tracer}'
    assert client.is_file() and os.access(client, os.X_OK), client
    return Built(client, shim.path)


@dataclass(frozen=True)
class Scene:
    """A git checkout with tracked files and a policy, a private store, and the TMPDIR units inherit."""

    built: Built
    checkout: Path
    store: Path
    temp: Path
    sessions: list[Path] = field(default_factory=list)

    def env(self, session: Mapping[str, str], extra: Mapping[str, str] | None = None) -> dict[str, str]:
        inherited = {name: value for name, value in os.environ.items()
                     if not name.startswith(df_verify_units.CLIENT_VARIABLE)}
        return {**inherited, 'TMPDIR': str(self.temp), **(extra or {}), **session}

    def call(
        self, arguments: Sequence[str], session: Mapping[str, str], extra: Mapping[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(self.built.client), *arguments], cwd=self.checkout, env=self.env(session, extra), capture_output=True,
            text=True, timeout=CALL_TIMEOUT_SECONDS, check=False,
        )

    def start(self, arguments: Sequence[str], session: Mapping[str, str]) -> subprocess.Popen[str]:
        """The client started in a session of its own, so a case can kill what it leaves behind."""
        return subprocess.Popen(
            [str(self.built.client), *arguments], cwd=self.checkout, env=self.env(session), stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, start_new_session=True,
        )

    def session(self) -> dict[str, str]:
        made = self.call(['session', '--store', str(self.store), '--client', str(self.built.client)], {})
        assert made.returncode == 0, made.stderr
        exported: dict[str, str] = {}
        for line in made.stdout.splitlines():
            verb, assignment = shlex.split(line)
            assert verb == 'export', line
            name, _, value = assignment.partition('=')
            exported[name] = value
        self.sessions.append(Path(exported[df_verify_units.SESSION_VARIABLE]))
        return exported


def _run_arguments(unit: str, *argv: str, attempt: int = 1, extra: Sequence[str] = ()) -> list[str]:
    return ['run', '--class', 'infra', '--unit', unit, '--attempt', str(attempt), *extra, '--policy', 'policy.toml',
            '--', *argv]


@pytest.fixture
def scene(tmp_path: Path, built: Built) -> Iterator[Scene]:
    checkout = tmp_path / 'w'
    (checkout / 'scripts').mkdir(parents=True)
    (checkout / 'sub').mkdir()
    (checkout / 'data.txt').write_text('the data\n')
    (checkout / 'sub' / 'a.txt').write_text('a\n')
    (checkout / 'scripts' / 'probe.sh').write_text(PROBE_SCRIPT)
    (checkout / 'scripts' / 'probe.sh').chmod(0o755)
    (checkout / 'scripts' / 'reads.sh').write_text(READ_SCRIPT)
    (checkout / 'scripts' / 'exits.sh').write_text('exit 7\n')
    (checkout / 'policy.toml').write_text('schema = "df.verify-policy/1"\n')
    for command in (['git', 'init', '--quiet'], ['git', 'add', '--all']):
        subprocess.run(command, cwd=checkout, check=True, capture_output=True)
    temp = tmp_path / 'tmp'
    temp.mkdir()
    made = Scene(built, checkout.resolve(), tmp_path / 'store', temp.resolve())
    yield made
    for session_dir in made.sessions:
        if (session_dir / journal.SESSION_FILE).exists():
            collector.stop(session_dir, time.monotonic() + WAIT_SECONDS)


def _unit_block(shown: str, unit: str) -> list[str]:
    """The line close prints for *unit*, and the indented lines --show prints under it."""
    lines = shown.splitlines()
    start = next(index for index, line in enumerate(lines) if line.startswith(f'{unit} '))
    end = next((index for index in range(start + 1, len(lines)) if not lines[index].startswith('  ')), len(lines))
    return lines[start:end]


def _collected(session: Mapping[str, str]) -> dict[str, collector.CollectedUnit]:
    session_dir = Path(session[df_verify_units.SESSION_VARIABLE])
    return {unit.test_unit: unit for unit in collector.load_collected(session_dir)}


def test_a_script_run_by_hand_prints_its_observations_its_writes_and_why_it_was_not_recorded(scene: Scene) -> None:
    session = scene.session()

    probed = scene.call(_run_arguments('scripts/probe.sh', 'sh', 'scripts/probe.sh'), session)
    read = scene.call(_run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session)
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
    reads = _unit_block(closed.stdout, 'scripts/reads.sh')
    assert reads[0].endswith(', recorded'), reads


def test_the_exit_status_is_the_tests_and_the_tracers_cpu_is_reported_apart(scene: Scene) -> None:
    session = scene.session()

    exited = scene.call(_run_arguments('scripts/exits.sh', 'sh', 'scripts/exits.sh'), session)
    read = scene.call(_run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session)
    closed = scene.call(['close'], session)

    assert exited.returncode == 7, exited.stderr
    assert read.returncode == 0, read.stderr
    assert closed.returncode == 0, closed.stderr
    units = _collected(session)
    assert units['scripts/exits.sh'].exit_code == 7
    reads = units['scripts/reads.sh']
    assert reads.tracer_cpu_seconds is not None and reads.tracer_cpu_seconds > 0, reads
    assert reads.cpu_seconds > 0, reads
    [line] = _unit_block(closed.stdout, 'scripts/reads.sh')
    assert 'tracer cpu -' not in line and ', cpu ' in line, line


def test_a_second_run_in_a_prepared_session_starts_no_python(scene: Scene, tmp_path: Path) -> None:
    session = scene.session()
    first = scene.call(_run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session)
    assert first.returncode == 0, first.stderr
    execs = tmp_path / 'execs.trace'

    watched = subprocess.run(
        ['strace', '-f', '-qq', '-e', 'trace=execve', '-o', str(execs), str(scene.built.client),
         *_run_arguments('scripts/reads2.sh', 'sh', 'scripts/reads.sh')],
        cwd=scene.checkout, env=scene.env(session), capture_output=True, text=True, timeout=CALL_TIMEOUT_SECONDS,
        check=False,
    )

    scene.call(['close'], session)
    executed = [line for line in execs.read_text().splitlines() if 'execve(' in line]
    assert any(str(scene.built.client) in line for line in executed), (watched.stderr, executed)
    interpreters = {sys.executable, os.path.realpath(sys.executable)}
    assert not [line for line in executed if any(f'execve("{python}"' in line for python in interpreters)], executed


# --- robustness -------------------------------------------------------------------------------------


ENV_SCRIPT = ('sh', '-c', 'env; exit 3')


def _records(session: Mapping[str, str]) -> tuple[journal.Record, ...]:
    return journal.read_journal(Path(session[df_verify_units.SESSION_VARIABLE]))[0]


def _entered(session: Mapping[str, str], unit: str) -> journal.Entered:
    [entered] = [record for record in _records(session) if isinstance(record, journal.Entered) and record.test_unit == unit]
    return entered


def _printed_env(stdout: str) -> dict[str, str]:
    return dict(line.split('=', 1) for line in stdout.splitlines() if '=' in line)


def _ran_untraced(result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode == 3, result.stderr
    printed = _printed_env(result.stdout)
    assert printed, result.stdout
    assert not [name for name in printed if name.startswith(df_verify_units.CLIENT_VARIABLE)], printed


def _faults(session: Mapping[str, str], unit: str) -> list[journal.Fault]:
    return [record for record in _records(session) if isinstance(record, journal.Fault) and record.test_unit == unit]


def _wait_for(predicate: Callable[[], bool], what: str) -> None:
    deadline = time.monotonic() + WAIT_SECONDS
    while not predicate():
        assert time.monotonic() < deadline, f'gave up waiting for {what}'
        time.sleep(POLL_SECONDS)


class TestAFaultBeforeTheTestStarts:
    def test_a_removed_session_directory_still_runs_the_test_untraced(self, scene: Scene) -> None:
        session = scene.session()
        shutil.rmtree(session[df_verify_units.SESSION_VARIABLE])

        _ran_untraced(scene.call(_run_arguments('scripts/env.sh', *ENV_SCRIPT), session))

    def test_an_invalid_policy_still_runs_the_test_untraced_and_is_journalled(self, scene: Scene) -> None:
        (scene.checkout / 'policy.toml').write_text('schema = "df.verify-policy/0"\n')
        session = scene.session()

        _ran_untraced(scene.call(_run_arguments('scripts/env.sh', *ENV_SCRIPT), session))

        assert _faults(session, 'scripts/env.sh'), _records(session)

    def test_an_unwritable_journal_still_runs_the_test_untraced(self, scene: Scene) -> None:
        session = scene.session()
        assert scene.call(_run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session).returncode == 0
        journal_file = Path(session[df_verify_units.SESSION_VARIABLE]) / journal.JOURNAL
        journal_file.chmod(0o444)
        try:
            _ran_untraced(scene.call(_run_arguments('scripts/env.sh', *ENV_SCRIPT), session))
        finally:
            journal_file.chmod(0o644)

        assert not [record for record in _records(session)
                    if isinstance(record, journal.Entered) and record.test_unit == 'scripts/env.sh']


def test_a_failed_exec_of_strace_runs_the_test_untraced_and_is_collected_untraced(scene: Scene, tmp_path: Path) -> None:
    session = scene.session()
    assert scene.call(_run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session).returncode == 0
    conf_path = (Path(session[df_verify_units.SESSION_VARIABLE]) / journal.CLIENT_DIR
                 / client_setup.policy_key(str(scene.checkout / 'policy.toml')))
    conf = client_setup.read_client_conf(conf_path)
    assert isinstance(conf.tracer, df_child_trace.StraceTemplate), conf.tracer
    missing = replace(conf.tracer, argv=(str(tmp_path / 'no-strace'), *conf.tracer.argv[1:]))
    client_setup.write_client_conf(conf_path, replace(conf, tracer=missing))

    ran = scene.call(_run_arguments('scripts/untraced.sh', 'sh', '-c', 'exit 5'), session)
    assert scene.call(['close'], session).returncode == 0

    assert ran.returncode == 5, ran.stderr
    assert _collected(session)['scripts/untraced.sh'].reasons == {R.UNTRACED, R.FAILED}


@pytest.mark.timing(reason='a signal is sent to the client only once its unit is running under the tracer')
def test_sigterm_to_the_client_alone_reaches_the_test_and_the_client_dies_of_it(scene: Scene) -> None:
    session = scene.session()
    client = scene.start(_run_arguments('scripts/sleeps.sh', 'sleep', '30'), session)
    try:
        _wait_for(lambda: _sleeping(session, 'scripts/sleeps.sh'), 'the unit to exec sleep under the tracer')
        client.send_signal(signal.SIGTERM)
        client.wait(timeout=WAIT_SECONDS)
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(client.pid, signal.SIGKILL)
        client.communicate()

    assert client.returncode == -signal.SIGTERM
    [ended] = [record for record in _records(session) if isinstance(record, journal.Ended)]
    assert (ended.stopped, ended.signal) == (True, signal.SIGTERM), ended


@pytest.mark.timing(reason='the client is killed only once its unit is running under the tracer')
def test_sigkill_of_the_client_leaves_an_entered_unit_with_no_end(scene: Scene) -> None:
    session = scene.session()
    client = scene.start(_run_arguments('scripts/sleeps.sh', 'sleep', '30'), session)
    try:
        _wait_for(lambda: _sleeping(session, 'scripts/sleeps.sh'), 'the unit to exec sleep under the tracer')
        client.kill()
        client.wait(timeout=WAIT_SECONDS)
        records = _records(session)
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(client.pid, signal.SIGKILL)
        client.communicate()

    assert [entered.test_unit for entered in journal.units_without_end(records)] == ['scripts/sleeps.sh']


def _sleeping(session: Mapping[str, str], unit: str) -> bool:
    entered = [record for record in _records(session) if isinstance(record, journal.Entered) and record.test_unit == unit]
    if not entered:
        return False
    trace = journal.unit_directory(Path(session[df_verify_units.SESSION_VARIABLE]), entered[0].unit_dir) / journal.TRACE
    return trace.exists() and any('execve(' in line and 'sleep' in line and ' = 0' in line
                                  for line in trace.read_text(errors='replace').splitlines())


NEVER_TRACE_POLICY = """schema = "df.verify-policy/1"

[[never_trace]]
unit = "scripts/never.sh"
reason = "it runs strace itself"
owner = { task = 12935 }
"""


def test_a_later_attempt_and_a_never_trace_unit_run_untraced(scene: Scene) -> None:
    (scene.checkout / 'policy.toml').write_text(NEVER_TRACE_POLICY)
    session = scene.session()

    later = scene.call(_run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh', attempt=2), session)
    never = scene.call(_run_arguments('scripts/never.sh', 'sh', '-c', 'exit 4'), session)
    assert scene.call(['close'], session).returncode == 0

    assert (later.returncode, never.returncode) == (0, 4), (later.stderr, never.stderr)
    assert _entered(session, 'scripts/reads.sh').untraced_reason is journal.UntracedReason.LATER_ATTEMPT
    assert _entered(session, 'scripts/never.sh').untraced_reason is journal.UntracedReason.NEVER_TRACE
    units = _collected(session)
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
        _run_arguments('scripts/outputs.sh', *script, extra=('--output', str(first), '--output', str(second))),
        session,
    )
    assert scene.call(['close'], session).returncode == 0

    assert ran.returncode == 0, ran.stderr
    unit = _collected(session)['scripts/outputs.sh']
    assert unit.outputs == (docs.RecordedOutput(collector.output_placeholder(1), b'one\n'),
                            docs.RecordedOutput(collector.output_placeholder(2), b'two\n'))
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

    ran = scene.call(_run_arguments('scripts/env.sh', 'env', extra=('--limit', '2.5')), session,
                     extra={'DF_TEST_REMOVED': 'x', 'LANG': 'de_DE.UTF-8'})

    assert ran.returncode == 0, ran.stderr
    printed = _printed_env(ran.stdout)
    entered = _entered(session, 'scripts/env.sh')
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

    plain = scene.call(_run_arguments('scripts/plain.py', 'python3', 'main.py'), session)
    shutil.rmtree(scene.checkout / '__pycache__')
    isolated = scene.call(_run_arguments('scripts/isolated.py', 'python3', '-I', 'main.py'), session)
    assert scene.call(['close'], session).returncode == 0

    assert (plain.returncode, isolated.returncode) == (0, 0), (plain.stderr, isolated.stderr)
    units = _collected(session)
    assert any(item.kind is docs.ObservationKind.BYTECODE and item.path.startswith('__pycache__/mod.')
               for item in units['scripts/plain.py'].observations), units['scripts/plain.py'].observations
    assert not [write for write in units['scripts/plain.py'].writes if write.path.startswith('__pycache__')]
    assert any(write.path.startswith('__pycache__/mod.') for write in units['scripts/isolated.py'].writes), (
        units['scripts/isolated.py'].writes)
