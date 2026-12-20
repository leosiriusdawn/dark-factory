"""Tests for scripts/systemd_unit_environment.py and its OPERATIONS.md recipe (task 5978).

systemd is played by tests/scripts/fake_busctl.py, answered in-process by
fake_busctl.run_in_process with no busctl on PATH. Only the wedged-timeout and
verbatim-recipe tests install the fake executable on PATH. The live layer is
still a real child process spawned with a controlled environment, so the
production /proc/<pid>/environ read runs. The recipe in OPERATIONS.md §3 is
extracted and executed verbatim against the fake executable.
"""

from __future__ import annotations

import errno
import json
import os
import signal
import subprocess
import sys
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path

import fake_busctl
import pytest
import systemd_unit_environment as sue
import verify_command_invariants as vci
from shared.testing_own_time import exited_unreaped, wait_on_own_time

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REPO_ROOT = Path(__file__).parents[2]
RECIPE_MARKER = 'unit-environment-recipe'
RECIPE_LABEL = 'Unit environment, layer by layer'
RECIPE_UNIT = 'orchestrator-dark-factory.service'

UNIT = 'example.service'
UNIT_PATH = '/fake/unit/0'
MANAGER_PATH_VALUE = '/home/u/.local/bin:/usr/bin'
START_MICROSECONDS = 1_700_000_000_000_000
LIVE_CHILD_EXIT_OWN_TIME_BUDGET_SECS = 10.0

WriteWorld = Callable[[dict[str, object]], Path]
SpawnLive = Callable[[dict[str, str]], int]


def _world_writer(world_path: Path, monkeypatch: pytest.MonkeyPatch) -> WriteWorld:
    def write(world: dict[str, object]) -> Path:
        world_path.write_text(json.dumps(world))
        monkeypatch.setenv(fake_busctl.WORLD_ENV, str(world_path))
        return world_path

    return write


@pytest.fixture
def busctl_world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> WriteWorld:
    """A world for fake_busctl.run_in_process, with no busctl on PATH to spawn."""
    no_busctl = tmp_path / 'no-busctl'
    no_busctl.mkdir()
    monkeypatch.setenv('PATH', str(no_busctl))
    return _world_writer(tmp_path / 'busctl-world.json', monkeypatch)


@pytest.fixture
def busctl_world_on_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> WriteWorld:
    """A world served by the fake busctl executable, ahead of the real PATH."""
    bin_dir = tmp_path / 'bin'
    fake_busctl.install(bin_dir)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')
    return _world_writer(tmp_path / 'busctl-world.json', monkeypatch)


@pytest.fixture
def live_process() -> Iterator[SpawnLive]:
    """Spawn a sleeping child with exactly *env*; return its pid once it is running.

    Popen returns as soon as exec closes its CLOEXEC error pipe, which is before
    the kernel has set up the new image's environment, so /proc/<pid>/environ
    can read empty until the child reports in.
    """
    children: list[subprocess.Popen[bytes]] = []

    def spawn(env: dict[str, str]) -> int:
        child = subprocess.Popen(
            [sys.executable, '-c', 'import time; print(flush=True); time.sleep(120)'],
            env=env,
            stdout=subprocess.PIPE,
        )
        children.append(child)
        assert child.stdout is not None
        child.stdout.readline()
        return child.pid

    yield spawn
    for child in children:
        os.kill(child.pid, signal.SIGKILL)
    for child in children:
        wait_on_own_time(
            child.pid,
            lambda pid=child.pid: exited_unreaped(pid),
            budget=LIVE_CHILD_EXIT_OWN_TIME_BUDGET_SECS,
        )
        child.wait()
        assert child.stdout is not None
        child.stdout.close()


def _world(unit: dict[str, object], manager_path: str = MANAGER_PATH_VALUE) -> dict[str, object]:
    return {
        'manager_environment': [f'PATH={manager_path}', 'LANG=C.UTF-8'],
        'units': {UNIT: {'path': UNIT_PATH, **unit}},
    }


def _variable_block(stdout: str, name: str) -> str:
    lines = stdout.splitlines()
    start = lines.index(name)
    end = lines.index('', start) if '' in lines[start:] else len(lines)
    return '\n'.join(lines[start:end])


def test_boot_time_unit_whose_process_predates_the_manager_path_is_drifted(
    busctl_world: WriteWorld,
    live_process: SpawnLive,
    capsys: pytest.CaptureFixture[str],
) -> None:
    pid = live_process({'PATH': '/usr/bin'})
    busctl_world(_world({'MainPID': pid, 'ExecMainStartTimestamp': START_MICROSECONDS}))

    report = sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process).variable('PATH')

    assert report.manager_value == MANAGER_PATH_VALUE
    assert report.unit_value is None
    assert report.restart == sue.RestartValue(MANAGER_PATH_VALUE)
    assert report.live_value == '/usr/bin'
    assert report.verdict is sue.Verdict.DRIFTED

    assert sue.main([UNIT], run_busctl=fake_busctl.run_in_process) == 0
    stdout = capsys.readouterr().out
    assert UNIT in stdout
    assert str(pid) in stdout
    assert '2023-11-14T22:13:20' in stdout
    block = _variable_block(stdout, 'PATH')
    assert MANAGER_PATH_VALUE in block
    assert any(line.rstrip().endswith(' /usr/bin') for line in block.splitlines())
    assert 'DRIFTED' in block


def test_unit_environment_overrides_the_manager_block(
    busctl_world: WriteWorld, live_process: SpawnLive
) -> None:
    pid = live_process({'PATH': '/pinned/bin'})
    busctl_world(
        _world({'Environment': ['PATH=/pinned/bin', 'LANG=C'], 'MainPID': pid})
    )

    report = sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process).variable('PATH')

    assert report.manager_value == MANAGER_PATH_VALUE
    assert report.unit_value == '/pinned/bin'
    assert report.restart == sue.RestartValue('/pinned/bin')
    assert report.live_value == '/pinned/bin'
    assert report.verdict is sue.Verdict.MATCHES


def test_values_containing_equals_signs_survive_every_layer(
    busctl_world: WriteWorld,
    live_process: SpawnLive,
    capsys: pytest.CaptureFixture[str],
) -> None:
    pid = live_process({'PATH': MANAGER_PATH_VALUE, 'FOO': 'a=b'})
    busctl_world(_world({'Environment': ['FOO=a=b'], 'MainPID': pid}))

    report = sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process).variable('FOO')
    assert (report.restart, report.live_value) == (sue.RestartValue('a=b'), 'a=b')
    assert report.verdict is sue.Verdict.MATCHES

    assert sue.main([UNIT, '--var', 'PATH', '--var', 'FOO'], run_busctl=fake_busctl.run_in_process) == 0
    stdout = capsys.readouterr().out
    assert 'MATCHES' in _variable_block(stdout, 'PATH')
    foo_block = _variable_block(stdout, 'FOO')
    assert 'MATCHES' in foo_block
    assert any(line.rstrip().endswith(' a=b') for line in foo_block.splitlines())


def test_read_process_environ_returns_the_environment_a_process_was_spawned_with(
    live_process: SpawnLive,
) -> None:
    env = {'PATH': '/usr/bin', 'FOO': 'a=b', 'SPACED': 'x y'}
    pid = live_process(env)

    assert sue.read_process_environ(pid) == env


def test_a_unit_with_no_main_pid_is_not_running_and_proc_is_never_read(
    busctl_world: WriteWorld, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    busctl_world(
        _world(
            {
                'Environment': ['PATH=/pinned/bin'],
                'MainPID': 0,
                'ExecMainStartTimestamp': START_MICROSECONDS,
            }
        )
    )
    empty_proc = tmp_path / 'empty-proc'
    empty_proc.mkdir()

    report = sue.inspect_unit(UNIT, proc_root=empty_proc, run_busctl=fake_busctl.run_in_process).variable('PATH')

    assert report.verdict is sue.Verdict.NOT_RUNNING
    assert report.live_value is None
    assert report.restart == sue.RestartValue('/pinned/bin')

    assert sue.main([UNIT], run_busctl=fake_busctl.run_in_process) == 0
    stdout = capsys.readouterr().out
    block = _variable_block(stdout, 'PATH')
    assert MANAGER_PATH_VALUE in block
    assert '/pinned/bin' in block
    assert 'NOT_RUNNING' in block
    assert 'pid' not in stdout
    assert '2023-11-14' not in stdout


@pytest.mark.parametrize(
    ('unmodelled', 'named'),
    [
        ({'EnvironmentFiles': [['/etc/example.env', False]]}, 'EnvironmentFile=/etc/example.env'),
        (
            {'EnvironmentFiles': [['/etc/example.env', True]]},
            'EnvironmentFile=-/etc/example.env',
        ),
        ({'PassEnvironment': ['PATH']}, 'PassEnvironment=PATH'),
        ({'UnsetEnvironment': ['PATH']}, 'UnsetEnvironment=PATH'),
    ],
    ids=['EnvironmentFile', 'optional-EnvironmentFile', 'PassEnvironment', 'UnsetEnvironment'],
)
def test_unmodelled_environment_inputs_make_every_variable_indeterminate(
    busctl_world: WriteWorld,
    live_process: SpawnLive,
    capsys: pytest.CaptureFixture[str],
    unmodelled: dict[str, object],
    named: str,
) -> None:
    pid = live_process({'PATH': '/pinned/bin', 'LANG': 'C.UTF-8'})
    busctl_world(
        _world({'Environment': ['PATH=/pinned/bin'], 'MainPID': pid, **unmodelled})
    )

    env = sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process)

    for name, live_value in (('PATH', '/pinned/bin'), ('LANG', 'C.UTF-8')):
        report = env.variable(name)
        assert report.restart is sue.RestartUnknown.UNMODELLED_INPUTS, name
        assert report.verdict is sue.Verdict.INDETERMINATE, name
        assert report.live_value == live_value, name

    assert sue.main([UNIT, '--var', 'PATH', '--var', 'LANG'], run_busctl=fake_busctl.run_in_process) == 0
    stdout = capsys.readouterr().out
    assert named in stdout
    assert 'INDETERMINATE' in _variable_block(stdout, 'PATH')
    assert 'INDETERMINATE' in _variable_block(stdout, 'LANG')


def test_not_running_is_decided_before_unmodelled_inputs(busctl_world: WriteWorld) -> None:
    busctl_world(
        _world({'MainPID': 0, 'EnvironmentFiles': [['/etc/example.env', False]]})
    )

    env = sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process)
    report = env.variable('PATH')

    assert report.verdict is sue.Verdict.NOT_RUNNING
    assert report.restart is sue.RestartUnknown.UNMODELLED_INPUTS
    restart_line = next(
        line
        for line in _variable_block(sue.render(env, ['PATH']), 'PATH').splitlines()
        if 'restart gets' in line
    )
    assert 'unknown' in restart_line


def test_variables_systemd_sets_at_spawn_are_not_compared_against_any_layer(
    busctl_world: WriteWorld,
    live_process: SpawnLive,
    capsys: pytest.CaptureFixture[str],
) -> None:
    pid = live_process(
        {'PATH': MANAGER_PATH_VALUE, 'INVOCATION_ID': 'abc123', 'JOURNAL_STREAM': '8:4242'}
    )
    busctl_world(_world({'MainPID': pid}))

    env = sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process)

    for name, live_value in (('INVOCATION_ID', 'abc123'), ('JOURNAL_STREAM', '8:4242')):
        report = env.variable(name)
        assert report.restart is sue.RestartUnknown.SET_AT_SPAWN, name
        assert report.verdict is sue.Verdict.SET_AT_SPAWN, name
        assert report.live_value == live_value, name

    argv = [UNIT, '--var', 'INVOCATION_ID', '--var', 'JOURNAL_STREAM']
    assert sue.main(argv, run_busctl=fake_busctl.run_in_process) == 0
    stdout = capsys.readouterr().out
    for name in ('INVOCATION_ID', 'JOURNAL_STREAM'):
        block = _variable_block(stdout, name)
        assert 'SET_AT_SPAWN' in block, name
        assert 'DRIFTED' not in block, name


def test_a_unit_environment_assignment_overrides_a_variable_systemd_sets_at_spawn(
    busctl_world: WriteWorld, live_process: SpawnLive
) -> None:
    pid = live_process({'PATH': MANAGER_PATH_VALUE, 'NOTIFY_SOCKET': '/run/pinned'})
    busctl_world(_world({'Environment': ['NOTIFY_SOCKET=/run/pinned'], 'MainPID': pid}))

    report = sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process).variable('NOTIFY_SOCKET')

    assert report.restart == sue.RestartValue('/run/pinned')
    assert report.verdict is sue.Verdict.MATCHES


def test_a_live_process_without_a_start_timestamp_says_its_start_time_is_unknown(
    busctl_world: WriteWorld, live_process: SpawnLive
) -> None:
    pid = live_process({'PATH': MANAGER_PATH_VALUE})
    busctl_world(_world({'MainPID': pid}))

    env = sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process)

    assert isinstance(env.live, sue.LiveEnviron)
    assert env.live.started_at is None
    assert f'live process: pid {pid}, start time unknown' in sue.render(env, ['PATH'])


def test_a_byte_that_is_not_utf8_is_shown_escaped_rather_than_crashing_the_report(
    busctl_world: WriteWorld,
    live_process: SpawnLive,
    capsys: pytest.CaptureFixture[str],
) -> None:
    pid = live_process({'PATH': MANAGER_PATH_VALUE, 'ODD': 'a\udcffb'})
    busctl_world(_world({'MainPID': pid}))

    assert sue.main([UNIT, '--var', 'ODD'], run_busctl=fake_busctl.run_in_process) == 0
    block = _variable_block(capsys.readouterr().out, 'ODD')
    assert any(line.rstrip().endswith(r' a\xffb') for line in block.splitlines())
    assert 'DRIFTED' in block


def test_a_live_environ_that_reads_empty_is_unreadable_not_an_empty_environment(
    busctl_world: WriteWorld, tmp_path: Path
) -> None:
    busctl_world(_world({'Environment': ['PATH=/pinned/bin'], 'MainPID': 4242}))
    proc_root = tmp_path / 'proc'
    environ = proc_root / '4242' / 'environ'
    environ.parent.mkdir(parents=True)
    environ.write_bytes(b'')

    env = sue.inspect_unit(UNIT, proc_root=proc_root, run_busctl=fake_busctl.run_in_process)

    assert isinstance(env.live, sue.LiveEnvironEmpty)
    assert (env.live.pid, env.live.path) == (4242, environ)
    report = env.variable('PATH')
    assert report.verdict is sue.Verdict.UNREADABLE
    assert report.live_value is None
    assert sue.exit_status(env) == sue.EXIT_LIVE_UNREADABLE
    rendered = sue.render(env, ['PATH'])
    assert str(environ) in rendered
    assert 're-run' in rendered
    assert 'DRIFTED' not in rendered


@pytest.mark.skipif(os.geteuid() == 0, reason='root reads a mode-000 file regardless')
def test_an_unreadable_live_environ_is_reported_not_raised(
    busctl_world: WriteWorld, tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    busctl_world(_world({'Environment': ['PATH=/pinned/bin'], 'MainPID': 4242}))
    proc_root = tmp_path / 'proc'
    environ = proc_root / '4242' / 'environ'
    environ.parent.mkdir(parents=True)
    environ.write_bytes(b'PATH=/pinned/bin\0')
    environ.chmod(0o000)
    request.addfinalizer(lambda: environ.chmod(0o600))

    env = sue.inspect_unit(UNIT, proc_root=proc_root, run_busctl=fake_busctl.run_in_process)

    for name in ('PATH', 'LANG'):
        report = env.variable(name)
        assert report.verdict is sue.Verdict.UNREADABLE, name
        assert report.live_value is None, name
    assert isinstance(env.live, sue.LiveEnvironUnreadable)
    assert (env.live.pid, env.live.path, env.live.errno) == (4242, environ, errno.EACCES)
    assert env.variable('PATH').manager_value == MANAGER_PATH_VALUE
    assert env.variable('PATH').unit_value == '/pinned/bin'
    assert sue.exit_status(env) == sue.EXIT_LIVE_UNREADABLE
    rendered = sue.render(env, ['PATH'])
    assert str(environ) in rendered
    assert 'another uid' in rendered


def test_a_main_pid_that_has_exited_is_unreadable_through_the_real_proc(
    busctl_world: WriteWorld, capsys: pytest.CaptureFixture[str]
) -> None:
    exited = subprocess.Popen([sys.executable, '-c', 'pass'])
    exited.wait()
    busctl_world(_world({'Environment': ['PATH=/pinned/bin'], 'MainPID': exited.pid}))

    assert sue.main([UNIT], run_busctl=fake_busctl.run_in_process) == sue.EXIT_LIVE_UNREADABLE
    stdout = capsys.readouterr().out
    block = _variable_block(stdout, 'PATH')
    assert MANAGER_PATH_VALUE in block
    assert '/pinned/bin' in block
    assert f'/proc/{exited.pid}/environ' in stdout
    assert 're-run' in stdout


def test_a_complete_report_exits_ok(
    busctl_world: WriteWorld, live_process: SpawnLive
) -> None:
    pid = live_process({'PATH': '/pinned/bin'})
    busctl_world(_world({'Environment': ['PATH=/pinned/bin'], 'MainPID': pid}))

    env = sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process)

    assert env.variable('PATH').verdict is sue.Verdict.MATCHES
    assert sue.exit_status(env) == sue.EXIT_OK


def test_a_bus_error_prints_no_half_report(
    busctl_world: WriteWorld, capsys: pytest.CaptureFixture[str]
) -> None:
    bus_error = 'Failed to connect to bus: No medium found'
    busctl_world({**_world({}), 'bus_error': bus_error})

    assert sue.main([UNIT], run_busctl=fake_busctl.run_in_process) == sue.EXIT_SYSTEMD_UNANSWERED
    captured = capsys.readouterr()
    assert captured.out == ''
    assert 'busctl --user --json=short' in captured.err
    assert bus_error in captured.err


def test_a_missing_busctl_is_systemd_unanswered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    empty_bin = tmp_path / 'empty-bin'
    empty_bin.mkdir()
    monkeypatch.setenv('PATH', str(empty_bin))

    assert sue.main([UNIT]) == sue.EXIT_SYSTEMD_UNANSWERED
    captured = capsys.readouterr()
    assert captured.out == ''
    assert 'busctl' in captured.err


def test_a_unit_that_is_not_loaded_is_refused(
    busctl_world: WriteWorld, capsys: pytest.CaptureFixture[str]
) -> None:
    busctl_world(_world({}))
    missing = 'missing.service'

    with pytest.raises(sue.UnitNotLoaded) as excinfo:
        sue.inspect_unit(missing, run_busctl=fake_busctl.run_in_process)
    assert (excinfo.value.unit, excinfo.value.load_state) == (missing, 'not-found')

    assert sue.main([missing], run_busctl=fake_busctl.run_in_process) == sue.EXIT_SYSTEMD_UNANSWERED
    captured = capsys.readouterr()
    assert captured.out == ''
    assert missing in captured.err
    assert 'not-found' in captured.err


@pytest.mark.timing(reason='the wall-clock busctl deadline expiring is the behaviour under test')
def test_a_busctl_wedged_past_the_timeout_is_systemd_unanswered(
    busctl_world_on_path: WriteWorld,
) -> None:
    busctl_world_on_path({**_world({}), 'hang_secs': 5})

    with pytest.raises(sue.SystemdUnanswered) as excinfo:
        sue.inspect_unit(UNIT, run_busctl=sue.WallClockDeadline(0.5))
    assert 'timed out' in excinfo.value.detail
    assert '0.5' in excinfo.value.detail


def test_the_in_process_runner_refuses_a_hanging_world_out_of_the_product(
    busctl_world: WriteWorld,
) -> None:
    busctl_world({**_world({}), 'hang_secs': 5})

    with pytest.raises(ValueError, match='hang_secs'):
        sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process)


def test_the_in_process_runner_answers_only_a_call_to_busctl_by_name(
    busctl_world: WriteWorld,
) -> None:
    busctl_world(_world({}))

    def renamed(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return fake_busctl.run_in_process(['/usr/bin/busctl', *argv[1:]])

    with pytest.raises(sue.SystemdUnanswered) as excinfo:
        sue.inspect_unit(UNIT, run_busctl=renamed)
    assert 'unexpected argv' in excinfo.value.detail


def test_an_injected_runner_answers_every_busctl_call(
    busctl_world: WriteWorld, capsys: pytest.CaptureFixture[str]
) -> None:
    busctl_world(_world({'Environment': ['PATH=/pinned/bin'], 'MainPID': 0}))
    seen: list[tuple[str, ...]] = []

    def runner(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        seen.append(tuple(argv))
        return fake_busctl.run_in_process(argv)

    report = sue.inspect_unit(UNIT, run_busctl=runner).variable('PATH')
    assert report.verdict is sue.Verdict.NOT_RUNNING

    assert sue.main([UNIT], run_busctl=runner) == 0
    assert 'NOT_RUNNING' in _variable_block(capsys.readouterr().out, 'PATH')
    assert seen
    assert all(argv[:3] == ('busctl', '--user', '--json=short') for argv in seen)


def test_a_runner_that_gives_up_is_systemd_unanswered() -> None:
    gave_up = TimeoutError('gave up')

    def runner(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        raise gave_up

    with pytest.raises(sue.SystemdUnanswered) as excinfo:
        sue.inspect_unit(UNIT, run_busctl=runner)
    assert excinfo.value.__cause__ is gave_up
    assert excinfo.value.detail == str(gave_up)


@pytest.mark.parametrize(
    'garbage_stdout',
    ['not json', '{"type":"s","data":"x"}', '{"type":"o","data":[1]}'],
    ids=['not-json', 'wrong-type', 'wrong-data-shape'],
)
def test_a_malformed_reply_is_systemd_unanswered(
    busctl_world: WriteWorld, garbage_stdout: str
) -> None:
    busctl_world({**_world({}), 'garbage_stdout': garbage_stdout})

    with pytest.raises(sue.SystemdUnanswered) as excinfo:
        sue.inspect_unit(UNIT, run_busctl=fake_busctl.run_in_process)
    assert garbage_stdout in excinfo.value.detail


def _recipe_command() -> str:
    return vci.marked_bullet_command(
        (REPO_ROOT / 'OPERATIONS.md').read_text(),
        slug=RECIPE_MARKER,
        bullet_label=RECIPE_LABEL,
        source='OPERATIONS.md',
        task='5978',
    )


def test_the_operations_recipe_runs_verbatim_and_reports_the_unit(
    busctl_world_on_path: WriteWorld, live_process: SpawnLive
) -> None:
    command = _recipe_command()
    pid = live_process({'PATH': '/pinned/bin'})
    busctl_world_on_path(
        {
            'manager_environment': [f'PATH={MANAGER_PATH_VALUE}'],
            'units': {
                RECIPE_UNIT: {
                    'path': '/fake/unit/recipe',
                    'Environment': ['PATH=/pinned/bin'],
                    'MainPID': pid,
                }
            },
        }
    )

    try:
        completed = subprocess.run(
            ['bash', '-c', command],
            cwd=REPO_ROOT / 'scripts',
            env=os.environ.copy(),
            capture_output=True,
            text=True,
            timeout=60,
        )
    except subprocess.TimeoutExpired:
        pytest.fail(f'the OPERATIONS.md recipe {command!r} did not finish within 60s')

    detail = f'command: {command}\nstdout:\n{completed.stdout}\nstderr:\n{completed.stderr}'
    assert completed.returncode == 0, detail
    assert 'MATCHES' in _variable_block(completed.stdout, 'PATH'), detail
