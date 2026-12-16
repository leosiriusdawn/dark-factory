"""Tests for scripts/fused-memory-overtaken-claims.sh, the overtaken-claim adjudicator timer's wrapper (task 12466).

Drives the wrapper via subprocess. The OVERTAKEN_CLAIMS_CMD seam points at a
fake recorder, or a fake ``uv`` stands in for the default prefix; REPO points
at a tmp dir. Real uv, fused_memory and live stores are never touched. The
harness is a copy of scripts/tests/test_link_heal_sweep_wrapper.py's, with a
recorder that answers ``roots`` and fails the commands a row asks it to.

An autouse fixture puts a fake ``systemctl`` first on PATH, so no row reaches
the host's real fused-memory.service when the wrapper reads its roots.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

WRAPPER = Path(__file__).parent.parent / 'fused-memory-overtaken-claims.sh'

# Resolved in the PARENT: a row below hands the child a PATH without bash on it.
BASH = shutil.which('bash') or '/bin/bash'

# Scrubbed from the inherited environment so every row sees only what the wrapper exports.
_SERVICE_ENV = ('CONFIG_PATH', 'PROJECT_ROOT', 'FALKORDB_URI', 'UV_BIN', 'OVERTAKEN_CLAIMS_CMD')

_RECORDER_SRC = '''"""Records argv[1:] and os.environ into $FAKE_RUNNER_STATE, then answers as the named script would.

`overtaken_claims.py roots` prints $FAKE_ROOTS and exits $FAKE_ROOTS_EXIT;
`rebuild_task_landed_files.py` exits 1 for a --project-root listed in the JSON
$FAKE_FAILING_ROOTS; anything else exits $FAKE_SWEEP_EXIT.
"""
import json
import os
import sys

argv = sys.argv[1:]
state_path = os.environ["FAKE_RUNNER_STATE"]
with open(state_path) as f:
    state = json.load(f)
state["calls"].append(argv)
state["envs"].append(dict(os.environ))
with open(state_path, "w") as f:
    json.dump(state, f)

script_at = next(i for i, arg in enumerate(argv) if arg.endswith(".py"))
script, rest = os.path.basename(argv[script_at]), argv[script_at + 1:]
if script == "overtaken_claims.py" and rest[:1] == ["roots"]:
    sys.stdout.write(os.environ.get("FAKE_ROOTS", ""))
    sys.exit(int(os.environ.get("FAKE_ROOTS_EXIT", "0")))
if script == "rebuild_task_landed_files.py":
    root = rest[rest.index("--project-root") + 1]
    sys.exit(1 if root in json.loads(os.environ.get("FAKE_FAILING_ROOTS", "[]")) else 0)
sys.exit(int(os.environ.get("FAKE_SWEEP_EXIT", "0")))
'''


_ROOTS_VAR = 'DASHBOARD_KNOWN_PROJECT_ROOTS'
_UNIT = 'fused-memory.service'
_UNIT_ROOTS = '/srv/a,/srv/b'


def _unit_environment_line(roots_token: str | None = None) -> str:
    """One `systemctl show -p Environment` line in the measured real shape.

    The roots assignment sits mid-line and a double-quoted token holding
    spaces follows it (tests/scripts/test_find_escalation_port.py pins the
    real line). None leaves the variable out: a bare `Environment=`.
    """
    if roots_token is None:
        return 'Environment=\n'
    return (
        'Environment=CONFIG_PATH=/opt/fake/fused-memory/config/config.yaml '
        f'MEM0_TELEMETRY=false {roots_token} '
        '"FUSED_MEMORY_PREDONE_HOOK_X=/opt/x --task {id}"\n'
    )


@pytest.fixture(autouse=True)
def fake_unit(tmp_path, monkeypatch, fake_recorder):
    """A fake `systemctl` first on PATH, its unit declaring no roots; returns its installer.

    _base_env copies os.environ, so every row inherits the fake and none
    reaches the host's real systemctl. A row calls the installer with another
    Environment line; re-installing starts a fresh call log.
    """
    bin_dir = tmp_path / 'systemctl-bin'

    def _install(environment_line: str = _unit_environment_line()):
        return fake_recorder(
            'systemctl', bin_dir=bin_dir, exit_code=1,
            replies={'show': {'stdout': environment_line, 'exit_code': 0}},
        )

    _install()
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ.get("PATH", "")}')
    monkeypatch.delenv(_ROOTS_VAR, raising=False)
    return _install


def _executable(directory: Path, name: str) -> tuple[Path, Path]:
    """An absolute-shebang recorder (it must run under a scrubbed PATH) and its state file."""
    directory.mkdir(parents=True, exist_ok=True)
    fake = directory / name
    fake.write_text(f'#!{sys.executable}\n' + _RECORDER_SRC)
    fake.chmod(0o755)
    state_path = directory / f'{name}-state.json'
    state_path.write_text(json.dumps({'calls': [], 'envs': []}))
    return fake, state_path


def _state(state_path: Path) -> dict:
    return json.loads(state_path.read_text())


def _base_env(repo: Path, state_path: Path, **extra: str) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in _SERVICE_ENV}
    env['REPO'] = str(repo)
    env['FAKE_RUNNER_STATE'] = str(state_path)
    env.update(extra)
    return env


def _run(env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [BASH, str(WRAPPER), *args], env=env, capture_output=True, text=True, timeout=30,
    )


def _repo(tmp_path: Path, name: str = 'fake-repo', dotenv: str | None = None) -> Path:
    repo = tmp_path / name
    repo.mkdir()
    if dotenv is not None:
        (repo / '.env').write_text(dotenv)
    return repo


def _seamed_run(tmp_path, *args, dotenv=None, roots=(), roots_exit=0, failing_roots=(), sweep_exit=0):
    repo = _repo(tmp_path, dotenv=dotenv)
    recorder, state_path = _executable(tmp_path / 'bin', 'fake-runner')
    env = _base_env(
        repo, state_path,
        OVERTAKEN_CLAIMS_CMD=str(recorder),
        FAKE_ROOTS=''.join(f'{root}\n' for root in roots),
        FAKE_ROOTS_EXIT=str(roots_exit),
        FAKE_FAILING_ROOTS=json.dumps(list(failing_roots)),
        FAKE_SWEEP_EXIT=str(sweep_exit),
    )
    return _run(env, *args), repo, state_path


def _claims_script(repo: Path) -> str:
    return str(repo / 'fused-memory' / 'scripts' / 'overtaken_claims.py')


def _rebuild_call(repo: Path, root: str) -> list[str]:
    return [
        str(repo / 'fused-memory' / 'scripts' / 'rebuild_task_landed_files.py'),
        '--project-root', root, '--apply',
    ]


def _diag(result: subprocess.CompletedProcess[str]) -> str:
    return f'rc={result.returncode} stdout={result.stdout!r} stderr={result.stderr!r}'


def test_wrapper_is_executable():
    assert os.access(WRAPPER, os.X_OK), f'chmod +x {WRAPPER}'


def test_every_command_sees_the_service_environment(tmp_path):
    result, repo, state_path = _seamed_run(
        tmp_path, dotenv='OVERTAKEN_CLAIMS_WRAPPER_SENTINEL=from-dot-env\n', roots=('/srv/a',),
    )
    assert result.returncode == 0, _diag(result)

    envs = _state(state_path)['envs']
    assert len(envs) == 3, _state(state_path)['calls']
    for env in envs:
        assert env['CONFIG_PATH'] == str(repo / 'fused-memory' / 'config' / 'config.yaml')
        assert env['PROJECT_ROOT'] == str(repo)
        assert env['FALKORDB_URI'] == 'redis://localhost:6379'
        assert env['OVERTAKEN_CLAIMS_WRAPPER_SENTINEL'] == 'from-dot-env'


def test_dotenv_overrides_the_store_default(tmp_path):
    result, _, state_path = _seamed_run(tmp_path, dotenv='FALKORDB_URI=redis://test-env-host:1234\n')
    assert result.returncode == 0, _diag(result)
    for env in _state(state_path)['envs']:
        assert env['FALKORDB_URI'] == 'redis://test-env-host:1234'


def test_a_config_path_already_set_is_kept(tmp_path):
    repo = _repo(tmp_path)
    recorder, state_path = _executable(tmp_path / 'bin', 'fake-runner')
    env = _base_env(
        repo, state_path, OVERTAKEN_CLAIMS_CMD=str(recorder), CONFIG_PATH='/etc/fm/other.yaml',
    )
    result = _run(env)
    assert result.returncode == 0, _diag(result)
    for seen in _state(state_path)['envs']:
        assert seen['CONFIG_PATH'] == '/etc/fm/other.yaml'


def test_roots_then_one_rebuild_per_root_in_order_then_the_sweep(tmp_path):
    """A root holding a space shows up as a split argv if the wrapper word-splits the roots."""
    roots = ('/srv/projects/b', '/srv/projects/with space', '/srv/projects/a')
    result, repo, state_path = _seamed_run(tmp_path, '--project', 'p', '--dry-run', roots=roots)
    assert result.returncode == 0, _diag(result)

    assert _state(state_path)['calls'] == [
        [_claims_script(repo), 'roots'],
        *(_rebuild_call(repo, root) for root in roots),
        [_claims_script(repo), 'sweep', '--project', 'p', '--dry-run'],
    ]


def test_no_roots_means_no_rebuild(tmp_path):
    result, repo, state_path = _seamed_run(tmp_path)
    assert result.returncode == 0, _diag(result)
    assert _state(state_path)['calls'] == [
        [_claims_script(repo), 'roots'],
        [_claims_script(repo), 'sweep'],
    ]


def test_a_failing_rebuild_does_not_stop_the_later_rebuilds_or_the_sweep(tmp_path):
    roots = ('/srv/a', '/srv/b', '/srv/c')
    result, repo, state_path = _seamed_run(tmp_path, roots=roots, failing_roots=('/srv/a',))

    assert result.returncode != 0, _diag(result)
    assert '/srv/a' in result.stderr, _diag(result)
    assert _state(state_path)['calls'] == [
        [_claims_script(repo), 'roots'],
        *(_rebuild_call(repo, root) for root in roots),
        [_claims_script(repo), 'sweep'],
    ]


@pytest.mark.parametrize('code', [1, 2])
def test_a_failing_sweep_exit_status_is_the_wrapper_exit_status(tmp_path, code):
    result, _, _ = _seamed_run(tmp_path, roots=('/srv/a',), sweep_exit=code)
    assert result.returncode == code, _diag(result)


def test_a_failing_sweep_status_wins_over_a_failing_rebuild(tmp_path):
    result, _, _ = _seamed_run(tmp_path, roots=('/srv/a',), failing_roots=('/srv/a',), sweep_exit=2)
    assert result.returncode == 2, _diag(result)


def test_a_failing_roots_still_runs_the_sweep_and_exits_non_zero(tmp_path):
    result, repo, state_path = _seamed_run(tmp_path, roots_exit=2)

    assert result.returncode != 0, _diag(result)
    assert 'roots' in result.stderr, _diag(result)
    assert _state(state_path)['calls'] == [
        [_claims_script(repo), 'roots'],
        [_claims_script(repo), 'sweep'],
    ]


def test_the_default_prefix_is_uv_run_no_sync_against_fused_memory(tmp_path):
    """A space in REPO makes a dropped quote around "$FM" show up as a word-split argv."""
    repo = _repo(tmp_path, name='fake repo with spaces')
    uv, state_path = _executable(tmp_path / 'uv-bin', 'uv')
    env = _base_env(repo, state_path, UV_BIN=str(uv), FAKE_ROOTS='/srv/a\n')

    result = _run(env)
    assert result.returncode == 0, _diag(result)

    fm = repo / 'fused-memory'
    prefix = ['run', '--no-sync', '--project', str(fm), 'python']
    assert _state(state_path)['calls'] == [
        [*prefix, str(fm / 'scripts' / 'overtaken_claims.py'), 'roots'],
        [*prefix, *_rebuild_call(repo, '/srv/a')],
        [*prefix, str(fm / 'scripts' / 'overtaken_claims.py'), 'sweep'],
    ]


def test_an_unresolvable_uv_exits_127_with_an_error_line(tmp_path):
    if os.path.exists('/usr/local/bin/uv'):
        pytest.skip('/usr/local/bin/uv exists on this host, so the last-resort fallback resolves')
    repo = _repo(tmp_path)
    fake_home = tmp_path / 'fake-home'
    fake_home.mkdir()
    env = _base_env(
        repo, tmp_path / 'unused.json', PATH='/usr/bin:/bin', HOME=str(fake_home),
    )

    result = _run(env)
    assert result.returncode == 127, _diag(result)
    assert 'ERROR:' in result.stderr and 'uv' in result.stderr, result.stderr


def test_a_uv_bin_pin_that_is_not_executable_never_falls_through(tmp_path):
    repo = _repo(tmp_path)
    uv, state_path = _executable(tmp_path / 'uv-bin', 'uv')
    bad_uv = tmp_path / 'bad-uv'
    bad_uv.write_text('#!/bin/sh\nexit 0\n')
    bad_uv.chmod(0o644)
    env = _base_env(
        repo, state_path,
        PATH=f'{uv.parent}{os.pathsep}/usr/bin{os.pathsep}/bin', UV_BIN=str(bad_uv),
    )

    result = _run(env)
    assert result.returncode == 127, _diag(result)
    assert str(bad_uv) in result.stderr, result.stderr
    assert _state(state_path)['calls'] == []


def test_every_command_gets_the_roots_of_the_installed_fused_memory_unit(tmp_path, fake_unit):
    """`roots`, every rebuild and `sweep` build their project map from these roots."""
    systemctl = fake_unit(_unit_environment_line(f'{_ROOTS_VAR}={_UNIT_ROOTS}'))

    result, repo, state_path = _seamed_run(tmp_path, roots=('/srv/a', '/srv/b'))
    assert result.returncode == 0, _diag(result)

    state = _state(state_path)
    assert state['calls'] == [
        [_claims_script(repo), 'roots'],
        _rebuild_call(repo, '/srv/a'),
        _rebuild_call(repo, '/srv/b'),
        [_claims_script(repo), 'sweep'],
    ]
    for env in state['envs']:
        assert env.get(_ROOTS_VAR) == _UNIT_ROOTS, state['calls']
    assert systemctl.calls() == [['--user', 'show', _UNIT, '-p', 'Environment']]


def test_the_units_roots_replace_a_differing_inherited_value(tmp_path, fake_unit, monkeypatch):
    """The inherited value stands in for a hand-made drop-in on the timer's unit."""
    fake_unit(_unit_environment_line(f'{_ROOTS_VAR}={_UNIT_ROOTS}'))
    monkeypatch.setenv(_ROOTS_VAR, '/srv/stale')

    result, _, state_path = _seamed_run(tmp_path, roots=('/srv/a',))
    assert result.returncode == 0, _diag(result)

    state = _state(state_path)
    assert len(state['envs']) == 3, state['calls']
    for env in state['envs']:
        assert env.get(_ROOTS_VAR) == _UNIT_ROOTS, state['calls']
    assert 'WARNING' in result.stderr and _ROOTS_VAR in result.stderr, _diag(result)


def test_a_unit_without_roots_warns_and_still_runs_roots_then_the_sweep(tmp_path):
    """An unreadable registry is persistent host state, so it does not fail the run."""
    result, repo, state_path = _seamed_run(tmp_path)

    assert result.returncode == 0, _diag(result)
    assert _state(state_path)['calls'] == [
        [_claims_script(repo), 'roots'],
        [_claims_script(repo), 'sweep'],
    ]
    assert 'WARNING' in result.stderr, _diag(result)
    assert _ROOTS_VAR in result.stderr and _UNIT in result.stderr, _diag(result)
