"""What a test may rely on of its home and git configuration (``df_test_environment``):
behind DF_TEST_EMPTY_HOME, an empty home directory and a masked git configuration for every
test session (plans/verify-result-cache-prd-a7-per-test.md A7.7, leaf H1).

The switch and the toolchain lookup are pure seams tested here directly. The session mask is
driven through in-process inner sessions (``medium``), so row 47 runs in the merge gate; only
the ``uv run`` and ``cargo`` checks spawn nested sessions (``large``), because they must inherit
the real environment.
"""
from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
from pathlib import Path
from typing import Any

import pytest
from nested_pytest_session import run_nested_pytest

import df_pytest_isolation
import df_test_environment
from df_test_environment import EMPTY_HOME_ENV, empty_home_requested, toolchain_dirs

_UV_NAMES = ('UV_CACHE_DIR', 'UV_PYTHON_INSTALL_DIR', 'UV_CONFIG_FILE')
_GIT_CONFIG_NAMES = ('GIT_CONFIG_GLOBAL', 'GIT_CONFIG_SYSTEM')
_RECORDED = ('HOME', 'XDG_CONFIG_HOME', *_GIT_CONFIG_NAMES, *_UV_NAMES, 'RUSTUP_HOME')

_RECORDER = (
    'import json\n'
    'import os\n'
    'from pathlib import Path\n'
    '\n'
    "RECORDS = Path(__file__).resolve().parent / 'records.jsonl'\n"
    f'NAMES = {_RECORDED!r}\n'
) + """

def _listing(name):
    path = os.environ.get(name)
    return sorted(os.listdir(path)) if path and os.path.isdir(path) else None


def _git_config_size():
    path = os.environ.get('GIT_CONFIG_GLOBAL')
    return os.path.getsize(path) if path and os.path.isfile(path) else None


def record(point, **extra):
    event = {
        'point': point,
        'environ': {name: os.environ.get(name) for name in NAMES},
        'home_entries': _listing('HOME'),
        'xdg_entries': _listing('XDG_CONFIG_HOME'),
        'git_config_size': _git_config_size(),
        **extra,
    }
    with RECORDS.open('a') as stream:
        stream.write(json.dumps(event) + '\\n')
"""

_HOME_PROBE = _RECORDER + """

record('collection')


def test_records():
    record('test')
"""

#: Row 47: test_second runs after test_first's teardown, and test_first leaks an unmasked git config.
_GIT_CONFIG_PROBE = _RECORDER + """
import subprocess


def _git_config_list(scope):
    done = subprocess.run(['git', 'config', scope, '--list'], capture_output=True, text=True, check=False)
    return {'returncode': done.returncode, 'stdout': done.stdout, 'stderr': done.stderr}


def _record_git(point):
    record(point, git={scope: _git_config_list(scope) for scope in ('--global', '--system')})


record('collection')


def test_first():
    _record_git('test_first')
    os.environ.pop('GIT_CONFIG_GLOBAL', None)
    os.environ.pop('GIT_CONFIG_SYSTEM', None)


def test_second():
    _record_git('test_second')
"""

#: A fixture wider than function scope drops the mask before ``_df_git_env_hermetic`` saves the
#: pre-test values, so only its teardown re-apply can put the mask back between the two tests.
_MASK_DROPPED_BY_A_WIDER_FIXTURE_PROBE = """
import os

import pytest


@pytest.fixture(scope='module', autouse=True)
def drop_the_git_config_mask():
    os.environ.pop('GIT_CONFIG_GLOBAL', None)
    os.environ.pop('GIT_CONFIG_SYSTEM', None)


def test_first():
    pass


def test_second():
    pass
"""

#: The arming every test root does, cut to the one isolation fixture under test.
_ARMING_CONFTEST = (
    'import sys\n'
    'from pathlib import Path\n'
    '\n'
    'sys.path.insert(0, str(Path(__file__).resolve().parent))\n'
    '\n'
    'import df_pytest_isolation\n'
    'import df_test_environment\n'
    '\n'
    '\n'
    'def pytest_configure(config):\n'
    '    df_test_environment.arm_test_environment(config)\n'
    '    df_pytest_isolation.arm_fixtures(config, df_pytest_isolation._df_git_env_hermetic)\n'
)

_UV_RUN_PROBE = _RECORDER + """
import shutil
import subprocess
import sys


def _uv(*args):
    uv = os.environ.get('UV') or shutil.which('uv')
    done = subprocess.run([uv, *args], capture_output=True, text=True, check=False)
    return {'returncode': done.returncode, 'stdout': done.stdout.strip(), 'stderr': done.stderr.strip()}


def test_uv_runs_under_the_masked_home():
    ran = _uv('run', '--no-project', '--offline', '--python', sys.executable, 'python', '-c', "print('uv-ran')")
    record('uv', ran=ran, cache=_uv('cache', 'dir'), python=_uv('python', 'dir'))
"""

_CARGO_RUN_PROBE = _RECORDER + """
import subprocess


def test_cargo_runs_under_the_masked_home():
    done = subprocess.run(['cargo', '--version'], capture_output=True, text=True, check=False)
    record('cargo', ran={'returncode': done.returncode, 'stdout': done.stdout, 'stderr': done.stderr})
"""


class _ArmsLikeATestRoot:
    """Arms the inner session as every test root does, cut to the one isolation fixture under
    test, and keeps HOME as its own arming left it."""

    def __init__(self) -> None:
        self.home_after_arm: str | None = None

    def pytest_configure(self, config: pytest.Config) -> None:
        df_test_environment.arm_test_environment(config)
        df_pytest_isolation.arm_fixtures(config, df_pytest_isolation._df_git_env_hermetic)
        self.home_after_arm = os.environ.get('HOME')


class _RecordsTheGitConfigBetweenTests:
    """Keeps the session's masked git config as armed, and the git config each test's
    teardown left, after every fixture teardown of that test."""

    def __init__(self) -> None:
        self.masked: dict[str, str | None] = {}
        self.after_teardown: dict[str, dict[str, str | None]] = {}

    def pytest_sessionstart(self, session: pytest.Session) -> None:
        self.masked = _git_config_environ()

    @pytest.hookimpl(trylast=True)
    def pytest_runtest_teardown(self, item: pytest.Item, nextitem: pytest.Item | None) -> None:
        self.after_teardown[item.name] = _git_config_environ()


@pytest.mark.parametrize(('environ', 'requested'), [
    ({}, False),
    ({'DF_TEST_EMPTY_HOME': '0'}, False),
    ({'DF_TEST_EMPTY_HOME': '1'}, True),
])
def test_the_switch_reads_0_and_1(environ: dict[str, str], requested: bool) -> None:
    assert empty_home_requested(environ) is requested


@pytest.mark.parametrize('value', ['yes', 'true', ''])
def test_the_switch_refuses_any_other_value(value: str) -> None:
    with pytest.raises(pytest.UsageError) as refused:
        empty_home_requested({EMPTY_HOME_ENV: value})
    assert 'DF_TEST_EMPTY_HOME' in str(refused.value)
    assert repr(value) in str(refused.value)


def test_toolchain_names_already_set_are_kept_verbatim_and_nothing_is_asked(tmp_path: Path) -> None:
    kept = {
        'UV_CACHE_DIR': str(tmp_path / 'cache'),
        'UV_PYTHON_INSTALL_DIR': str(tmp_path / 'python'),
        'UV_CONFIG_FILE': str(tmp_path / 'uv.toml'),
        'RUSTUP_HOME': str(tmp_path / 'rustup'),
    }
    failing_uv = _fake_uv(tmp_path / 'bin', 'exit 97\n')
    environ = {
        **kept,
        'UV': str(failing_uv),
        'PATH': str(failing_uv.parent),
        'HOME': str(_empty_dir(tmp_path / 'home')),
    }

    assert toolchain_dirs(environ) == kept


def test_uvs_user_config_under_xdg_config_home_is_exported(tmp_path: Path) -> None:
    config_file = _touch(tmp_path / 'xdg' / 'uv' / 'uv.toml')
    environ = {**_uv_dirs_preset(tmp_path), 'XDG_CONFIG_HOME': str(tmp_path / 'xdg'), 'HOME': str(tmp_path / 'home')}

    assert toolchain_dirs(environ)['UV_CONFIG_FILE'] == str(config_file)


@pytest.mark.parametrize('xdg_config_home', [None, '', 'relative-xdg'])
def test_uvs_user_config_under_home_is_exported_without_an_absolute_xdg_config_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, xdg_config_home: str | None,
) -> None:
    config_file = _touch(tmp_path / 'home' / '.config' / 'uv' / 'uv.toml')
    monkeypatch.chdir(tmp_path)
    _touch(tmp_path / 'relative-xdg' / 'uv' / 'uv.toml')
    _touch(tmp_path / 'uv' / 'uv.toml')
    environ = {**_uv_dirs_preset(tmp_path), 'HOME': str(tmp_path / 'home')}
    if xdg_config_home is not None:
        environ['XDG_CONFIG_HOME'] = xdg_config_home

    assert toolchain_dirs(environ)['UV_CONFIG_FILE'] == str(config_file)


def test_no_uv_config_file_is_exported_when_none_exists(tmp_path: Path) -> None:
    environ = {
        **_uv_dirs_preset(tmp_path),
        'XDG_CONFIG_HOME': str(_empty_dir(tmp_path / 'xdg')),
        'HOME': str(_empty_dir(tmp_path / 'home')),
    }

    assert 'UV_CONFIG_FILE' not in toolchain_dirs(environ)


@pytest.mark.parametrize('rustup_home', [None, ''])
def test_rustups_home_under_home_is_exported_when_rustup_home_is_unset(
    tmp_path: Path, rustup_home: str | None,
) -> None:
    home = tmp_path / 'home'
    _empty_dir(home / '.rustup')
    environ = {**_uv_dirs_preset(tmp_path), 'HOME': str(home)}
    if rustup_home is not None:
        environ['RUSTUP_HOME'] = rustup_home

    assert toolchain_dirs(environ)['RUSTUP_HOME'] == str(home / '.rustup')


def test_a_set_rustup_home_wins_over_a_rustup_dir_under_home(tmp_path: Path) -> None:
    home = tmp_path / 'home'
    _empty_dir(home / '.rustup')
    elsewhere = str(tmp_path / 'elsewhere')
    environ = {**_uv_dirs_preset(tmp_path), 'HOME': str(home), 'RUSTUP_HOME': elsewhere}

    assert toolchain_dirs(environ)['RUSTUP_HOME'] == elsewhere


@pytest.mark.parametrize('home', ['empty', 'unset', 'relative'])
def test_no_rustup_home_is_exported_without_a_rustup_dir_under_an_absolute_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, home: str,
) -> None:
    environ = _uv_dirs_preset(tmp_path)
    if home == 'empty':
        environ['HOME'] = str(_empty_dir(tmp_path / 'home'))
    elif home == 'relative':
        monkeypatch.chdir(tmp_path)
        _empty_dir(tmp_path / 'relative-home' / '.rustup')
        environ['HOME'] = 'relative-home'

    assert 'RUSTUP_HOME' not in toolchain_dirs(environ)


def test_without_a_uv_to_ask_neither_uv_dir_is_exported(tmp_path: Path) -> None:
    environ = {'PATH': str(_empty_dir(tmp_path / 'empty-bin')), 'HOME': str(_empty_dir(tmp_path / 'home'))}

    result = toolchain_dirs(environ)

    assert 'UV_CACHE_DIR' not in result
    assert 'UV_PYTHON_INSTALL_DIR' not in result


@pytest.mark.large
@pytest.mark.parametrize('located_through', ['PATH', 'UV'])
def test_missing_uv_dirs_are_asked_of_uv(tmp_path: Path, located_through: str) -> None:
    cache, python = tmp_path / 'asked-cache', tmp_path / 'asked-python'
    fake_uv = _fake_uv(
        tmp_path / 'bin',
        'case "$1 $2" in\n'
        f"  'cache dir') echo '{cache}' ;;\n"
        f"  'python dir') echo '{python}' ;;\n"
        '  *) exit 9 ;;\n'
        'esac\n',
    )
    environ = {'HOME': str(_empty_dir(tmp_path / 'home'))}
    if located_through == 'PATH':
        environ['PATH'] = str(fake_uv.parent)
    else:
        environ['PATH'] = str(_empty_dir(tmp_path / 'empty-bin'))
        environ['UV'] = str(fake_uv)

    result = toolchain_dirs(environ)

    assert result['UV_CACHE_DIR'] == str(cache)
    assert result['UV_PYTHON_INSTALL_DIR'] == str(python)


@pytest.mark.large
def test_a_uv_that_fails_ends_the_session_with_a_usage_error_naming_what_it_was_asked(tmp_path: Path) -> None:
    fake_uv = _fake_uv(
        tmp_path / 'bin',
        'case "$1 $2" in\n'
        "  'cache dir') echo boom >&2; exit 97 ;;\n"
        "  *) echo 'asked for a name already set' >&2; exit 96 ;;\n"
        'esac\n',
    )
    environ = {
        'UV_PYTHON_INSTALL_DIR': str(tmp_path / 'python'),
        'PATH': str(fake_uv.parent),
        'HOME': str(_empty_dir(tmp_path / 'home')),
    }

    with pytest.raises(pytest.UsageError) as refused:
        toolchain_dirs(environ)

    text = str(refused.value)
    for expected in ('DF_TEST_EMPTY_HOME', 'UV_CACHE_DIR', 'cache dir', 'exited 97', 'boom'):
        assert expected in text, text


@pytest.mark.medium
@pytest.mark.parametrize('unrunnable', ['missing', 'not-executable'])
def test_a_uv_that_cannot_run_ends_the_session_with_a_usage_error_naming_what_it_was_asked(
    tmp_path: Path, unrunnable: str,
) -> None:
    uv = tmp_path / 'uv'
    if unrunnable == 'not-executable':
        uv.write_text('#!/bin/sh\nexit 0\n')
    environ = {
        'UV': str(uv),
        'UV_PYTHON_INSTALL_DIR': str(tmp_path / 'python'),
        'PATH': str(_empty_dir(tmp_path / 'empty-bin')),
        'HOME': str(_empty_dir(tmp_path / 'home')),
    }

    with pytest.raises(pytest.UsageError) as refused:
        toolchain_dirs(environ)

    text = str(refused.value)
    for expected in ('DF_TEST_EMPTY_HOME', 'UV_CACHE_DIR', f'{uv} cache dir', 'could not run'):
        assert expected in text, text


@pytest.fixture
def inner(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> pytest.Pytester:
    """An inner tree whose arming asks no uv (a uv spawn would make the test large) and
    whose launch environment names no XDG config home."""
    monkeypatch.setenv('UV_CACHE_DIR', str(tmp_path / 'launch-uv-cache'))
    monkeypatch.setenv('UV_PYTHON_INSTALL_DIR', str(tmp_path / 'launch-uv-python'))
    monkeypatch.delenv('XDG_CONFIG_HOME', raising=False)
    pytester.makeini('[pytest]\nasyncio_default_fixture_loop_scope = function\n')
    return pytester


@pytest.mark.medium
def test_with_the_switch_on_home_and_xdg_config_are_one_pair_of_empty_dirs_from_collection_on(
    inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(EMPTY_HOME_ENV, '1')
    launch = _launch_environ()

    records = _run_home_probe(inner, _ArmsLikeATestRoot())

    for point in ('collection', 'test'):
        seen = records[point]
        home, xdg = seen['environ']['HOME'], seen['environ']['XDG_CONFIG_HOME']
        assert home is not None and xdg is not None, seen
        assert home != xdg, seen
        assert home != launch['HOME'], seen
        assert seen['home_entries'] == [], seen
        assert seen['xdg_entries'] == [], seen
        assert {name: seen['environ'][name] for name in _UV_NAMES} == {name: launch[name] for name in _UV_NAMES}
    for name in ('HOME', 'XDG_CONFIG_HOME'):
        assert records['collection']['environ'][name] == records['test']['environ'][name]
    collection = records['collection']
    git_config = collection['environ']['GIT_CONFIG_GLOBAL']
    assert git_config is not None, collection
    assert collection['environ']['GIT_CONFIG_SYSTEM'] == git_config, collection
    assert collection['git_config_size'] == 0, collection


@pytest.mark.medium
def test_with_the_switch_on_the_session_leaves_the_environment_as_it_found_it(
    inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(EMPTY_HOME_ENV, '1')
    launch = _launch_environ()

    records = _run_home_probe(inner, _ArmsLikeATestRoot())

    assert _launch_environ() == launch
    masked = records['collection']['environ']
    for name in ('HOME', 'XDG_CONFIG_HOME', 'GIT_CONFIG_GLOBAL'):
        assert masked[name] is not None, masked
        assert not Path(masked[name]).exists(), masked


@pytest.mark.medium
def test_a_session_that_arms_twice_masks_the_home_once(inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(EMPTY_HOME_ENV, '1')
    launch = _launch_environ()
    first, second = _ArmsLikeATestRoot(), _ArmsLikeATestRoot()

    records = _run_home_probe(inner, first, second)

    homes = {
        first.home_after_arm, second.home_after_arm,
        records['collection']['environ']['HOME'], records['test']['environ']['HOME'],
    }
    assert len(homes) == 1, homes
    assert homes != {launch['HOME']}, homes


@pytest.mark.medium
def test_with_the_switch_unset_the_environment_is_unchanged(
    inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    monkeypatch.delenv(EMPTY_HOME_ENV, raising=False)
    git_config = tmp_path / 'launch-gitconfig'
    git_config.write_text('[user]\n\tname = launch\n')
    monkeypatch.setenv('GIT_CONFIG_GLOBAL', str(git_config))
    monkeypatch.setenv('XDG_CONFIG_HOME', str(_empty_dir(tmp_path / 'launch-xdg')))
    launch = _launch_environ()

    records = _run_home_probe(inner, _ArmsLikeATestRoot())

    assert records['collection']['environ'] == launch
    in_test = records['test']['environ']
    for name in ('HOME', 'XDG_CONFIG_HOME', *_UV_NAMES):
        assert in_test[name] == launch[name], name
    assert in_test['GIT_CONFIG_GLOBAL'] is None, in_test


@pytest.mark.medium
def test_row_47_the_home_stays_masked_across_every_test_boundary(
    inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(EMPTY_HOME_ENV, '1')
    inner.makepyfile(test_git_config_probe=_GIT_CONFIG_PROBE)

    inner.runpytest_inprocess(plugins=[_ArmsLikeATestRoot()]).assert_outcomes(passed=2)

    records = _records(inner.path)
    masked = {name: records['collection']['environ'][name] for name in _GIT_CONFIG_NAMES}
    assert masked['GIT_CONFIG_GLOBAL'] is not None, masked
    for test in ('test_first', 'test_second'):
        seen = records[test]
        assert {name: seen['environ'][name] for name in _GIT_CONFIG_NAMES} == masked, seen
        assert seen['git_config_size'] == 0, seen
        for scope, answer in seen['git'].items():
            assert (answer['returncode'], answer['stdout']) == (0, ''), (test, scope, answer)


@pytest.mark.medium
def test_the_mask_is_back_after_each_test_even_when_a_wider_fixture_dropped_it_before_setup(
    inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(EMPTY_HOME_ENV, '1')
    inner.makepyfile(test_mask_dropped=_MASK_DROPPED_BY_A_WIDER_FIXTURE_PROBE)
    recorder = _RecordsTheGitConfigBetweenTests()

    inner.runpytest_inprocess(plugins=[_ArmsLikeATestRoot(), recorder]).assert_outcomes(passed=2)

    assert recorder.masked['GIT_CONFIG_GLOBAL'] is not None, recorder.masked
    assert recorder.after_teardown == {'test_first': recorder.masked, 'test_second': recorder.masked}


@pytest.mark.large
def test_uv_run_works_inside_a_masked_test_and_leaves_the_home_empty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    uv = os.environ.get('UV') or shutil.which('uv')
    assert uv is not None, f"no uv to run: UV={os.environ.get('UV')!r}, PATH={os.environ.get('PATH')!r}"
    outer_cache, outer_python = _uv_answer(uv, 'cache', 'dir'), _uv_answer(uv, 'python', 'dir')
    monkeypatch.setenv(EMPTY_HOME_ENV, '1')
    root = tmp_path / 'uv_run'

    result = run_nested_pytest(root, {'conftest.py': _ARMING_CONFTEST, 'test_uv_probe.py': _UV_RUN_PROBE})

    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    seen = _records(root)['uv']
    assert seen['ran']['returncode'] == 0, seen
    assert seen['ran']['stdout'] == 'uv-ran', seen
    assert seen['cache']['stdout'] == outer_cache, seen
    assert seen['python']['stdout'] == outer_python, seen
    assert seen['home_entries'] == [], seen


@pytest.mark.large
def test_cargo_runs_inside_a_masked_test(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    if shutil.which('cargo') is None:
        pytest.skip('cargo not on PATH')
    monkeypatch.setenv(EMPTY_HOME_ENV, '1')
    root = tmp_path / 'cargo_run'

    result = run_nested_pytest(root, {'conftest.py': _ARMING_CONFTEST, 'test_cargo_probe.py': _CARGO_RUN_PROBE})

    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    seen = _records(root)['cargo']
    assert seen['ran']['returncode'] == 0, seen
    assert seen['ran']['stdout'].startswith('cargo '), seen
    assert seen['home_entries'] == [], seen


def _git_config_environ() -> dict[str, str | None]:
    return {name: os.environ.get(name) for name in _GIT_CONFIG_NAMES}


def _launch_environ() -> dict[str, str | None]:
    return {name: os.environ.get(name) for name in _RECORDED}


def _run_home_probe(inner: pytest.Pytester, *plugins: object) -> dict[str, dict[str, Any]]:
    inner.makepyfile(test_home_probe=_HOME_PROBE)
    inner.runpytest_inprocess(plugins=list(plugins)).assert_outcomes(passed=1)
    return _records(inner.path)


def _records(root: Path) -> dict[str, dict[str, Any]]:
    records = [json.loads(line) for line in (root / 'records.jsonl').read_text().splitlines()]
    keyed = {record['point']: record for record in records}
    assert len(keyed) == len(records), records
    return keyed


def _uv_answer(uv: str, *args: str) -> str:
    done = subprocess.run([uv, *args], capture_output=True, text=True, check=True)
    return done.stdout.strip()


def _uv_dirs_preset(tmp_path: Path) -> dict[str, str]:
    return {
        'UV_CACHE_DIR': str(tmp_path / 'cache'),
        'UV_PYTHON_INSTALL_DIR': str(tmp_path / 'python'),
        'PATH': str(_empty_dir(tmp_path / 'empty-bin')),
    }


def _empty_dir(path: Path) -> Path:
    path.mkdir(parents=True)
    return path


def _touch(path: Path) -> Path:
    path.parent.mkdir(parents=True)
    path.touch()
    return path


def _fake_uv(bin_dir: Path, body: str) -> Path:
    bin_dir.mkdir(parents=True)
    script = bin_dir / 'uv'
    script.write_text('#!/bin/sh\n' + body)
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    return script
