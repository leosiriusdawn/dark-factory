"""What a test may rely on of its home and git configuration (``df_test_environment``):
behind DF_TEST_EMPTY_HOME, an empty home directory and a masked git configuration for every
test session (plans/verify-result-cache-prd-a7-per-test.md A7.7, leaf H1).

The switch and the toolchain lookup are pure seams tested here directly. The session mask is
driven through in-process inner sessions (``medium``), so row 47 runs in the merge gate; only
the ``uv run`` check spawns a nested session (``large``), because it must inherit the real
environment.
"""
from __future__ import annotations

import stat
from pathlib import Path

import pytest

from df_test_environment import EMPTY_HOME_ENV, empty_home_requested, toolchain_dirs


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
    }
    environ = {**kept, 'PATH': str(_empty_dir(tmp_path / 'empty-bin')), 'HOME': str(_empty_dir(tmp_path / 'home'))}

    assert toolchain_dirs(environ) == kept


def test_uvs_user_config_under_xdg_config_home_is_exported(tmp_path: Path) -> None:
    config_file = _touch(tmp_path / 'xdg' / 'uv' / 'uv.toml')
    environ = {**_uv_dirs_preset(tmp_path), 'XDG_CONFIG_HOME': str(tmp_path / 'xdg'), 'HOME': str(tmp_path / 'home')}

    assert toolchain_dirs(environ)['UV_CONFIG_FILE'] == str(config_file)


def test_uvs_user_config_under_home_is_exported_without_xdg_config_home(tmp_path: Path) -> None:
    config_file = _touch(tmp_path / 'home' / '.config' / 'uv' / 'uv.toml')
    environ = {**_uv_dirs_preset(tmp_path), 'HOME': str(tmp_path / 'home')}

    assert toolchain_dirs(environ)['UV_CONFIG_FILE'] == str(config_file)


def test_no_uv_config_file_is_exported_when_none_exists(tmp_path: Path) -> None:
    environ = {
        **_uv_dirs_preset(tmp_path),
        'XDG_CONFIG_HOME': str(_empty_dir(tmp_path / 'xdg')),
        'HOME': str(_empty_dir(tmp_path / 'home')),
    }

    assert 'UV_CONFIG_FILE' not in toolchain_dirs(environ)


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
    fake_uv = _fake_uv(tmp_path / 'bin', "echo boom >&2\nexit 3\n")
    environ = {
        'UV_CACHE_DIR': str(tmp_path / 'cache'),
        'PATH': str(fake_uv.parent),
        'HOME': str(_empty_dir(tmp_path / 'home')),
    }

    with pytest.raises(pytest.UsageError) as refused:
        toolchain_dirs(environ)

    text = str(refused.value)
    for expected in ('DF_TEST_EMPTY_HOME', 'UV_PYTHON_INSTALL_DIR', 'python dir', '3', 'boom'):
        assert expected in text, text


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
