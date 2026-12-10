"""What a test may rely on of the process it runs in: its working directory, and, behind
DF_TEST_EMPTY_HOME, its home directory and git configuration
(plans/verify-result-cache-prd-a7-per-test.md A7.7).
"""
from __future__ import annotations

import contextlib
import functools
import os
import shutil
import subprocess
import tempfile
from collections.abc import Generator, Iterator, Mapping
from pathlib import Path

import pytest

TEMP_WORKDIR_ENV = 'DF_TEST_TEMP_WORKDIR'
EMPTY_HOME_ENV = 'DF_TEST_EMPTY_HOME'
PLUGIN_NAME = 'df-test-environment'
_SWITCH_VALUES = ('0', '1')
#: Each uv location a masked test must keep, and the uv subcommand that prints it.
_UV_ASKED_DIRS = (
    ('UV_PYTHON_INSTALL_DIR', ('python', 'dir')),
    ('UV_CACHE_DIR', ('cache', 'dir')),
)
_UV_CONFIG_FILE = 'UV_CONFIG_FILE'
#: pytest's tmpdir plugin keeps the session factory here; its tmp_path_factory fixture and xdist read it too.
_TMP_PATH_FACTORY_ATTR = '_tmp_path_factory'


def arm_test_environment(config: pytest.Config) -> None:
    """From every test root's ``pytest_configure``: run each test in its own fresh working
    directory when DF_TEST_TEMP_WORKDIR=1, and register nothing at all otherwise."""
    if not temp_workdir_requested(os.environ) or config.pluginmanager.has_plugin(PLUGIN_NAME):
        return
    config.pluginmanager.register(_TempWorkdirs(config), PLUGIN_NAME)


def temp_workdir_requested(environ: Mapping[str, str]) -> bool:
    return _switch(environ, TEMP_WORKDIR_ENV)


def empty_home_requested(environ: Mapping[str, str]) -> bool:
    return _switch(environ, EMPTY_HOME_ENV)


def toolchain_dirs(environ: Mapping[str, str]) -> dict[str, str]:
    """uv's managed interpreters, cache and user config as the unmasked *environ* resolves them,
    under the names uv reads, so ``uv run`` inside a masked test still finds them (A7.7)."""
    names = (*(name for name, _ in _UV_ASKED_DIRS), _UV_CONFIG_FILE)
    found = {name: environ[name] for name in names if name in environ}
    found.update(_asked_uv_dirs(environ, [entry for entry in _UV_ASKED_DIRS if entry[0] not in found]))
    if _UV_CONFIG_FILE not in found:
        config_file = _uv_user_config_file(environ)
        if config_file is not None:
            found[_UV_CONFIG_FILE] = str(config_file)
    return found


def _asked_uv_dirs(environ: Mapping[str, str], missing: list[tuple[str, tuple[str, ...]]]) -> dict[str, str]:
    if not missing:
        return {}
    uv = environ.get('UV') or shutil.which('uv', path=environ.get('PATH', os.defpath))
    if uv is None:
        return {}
    return {name: _ask_uv(uv, args, name, environ) for name, args in missing}


def _ask_uv(uv: str, args: tuple[str, ...], name: str, environ: Mapping[str, str]) -> str:
    command = [uv, *args]
    answer = subprocess.run(command, env=dict(environ), capture_output=True, text=True, check=False)
    value = answer.stdout.strip()
    if answer.returncode != 0 or not value:
        raise pytest.UsageError(
            f'{EMPTY_HOME_ENV}=1 could not read {name}: {" ".join(command)!r} exited '
            f'{answer.returncode} with stderr {answer.stderr.strip()!r}'
        )
    return value


def _uv_user_config_file(environ: Mapping[str, str]) -> Path | None:
    if 'XDG_CONFIG_HOME' in environ:
        config_home = Path(environ['XDG_CONFIG_HOME'])
    elif 'HOME' in environ:
        config_home = Path(environ['HOME'], '.config')
    else:
        return None
    config_file = config_home / 'uv' / 'uv.toml'
    return config_file if config_file.is_file() else None


@contextlib.contextmanager
def temp_workdir(parent: Path) -> Iterator[Path]:
    """Run the body in a fresh empty directory under *parent*, then return to the previous one."""
    workdir = Path(tempfile.mkdtemp(dir=parent))
    with contextlib.chdir(workdir):
        yield workdir


class _TempWorkdirs:
    """Encloses each test's whole protocol, every fixture setup and teardown included, in a
    fresh directory under one session parent made at the first test."""

    def __init__(self, config: pytest.Config) -> None:
        self._config = config

    @functools.cached_property
    def _parent(self) -> Path:
        return _session_tmp_path_factory(self._config).mktemp('workdir')

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_protocol(self, item: pytest.Item, nextitem: pytest.Item | None) -> Generator[None, object, object]:
        with temp_workdir(self._parent):
            return (yield)


def _session_tmp_path_factory(config: pytest.Config) -> pytest.TempPathFactory:
    factory = getattr(config, _TMP_PATH_FACTORY_ATTR, None)
    if not isinstance(factory, pytest.TempPathFactory):
        raise pytest.UsageError(
            f"{TEMP_WORKDIR_ENV}=1 needs the session tmp_path_factory of pytest's tmpdir plugin, which this session lacks"
        )
    return factory


def _switch(environ: Mapping[str, str], name: str) -> bool:
    value = environ.get(name, '0')
    if value not in _SWITCH_VALUES:
        raise pytest.UsageError(f'{name} must be 0 or 1, got {value!r}')
    return value == '1'
