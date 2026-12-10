"""What a test may rely on of the process it runs in: its working directory, and, behind
DF_TEST_EMPTY_HOME, its home directory and git configuration
(plans/verify-result-cache-prd-a7-per-test.md A7.7).
"""
from __future__ import annotations

import contextlib
import functools
import os
import tempfile
from collections.abc import Generator, Iterator, Mapping
from pathlib import Path

import pytest

TEMP_WORKDIR_ENV = 'DF_TEST_TEMP_WORKDIR'
EMPTY_HOME_ENV = 'DF_TEST_EMPTY_HOME'
PLUGIN_NAME = 'df-test-environment'
_SWITCH_VALUES = ('0', '1')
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
