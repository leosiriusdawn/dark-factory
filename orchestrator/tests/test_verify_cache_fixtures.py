"""The bare ``pytest`` that _verify_cache_fixtures.py::put_pytest_on_path puts on PATH."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest
from _verify_cache_fixtures import put_pytest_on_path
from shared.testing_own_time import run_on_own_time

pytestmark = pytest.mark.medium

_SHIM_SESSION_OWN_TIME_BUDGET_SECS = 120.0

_DROPPED_PLUGIN_MODULES = ('xdist', 'pytest_cov', 'hypothesis', 'anyio', 'pytest_asyncio')

_NESTED_TEST = (
    'import sys\n\n\n'
    'def test_no_autoloaded_plugin_is_imported():\n'
    f'    loaded = [name for name in {_DROPPED_PLUGIN_MODULES!r} if name in sys.modules]\n'
    '    assert loaded == []\n'
)


def _run_shim(scratch: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return run_on_own_time(
        ['pytest', *args], budget=_SHIM_SESSION_OWN_TIME_BUDGET_SECS, cwd=scratch, env=dict(os.environ),
    )


@pytest.fixture
def scratch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    put_pytest_on_path(tmp_path, monkeypatch)
    project = tmp_path / 'project'
    project.mkdir()
    (project / 'test_trivial.py').write_text('def test_trivial():\n    pass\n')
    (project / 'test_nested.py').write_text(_NESTED_TEST)
    return project


def test_the_shim_runs_a_session_that_takes_a_timeout(scratch: Path) -> None:
    session = _run_shim(scratch, '-q', '-p', 'no:cacheprovider', '--timeout', '30', 'test_trivial.py')
    assert session.returncode == 0, session.stdout + session.stderr


def test_the_shim_loads_no_autoloaded_plugin(scratch: Path) -> None:
    session = _run_shim(scratch, '-q', '-p', 'no:cacheprovider', 'test_nested.py')
    assert session.returncode == 0, session.stdout + session.stderr


def test_putting_the_shim_on_path_twice_keeps_it_resolvable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    put_pytest_on_path(tmp_path, monkeypatch)
    put_pytest_on_path(tmp_path, monkeypatch)
    resolved = shutil.which('pytest')
    assert resolved is not None
    assert Path(resolved).parent == tmp_path / 'pytest-bin'
