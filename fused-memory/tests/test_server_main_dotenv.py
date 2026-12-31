"""The server's program entry loads ``.env`` before it imports the server.

Each probe runs in a fresh interpreter under ``python -c``, where python-dotenv
searches from the cwd, so the child finds the fixture ``.env`` files and never
the checkout's real one. It starts beside an empty ``.env``, which ends that
search, and steps into ``sentinel`` for the part under test. graphiti_core also
loads ``.env`` when it is imported (task 10728), so a probe of what the server
module does must import graphiti_core before that step.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest
from df_pytest_child_env import workspace_child_env
from shared.testing_own_time import run_on_own_time

pytestmark = [pytest.mark.medium]

PROBE = 'FUSED_MEMORY_DOTENV_PROBE'

_PROBE_BUDGET_S = 120.0

_PRELUDE = """
import json, os, sys

names_before = set(os.environ)

def report():
    print(json.dumps(sorted(set(os.environ) - names_before)), flush=True)

"""


@pytest.fixture
def probe_dir(tmp_path: Path) -> Path:
    (tmp_path / '.env').touch()
    sentinel = tmp_path / 'sentinel'
    sentinel.mkdir()
    (sentinel / '.env').write_text(f'{PROBE}=loaded\n')
    return tmp_path


def _names_reported_by(snippet: str, cwd: Path) -> list[str]:
    """The NAMES, never the values, added to the child's environment when *snippet* calls ``report()``."""
    inherited = {
        name: value for name, value in os.environ.items()
        if name not in (PROBE, 'PYTHON_DOTENV_DISABLED')
    }
    result = run_on_own_time(
        [sys.executable, '-c', _PRELUDE + snippet],
        budget=_PROBE_BUDGET_S,
        cwd=cwd,
        env=workspace_child_env(inherited),
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout.splitlines()[-1])


def test_the_program_entry_loads_the_dotenv_before_importing_the_server(probe_dir: Path):
    snippet = """
import runpy

class ReportAtServerImport:
    @staticmethod
    def find_spec(name, path=None, target=None):
        if name == 'fused_memory.server.main':
            report()
            raise SystemExit(0)

sys.meta_path.insert(0, ReportAtServerImport)
os.chdir('sentinel')
runpy.run_module('fused_memory.server', run_name='__main__')
"""
    assert PROBE in _names_reported_by(snippet, probe_dir)


def test_the_program_entry_runs_the_server(probe_dir: Path):
    snippet = """
import runpy, types

server_main = types.ModuleType('fused_memory.server.main')
server_main.main = report
sys.modules['fused_memory.server.main'] = server_main
os.chdir('sentinel')
runpy.run_module('fused_memory.server', run_name='__main__')
"""
    assert PROBE in _names_reported_by(snippet, probe_dir)


def test_importing_the_server_module_loads_no_dotenv(probe_dir: Path):
    snippet = """
import graphiti_core.graphiti

os.chdir('sentinel')
import fused_memory.server.main

report()
"""
    assert _names_reported_by(snippet, probe_dir) == []


def test_running_the_server_module_by_name_loads_the_dotenv_before_serving(probe_dir: Path):
    """An installed unit starts the server by this name until an operator re-renders it.

    Without ``socket.socket = None`` a regression would take the host-wide singleton lock and start a real server.
    """
    snippet = """
import runpy, socket

import fused_memory.server.main as server_main

os.chdir('sentinel')
server_main.main = report
socket.socket = None
runpy.run_module('fused_memory.server.main', run_name='__main__')
"""
    assert PROBE in _names_reported_by(snippet, probe_dir)
