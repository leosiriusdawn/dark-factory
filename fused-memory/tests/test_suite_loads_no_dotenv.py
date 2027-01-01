"""This suite loads no ``.env`` into ``os.environ`` and leaves mem0's telemetry off.

Why a suite must not: orchestrator/tests/test_suite_loads_no_dotenv.py. Here the loader is
the conftest's own import of graphiti_core. Each child runs under ``python -c``, where
python-dotenv searches from the cwd, so it finds the fixture ``.env`` and never the checkout's.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import dotenv
import pytest
from df_pytest_child_env import workspace_child_env
from df_test_environment import HERMETIC_IMPORT_ENVIRON
from shared.testing_own_time import run_on_own_time

TESTS_DIR = Path(__file__).resolve().parent
FIXTURE_NAME = 'DF_FM_DOTENV_PROBE'
CHILD_BUDGET_S = 120.0


def _child_reports(snippet: str, expression: str, cwd: Path) -> object:
    (cwd / '.env').write_text(f'{FIXTURE_NAME}=loaded\n')
    inherited = {
        name: value for name, value in os.environ.items()
        if name not in HERMETIC_IMPORT_ENVIRON and name != FIXTURE_NAME
    }
    child = run_on_own_time(
        [sys.executable, '-c', f'{snippet}\nimport json, os\nprint(json.dumps({expression}))'],
        budget=CHILD_BUDGET_S, cwd=cwd,
        env=workspace_child_env({**inherited, 'PYTHONPATH': str(TESTS_DIR)}),
    )
    assert child.returncode == 0, child.stderr
    return json.loads(child.stdout.splitlines()[-1])


@pytest.mark.medium
def test_importing_graphiti_alone_loads_the_dotenv(tmp_path: Path) -> None:
    assert _child_reports('import graphiti_core.driver.driver', f'os.environ.get({FIXTURE_NAME!r})', tmp_path) == 'loaded'


@pytest.mark.medium
def test_importing_the_conftest_loads_no_dotenv(tmp_path: Path) -> None:
    assert _child_reports('import conftest', f'os.environ.get({FIXTURE_NAME!r})', tmp_path) is None


@pytest.mark.medium
def test_mem0_telemetry_is_off_under_the_conftest(tmp_path: Path) -> None:
    snippet = 'import conftest\nfrom mem0.memory.telemetry import MEM0_TELEMETRY'
    assert _child_reports(snippet, 'MEM0_TELEMETRY', tmp_path) is False


def test_dotenv_loading_is_off_in_this_test_process(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dotenv_file = tmp_path / '.env'
    dotenv_file.write_text(f'{FIXTURE_NAME}=loaded\n')
    monkeypatch.setenv(FIXTURE_NAME, 'sentinel')

    dotenv.load_dotenv(dotenv_file, override=True)

    assert os.environ[FIXTURE_NAME] == 'sentinel'
