"""The suites the repo-root conftest serves load no ``.env`` and leave mem0's telemetry off.

Why a suite must not: orchestrator/tests/test_suite_loads_no_dotenv.py. Here the loader is a
test module's import, after the root conftest's own. Each child runs under ``python -c``, where
python-dotenv searches from the cwd, so it finds the fixture ``.env`` and never the checkout's.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import dotenv
import pytest
from shared.testing_own_time import run_on_own_time

from df_pytest_child_env import workspace_child_env
from df_test_environment import HERMETIC_IMPORT_ENVIRON

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_NAME = 'DF_ROOT_DOTENV_PROBE'
CHILD_BUDGET_S = 60.0

pytestmark = pytest.mark.whole_tree_guard

_LOAD_AND_REPORT = (
    '\nimport dotenv, json, os\n'
    'dotenv.load_dotenv()\n'
    f'print(json.dumps([os.environ.get(name) for name in ({FIXTURE_NAME!r}, "MEM0_TELEMETRY")]))\n'
)


def _fixture_and_telemetry_after(snippet: str, cwd: Path) -> list[str | None]:
    (cwd / '.env').write_text(f'{FIXTURE_NAME}=loaded\n')
    inherited = {
        name: value for name, value in os.environ.items()
        if name not in HERMETIC_IMPORT_ENVIRON and name != FIXTURE_NAME
    }
    child = run_on_own_time(
        [sys.executable, '-c', snippet + _LOAD_AND_REPORT], budget=CHILD_BUDGET_S, cwd=cwd,
        env=workspace_child_env({**inherited, 'PYTHONPATH': str(REPO_ROOT)}),
    )
    assert child.returncode == 0, child.stderr
    return json.loads(child.stdout.splitlines()[-1])


@pytest.mark.medium
def test_a_load_without_the_root_conftest_takes_effect(tmp_path: Path) -> None:
    assert _fixture_and_telemetry_after('', tmp_path) == ['loaded', None]


@pytest.mark.medium
def test_a_load_after_the_root_conftest_does_nothing_and_mem0_telemetry_is_off(tmp_path: Path) -> None:
    assert _fixture_and_telemetry_after('import conftest', tmp_path) == [None, 'false']


def test_dotenv_loading_is_off_in_this_test_process(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dotenv_file = tmp_path / '.env'
    dotenv_file.write_text(f'{FIXTURE_NAME}=loaded\n')
    monkeypatch.setenv(FIXTURE_NAME, 'sentinel')

    dotenv.load_dotenv(dotenv_file, override=True)

    assert os.environ[FIXTURE_NAME] == 'sentinel'
