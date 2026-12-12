"""The tests-only selection wired into ``verify.run_scoped_verification``'s fallback branch (task 8400)."""

from __future__ import annotations

from pathlib import Path
from typing import Literal
from unittest.mock import AsyncMock, patch

import pytest
from _tests_only_repo import init_repo

from orchestrator import verify
from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.verify_fallback_floor import CONFIGURED_SUITE_REASON
from orchestrator.verify_selection import SelectorMode

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

SCP_CMD = "uv run --extra dev pytest -m 'not slow' -n auto --dist loadgroup"
NARROWED_CMD = f"{SCP_CMD} -o 'python_files=tests/test_a.py tests/test_reader.py'"
VERBATIM_REASON = (
    'pytest: configured suite runs verbatim for touched test file(s) '
    '(non-default test_command is never file-scoped)'
)

LAYOUT = {
    'pyproject.toml': (
        '[tool.pytest.ini_options]\n'
        'testpaths = ["tests"]\n'
        'python_files = ["test_*.py"]\n'
        'markers = ["slow: a slow test"]\n'
    ),
    'tests/test_a.py': 'def test_a():\n    assert True\n',
    'tests/test_b.py': 'def test_b():\n    assert True\n',
    'tests/test_reader.py': "from pathlib import Path\n\n\ndef test_reads_tree():\n    assert list(Path('.').rglob('*.py'))\n",
    'src/pkg/mod.py': 'VALUE = 1\n',
}


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return init_repo(tmp_path / 'repo', LAYOUT)


def _passing_result() -> verify.VerifyResult:
    return verify.VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='ok',
        failing_leg_categories=[],
    )


async def _run(
    root: Path, files: list[str], role: Literal['merge', 'task'], mode: SelectorMode,
) -> tuple[ModuleConfig, dict, dict]:
    config = OrchestratorConfig(
        project_root=root,
        test_command=SCP_CMD,
        lint_command='ruff check',
        type_check_command='pyright',
        verify_task_tests_only_selection=mode,
    )
    spy = AsyncMock(return_value=_passing_result())
    with patch.object(verify, 'run_verification', new=spy):
        result = await verify.run_scoped_verification(root, config, [], task_files=files, role=role)
    spy.assert_awaited_once()
    (executed,) = [call.args[2] for call in spy.await_args_list if len(call.args) > 2]
    assert result.plan is not None
    (run,) = [r for r in result.plan['runs'] if r['reason'].startswith('pytest:')]
    return executed, run, result.plan


async def test_task_role_on_runs_the_touched_tests_and_readers(repo: Path):
    executed, run, _plan = await _run(repo, ['tests/test_a.py'], 'task', SelectorMode.ON)

    assert executed.test_command == NARROWED_CMD
    assert run['scope_kind'] == 'file_scoped'
    assert run['scoped_targets'] == ['tests/test_a.py', 'tests/test_reader.py']
    assert run['kept_by'] == [['tests/test_a.py', 'touched_kept'], ['tests/test_reader.py', 'repo_wide_kept']]
    assert 'tests-only diff runs 1 touched test file(s) + 1 repo-wide reader(s)' in run['reason']
    assert run['cmd']['raw'] == executed.test_command


async def test_merge_role_is_untouched(repo: Path):
    executed, _run_on, plan_on = await _run(repo, ['tests/test_a.py'], 'merge', SelectorMode.ON)
    _executed_off, _run_off, plan_off = await _run(repo, ['tests/test_a.py'], 'merge', SelectorMode.OFF)

    assert executed.test_command == SCP_CMD
    assert plan_on == plan_off


async def test_task_role_off_runs_the_configured_suite_verbatim(repo: Path):
    executed, run, _plan = await _run(repo, ['tests/test_a.py'], 'task', SelectorMode.OFF)

    assert executed.test_command == SCP_CMD
    assert run['reason'] == VERBATIM_REASON


async def test_task_role_log_runs_the_suite_and_records_the_selection(repo: Path):
    executed, run, _plan = await _run(repo, ['tests/test_a.py'], 'task', SelectorMode.LOG)

    assert executed.test_command == SCP_CMD
    assert run['scope_kind'] == 'full_suite'
    assert run['scoped_targets'] == []
    assert 'tests-only selection (log mode) would run' in run['reason']
    assert 'tests/test_a.py tests/test_reader.py' in run['reason']


async def test_a_diff_with_a_source_path_is_unchanged_from_off(repo: Path):
    files = ['src/pkg/mod.py', 'tests/test_a.py']
    executed_on, run_on, _ = await _run(repo, files, 'task', SelectorMode.ON)
    executed_off, run_off, _ = await _run(repo, files, 'task', SelectorMode.OFF)

    assert executed_on == executed_off
    assert run_on == run_off


async def test_a_source_only_diff_keeps_the_task_7041_floor(repo: Path):
    executed, run, _plan = await _run(repo, ['src/pkg/mod.py'], 'task', SelectorMode.ON)

    assert executed.test_command == SCP_CMD
    assert run['scope_kind'] == 'full_suite'
    assert run['reason'] == CONFIGURED_SUITE_REASON
