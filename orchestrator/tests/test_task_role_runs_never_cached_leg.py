"""On the shipped config, a task-role verify of a production diff in a registered module runs tests/repo_guards in full: on the workstation, on a verify host, and through the executor.

Rule and rationale: docs/task-role-pytest-floor.md.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from _shipped_config import REPO_ROOT, shipped_config
from _task_role_pipeline import task_role_plan, task_role_scope, verify_host_plan
from _verify_artifact_fixtures import registry_config

from orchestrator import verify
from orchestrator.config import MergeScreenConfig, ModuleConfig
from orchestrator.verify_evidence import Leg
from orchestrator.verify_plan import ScopeKind, VerifyPlan, module_of, planned_run_leg

pytestmark = pytest.mark.medium

NEVER_CACHED = 'tests/repo_guards'


def _never_cached_pytest_kinds(plan: VerifyPlan) -> list[ScopeKind]:
    return [
        run.scope_kind for run in plan.runs
        if module_of(run) == NEVER_CACHED and planned_run_leg(run) is Leg.TEST
    ]


PRODUCTION_DIFFS = [
    pytest.param('orchestrator/src/orchestrator/verify_plan.py', 'orchestrator', id='orchestrator'),
    pytest.param('shared/src/shared/safe_io.py', 'shared', id='shared'),
    pytest.param('fused-memory/src/fused_memory/server/tools.py', 'fused-memory', id='fused-memory'),
    pytest.param('scripts/inline_suppressions.py', 'scripts', id='scripts'),
]


@pytest.mark.parametrize(('touched', 'owner'), PRODUCTION_DIFFS)
def test_a_workstation_task_verify_runs_the_never_cached_leg_in_full(
    monkeypatch: pytest.MonkeyPatch, touched: str, owner: str,
) -> None:
    assert (REPO_ROOT / touched).is_file()
    config = shipped_config(monkeypatch)
    files = [touched]
    screen, widened = task_role_scope(config, [config.module_configs_or_empty[owner]], files)

    plan = task_role_plan(config, widened, files, screen)

    assert _never_cached_pytest_kinds(plan) == [ScopeKind.FULL_SUITE], [
        (run.module_prefix, run.reason) for run in plan.runs
    ]


@pytest.mark.parametrize('kill_switch', [False, True], ids=['shipped-screen', 'screen-kill-switch'])
def test_a_verify_host_runs_the_never_cached_leg_in_full(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, kill_switch: bool,
) -> None:
    dispatcher_config = shipped_config(monkeypatch)
    if kill_switch:
        dispatcher_config.merge_screen = MergeScreenConfig()
    files = ['shared/src/shared/safe_io.py']
    _, widened = task_role_scope(dispatcher_config, [dispatcher_config.module_configs_or_empty['shared']], files)

    plan = verify_host_plan(dispatcher_config, widened, files, tmp_path, task_id='9592')

    assert _never_cached_pytest_kinds(plan) == [ScopeKind.FULL_SUITE], [
        (run.module_prefix, run.reason) for run in plan.runs
    ]


@pytest.mark.asyncio
async def test_the_executor_runs_the_shipped_never_cached_test_command_unscoped(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    guards = shipped_config(monkeypatch).module_configs_or_empty[NEVER_CACHED]
    alpha = ModuleConfig(
        'alpha', test_command='pytest alpha/tests', lint_command='ruff check alpha', type_check_command=None,
    )
    source = 'alpha/src/alpha/core.py'
    (tmp_path / source).parent.mkdir(parents=True)
    (tmp_path / source).write_text('def core():\n    return 1\n')
    config = registry_config([alpha, guards], project_root=tmp_path, merge_screen=MergeScreenConfig())
    run_verification = AsyncMock(return_value=verify.VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='ok',
    ))

    with patch.object(verify, 'run_verification', new=run_verification):
        await verify.run_scoped_verification(tmp_path, config, [alpha], task_files=[source])

    executed = [
        call.args[2] for call in run_verification.await_args_list
        if len(call.args) > 2 and call.args[2] is not None and call.args[2].prefix == NEVER_CACHED
    ]
    assert guards.test_command is not None
    assert executed == [replace(guards, lint_command=None, type_check_command=None)]
