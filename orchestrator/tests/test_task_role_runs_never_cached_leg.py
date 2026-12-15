"""On the shipped config, a task-role verify of any production diff runs tests/repo_guards in full, on the workstation and on a verify host.

Rule and rationale: docs/task-role-pytest-floor.md.
"""

from __future__ import annotations

import pytest
from _shipped_config import REPO_ROOT, shipped_config

from orchestrator.config import MergeScreenConfig, ModuleConfig, OrchestratorConfig
from orchestrator.task_verify_spec import (
    apply_task_verify_spec,
    build_task_verify_spec,
    task_spec_from_json,
    task_spec_to_json,
)
from orchestrator.verify import worktree_py_lister
from orchestrator.verify_evidence import Leg
from orchestrator.verify_plan import (
    ScopeKind,
    TaskScreen,
    VerifyPlan,
    derive_verify_plan,
    module_of,
    planned_run_leg,
    task_screen,
    with_demanded_modules,
)

pytestmark = pytest.mark.medium

NEVER_CACHED = 'tests/repo_guards'


def _read(path: str) -> str | None:
    try:
        return (REPO_ROOT / path).read_text()
    except (OSError, UnicodeDecodeError):
        return None


def _task_role_scope(
    config: OrchestratorConfig, module_configs: list[ModuleConfig], files: list[str],
) -> tuple[TaskScreen, list[ModuleConfig]]:
    screen = task_screen(config, module_configs, files, 'task', _read)
    return screen, with_demanded_modules(config, module_configs, files, 'task', screen)


def _plan(
    config: OrchestratorConfig, module_configs: list[ModuleConfig], files: list[str], screen: TaskScreen,
) -> VerifyPlan:
    return derive_verify_plan(
        files, module_configs, config, _read, 'task',
        list_py_under=worktree_py_lister(REPO_ROOT), screen=screen,
    )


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
    screen, widened = _task_role_scope(config, [config.module_configs_or_empty[owner]], files)

    plan = _plan(config, widened, files, screen)

    assert _never_cached_pytest_kinds(plan) == [ScopeKind.FULL_SUITE], [
        (run.module_prefix, run.reason) for run in plan.runs
    ]


@pytest.mark.parametrize('kill_switch', [False, True], ids=['shipped-screen', 'screen-kill-switch'])
def test_a_verify_host_runs_the_never_cached_leg_in_full(
    monkeypatch: pytest.MonkeyPatch, tmp_path, kill_switch: bool,
) -> None:
    dispatcher_config = shipped_config(monkeypatch)
    if kill_switch:
        dispatcher_config.merge_screen = MergeScreenConfig()
    files = ['shared/src/shared/safe_io.py']
    _, widened = _task_role_scope(dispatcher_config, [dispatcher_config.module_configs_or_empty['shared']], files)
    spec = build_task_verify_spec(
        dispatcher_config, widened, files,
        force_workspace=False, attempt_id=1, task_id='9592', tip_sha='a' * 40,
    )
    received = task_spec_from_json(task_spec_to_json(spec))
    host = OrchestratorConfig(project_root=tmp_path, merge_screen=MergeScreenConfig())

    applied, modules = apply_task_verify_spec(host, received)
    host_screen, host_modules = _task_role_scope(applied, modules, files)
    plan = _plan(applied, host_modules, files, host_screen)

    assert _never_cached_pytest_kinds(plan) == [ScopeKind.FULL_SUITE], [
        (run.module_prefix, run.reason) for run in plan.runs
    ]
