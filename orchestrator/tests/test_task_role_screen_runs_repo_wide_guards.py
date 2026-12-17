"""On the shipped config, every task-role plan runs the repo-wide guards that six merges between 11-29 and 12-01 (task 12420) and task 10921's merge (task 11478) missed.

The scope mechanism is decision 2 of plans/merge-pre-verify-screen-prd.md: each merge screen id joins its module's one pytest slot.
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

GUARDS = (
    ('scripts', 'scripts/tests/test_inline_suppression_ratchet.py::test_the_live_tree_passes_the_gate_once_the_baseline_is_seeded'),
    ('scripts', 'scripts/tests/test_repo_wide_guard_family.py::test_every_repo_wide_test_module_is_a_guard_family_member'),
    ('tests/scripts', 'tests/scripts/test_repo_wide_guard_family.py::test_every_repo_wide_test_module_is_a_guard_family_member'),
    (
        'tests/scripts',
        'tests/scripts/test_atomic_write_regrowth.py::TestNoRegrownAtomicWriters::test_no_unapproved_renamers_in_source_trees',
    ),
    ('orchestrator', 'orchestrator/tests/test_killpg_frozen_pgid_guard.py::test_no_killpg_over_getpgid_in_repo'),
)


def _read(path: str) -> str | None:
    try:
        return (REPO_ROOT / path).read_text()
    except (OSError, UnicodeDecodeError):
        return None


def _dispatcher_scope(
    config: OrchestratorConfig, touched: str, owner: str,
) -> tuple[list[str], TaskScreen, list[ModuleConfig]]:
    module_configs = [config.module_configs_or_empty[owner]]
    files = [touched]
    screen = task_screen(config, module_configs, files, 'task', _read)
    widened = with_demanded_modules(config, module_configs, files, 'task', screen)
    return files, screen, widened


def _task_role_plan(monkeypatch: pytest.MonkeyPatch, touched: str, owner: str) -> VerifyPlan:
    config = shipped_config(monkeypatch)
    files, screen, widened = _dispatcher_scope(config, touched, owner)
    return derive_verify_plan(
        files, widened, config, _read, 'task',
        list_py_under=worktree_py_lister(REPO_ROOT), screen=screen,
    )


def _covers(plan: VerifyPlan, module: str, node_id: str) -> bool:
    node_file = node_id.partition('::')[0]
    return any(
        run.scope_kind is ScopeKind.FULL_SUITE or node_id in run.scoped_targets or node_file in run.scoped_targets
        for run in plan.runs
        if module_of(run) == module and planned_run_leg(run) is Leg.TEST
    )


CASES = [
    pytest.param('orchestrator/src/orchestrator/verify_plan.py', 'orchestrator', id='orchestrator-production'),
    pytest.param('orchestrator/tests/test_screen_manifest.py', 'orchestrator', id='orchestrator-test-only'),
    pytest.param('fused-memory/src/fused_memory/server/tools.py', 'fused-memory', id='fused-memory-production'),
    pytest.param('shared/src/shared/safe_io.py', 'shared', id='shared-production'),
    pytest.param(
        'tests/scripts/test_task_role_floor_narrows_every_leg.py', 'tests/scripts', id='tests-scripts-test-only',
    ),
    pytest.param('scripts/inline_suppressions.py', 'scripts', id='scripts-production'),
    pytest.param(
        'tests/scripts/test_project_checks_merge_gate_parity.py', 'tests/scripts', id='tests-scripts-killpg-escape-10921',
    ),
]


@pytest.mark.parametrize(('touched', 'owner'), CASES)
def test_every_task_role_plan_runs_the_repo_wide_guards(
    monkeypatch: pytest.MonkeyPatch, touched: str, owner: str,
) -> None:
    plan = _task_role_plan(monkeypatch, touched, owner)

    uncovered = [(module, node_id) for module, node_id in GUARDS if not _covers(plan, module, node_id)]
    assert not uncovered, (uncovered, [(run.module_prefix, run.reason) for run in plan.runs])
    assert plan.screen_notes == ()


@pytest.mark.parametrize(('touched', 'owner'), CASES)
def test_a_remote_task_role_plan_runs_the_dispatchers_screen(
    monkeypatch: pytest.MonkeyPatch, tmp_path, touched: str, owner: str,
) -> None:
    dispatcher_config = shipped_config(monkeypatch)
    files, screen, widened = _dispatcher_scope(dispatcher_config, touched, owner)
    assert screen.checks
    assert screen.notes == ()
    spec = build_task_verify_spec(
        dispatcher_config, widened, files,
        force_workspace=False, attempt_id=1, task_id='13954', tip_sha='a' * 40,
    )
    received = task_spec_from_json(task_spec_to_json(spec))
    host = OrchestratorConfig(project_root=tmp_path, merge_screen=MergeScreenConfig())
    assert host.merge_screen.manifest is None

    applied, modules = apply_task_verify_spec(host, received)
    host_screen = task_screen(applied, modules, files, 'task', _read)
    host_modules = with_demanded_modules(applied, modules, files, 'task', host_screen)
    plan = derive_verify_plan(
        files, host_modules, applied, _read, 'task',
        list_py_under=worktree_py_lister(REPO_ROOT), screen=host_screen,
    )

    uncovered = [
        (module, node_id)
        for module, node_ids in screen.node_ids_by_module.items()
        for node_id in node_ids
        if not _covers(plan, module, node_id)
    ]
    assert not uncovered, (uncovered, [(run.module_prefix, run.reason) for run in plan.runs])
    assert plan.screen_notes == ()
