"""The never-cached leg (``verify_cache: never``) runs its full suite on every task-role production diff.

Rule and rationale: docs/task-role-pytest-floor.md.
"""

from __future__ import annotations

from collections.abc import Mapping

import pytest
from _verify_artifact_fixtures import registry_config

from orchestrator.config import MergeScreenConfig, ModuleConfig
from orchestrator.verify_cmd import parse_config_command, render
from orchestrator.verify_evidence import Leg
from orchestrator.verify_plan import (
    NO_SCREEN,
    PlannedRun,
    ScopeKind,
    VerifyPlan,
    derive_verify_plan,
    executed_module_prefixes,
    module_of,
    planned_run_leg,
    with_demanded_modules,
)

ALPHA = ModuleConfig('alpha', test_command='pytest alpha/tests', lint_command='ruff check alpha', type_check_command=None)
BETA = ModuleConfig('beta', test_command='pytest beta/tests', lint_command='ruff check beta', type_check_command=None)
GUARDS_TEST_COMMAND = 'pytest guards/'
GUARDS = ModuleConfig(
    'guards',
    test_command=GUARDS_TEST_COMMAND,
    lint_command='ruff check guards',
    type_check_command='pyright guards',
    verify_cache='never',
)
MODULES = [ALPHA, BETA, GUARDS]

ALPHA_SOURCE = 'alpha/src/alpha/core.py'
GUARD_TEST = 'guards/test_g.py'
TREE: Mapping[str, str] = {
    ALPHA_SOURCE: 'def core():\n    return 1\n',
    'alpha/tests/test_core.py': 'def test_core():\n    pass\n',
    GUARD_TEST: 'import pytest\n\npytestmark = pytest.mark.whole_tree_guard\n\n\ndef test_g():\n    pass\n',
    'guards/helper_tool.py': 'def helper():\n    return 2\n',
}


def _reader(path: str) -> str | None:
    return TREE.get(path)


def _lister(root: str) -> list[str]:
    return sorted(path for path in TREE if path == root or path.startswith(root.rstrip('/') + '/'))


def _runs_of(plan: VerifyPlan, module: str) -> list[PlannedRun]:
    return [run for run in plan.runs if module_of(run) == module]


def _pytest_run(plan: VerifyPlan, module: str) -> PlannedRun:
    (run,) = [run for run in _runs_of(plan, module) if planned_run_leg(run) is Leg.TEST]
    return run


def test_a_production_diff_runs_the_never_cached_modules_full_suite() -> None:
    plan = derive_verify_plan([ALPHA_SOURCE], MODULES, None, _reader, 'task')

    guard_runs = _runs_of(plan, 'guards')
    assert [(planned_run_leg(run), run.scope_kind) for run in guard_runs] == [
        (Leg.LINT, ScopeKind.SKIPPED),
        (Leg.TYPE, ScopeKind.SKIPPED),
        (Leg.TEST, ScopeKind.FULL_SUITE),
    ]
    assert all(run.cmd is None for run in guard_runs[:2])
    pytest_run = guard_runs[2]
    assert pytest_run.cmd is not None
    assert render(pytest_run.cmd) == render(parse_config_command(GUARDS_TEST_COMMAND))
    assert pytest_run.reason.startswith('pytest:')
    assert ALPHA_SOURCE in pytest_run.reason
    assert 'guards' in executed_module_prefixes(plan)

    assert [(run.scope_kind, run.cmd, run.reason) for run in _runs_of(plan, 'beta')] == [
        (ScopeKind.SKIPPED, None, 'no files under prefix'),
    ]
    assert 'beta' not in executed_module_prefixes(plan)


def test_a_test_only_diff_leaves_the_never_cached_module_unplanned() -> None:
    plan = derive_verify_plan(['alpha/tests/test_core.py'], MODULES, None, _reader, 'task')

    assert [(run.scope_kind, run.cmd, run.reason) for run in _runs_of(plan, 'guards')] == [
        (ScopeKind.SKIPPED, None, 'no files under prefix'),
    ]
    assert 'guards' not in executed_module_prefixes(plan)


def test_a_prose_only_diff_stays_trivial() -> None:
    plan = derive_verify_plan(['docs/x.md'], MODULES, None, _reader, 'task')

    assert [run.scope_kind for run in plan.runs] == [ScopeKind.TRIVIAL]
    assert executed_module_prefixes(plan) == frozenset()


def test_the_merge_role_plan_is_unchanged() -> None:
    plan = derive_verify_plan([ALPHA_SOURCE], MODULES, None, _reader, 'merge')

    assert 'guards' not in executed_module_prefixes(plan)


def test_a_touched_guard_test_does_not_narrow_the_never_cached_suite() -> None:
    plan = derive_verify_plan([ALPHA_SOURCE, GUARD_TEST], MODULES, None, _reader, 'task')

    run = _pytest_run(plan, 'guards')
    assert run.scope_kind is ScopeKind.FULL_SUITE
    assert run.scoped_targets == ()


def test_a_never_cached_module_without_a_test_command_stays_unplanned() -> None:
    untested = ModuleConfig('guards', lint_command='ruff check guards', verify_cache='never')

    plan = derive_verify_plan([ALPHA_SOURCE], [ALPHA, BETA, untested], None, _reader, 'task')

    assert [(run.scope_kind, run.cmd, run.reason) for run in _runs_of(plan, 'guards')] == [
        (ScopeKind.SKIPPED, None, 'no files under prefix'),
    ]
    assert 'guards' not in executed_module_prefixes(plan)


def test_a_production_file_under_the_never_cached_prefix_runs_its_full_suite() -> None:
    plan = derive_verify_plan(['guards/helper_tool.py'], MODULES, None, _reader, 'task', list_py_under=_lister)

    run = _pytest_run(plan, 'guards')
    assert run.scope_kind is ScopeKind.FULL_SUITE
    assert run.cmd is not None
    assert render(run.cmd) == render(parse_config_command(GUARDS_TEST_COMMAND))


SCREENS = [
    pytest.param(MergeScreenConfig(), id='kill-switch'),
    pytest.param(MergeScreenConfig(manifest='scripts/merge_screen.yaml'), id='screen-set'),
]


@pytest.mark.parametrize('merge_screen', SCREENS)
def test_a_production_diff_demands_the_never_cached_module(merge_screen: MergeScreenConfig) -> None:
    config = registry_config(MODULES, merge_screen=merge_screen)

    assert with_demanded_modules(config, [ALPHA], [ALPHA_SOURCE], 'task', NO_SCREEN) == [ALPHA, GUARDS]


@pytest.mark.parametrize('merge_screen', SCREENS)
def test_a_test_only_diff_demands_no_never_cached_module(merge_screen: MergeScreenConfig) -> None:
    config = registry_config(MODULES, merge_screen=merge_screen)

    assert with_demanded_modules(config, [ALPHA], ['alpha/tests/test_core.py'], 'task', NO_SCREEN) == [ALPHA]


def test_the_merge_role_demands_no_never_cached_module() -> None:
    config = registry_config(MODULES, merge_screen=MergeScreenConfig())

    assert with_demanded_modules(config, [ALPHA], [ALPHA_SOURCE], 'merge', NO_SCREEN) == [ALPHA]


def test_the_never_cached_demand_is_idempotent() -> None:
    config = registry_config(MODULES, merge_screen=MergeScreenConfig())
    once = with_demanded_modules(config, [ALPHA], [ALPHA_SOURCE], 'task', NO_SCREEN)

    assert with_demanded_modules(config, once, [ALPHA_SOURCE], 'task', NO_SCREEN) == once


def test_source_no_module_owns_keeps_the_fan_out() -> None:
    config = registry_config(MODULES, merge_screen=MergeScreenConfig())

    assert with_demanded_modules(config, [], ['loose.py'], 'task', NO_SCREEN) == []
