"""The task-role plan's per-target selection provenance (task 8403).

Each narrowed pytest run records why the planner selected each of its targets,
as ``PlannedRun.kept_by``. Files are only ever named here, never globbed: the
census guard would read a glob in this module as a whole-tree scan.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
from _verify_artifact_fixtures import (
    ARTIFACT_ORCH_MC,
    ARTIFACT_SCRIPTS_MC,
    SKILL_PROMPT_CONSUMERS,
    UNBLOCK_SKILL,
    registry_config,
)

from orchestrator.config import MergeScreenConfig, ModuleConfig
from orchestrator.verify_evidence import plan_hash, run_spec_hash
from orchestrator.verify_plan import (
    PlannedRun,
    ScopeKind,
    ScreenCheck,
    TaskScreen,
    VerifyPlan,
    derive_verify_plan,
    planned_run_leg,
)
from orchestrator.verify_selection import SelectionReason

TOUCHED = SelectionReason.TOUCHED_KEPT
REPO_WIDE = SelectionReason.REPO_WIDE_KEPT

SOURCE = 'orchestrator/src/orchestrator/some_module.py'
TOUCHED_TEST = 'orchestrator/tests/test_new_thing.py'
GUARD_A = 'orchestrator/tests/test_tree_guard_a.py'
GUARD_B = 'orchestrator/tests/test_tree_guard_b.py'
BYSTANDER = 'orchestrator/tests/test_bystander.py'
GUARD_FAMILY = (GUARD_A, GUARD_B)
ORCH_SCREEN_ID = 'orchestrator/tests/test_orch_gate.py::test_gate'
SCRIPTS_SCREEN_ID = 'scripts/tests/test_gate.py::test_no_unowned_suppression'

# A whole-tree guard module enrolled through the module-level marker, the shape
# orchestrator/tests/test_verify_scope_lambda.py::_TREE_GUARD_CONTENT pins.
GUARD_CONTENT = (
    'import pytest\n'
    'pytestmark = pytest.mark.whole_tree_guard\n\n\n'
    'def test_tree():\n'
    '    pass\n'
)
CONTENTS = {
    GUARD_A: GUARD_CONTENT,
    GUARD_B: GUARD_CONTENT,
    BYSTANDER: 'def test_bystander():\n    pass\n',
    TOUCHED_TEST: 'def test_new_thing():\n    pass\n',
}


def list_pkg_tests(prefix: str) -> list[str]:
    if prefix != 'orchestrator':
        return []
    return sorted({TOUCHED_TEST, *GUARD_FAMILY, BYSTANDER})


def task_plan(files: list[str], modules: list[ModuleConfig] | None = None, **kwargs: Any) -> VerifyPlan:
    return derive_verify_plan(
        files, [ARTIFACT_ORCH_MC] if modules is None else modules, kwargs.pop('config', None), CONTENTS.get,
        role='task', list_pkg_tests=kwargs.pop('list_pkg_tests', list_pkg_tests), **kwargs,
    )


def pytest_run(plan: VerifyPlan, prefix: str = 'orchestrator') -> PlannedRun:
    return next(run for run in plan.runs if run.module_prefix == prefix and run.reason.startswith('pytest:'))


def screened_plan() -> VerifyPlan:
    config = registry_config(
        [ARTIFACT_ORCH_MC, ARTIFACT_SCRIPTS_MC],
        merge_screen=MergeScreenConfig(manifest='scripts/merge_screen.yaml'),
    )
    screen = TaskScreen(
        checks=(
            ScreenCheck('inline_suppressions', 'scripts', (SCRIPTS_SCREEN_ID,)),
            ScreenCheck('orch_gate', 'orchestrator', (ORCH_SCREEN_ID,)),
        ),
        notes=(),
    )
    return task_plan(
        [SOURCE, TOUCHED_TEST], [ARTIFACT_ORCH_MC, ARTIFACT_SCRIPTS_MC], config=config, screen=screen,
    )


SCENARIOS: dict[str, VerifyPlan] = {
    'production_with_guard_family': task_plan([SOURCE, TOUCHED_TEST]),
    'production_touching_a_guard': task_plan([SOURCE, GUARD_A]),
    'test_only': task_plan([TOUCHED_TEST]),
    'conftest': task_plan(['orchestrator/tests/conftest.py', SOURCE]),
    'no_guard_family': task_plan([SOURCE, TOUCHED_TEST], list_pkg_tests=None),
    'screened': screened_plan(),
    'consumers_with_floor': task_plan([SOURCE, UNBLOCK_SKILL]),
    'consumers_only': task_plan([UNBLOCK_SKILL]),
    'fallback_test_only': derive_verify_plan(
        ['tests/test_root_thing.py'], [], None, CONTENTS.get, role='task', fallback_test_floor=False,
    ),
}


class TestProductionArm:
    def test_touched_test_then_guard_family_in_scoped_targets_order(self):
        run = pytest_run(SCENARIOS['production_with_guard_family'])

        assert run.scoped_targets == (TOUCHED_TEST, *GUARD_FAMILY)
        assert run.kept_by == ((TOUCHED_TEST, TOUCHED), (GUARD_A, REPO_WIDE), (GUARD_B, REPO_WIDE))

    def test_a_touched_guard_member_is_touched_kept(self):
        run = pytest_run(SCENARIOS['production_touching_a_guard'])

        assert run.kept_by == ((GUARD_A, TOUCHED), (GUARD_B, REPO_WIDE))


class TestTestOnlyArm:
    def test_every_touched_test_is_touched_kept(self):
        run = pytest_run(SCENARIOS['test_only'])

        assert run.scope_kind is ScopeKind.FILE_SCOPED
        assert run.kept_by == ((TOUCHED_TEST, TOUCHED),)

    def test_the_fallback_test_only_arm_is_touched_kept(self):
        run = pytest_run(SCENARIOS['fallback_test_only'], '__fallback__')

        assert run.scope_kind is ScopeKind.FILE_SCOPED
        assert run.kept_by == (('tests/test_root_thing.py', TOUCHED),)


class TestUnnarrowedRuns:
    @pytest.mark.parametrize('scenario', ['conftest', 'no_guard_family'])
    def test_a_full_suite_run_keeps_nothing(self, scenario):
        run = pytest_run(SCENARIOS[scenario])

        assert run.scope_kind is ScopeKind.FULL_SUITE
        assert run.kept_by == ()

    @pytest.mark.parametrize('scenario', sorted(SCENARIOS))
    def test_lint_and_pyright_runs_keep_nothing(self, scenario):
        others = [run for run in SCENARIOS[scenario].runs if not run.reason.startswith('pytest:')]

        assert others
        assert all(run.kept_by == () for run in others)


class TestScreenIds:
    def test_screen_ids_join_the_slot_repo_wide_and_keep_the_prior_pairs(self):
        run = pytest_run(SCENARIOS['screened'])

        assert run.scoped_targets == (TOUCHED_TEST, *GUARD_FAMILY, ORCH_SCREEN_ID)
        assert run.kept_by == (
            (TOUCHED_TEST, TOUCHED), (GUARD_A, REPO_WIDE), (GUARD_B, REPO_WIDE), (ORCH_SCREEN_ID, REPO_WIDE),
        )

    def test_a_screen_only_module_keeps_its_ids_repo_wide(self):
        run = pytest_run(SCENARIOS['screened'], 'scripts')

        assert run.scoped_targets == (SCRIPTS_SCREEN_ID,)
        assert run.kept_by == ((SCRIPTS_SCREEN_ID, REPO_WIDE),)


class TestConsumerTests:
    def test_consumer_tests_joining_the_floor_are_base_selection(self):
        run = pytest_run(SCENARIOS['consumers_with_floor'])

        assert run.scoped_targets == (*GUARD_FAMILY, *SKILL_PROMPT_CONSUMERS)
        assert run.kept_by == ((GUARD_A, REPO_WIDE), (GUARD_B, REPO_WIDE))

    def test_a_consumer_only_slot_keeps_nothing(self):
        run = pytest_run(SCENARIOS['consumers_only'])

        assert run.scoped_targets == SKILL_PROMPT_CONSUMERS
        assert run.kept_by == ()


class TestKeptByInvariant:
    @pytest.mark.parametrize('scenario', sorted(SCENARIOS))
    def test_every_kept_target_is_a_scoped_target_in_order(self, scenario):
        for run in SCENARIOS[scenario].runs:
            kept = [target for target, _ in run.kept_by]
            assert kept == [target for target in run.scoped_targets if target in set(kept)]
            assert set(kept) <= set(run.scoped_targets)
            assert all(isinstance(reason, SelectionReason) for _, reason in run.kept_by)

    @pytest.mark.parametrize('scenario', sorted(SCENARIOS))
    def test_only_a_narrowed_pytest_run_keeps_targets(self, scenario):
        for run in SCENARIOS[scenario].runs:
            if run.kept_by:
                assert run.scope_kind is ScopeKind.FILE_SCOPED
                assert planned_run_leg(run) is not None


class TestRendering:
    def test_kept_by_renders_as_json_native_pairs(self):
        rendered = pytest_run(SCENARIOS['production_with_guard_family']).to_dict()

        assert rendered['kept_by'] == [
            [TOUCHED_TEST, 'touched_kept'], [GUARD_A, 'repo_wide_kept'], [GUARD_B, 'repo_wide_kept'],
        ]
        assert json.loads(json.dumps(rendered)) == rendered

    def test_an_unnarrowed_run_renders_an_empty_list(self):
        assert pytest_run(SCENARIOS['conftest']).to_dict()['kept_by'] == []


def _without_provenance(run: dict[str, Any], kept_by: Any) -> dict[str, Any]:
    if kept_by is _ABSENT:
        return {key: value for key, value in run.items() if key != 'kept_by'}
    return {**run, 'kept_by': kept_by}


_ABSENT = object()


class TestProvenanceNeverMovesACacheKey:
    @pytest.mark.parametrize('scenario', sorted(SCENARIOS))
    @pytest.mark.parametrize('kept_by', [[], _ABSENT], ids=['emptied', 'absent'])
    def test_plan_hash_ignores_kept_by(self, scenario, kept_by):
        rendered = SCENARIOS[scenario].to_dict()
        stripped = {**rendered, 'runs': [_without_provenance(run, kept_by) for run in rendered['runs']]}

        assert plan_hash(rendered) == plan_hash(stripped)

    @pytest.mark.parametrize('scenario', sorted(SCENARIOS))
    @pytest.mark.parametrize('kept_by', [[], _ABSENT], ids=['emptied', 'absent'])
    def test_run_spec_hash_ignores_kept_by(self, scenario, kept_by):
        for run in SCENARIOS[scenario].to_dict()['runs']:
            assert run_spec_hash(run) == run_spec_hash(_without_provenance(run, kept_by))

    def test_a_narrowed_run_does_carry_provenance(self):
        assert pytest_run(SCENARIOS['screened']).to_dict()['kept_by']
