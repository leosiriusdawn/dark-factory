"""The task-role plan's per-target selection provenance (task 8403).

Each narrowed pytest run records why the planner selected each of its targets,
as ``PlannedRun.kept_by``. Files are only ever named here, never globbed: the
census guard would read a glob in this module as a whole-tree scan.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from _verify_artifact_fixtures import (
    ARTIFACT_ORCH_MC,
    ARTIFACT_SCRIPTS_MC,
    SKILL_PROMPT_CONSUMERS,
    UNBLOCK_SKILL,
    registry_config,
)

from orchestrator import verify
from orchestrator.config import MergeScreenConfig, ModuleConfig
from orchestrator.task_selector import SELECTOR_VERSION, TaskSelectorInput
from orchestrator.verify import VerifyResult
from orchestrator.verify_cmd import parse_config_command
from orchestrator.verify_evidence import (
    Leg,
    PerTestHit,
    PerTestTally,
    UnitOutcome,
    UnitTier,
    VerifyUnit,
    module_leg_name,
    plan_hash,
    run_spec_hash,
)
from orchestrator.verify_plan import (
    FALLBACK_PREFIX,
    PlannedRun,
    ScopeKind,
    ScreenCheck,
    TaskScreen,
    VerifyPlan,
    derive_verify_plan,
    planned_run_leg,
    scope_prefix_to_keyword,
    task_selection_record,
)
from orchestrator.verify_selection import (
    FLOOR_SELECTOR,
    FileSelection,
    LegDisposition,
    LegSelection,
    SelectedFile,
    SelectionReason,
    SelectorContext,
    SelectorMode,
    TaskSelectionRecord,
    WouldFullReason,
    selection_of,
)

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


def list_py_under(path: str) -> list[str]:
    if path != 'orchestrator/tests':
        return []
    return sorted({TOUCHED_TEST, *GUARD_FAMILY, BYSTANDER})


def task_plan(files: list[str], modules: list[ModuleConfig] | None = None, **kwargs: Any) -> VerifyPlan:
    return derive_verify_plan(
        files, [ARTIFACT_ORCH_MC] if modules is None else modules, kwargs.pop('config', None), CONTENTS.get,
        role='task', list_py_under=kwargs.pop('list_py_under', list_py_under), **kwargs,
    )


def pytest_run(plan: VerifyPlan, prefix: str = 'orchestrator') -> PlannedRun:
    return next(run for run in plan.runs if run.module_prefix == prefix and run.reason.startswith('pytest:'))


def screened_plan(**kwargs: Any) -> VerifyPlan:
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
        [SOURCE, TOUCHED_TEST], [ARTIFACT_ORCH_MC, ARTIFACT_SCRIPTS_MC], config=config, screen=screen, **kwargs,
    )


SCENARIO_PLANS: dict[str, Callable[..., VerifyPlan]] = {
    'production_with_guard_family': lambda **kwargs: task_plan([SOURCE, TOUCHED_TEST], **kwargs),
    'production_touching_a_guard': lambda **kwargs: task_plan([SOURCE, GUARD_A], **kwargs),
    'test_only': lambda **kwargs: task_plan([TOUCHED_TEST], **kwargs),
    'conftest': lambda **kwargs: task_plan(['orchestrator/tests/conftest.py', SOURCE], **kwargs),
    'no_guard_family': lambda **kwargs: task_plan([SOURCE, TOUCHED_TEST], list_py_under=None, **kwargs),
    'screened': screened_plan,
    'consumers_with_floor': lambda **kwargs: task_plan([SOURCE, UNBLOCK_SKILL], **kwargs),
    'consumers_only': lambda **kwargs: task_plan([UNBLOCK_SKILL], **kwargs),
    'fallback_test_only': lambda **kwargs: derive_verify_plan(
        ['tests/test_root_thing.py'], [], None, CONTENTS.get, role='task', fallback_test_floor=False, **kwargs,
    ),
}
SCENARIOS: dict[str, VerifyPlan] = {name: build() for name, build in SCENARIO_PLANS.items()}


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


NARROWED_SCENARIOS = {
    'production_with_guard_family': 'orchestrator',
    'test_only': 'orchestrator',
    'fallback_test_only': FALLBACK_PREFIX,
    'screened': 'orchestrator',
}


def narrowed_run(scenario: str) -> PlannedRun:
    run = pytest_run(SCENARIOS[scenario], NARROWED_SCENARIOS[scenario])
    assert run.scope_kind is ScopeKind.FILE_SCOPED
    assert run.kept_by
    return run


def assert_kept_targets_are_scoped_in_order(run: PlannedRun) -> None:
    kept = [target for target, _ in run.kept_by]
    assert kept == [target for target in run.scoped_targets if target in set(kept)]
    assert set(kept) <= set(run.scoped_targets)
    assert all(isinstance(reason, SelectionReason) for _, reason in run.kept_by)


class TestWidenedToFullSuite:
    @pytest.mark.parametrize('scenario', sorted(NARROWED_SCENARIOS))
    def test_the_widened_run_names_and_keeps_no_targets(self, scenario):
        run = narrowed_run(scenario)

        widened = run.widened_to_full_suite('pytest: widened')

        assert widened.scope_kind is ScopeKind.FULL_SUITE
        assert widened.reason == 'pytest: widened'
        assert widened.scoped_targets == ()
        assert widened.kept_by == ()
        assert widened.module_prefix == run.module_prefix
        assert widened.cmd == run.cmd


class TestKeptByInvariant:
    @pytest.mark.parametrize('scenario', sorted(SCENARIOS))
    def test_every_kept_target_is_a_scoped_target_in_order(self, scenario):
        for run in SCENARIOS[scenario].runs:
            assert_kept_targets_are_scoped_in_order(run)

    @pytest.mark.parametrize('scenario', sorted(NARROWED_SCENARIOS))
    def test_a_widened_run_keeps_the_invariant(self, scenario):
        assert_kept_targets_are_scoped_in_order(narrowed_run(scenario).widened_to_full_suite('pytest: widened'))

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


_CMD = parse_config_command('pytest -q')


def _runs(prefix: str, test: PlannedRun | None = None, *, lint: bool = True) -> tuple[PlannedRun, ...]:
    lint_run = (
        PlannedRun(prefix, _CMD, ScopeKind.FILE_SCOPED, 'lint: file-scoped', (f'{prefix}/src/x.py',))
        if lint else PlannedRun(prefix, None, ScopeKind.SKIPPED, 'lint: no lint_command configured')
    )
    pyright = PlannedRun(prefix, None, ScopeKind.SKIPPED, 'pyright: no type_check_command configured')
    return (lint_run, pyright, *(() if test is None else (test,)))


def _narrowed_run(prefix: str, *targets: str, kept_by: tuple[tuple[str, SelectionReason], ...] = ()) -> PlannedRun:
    return PlannedRun(prefix, _CMD, ScopeKind.FILE_SCOPED, 'pytest: narrowed', targets, kept_by)


def _plan_dict(*runs: PlannedRun) -> dict[str, Any]:
    return VerifyPlan(runs=runs).to_dict()


def _record(*runs: PlannedRun, units: tuple[VerifyUnit, ...] | None = None) -> TaskSelectionRecord:
    record = task_selection_record(_plan_dict(*runs), units)
    assert record is not None
    return record


def _leg(record: TaskSelectionRecord, module: str) -> LegSelection:
    return next(leg for leg in record.legs if leg.module == module)


def _test_leg_unit(prefix: str, outcome: UnitOutcome, tests: PerTestTally | None = None) -> VerifyUnit:
    return VerifyUnit(
        unit=module_leg_name(prefix, Leg.TEST), tier=UnitTier.MODULE, key=None, outcome=outcome,
        evidence_event_id=7 if outcome is UnitOutcome.CACHE_HIT else None, tests=tests,
    )


class TestTaskSelectionRecord:
    def test_a_file_scoped_test_leg_is_narrowed_with_its_reasons(self):
        record = _record(*_runs('a', _narrowed_run(
            'a', 'a/tests/test_t.py', 'a/tests/test_c.py', kept_by=(('a/tests/test_t.py', TOUCHED),),
        )))

        assert record.legs == (LegSelection('a', LegDisposition.RAN_NARROWED, (
            SelectedFile('a/tests/test_t.py', TOUCHED),
            SelectedFile('a/tests/test_c.py', None),
        )),)

    def test_a_full_suite_test_leg_ran_full(self):
        record = _record(*_runs('a', PlannedRun('a', _CMD, ScopeKind.FULL_SUITE, 'pytest: conftest touched')))

        assert record.legs == (LegSelection('a', LegDisposition.RAN_FULL),)

    def test_a_module_with_no_files_under_its_prefix_did_not_run(self):
        record = _record(PlannedRun('a', None, ScopeKind.SKIPPED, 'no files under prefix'))

        assert record.legs == (LegSelection('a', LegDisposition.NOT_RUN),)

    def test_a_skipped_test_slot_beside_a_lint_run_did_not_run(self):
        record = _record(*_runs('a', PlannedRun('a', None, ScopeKind.SKIPPED, 'pytest: no test_command configured')))

        assert record.legs == (LegSelection('a', LegDisposition.NOT_RUN),)

    def test_a_cache_hit_test_leg_is_cached(self):
        runs = (*_runs('a', _narrowed_run('a', 'a/tests/test_t.py')), *_runs('b', _narrowed_run('b', 'b/tests/test_t.py')))

        record = _record(*runs, units=(_test_leg_unit('b', UnitOutcome.CACHE_HIT),))

        assert _leg(record, 'a').disposition is LegDisposition.RAN_NARROWED
        assert _leg(record, 'b') == LegSelection('b', LegDisposition.CACHED)

    def test_a_whole_tree_cache_hit_caches_every_leg_that_would_have_run(self):
        runs = (
            *_runs('a', _narrowed_run('a', 'a/tests/test_t.py')),
            *_runs('b', PlannedRun('b', _CMD, ScopeKind.FULL_SUITE, 'pytest: conftest touched')),
            PlannedRun('c', None, ScopeKind.SKIPPED, 'no files under prefix'),
        )
        tree_hit = VerifyUnit('tree', UnitTier.TREE, None, UnitOutcome.CACHE_HIT, 11)

        record = _record(*runs, units=(tree_hit,))

        assert record.legs == (
            LegSelection('a', LegDisposition.CACHED),
            LegSelection('b', LegDisposition.CACHED),
            LegSelection('c', LegDisposition.NOT_RUN),
        )

    def test_a_ran_tree_unit_leaves_the_legs_ran(self):
        tree_ran = VerifyUnit('tree', UnitTier.TREE, None, UnitOutcome.RAN_GREEN)

        record = _record(*_runs('a', _narrowed_run('a', 'a/tests/test_t.py')), units=(tree_ran,))

        assert _leg(record, 'a').disposition is LegDisposition.RAN_NARROWED

    def test_per_test_hits_inside_a_ran_leg_leave_it_ran(self):
        hit = PerTestHit('a/tests/test_t.py::test_one', 9)
        tally = PerTestTally(cache_hit=1, would_hit=0, ran_green=1, ran_red=0, hits=(hit,), leaks=())

        record = _record(
            *_runs('a', _narrowed_run('a', 'a/tests/test_t.py')),
            units=(_test_leg_unit('a', UnitOutcome.RAN_GREEN, tally),),
        )

        assert _leg(record, 'a').disposition is LegDisposition.RAN_NARROWED

    def test_a_cache_hit_lint_leg_leaves_the_test_leg_ran(self):
        lint_hit = VerifyUnit(module_leg_name('a', Leg.LINT), UnitTier.MODULE, None, UnitOutcome.CACHE_HIT, 3)

        record = _record(*_runs('a', _narrowed_run('a', 'a/tests/test_t.py')), units=(lint_hit,))

        assert _leg(record, 'a').disposition is LegDisposition.RAN_NARROWED

    def test_no_units_leave_the_planned_dispositions(self):
        record = _record(*_runs('b', _narrowed_run('b', 'b/tests/test_t.py')), units=None)

        assert _leg(record, 'b').disposition is LegDisposition.RAN_NARROWED

    def test_node_ids_of_one_file_collapse_into_one_selected_file(self):
        first, second = 'a/tests/test_g.py::test_one', 'a/tests/test_g.py::test_two'

        record = _record(*_runs('a', _narrowed_run(
            'a', 'a/tests/test_t.py', first, second,
            kept_by=(('a/tests/test_t.py', TOUCHED), (first, REPO_WIDE), (second, REPO_WIDE)),
        )))

        assert _leg(record, 'a').files == (
            SelectedFile('a/tests/test_t.py', TOUCHED),
            SelectedFile('a/tests/test_g.py', REPO_WIDE, (first, second)),
        )

    def test_a_file_targeted_whole_carries_no_node_ids(self):
        node_id = 'a/tests/test_g.py::test_one'

        record = _record(*_runs('a', _narrowed_run('a', 'a/tests/test_g.py', node_id)))

        assert _leg(record, 'a').files == (SelectedFile('a/tests/test_g.py', None),)

    def test_a_trivial_plan_holds_no_legs(self):
        plan = derive_verify_plan(['docs/README.md'], [ARTIFACT_ORCH_MC], None, CONTENTS.get, role='task')

        record = task_selection_record(plan.to_dict(), None)

        assert record == TaskSelectionRecord(FLOOR_SELECTOR, ())

    def test_the_fallback_leg_is_the_root_module(self):
        plan = SCENARIOS['fallback_test_only'].to_dict()

        record = task_selection_record(plan, None)

        assert record is not None
        assert [leg.module for leg in record.legs] == ['']
        assert selection_of(record, 'tests/test_root_thing.py') == FileSelection(True, TOUCHED, None)

    def test_a_cached_fallback_leg(self):
        plan = SCENARIOS['fallback_test_only'].to_dict()

        record = task_selection_record(plan, (_test_leg_unit(FALLBACK_PREFIX, UnitOutcome.CACHE_HIT),))

        assert record is not None
        assert record.legs == (LegSelection('', LegDisposition.CACHED),)

    def test_no_plan_has_no_record(self):
        assert task_selection_record(None, None) is None

    def test_the_selector_is_read_from_the_plan(self):
        selector = SelectorContext(
            'task-hot-v1', SelectorMode.LOG, 'g', 'r', 28,
            (LegSelection('a', LegDisposition.RAN_FULL),), {'a': WouldFullReason.STALE},
        )

        record = task_selection_record({**SCENARIOS['test_only'].to_dict(), 'selector': selector.to_dict()}, None)

        assert record is not None
        assert record.selector == selector

    def test_a_plan_with_no_selector_records_the_floor_selector(self):
        record = task_selection_record(SCENARIOS['test_only'].to_dict(), None)

        assert record is not None
        assert record.selector == FLOOR_SELECTOR


class TestSelectionRoundTrip:
    SIBLING = ModuleConfig(prefix='shared', test_command='uv run --project shared pytest shared/tests')

    def _record(self) -> TaskSelectionRecord:
        plan = task_plan([SOURCE, TOUCHED_TEST], [ARTIFACT_ORCH_MC, self.SIBLING])
        record = task_selection_record(plan.to_dict(), None)
        assert record is not None
        return record

    @pytest.mark.parametrize(('path', 'expected'), [
        (TOUCHED_TEST, FileSelection(True, TOUCHED, None)),
        (GUARD_A, FileSelection(True, REPO_WIDE, None)),
        (BYSTANDER, FileSelection(False, SelectionReason.NARROWED_OUT, None)),
        ('shared/tests/test_anything.py', FileSelection(False, SelectionReason.POLICY_LEG_NOT_RUN, None)),
    ])
    def test_selection_of_decodes_the_task_role_plan(self, path, expected):
        assert selection_of(self._record(), path) == expected

    def test_the_record_survives_its_wire_shape(self):
        record = self._record()

        assert TaskSelectionRecord.from_dict(record.to_dict()) == record


HOT = 'orchestrator/tests/test_hot.py'
REACHED = 'orchestrator/tests/test_reached.py'
WINDOW = SelectionReason.WINDOW_KEPT
NEVER_CACHED_MC = ModuleConfig(
    prefix='shared', test_command='uv run --project shared pytest shared/tests', verify_cache='never',
)


def selector_input(mode: SelectorMode = SelectorMode.LOG, **overrides: Any) -> TaskSelectorInput:
    values: dict[str, Any] = {
        'mode': mode,
        'graph_sha': 'g' * 40,
        'registry_sha': 'r' * 64,
        'wf_days': 28,
        'new_files': frozenset(),
        'hot': frozenset({HOT}),
        'fresh_modules': frozenset({'orchestrator', 'scripts', 'shared'}),
        'reachable': frozenset({REACHED}),
        'blanket': {},
        **overrides,
    }
    return TaskSelectorInput(**values)


def recorded_selector(plan: VerifyPlan) -> SelectorContext:
    return SelectorContext.from_dict(plan.to_dict()['selector'])


def would_leg(plan: VerifyPlan, module: str = 'orchestrator') -> LegSelection:
    would = recorded_selector(plan).would_select
    assert would is not None
    return next(leg for leg in would if leg.module == module)


def floor_leg(plan: VerifyPlan, module: str = 'orchestrator') -> LegSelection:
    record = task_selection_record(plan.to_dict(), None)
    assert record is not None
    return _leg(record, module)


def ran_legs(plan: VerifyPlan) -> tuple[LegSelection, ...]:
    record = task_selection_record(plan.to_dict(), None)
    assert record is not None
    return tuple(leg for leg in record.legs if leg.disposition is not LegDisposition.NOT_RUN)


PRODUCTION_SCENARIOS = ['production_with_guard_family', 'production_touching_a_guard', 'screened']


class TestLogModeSelector:
    @pytest.mark.parametrize('scenario', sorted(SCENARIO_PLANS))
    def test_the_runs_are_the_floors(self, scenario):
        plan = SCENARIO_PLANS[scenario](task_selector=selector_input())

        assert plan.runs == SCENARIOS[scenario].runs
        assert plan_hash(plan.to_dict()) == plan_hash(SCENARIOS[scenario].to_dict())

    def test_the_selector_is_recorded_on_the_plan_and_its_selection_record(self):
        plan = SCENARIO_PLANS['production_with_guard_family'](task_selector=selector_input())
        record = task_selection_record(plan.to_dict(), None)

        selector = recorded_selector(plan)
        assert (selector.selector_version, selector.mode) == (SELECTOR_VERSION, SelectorMode.LOG)
        assert (selector.graph_sha, selector.registry_sha, selector.wf_days) == ('g' * 40, 'r' * 64, 28)
        assert record is not None
        assert record.selector == selector

    @pytest.mark.parametrize('scenario', PRODUCTION_SCENARIOS)
    def test_a_narrowed_would_be_leg_starts_with_the_floors_files(self, scenario):
        plan = SCENARIO_PLANS[scenario](task_selector=selector_input())
        floor = floor_leg(plan).files

        would = would_leg(plan)

        assert would.disposition is LegDisposition.RAN_NARROWED
        assert would.files[:len(floor)] == floor

    def test_the_production_leg_adds_the_hot_and_reached_tests(self):
        plan = SCENARIO_PLANS['production_with_guard_family'](task_selector=selector_input())

        assert would_leg(plan).files == (
            SelectedFile(TOUCHED_TEST, TOUCHED),
            SelectedFile(GUARD_A, REPO_WIDE),
            SelectedFile(GUARD_B, REPO_WIDE),
            SelectedFile(HOT, WINDOW),
            SelectedFile(REACHED, None),
        )

    def test_a_conftest_touched_leg_would_run_whole_because_the_plan_does(self):
        plan = SCENARIO_PLANS['conftest'](task_selector=selector_input())

        assert would_leg(plan) == LegSelection('orchestrator', LegDisposition.RAN_FULL)
        assert recorded_selector(plan).full_reasons == {'orchestrator': WouldFullReason.PLAN_FULL}

    def test_a_never_cached_leg_on_a_production_diff_would_run_whole_because_the_plan_does(self):
        plan = task_plan([SOURCE], [ARTIFACT_ORCH_MC, NEVER_CACHED_MC], task_selector=selector_input())

        assert would_leg(plan, 'shared') == LegSelection('shared', LegDisposition.RAN_FULL)
        assert recorded_selector(plan).full_reasons['shared'] is WouldFullReason.PLAN_FULL

    def test_a_tests_only_leg_is_decided_with_its_guard_family_kept_repo_wide(self):
        plan = SCENARIO_PLANS['test_only'](task_selector=selector_input())

        assert would_leg(plan).files == (
            SelectedFile(TOUCHED_TEST, TOUCHED),
            SelectedFile(HOT, WINDOW),
            SelectedFile(REACHED, None),
            SelectedFile(GUARD_A, REPO_WIDE),
            SelectedFile(GUARD_B, REPO_WIDE),
        )

    def test_a_stale_leg_would_run_whole(self):
        plan = SCENARIO_PLANS['production_with_guard_family'](task_selector=selector_input(fresh_modules=frozenset()))

        assert would_leg(plan) == LegSelection('orchestrator', LegDisposition.RAN_FULL)
        assert recorded_selector(plan).full_reasons == {'orchestrator': WouldFullReason.STALE}

    def test_a_selection_naming_every_listed_test_would_run_the_leg_whole(self):
        plan = SCENARIO_PLANS['production_with_guard_family'](task_selector=selector_input(reachable=frozenset({BYSTANDER})))

        assert would_leg(plan) == LegSelection('orchestrator', LegDisposition.RAN_FULL)
        assert recorded_selector(plan).full_reasons == {'orchestrator': WouldFullReason.COVERS_LEG}

    def test_a_leg_the_plan_runs_whole_costs_the_selector_no_read(self):
        def reads_of(**kwargs: Any) -> list[str]:
            reads: list[str] = []

            def reader(path: str) -> str | None:
                reads.append(path)
                return CONTENTS.get(path)

            derive_verify_plan(
                ['orchestrator/tests/conftest.py', SOURCE], [ARTIFACT_ORCH_MC], None, reader, role='task',
                list_py_under=list_py_under, **kwargs,
            )
            return reads

        assert reads_of(task_selector=selector_input()) == reads_of()

    def test_a_failing_selector_leaves_the_floor_plan_with_no_selector(self, caplog):
        modules = [ARTIFACT_ORCH_MC, ARTIFACT_ORCH_MC]

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify_plan'):
            plan = task_plan([SOURCE, TOUCHED_TEST], modules, task_selector=selector_input())

        assert plan == task_plan([SOURCE, TOUCHED_TEST], modules)
        assert 'selector' not in plan.to_dict()
        assert 'one leg per module' in caplog.text

    def test_a_trivial_plan_records_the_selector_with_no_legs(self):
        plan = derive_verify_plan(
            ['docs/README.md'], [ARTIFACT_ORCH_MC], None, CONTENTS.get, role='task', task_selector=selector_input(),
        )

        assert recorded_selector(plan).would_select == ()

    def test_the_merge_role_ignores_the_selector(self):
        def merge_plan(**kwargs: Any) -> VerifyPlan:
            return derive_verify_plan(
                [SOURCE, TOUCHED_TEST], [ARTIFACT_ORCH_MC], None, CONTENTS.get, role='merge',
                list_py_under=list_py_under, **kwargs,
            )

        plan = merge_plan(task_selector=selector_input())

        assert 'selector' not in plan.to_dict()
        assert plan.runs == merge_plan().runs

    def test_no_selector_records_no_selector_and_the_floor_selector(self):
        plan = SCENARIOS['production_with_guard_family']
        record = task_selection_record(plan.to_dict(), None)

        assert 'selector' not in plan.to_dict()
        assert record is not None
        assert record.selector == FLOOR_SELECTOR


TEST_COMMAND = ARTIFACT_ORCH_MC.test_command or ''


class TestOnModeSelector:
    def test_the_narrowed_run_is_the_would_be_selection_floor_first(self):
        plan = SCENARIO_PLANS['production_with_guard_family'](task_selector=selector_input(SelectorMode.ON))
        targets = (TOUCHED_TEST, GUARD_A, GUARD_B, HOT, REACHED)

        run = pytest_run(plan)

        assert run.scope_kind is ScopeKind.FILE_SCOPED
        assert run.scoped_targets == targets
        assert run.kept_by == ((TOUCHED_TEST, TOUCHED), (GUARD_A, REPO_WIDE), (GUARD_B, REPO_WIDE), (HOT, WINDOW))
        assert run.reason.startswith('pytest:')
        assert run.cmd == scope_prefix_to_keyword(TEST_COMMAND, 'pytest', list(targets))

    @pytest.mark.parametrize('scenario', ['production_with_guard_family', 'test_only', 'conftest', 'screened'])
    def test_the_recorded_legs_are_the_would_be_selection(self, scenario):
        plan = SCENARIO_PLANS[scenario](task_selector=selector_input(SelectorMode.ON))

        assert ran_legs(plan) == recorded_selector(plan).would_select

    def test_a_blanket_leg_runs_its_full_suite_naming_the_trigger(self):
        plan = SCENARIO_PLANS['production_with_guard_family'](
            task_selector=selector_input(SelectorMode.ON, blanket={'orchestrator': 'uv.lock'}),
        )

        run = pytest_run(plan)

        assert run.scope_kind is ScopeKind.FULL_SUITE
        assert 'uv.lock' in run.reason
        assert run.reason.startswith('pytest:')
        assert run.cmd == parse_config_command(TEST_COMMAND)
        assert (run.scoped_targets, run.kept_by) == ((), ())
        assert ran_legs(plan) == recorded_selector(plan).would_select

    def test_a_stale_leg_runs_its_full_suite(self):
        plan = SCENARIO_PLANS['production_with_guard_family'](
            task_selector=selector_input(SelectorMode.ON, fresh_modules=frozenset()),
        )

        run = pytest_run(plan)

        assert run.scope_kind is ScopeKind.FULL_SUITE
        assert 'stale' in run.reason

    def test_a_selection_naming_every_listed_test_runs_the_full_suite(self):
        plan = SCENARIO_PLANS['production_with_guard_family'](
            task_selector=selector_input(SelectorMode.ON, reachable=frozenset({BYSTANDER})),
        )

        run = pytest_run(plan)

        assert run.scope_kind is ScopeKind.FULL_SUITE
        assert 'covers_leg' in run.reason
        assert ran_legs(plan) == recorded_selector(plan).would_select

    def test_a_failing_selector_fails_the_plan(self):
        with pytest.raises(ValueError, match='one leg per module'):
            task_plan(
                [SOURCE, TOUCHED_TEST], [ARTIFACT_ORCH_MC, ARTIFACT_ORCH_MC],
                task_selector=selector_input(SelectorMode.ON),
            )

    def test_a_leg_the_plan_runs_whole_is_unchanged(self):
        plan = SCENARIO_PLANS['conftest'](task_selector=selector_input(SelectorMode.ON))

        assert plan.runs == SCENARIOS['conftest'].runs

    def test_a_would_be_selection_the_modules_marker_deselects_falls_back_to_the_full_suite(self):
        # The screen merges its targets unprobed, and the probe proves only whole files deselected.
        gate = 'scripts/tests/test_gate.py'
        contents = {
            **CONTENTS,
            'pyproject.toml': '[tool.pytest.ini_options]\naddopts = "-m \'not gate\'"\n',
            gate: 'import pytest\npytestmark = pytest.mark.gate\n\n\ndef test_no_unowned_suppression():\n    pass\n',
        }
        config = registry_config(
            [ARTIFACT_ORCH_MC, ARTIFACT_SCRIPTS_MC],
            merge_screen=MergeScreenConfig(manifest='scripts/merge_screen.yaml'),
        )
        screen = TaskScreen(checks=(ScreenCheck('gate_module', 'scripts', (gate,)),), notes=())

        def plan_of(**kwargs: Any) -> VerifyPlan:
            return derive_verify_plan(
                [SOURCE], [ARTIFACT_ORCH_MC, ARTIFACT_SCRIPTS_MC], config, contents.get, role='task',
                list_py_under=list_py_under, screen=screen, **kwargs,
            )

        assert pytest_run(plan_of(), 'scripts').scope_kind is ScopeKind.FILE_SCOPED

        run = pytest_run(plan_of(task_selector=selector_input(SelectorMode.ON)), 'scripts')

        assert run.scope_kind is ScopeKind.FULL_SUITE
        assert "'not gate'" in run.reason
        assert run.cmd == parse_config_command(ARTIFACT_SCRIPTS_MC.test_command or '')


class _RecordingTree:
    """A lister and a reader over *contents*, recording every path each was asked for."""

    def __init__(self, contents: dict[str, str]) -> None:
        self.contents = contents
        self.listed: list[str] = []
        self.read: list[str] = []

    def list_py_under(self, root: str) -> list[str]:
        self.listed.append(root)
        return sorted(path for path in self.contents if path.startswith(f'{root}/'))

    def reader(self, path: str) -> str | None:
        self.read.append(path)
        return self.contents.get(path)

    def plan(self, files: list[str], modules: list[ModuleConfig], **kwargs: Any) -> VerifyPlan:
        return derive_verify_plan(
            files, modules, None, self.reader, role='task', list_py_under=self.list_py_under, **kwargs,
        )


class TestOneGuardScanPerPlan:
    @pytest.mark.parametrize('mode', [SelectorMode.LOG, SelectorMode.ON])
    def test_the_floor_and_the_selector_share_one_scan_of_the_leg(self, mode: SelectorMode):
        tree = _RecordingTree(CONTENTS)

        tree.plan([SOURCE, TOUCHED_TEST], [ARTIFACT_ORCH_MC], task_selector=selector_input(mode))

        assert tree.listed == ['orchestrator/tests']
        # Only the guard scan reads the bystander; the deselection probe also reads the leg's targets.
        assert tree.read.count(BYSTANDER) == 1

    def test_each_leg_is_scanned_on_its_own_roots(self):
        scripts_guard = 'scripts/tests/test_scripts_guard.py'
        tree = _RecordingTree({**CONTENTS, scripts_guard: GUARD_CONTENT})

        plan = tree.plan(
            [SOURCE, 'scripts/some_tool.py'], [ARTIFACT_ORCH_MC, ARTIFACT_SCRIPTS_MC], task_selector=selector_input(),
        )

        assert sorted(tree.listed) == ['orchestrator/tests', 'scripts/tests', 'tests/scripts']
        assert pytest_run(plan).kept_by == ((GUARD_A, REPO_WIDE), (GUARD_B, REPO_WIDE))
        assert pytest_run(plan, 'scripts').kept_by == ((scripts_guard, REPO_WIDE),)

    def test_a_later_plan_scans_the_tree_again(self):
        new_guard = 'orchestrator/tests/test_tree_guard_new.py'
        tree = _RecordingTree(dict(CONTENTS))
        first = tree.plan([SOURCE], [ARTIFACT_ORCH_MC])

        tree.contents[new_guard] = GUARD_CONTENT
        second = tree.plan([SOURCE], [ARTIFACT_ORCH_MC])

        assert pytest_run(first).scoped_targets == GUARD_FAMILY
        assert pytest_run(second).scoped_targets == (*GUARD_FAMILY, new_guard)


class TestRestrictedPlanSelector:
    def _plan(self) -> VerifyPlan:
        return task_plan([SOURCE], [ARTIFACT_ORCH_MC, NEVER_CACHED_MC], task_selector=selector_input())

    def test_a_plan_restricted_to_modules_keeps_only_their_would_be_legs(self):
        restricted = recorded_selector(self._plan().restricted_to(frozenset({'shared'})))

        assert restricted.would_select == (LegSelection('shared', LegDisposition.RAN_FULL),)
        assert restricted.full_reasons == {'shared': WouldFullReason.PLAN_FULL}

    def test_a_plan_restricted_to_units_keeps_only_the_would_be_legs_of_their_test_legs(self):
        plan = self._plan()

        restricted = recorded_selector(plan.restricted_to_units(frozenset({module_leg_name('orchestrator', Leg.TEST)})))

        assert restricted.would_select == (would_leg(plan),)
        assert restricted.full_reasons == {}

    def test_a_plan_with_no_selector_stays_without_one(self):
        assert SCENARIOS['production_with_guard_family'].restricted_to(frozenset({'orchestrator'})).selector is None


def _scoped_verify(worktree: Path, *, modules: list[ModuleConfig] | None = None, **kwargs: Any) -> VerifyResult:
    """A task-scope run_scoped_verification of SOURCE and TOUCHED_TEST whose per-module runs pass unrun."""
    for path, text in {SOURCE: 'X = 1\n', **CONTENTS}.items():
        (worktree / path).parent.mkdir(parents=True, exist_ok=True)
        (worktree / path).write_text(text)

    async def ran(*_args: Any, **_kwargs: Any) -> VerifyResult:
        return VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ran')

    config = registry_config([ARTIFACT_ORCH_MC], project_root=worktree, verify_admission_enabled=False)
    with patch.object(verify, 'run_verification', side_effect=ran):
        return asyncio.run(verify.run_scoped_verification(
            worktree, config, [ARTIFACT_ORCH_MC] if modules is None else modules,
            task_files=[SOURCE, TOUCHED_TEST], max_retries=0, role='task', **kwargs,
        ))


class TestScopedVerificationCarriesTheSelector:
    def test_a_task_verify_records_the_selector_it_was_given(self, tmp_path: Path):
        given = selector_input()

        result = _scoped_verify(tmp_path, task_selector=given)

        assert result.plan is not None
        recorded = SelectorContext.from_dict(result.plan['selector'])
        assert (recorded.mode, recorded.graph_sha, recorded.registry_sha, recorded.wf_days) == (
            given.mode, given.graph_sha, given.registry_sha, given.wf_days,
        )
        assert recorded.would_select is not None
        assert [leg.module for leg in recorded.would_select] == ['orchestrator']

    def test_a_task_verify_given_no_selector_records_none(self, tmp_path: Path):
        result = _scoped_verify(tmp_path)

        assert result.plan is not None
        assert 'selector' not in result.plan


class TestScopedVerificationPlansOffTheLoop:
    @pytest.mark.parametrize('selector', [None, selector_input()], ids=['no-selector', 'log-selector'])
    def test_the_planner_reads_the_worktree_off_the_loop_thread(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, selector: TaskSelectorInput | None,
    ):
        real_lister = verify.worktree_py_lister
        listing_threads: list[int] = []

        def recording_lister(worktree: Path) -> Callable[[str], list[str]]:
            real_list = real_lister(worktree)

            def list_and_record(root: str) -> list[str]:
                listing_threads.append(threading.get_ident())
                return real_list(root)

            return list_and_record

        monkeypatch.setattr(verify, 'worktree_py_lister', recording_lister)

        _scoped_verify(tmp_path, task_selector=selector)

        loop_thread = threading.get_ident()
        assert listing_threads
        assert loop_thread not in listing_threads

    def test_a_failing_on_selector_still_fails_the_verify(self, tmp_path: Path):
        with pytest.raises(ValueError, match='one leg per module'):
            _scoped_verify(
                tmp_path, modules=[ARTIFACT_ORCH_MC, ARTIFACT_ORCH_MC], task_selector=selector_input(SelectorMode.ON),
            )
