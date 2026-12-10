"""Verify events carry the plan hash, per-unit outcomes and task-leg duration (task 5651)."""

from __future__ import annotations

import dataclasses
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal
from unittest.mock import AsyncMock

import pytest
from _task_workflow_scene import (
    SCENE_TASK_ID,
    forked_task_workflow,
    scene_git,
    task_scene_config,
    task_workflow,
)

from orchestrator import main_probe_units, verify_evidence
from orchestrator.artifacts import ReviewAggregation
from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.verify import VerifyResult, run_scoped_verification, run_verification
from orchestrator.verify_admission_record import AdmissionLeg
from orchestrator.verify_cache.modes import CacheMode
from orchestrator.verify_categories import FailureCategory
from orchestrator.verify_evidence import (
    UnitFailure,
    UnitOutcome,
    UnitTier,
    VerifyUnit,
    module_leg_unit,
)
from orchestrator.verify_plan import (
    ScopeKind,
    VerifyPlan,
    derive_verify_plan,
    task_selection_record,
)
from orchestrator.verify_runner import (
    UNSCOPED_TYPECHECK_FAILED_CATEGORY,
    LocalRunner,
    VerifyRunnerPool,
    build_merge_verify_spec,
    result_from_dict,
    result_to_dict,
)
from orchestrator.verify_selection import (
    FLOOR_SELECTOR,
    FileSelection,
    SelectionReason,
    TaskSelectionRecord,
    selection_of,
)
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

_ALPHA = ModuleConfig(
    prefix='alpha',
    test_command='uv run --project alpha pytest alpha/tests',
    lint_command='uv run --project alpha ruff check alpha',
    type_check_command='uv run --project alpha pyright alpha',
)
_ALPHA_SOURCE = 'alpha/src/alpha/core.py'
_TREE = {_ALPHA_SOURCE: 'x = 1\n'}


def _alpha_plan(
    role: Literal['merge', 'task'] = 'task', config: OrchestratorConfig | None = None,
) -> VerifyPlan:
    return derive_verify_plan([_ALPHA_SOURCE], [_ALPHA], config, _TREE.get, role=role)


def _lint_run_scope(plan: VerifyPlan) -> ScopeKind:
    return next(run.scope_kind for run in plan.runs if run.reason.startswith('lint:'))


def _result(*, passed: bool = True, summary: str = '', **overrides: Any) -> VerifyResult:
    return VerifyResult(
        passed=passed, test_output='', lint_output='', type_output='', summary=summary, **overrides,
    )


class TestPlanHash:
    def test_same_inputs_hash_equal_and_wire_stable(self):
        first = _alpha_plan().to_dict()
        second = _alpha_plan().to_dict()

        digest = verify_evidence.plan_hash(first)

        assert digest == verify_evidence.plan_hash(second)
        assert digest is not None
        assert len(digest) == 64
        assert digest == digest.lower()
        int(digest, 16)
        assert verify_evidence.plan_hash(json.loads(json.dumps(first))) == digest

    def test_file_scoped_and_full_suite_plans_hash_differently(self):
        file_scoped = _alpha_plan(role='task')
        full_suite = _alpha_plan(
            role='merge', config=OrchestratorConfig(merge_verify_breadth='full'),
        )
        assert _lint_run_scope(file_scoped) is ScopeKind.FILE_SCOPED
        assert _lint_run_scope(full_suite) is ScopeKind.FULL_SUITE

        assert verify_evidence.plan_hash(file_scoped.to_dict()) != verify_evidence.plan_hash(
            full_suite.to_dict(),
        )

    def test_prose_reason_does_not_change_the_hash(self):
        plan = _alpha_plan()
        reworded = dataclasses.replace(
            plan,
            runs=(dataclasses.replace(plan.runs[0], reason='reworded prose'), *plan.runs[1:]),
        )
        assert reworded.runs[0].reason != plan.runs[0].reason

        assert verify_evidence.plan_hash(reworded.to_dict()) == verify_evidence.plan_hash(
            plan.to_dict(),
        )

    def test_no_plan_has_no_hash(self):
        assert verify_evidence.plan_hash(None) is None

    @pytest.mark.parametrize('has_plan', [True, False])
    def test_verify_result_exposes_the_hash_of_its_plan(self, has_plan):
        plan = _alpha_plan().to_dict() if has_plan else None

        result = _result(plan=plan)

        assert result.plan_hash == verify_evidence.plan_hash(plan)
        assert (result.plan_hash is None) is not has_plan


RUFF_F401_ONLY = """\
F401 [*] `os` imported but unused
 --> a.py:1:8
  |
1 | import os
  |        ^^
  |
help: Remove unused import: `os`

Found 1 error.
[*] 1 fixable with the `--fix` option.
"""

RUFF_F401_AND_E741 = """\
F401 [*] `os` imported but unused
 --> a.py:1:8
  |
1 | import os
  |        ^^
2 | l = 1
  |
help: Remove unused import: `os`

E741 Ambiguous variable name: `l`
 --> a.py:2:1
  |
1 | import os
2 | l = 1
  | ^
  |

Found 2 errors.
[*] 1 fixable with the `--fix` option.
"""


def _module_unit(module: str, leg: str, outcome: UnitOutcome) -> VerifyUnit:
    return VerifyUnit(
        unit=f'module:{module}:{leg}', tier=UnitTier.MODULE, key=None,
        outcome=outcome, evidence_event_id=None,
    )


class TestUnitsOnResult:
    @staticmethod
    async def _green_test_red_lint(worktree: Path) -> VerifyResult:
        module = ModuleConfig(
            prefix='alpha', test_command='true', lint_command='false', type_check_command=None,
        )
        return await run_verification(worktree, OrchestratorConfig(), module, role='merge')

    @pytest.mark.asyncio
    async def test_each_leg_that_ran_is_a_unit_with_its_outcome(self, tmp_path):
        result = await self._green_test_red_lint(tmp_path)

        # `false` prints nothing, so its leg's own hint is the empty-output hint ''.
        assert result.units == (
            _module_unit('alpha', 'test', UnitOutcome.RAN_GREEN),
            dataclasses.replace(
                _module_unit('alpha', 'lint', UnitOutcome.RAN_RED),
                failure=UnitFailure(category=FailureCategory.LINT_ERROR, cause_hint=''),
            ),
        )
        assert result.cache_mode is CacheMode.OFF

    @pytest.mark.asyncio
    async def test_each_red_unit_carries_its_own_leg_failure(self, tmp_path):
        module = ModuleConfig(
            prefix='alpha',
            test_command='true',
            lint_command="sh -c 'printf \"a.py:1:1: F401 unused\\nFound 1 error.\\n\"; exit 1'",
            type_check_command=(
                "sh -c 'printf \"/x/a.py:3:5 - error: bad\\n1 error, 0 warnings, 0 informations \\n\"; exit 1'"
            ),
        )

        result = await run_verification(tmp_path, OrchestratorConfig(), module, role='merge')

        assert result.units is not None
        failures = {unit.unit: unit.failure for unit in result.units}
        assert failures == {
            'module:alpha:test': None,
            'module:alpha:lint': UnitFailure(FailureCategory.LINT_ERROR, 'Found 1 error.'),
            'module:alpha:type': UnitFailure(FailureCategory.TYPE_ERROR, '1 error, 0 warnings, 0 informations'),
        }
        assert result.cause_hint == 'Found 1 error. | 1 error, 0 warnings, 0 informations'

    @staticmethod
    async def _ruff_lint_run(worktree: Path, ruff_output: str) -> VerifyResult:
        worktree.mkdir(parents=True, exist_ok=True)
        (worktree / 'ruff.out').write_text(ruff_output)
        module = ModuleConfig(
            prefix='alpha', test_command=None, lint_command="sh -c 'cat ruff.out; exit 1'",
            type_check_command=None,
        )
        return await run_verification(worktree, OrchestratorConfig(), module, role='merge')

    @pytest.mark.asyncio
    async def test_a_lint_unit_hint_is_ruffs_error_tally_not_its_fixable_footer(self, tmp_path):
        result = await self._ruff_lint_run(tmp_path, RUFF_F401_AND_E741)

        assert result.units is not None
        (lint,) = result.units
        assert lint.failure == UnitFailure(FailureCategory.LINT_ERROR, 'Found 2 errors.')
        assert result.cause_hint == '[*] 1 fixable with the `--fix` option.'

    @pytest.mark.asyncio
    async def test_a_non_fixable_error_added_to_a_unit_red_on_main_is_not_reproduced(self, tmp_path):
        branch = await self._ruff_lint_run(tmp_path / 'branch', RUFF_F401_AND_E741)
        main = await self._ruff_lint_run(tmp_path / 'main', RUFF_F401_ONLY)
        reds = main_probe_units.lint_type_reds(branch.units, ['alpha'])
        assert reds is not None

        assert not main_probe_units.reproduced_on_main(reds, main.units)
        assert main_probe_units.reproduced_on_main(reds, branch.units)

    @pytest.mark.asyncio
    async def test_units_round_trip_the_wire_codec(self, tmp_path):
        result = await self._green_test_red_lint(tmp_path)

        rebuilt = result_from_dict(json.loads(json.dumps(result_to_dict(result))))

        assert rebuilt == result
        assert isinstance(rebuilt.units, tuple)
        assert all(isinstance(unit, VerifyUnit) for unit in rebuilt.units)
        assert rebuilt.cache_mode is CacheMode.OFF

    def test_an_older_remote_without_units_rebuilds_as_unrecorded(self):
        wire = result_to_dict(_result())
        del wire['units'], wire['cache_mode']

        rebuilt = result_from_dict(wire)

        assert rebuilt.units is None
        assert rebuilt.cache_mode is CacheMode.OFF

    def test_an_unknown_outcome_is_refused_by_name(self):
        wire = result_to_dict(_result())
        wire['units'] = [{
            'unit': 'module:alpha:test', 'tier': 'module', 'key': None,
            'outcome': 'bogus', 'evidence_event_id': None,
        }]

        with pytest.raises(ValueError, match='bogus'):
            result_from_dict(wire)

    @pytest.mark.asyncio
    async def test_a_trivial_pass_records_that_nothing_ran(self, tmp_path):
        result = await run_scoped_verification(
            tmp_path, OrchestratorConfig(), [], task_files=['docs/x.md'], role='task',
        )

        assert result.trivial
        assert result.units == ()


class TestUnitVocabulary:
    def test_a_unit_reason_round_trips_the_wire_codec(self):
        unit = dataclasses.replace(
            _module_unit('alpha', 'test', UnitOutcome.UNAVAILABLE), reason='registry unreadable',
        )

        rebuilt = result_from_dict(json.loads(json.dumps(result_to_dict(_result(units=(unit,))))))

        assert rebuilt.units is not None
        assert rebuilt.units == (unit,)
        assert rebuilt.units[0].reason == 'registry unreadable'

    def test_a_wire_unit_from_an_older_remote_rebuilds_without_a_reason(self):
        wire = result_to_dict(_result())
        wire['units'] = [{
            'unit': 'module:alpha:test', 'tier': 'module', 'key': None,
            'outcome': 'ran_green', 'evidence_event_id': None,
        }]

        units = result_from_dict(wire).units

        assert units is not None
        (unit,) = units
        assert unit.reason is None

    def test_every_outcome_but_ran_red_is_green(self):
        green = verify_evidence.GREEN_OUTCOMES

        assert green == frozenset({
            UnitOutcome.RAN_GREEN, UnitOutcome.CACHE_HIT, UnitOutcome.WOULD_HIT, UnitOutcome.UNAVAILABLE,
        })
        assert set(UnitOutcome) - green == {UnitOutcome.RAN_RED}

    def test_every_leg_names_a_module_config_command_field(self):
        command_fields = {field.name for field in dataclasses.fields(ModuleConfig) if field.name.endswith('_command')}

        assert set(verify_evidence.COMMAND_FIELD_BY_LEG) == set(verify_evidence.Leg)
        assert set(verify_evidence.COMMAND_FIELD_BY_LEG.values()) == command_fields

    @pytest.mark.parametrize(('outcome', 'evidence', 'leaked'), [
        (UnitOutcome.RAN_RED, 7, True),
        (UnitOutcome.RAN_RED, None, False),
        (UnitOutcome.WOULD_HIT, 7, False),
        (UnitOutcome.CACHE_HIT, 7, False),
        (UnitOutcome.RAN_GREEN, None, False),
    ])
    def test_only_a_red_run_carrying_a_replayable_green_would_have_leaked(
        self, outcome, evidence, leaked,
    ):
        unit = dataclasses.replace(_module_unit('alpha', 'test', outcome), evidence_event_id=evidence)

        assert unit.would_have_leaked is leaked

    def test_the_verify_event_carries_each_unit_reason(self):
        units = (
            dataclasses.replace(_module_unit('alpha', 'test', UnitOutcome.CACHE_HIT), reason='hit'),
            _module_unit('alpha', 'lint', UnitOutcome.RAN_GREEN),
        )

        fields = verify_evidence.verify_event_fields(_result(units=units))

        assert [unit['reason'] for unit in fields['units']] == ['hit', None]


_TYPE_FAILURE = UnitFailure(
    category=FailureCategory.TYPE_ERROR, cause_hint='1 error, 0 warnings, 0 informations',
)


class TestUnitFailure:
    def test_a_red_unit_failure_round_trips_the_verify_result_codec(self):
        unit = dataclasses.replace(_module_unit('alpha', 'type', UnitOutcome.RAN_RED), failure=_TYPE_FAILURE)

        rebuilt = result_from_dict(json.loads(json.dumps(result_to_dict(_result(units=(unit,))))))

        assert rebuilt.units is not None
        assert rebuilt.units == (unit,)
        (rebuilt_unit,) = rebuilt.units
        assert rebuilt_unit.failure is not None
        assert isinstance(rebuilt_unit.failure.category, FailureCategory)

    def test_a_wire_unit_from_an_older_remote_rebuilds_without_a_failure(self):
        wire = result_to_dict(_result())
        wire['units'] = [{
            'unit': 'module:alpha:type', 'tier': 'module', 'key': None,
            'outcome': 'ran_red', 'evidence_event_id': None,
        }]

        units = result_from_dict(wire).units

        assert units is not None
        (unit,) = units
        assert unit.failure is None

    def test_only_a_ran_red_unit_carries_a_failure(self):
        with pytest.raises(ValueError, match=r'module:alpha:type.*ran_green'):
            VerifyUnit(
                unit='module:alpha:type', tier=UnitTier.MODULE, key=None,
                outcome=UnitOutcome.RAN_GREEN, failure=_TYPE_FAILURE,
            )

    def test_an_unknown_failure_category_is_refused_by_name(self):
        wire = result_to_dict(_result())
        wire['units'] = [{
            'unit': 'module:alpha:type', 'tier': 'module', 'key': None,
            'outcome': 'ran_red', 'evidence_event_id': None,
            'failure': {'category': 'bogus_category', 'cause_hint': ''},
        }]

        with pytest.raises(ValueError, match='bogus_category'):
            result_from_dict(wire)

    def test_a_unit_without_a_failure_has_no_failure_field(self):
        assert 'failure' not in _module_unit('alpha', 'type', UnitOutcome.RAN_RED).to_dict()

    def test_a_unit_with_a_failure_wires_its_category_and_hint(self):
        unit = dataclasses.replace(_module_unit('alpha', 'type', UnitOutcome.RAN_RED), failure=_TYPE_FAILURE)

        assert unit.to_dict()['failure'] == {
            'category': 'type_error', 'cause_hint': '1 error, 0 warnings, 0 informations',
        }

    def test_a_module_leg_unit_carries_the_failure_it_is_given(self):
        assert module_leg_unit('scripts', 'type', 1, failure=_TYPE_FAILURE).failure == _TYPE_FAILURE


class TestWithoutLegs:
    def test_dropping_the_test_leg_keeps_lint_and_type(self):
        stripped = verify_evidence.without_legs(_ALPHA, {verify_evidence.Leg.TEST})

        assert stripped is not None
        assert (stripped.test_command, stripped.lint_command, stripped.type_check_command) == (
            None, _ALPHA.lint_command, _ALPHA.type_check_command,
        )

    def test_the_prefix_and_every_non_command_field_survive(self):
        module = dataclasses.replace(_ALPHA, verify_command_timeout_secs=77.0, verify_env={"K": "v"})

        stripped = verify_evidence.without_legs(module, {verify_evidence.Leg.LINT})

        assert stripped == dataclasses.replace(module, lint_command=None)

    def test_dropping_every_leg_with_a_command_is_none(self):
        module = dataclasses.replace(_ALPHA, type_check_command=None)

        assert verify_evidence.without_legs(module, {verify_evidence.Leg.TEST, verify_evidence.Leg.LINT}) is None

    def test_dropping_nothing_is_the_same_config(self):
        assert verify_evidence.without_legs(_ALPHA, ()) == _ALPHA


def _tally(**overrides: Any) -> verify_evidence.PerTestTally:
    fields: dict[str, Any] = {
        'cache_hit': 2, 'would_hit': 0, 'ran_green': 1, 'ran_red': 0,
        'hits': (
            verify_evidence.PerTestHit('alpha/tests/test_a.py::test_t1', 11),
            verify_evidence.PerTestHit('alpha/tests/test_a.py::test_t2', 12),
        ),
        'leaks': (),
    }
    return verify_evidence.PerTestTally(**{**fields, **overrides})


class TestPerTestTally:
    def test_a_module_unit_with_a_tally_round_trips_the_wire(self):
        unit = dataclasses.replace(_module_unit('alpha', 'test', UnitOutcome.RAN_GREEN), tests=_tally())

        wire = json.loads(json.dumps(unit.to_dict()))

        assert wire['tests'] == {
            'cache_hit': 2, 'would_hit': 0, 'ran_green': 1, 'ran_red': 0,
            'hits': [
                {'nodeid': 'alpha/tests/test_a.py::test_t1', 'evidence_event_id': 11},
                {'nodeid': 'alpha/tests/test_a.py::test_t2', 'evidence_event_id': 12},
            ],
            'leaks': [],
        }
        assert VerifyUnit.from_dict(wire) == unit
        assert verify_evidence.units_from_wire([wire]) == (unit,)

    def test_a_tally_round_trips_the_verify_result_codec(self):
        unit = dataclasses.replace(_module_unit('alpha', 'test', UnitOutcome.CACHE_HIT), tests=_tally())

        rebuilt = result_from_dict(json.loads(json.dumps(result_to_dict(_result(units=(unit,))))))

        assert rebuilt.units == (unit,)

    def test_a_unit_without_a_tally_has_no_tests_field(self):
        unit = _module_unit('alpha', 'test', UnitOutcome.RAN_GREEN)

        wire = unit.to_dict()

        assert 'tests' not in wire
        assert VerifyUnit.from_dict(wire).tests is None

    def test_a_tally_whose_hits_disagree_with_its_count_is_refused(self):
        with pytest.raises(ValueError, match=r'cache_hit=3.*hits=2|hits=2.*cache_hit=3'):
            _tally(cache_hit=3)

    def test_a_tally_with_more_leaks_than_reds_is_refused(self):
        leak = verify_evidence.PerTestHit('alpha/tests/test_a.py::test_t3', 13)

        with pytest.raises(ValueError, match=r'leaks=1.*ran_red=0|ran_red=0.*leaks=1'):
            _tally(leaks=(leak,))

    @pytest.mark.parametrize(('hit_count', 'replayed'), [(None, False), (0, False), (2, True)])
    def test_a_unit_is_replayed_through_its_tests_when_its_tally_lists_a_hit(self, hit_count, replayed):
        tests = None if hit_count is None else _tally(cache_hit=hit_count, hits=_tally().hits[:hit_count])
        unit = dataclasses.replace(_module_unit('alpha', 'test', UnitOutcome.RAN_GREEN), tests=tests)

        assert unit.replayed_through_tests is replayed


def _two_module_repo(root: Path) -> str:
    for module in ('alpha', 'beta'):
        (root / module).mkdir(parents=True)
        (root / module / 'core.py').write_text('x = 1\n')
    for argv in (
        ['git', 'init', '-q', '-b', 'main'],
        ['git', '-c', 'user.email=t@t', '-c', 'user.name=t', 'add', '-A'],
        ['git', '-c', 'user.email=t@t', '-c', 'user.name=t', 'commit', '-q', '-m', 'init'],
    ):
        subprocess.run(argv, cwd=root, check=True)
    return subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=root, check=True, capture_output=True, text=True,
    ).stdout.strip()


def _module(prefix: str, *, test: str = 'true') -> ModuleConfig:
    return ModuleConfig(prefix=prefix, test_command=test, lint_command='true', type_check_command='true')


def _unscoped_gate(*, broken: bool = False, failing: tuple[str, ...] = ()):
    async def _run_unscoped(*_args: Any, **_kwargs: Any) -> SimpleNamespace:
        return SimpleNamespace(
            broken=broken, failing_subprojects=list(failing), timed_out_subprojects=[],
        )
    return _run_unscoped


def _merge_pool(
    repo: Path, modules: list[ModuleConfig], store: EventStore, *, run_unscoped: Any,
) -> tuple[VerifyRunnerPool, OrchestratorConfig]:
    config = OrchestratorConfig(
        project_root=repo, merge_verify_workspace=True, merge_verify_breadth='full',
        verify_cold_preprovision_command='',
    )
    local = LocalRunner(
        merge_wt=repo, config=config, module_configs=modules, task_files=None,
        run_scoped=run_scoped_verification, run_unscoped=run_unscoped,
    )
    return VerifyRunnerPool([local], event_store=store, task_id='5651'), config


class TestMergeVerifyEventCarriesUnits:
    @pytest.mark.asyncio
    async def test_the_row_carries_every_unit_of_both_modules(self, tmp_path):
        repo = tmp_path / 'repo'
        merge_sha = _two_module_repo(repo)
        modules = [_module('alpha'), _module('beta', test='false')]
        store = EventStore(tmp_path / 'runs.db', run_id='r')
        pool, config = _merge_pool(repo, modules, store, run_unscoped=_unscoped_gate())

        result = await pool.dispatch(
            merge_sha, build_merge_verify_spec(config, modules, None),
            attempt=1, depth=2, speculative=True, chain_items=3, chain_build_ms=40,
        )

        (row,) = store.fetch_events_by_type(EventType.merge_verify)
        data = row['data']
        red_failure = {'failure': {'category': 'unknown_test_failure', 'cause_hint': ''}}
        assert sorted(data['units'], key=lambda unit: unit['unit']) == [
            {
                'unit': f'module:{module}:{leg}', 'tier': 'module', 'key': None,
                'outcome': 'ran_red' if (module, leg) == ('beta', 'test') else 'ran_green',
                'evidence_event_id': None, 'reason': None,
                **(red_failure if (module, leg) == ('beta', 'test') else {}),
            }
            for module in ('alpha', 'beta') for leg in ('lint', 'test', 'type')
        ]
        assert data['plan_hash'] is not None
        assert data['plan_hash'] == result.plan_hash
        assert data['cache_mode'] == 'off'
        assert isinstance(data['duration_ms'], int)
        assert {key: data[key] for key in (
            'runner', 'merge_sha', 'passed', 'attempt', 'depth', 'speculative',
            'chain_items', 'chain_build_ms', 'retry_scope', 'retry_subset_sizes',
        )} == {
            'runner': 'local', 'merge_sha': merge_sha, 'passed': False, 'attempt': 1,
            'depth': 2, 'speculative': True, 'chain_items': 3, 'chain_build_ms': 40,
            'retry_scope': None, 'retry_subset_sizes': None,
        }

    @pytest.mark.asyncio
    async def test_a_broken_unscoped_gate_keeps_the_scoped_plan_and_units(self, tmp_path):
        repo = tmp_path / 'repo'
        merge_sha = _two_module_repo(repo)
        modules = [_module('alpha'), _module('beta')]
        store = EventStore(tmp_path / 'runs.db', run_id='r')
        broken_gate = _unscoped_gate(broken=True, failing=('alpha',))
        pool, config = _merge_pool(repo, modules, store, run_unscoped=broken_gate)

        result = await pool.dispatch(merge_sha, build_merge_verify_spec(config, modules, None))

        assert result.category == UNSCOPED_TYPECHECK_FAILED_CATEGORY
        assert result.plan_hash is not None
        assert result.units is not None
        assert {unit.unit for unit in result.units} == {
            f'module:{module}:{leg}' for module in ('alpha', 'beta') for leg in ('test', 'lint', 'type')
        }
        assert {unit.outcome for unit in result.units} == {UnitOutcome.RAN_GREEN}


class TestRunKey:
    def test_the_event_slice_carries_the_run_key(self):
        assert verify_evidence.verify_event_fields(_result(run_key='k1'))['run_key'] == 'k1'
        assert verify_evidence.verify_event_fields(_result())['run_key'] is None

    def test_without_a_verdict_the_run_key_is_none(self):
        assert verify_evidence.verify_event_fields(None)['run_key'] is None

    def test_the_workflow_verify_row_carries_the_run_key(self):
        data = verify_evidence.workflow_verify_event_data(
            True, tip_sha='a' * 40, base_sha=None, branch='task/t1',
            result=_result(run_key='k1'), site=verify_evidence.VerifySite.IMPLEMENT, runner='local',
        )
        assert data['run_key'] == 'k1'

    def test_the_run_key_stays_off_the_remote_wire(self):
        wire = result_to_dict(_result(run_key='k1'))
        assert 'run_key' not in wire
        assert result_from_dict(wire).run_key is None

    def test_results_differing_only_in_run_key_compare_equal(self):
        assert _result(run_key='k1') == _result(run_key='k2')

    @pytest.mark.asyncio
    async def test_a_broken_unscoped_gate_keeps_the_scoped_run_key(self, tmp_path):
        config = OrchestratorConfig(
            project_root=tmp_path, merge_verify_breadth='full', verify_cold_preprovision_command='',
        )
        modules = [_module('alpha')]

        async def run_scoped(*_args: Any, **_kwargs: Any) -> VerifyResult:
            return _result(run_key='k1')

        runner = LocalRunner(
            tmp_path, config, modules, None,
            run_scoped=run_scoped, run_unscoped=_unscoped_gate(broken=True, failing=('alpha',)),
        )

        result = await runner.run_merge_verify('a' * 40, build_merge_verify_spec(config, modules, None))

        assert result.category == UNSCOPED_TYPECHECK_FAILED_CATEGORY
        assert result.run_key == 'k1'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('broken_gate', [False, True], ids=['clean_gate', 'broken_gate'])
    async def test_the_merge_verify_row_carries_the_local_verdicts_run_key(self, tmp_path, broken_gate):
        config = OrchestratorConfig(
            project_root=tmp_path, merge_verify_breadth='full', verify_cold_preprovision_command='',
        )
        modules = [_module('alpha')]
        store = EventStore(tmp_path / 'runs.db', run_id='r')

        async def run_scoped(*_args: Any, **_kwargs: Any) -> VerifyResult:
            return _result(run_key='k1')

        local = LocalRunner(
            tmp_path, config, modules, None, run_scoped=run_scoped,
            run_unscoped=_unscoped_gate(broken=broken_gate, failing=('alpha',) if broken_gate else ()),
        )
        pool = VerifyRunnerPool([local], event_store=store, task_id='12332')

        result = await pool.dispatch('a' * 40, build_merge_verify_spec(config, modules, None))

        (row,) = store.fetch_events_by_type(EventType.merge_verify)
        assert (row['data']['run_key'], result.run_key) == ('k1', 'k1')


class TestAggregatedUnits:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(('beta_units', 'expected'), [
        pytest.param(None, None, id='one-unrecorded-module-leaves-the-aggregate-unrecorded'),
        pytest.param((), (module_leg_unit('alpha', 'test', 0),), id='recorded-modules-concatenate'),
    ])
    async def test_a_module_verdict_without_units_fails_closed(
        self, tmp_path, monkeypatch, beta_units, expected,
    ):
        repo = tmp_path / 'repo'
        _two_module_repo(repo)
        by_module = {
            'alpha': _result(units=(module_leg_unit('alpha', 'test', 0),)),
            'beta': _result(units=beta_units),
        }

        async def _module_verdict(
            _worktree: Path, _config: OrchestratorConfig, module: ModuleConfig, **_kwargs: Any,
        ) -> VerifyResult:
            return by_module[module.prefix]

        monkeypatch.setattr('orchestrator.verify.run_verification', _module_verdict)

        result = await run_scoped_verification(
            repo, OrchestratorConfig(), [_module('alpha'), _module('beta')],
            task_files=['alpha/core.py', 'beta/core.py'], role='task',
        )

        assert result.units == expected


@pytest.fixture
def config(tmp_path: Path) -> OrchestratorConfig:
    return task_scene_config(tmp_path)


@pytest.fixture
def git_ops(config: OrchestratorConfig) -> GitOps:
    return GitOps(config.git, config.project_root)


def _admission_leg(*, waited_secs: float, flock_wait_secs: float) -> AdmissionLeg:
    return AdmissionLeg(
        plan_id='p', module='alpha', scope_kind='full_suite', order='arrival',
        arrived_at='2026-10-26T00:00:00+00:00', granted_at='2026-10-26T00:00:03+00:00',
        waited_secs=waited_secs, depth_at_arrival=1, slot_held=True,
        flock_wait_secs=flock_wait_secs, held_secs=9.0, rc=0, timed_out=False,
    )


def _selection_dict(result: VerifyResult) -> dict[str, Any]:
    selection = result.task_selection
    assert selection is not None
    return selection.to_dict()


def _workflow_verify_rows(store: EventStore) -> list[dict[str, Any]]:
    return [row['data'] for row in store.fetch_events_by_type(EventType.workflow_verify)]


class TestImplementSiteWorkflowVerify:
    @pytest.mark.asyncio
    async def test_the_review_edge_row_carries_the_passing_verdict(
        self, config, git_ops, tmp_path, monkeypatch,
    ):
        store = EventStore(tmp_path / 'events.db', run_id='r')
        workflow = await task_workflow(config, git_ops, store, monkeypatch)
        plan = _alpha_plan().to_dict()
        failing = _result(
            passed=False, summary='tests failed', duration_secs=1.0,
            units=(module_leg_unit('alpha', 'test', 1),),
        )
        passing = _result(
            plan=plan, duration_secs=12.5, run_key='k-implement',
            units=(module_leg_unit('alpha', 'test', 0), module_leg_unit('alpha', 'lint', 0)),
            admission_legs=(_admission_leg(waited_secs=3.0, flock_wait_secs=1.5),),
        )
        monkeypatch.setattr(
            'orchestrator.workflow.run_scoped_verification', AsyncMock(side_effect=[failing, passing]),
        )
        monkeypatch.setattr(workflow, '_review', AsyncMock(return_value=ReviewAggregation(
            has_blocking_issues=False, blocking_issues=[], suggestions=[], reviews={'analyst': {}},
        )))

        assert await workflow._execute_verify_review_loop() == WorkflowOutcome.DONE

        assert workflow.worktree is not None
        assert _workflow_verify_rows(store) == [{
            'passed': True,
            'tip_sha': scene_git(workflow.worktree, 'rev-parse', 'HEAD'),
            'tip_sha_unresolved': False,
            'tip_sha_unresolved_reason': None,
            'base_sha': scene_git(config.project_root, 'rev-parse', 'main'),
            'branch': f'task/{SCENE_TASK_ID}',
            'duration_ms': 12500,
            'slot_wait_secs': 4.5,
            'site': 'implement',
            'runner': 'local',
            'selection': _selection_dict(passing),
            'plan_hash': verify_evidence.plan_hash(plan),
            'cache_mode': 'off',
            'units': [unit.to_dict() for unit in passing.units or ()],
            'run_key': 'k-implement',
        }]


class TestPreMergeSiteWorkflowVerify:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(('passed', 'timed_out'), [(True, False), (False, False), (False, True)])
    async def test_each_post_rebase_reverify_leaves_one_row(
        self, config, git_ops, tmp_path, monkeypatch, passed, timed_out,
    ):
        config.pre_merge_reverify = True
        store = EventStore(tmp_path / 'events.db', run_id='r')
        workflow = await forked_task_workflow(config, git_ops, store, monkeypatch)
        plan = _alpha_plan().to_dict()
        verdict = _result(
            passed=passed, timed_out=timed_out, summary='' if passed else 'tests failed',
            plan=plan, duration_secs=7.0, units=(module_leg_unit('alpha', 'test', 0 if passed else 1),),
        )
        monkeypatch.setattr(
            'orchestrator.workflow.run_scoped_verification', AsyncMock(return_value=verdict),
        )

        assert await workflow._rebase_before_enqueue() is passed

        assert workflow.worktree is not None
        tip = scene_git(workflow.worktree, 'rev-parse', 'HEAD')
        main_tip = scene_git(config.project_root, 'rev-parse', 'main')
        assert scene_git(config.project_root, 'merge-base', 'main', tip) == main_tip
        assert _workflow_verify_rows(store) == [{
            'passed': passed,
            'tip_sha': tip,
            'tip_sha_unresolved': False,
            'tip_sha_unresolved_reason': None,
            'base_sha': main_tip,
            'branch': f'task/{SCENE_TASK_ID}',
            'duration_ms': 7000,
            'slot_wait_secs': None,
            'site': 'pre_merge',
            'runner': 'local',
            'selection': _selection_dict(verdict),
            'plan_hash': verify_evidence.plan_hash(plan),
            'cache_mode': 'off',
            'units': [unit.to_dict() for unit in verdict.units or ()],
            'run_key': None,
        }]
        wastes = [row['data'] for row in store.fetch_events_by_type(EventType.waste_detected)]
        expect_waste = not passed and not timed_out
        assert [w['waste_type'] for w in wastes] == (['post_rebase_verify_fail'] if expect_waste else [])

    @pytest.mark.asyncio
    async def test_without_the_rollback_switch_no_reverify_runs_and_no_row_is_left(
        self, config, git_ops, tmp_path, monkeypatch,
    ):
        assert config.pre_merge_reverify is False
        store = EventStore(tmp_path / 'events.db', run_id='r')
        workflow = await forked_task_workflow(config, git_ops, store, monkeypatch)
        verify = AsyncMock(return_value=_result())
        monkeypatch.setattr('orchestrator.workflow.run_scoped_verification', verify)

        assert await workflow._rebase_before_enqueue() is True

        verify.assert_not_awaited()
        assert _workflow_verify_rows(store) == []


_NARROWED = ModuleConfig(prefix='alpha', test_command='uv run --project alpha pytest alpha/tests')
_SIBLING = ModuleConfig(prefix='beta', test_command='uv run --project beta pytest beta/tests')
_REPLAYED = ModuleConfig(prefix='gamma', test_command='uv run --project gamma pytest gamma/tests')
_TOUCHED_TEST = 'alpha/tests/test_core.py'
_GUARD_MEMBER = 'alpha/tests/test_guard.py'
_NARROWED_OUT = 'alpha/tests/test_other.py'
_SELECTION_TREE = {
    _GUARD_MEMBER: 'import pytest\npytestmark = pytest.mark.whole_tree_guard\n\n\ndef test_tree():\n    pass\n',
    _NARROWED_OUT: 'def test_other():\n    pass\n',
    _TOUCHED_TEST: 'def test_core():\n    pass\n',
}


def _selection_result(**overrides: Any) -> VerifyResult:
    plan = derive_verify_plan(
        [_ALPHA_SOURCE, _TOUCHED_TEST, 'gamma/tests/test_g.py'], [_NARROWED, _SIBLING, _REPLAYED], None,
        _SELECTION_TREE.get, role='task',
        list_py_under=lambda path: sorted(_SELECTION_TREE) if path == 'alpha/tests' else [],
    )
    units = (
        module_leg_unit('alpha', 'test', 0),
        VerifyUnit(
            unit=verify_evidence.module_leg_name('gamma', 'test'), tier=UnitTier.MODULE, key='k',
            outcome=UnitOutcome.CACHE_HIT, evidence_event_id=41,
        ),
    )
    return _result(**{'plan': plan.to_dict(), 'units': units, 'duration_secs': 3.0, **overrides})


def _row(result: VerifyResult | None, site: verify_evidence.VerifySite) -> dict[str, Any]:
    return verify_evidence.workflow_verify_event_data(
        True, tip_sha='cafef00d', base_sha='deadbeef', branch='task/8403', result=result, site=site, runner='local',
    )


class TestWorkflowVerifySelection:
    @pytest.mark.parametrize('site', [verify_evidence.VerifySite.IMPLEMENT, verify_evidence.VerifySite.PRE_MERGE])
    def test_the_row_carries_the_task_selection_record(self, site):
        result = _selection_result()

        data = _row(result, site)

        expected = task_selection_record(result.plan, result.units, FLOOR_SELECTOR)
        assert expected is not None
        assert data['selection'] == expected.to_dict()

    @pytest.mark.parametrize(('path', 'expected'), [
        (_TOUCHED_TEST, FileSelection(True, SelectionReason.TOUCHED_KEPT, None)),
        (_GUARD_MEMBER, FileSelection(True, SelectionReason.REPO_WIDE_KEPT, None)),
        (_NARROWED_OUT, FileSelection(False, SelectionReason.NARROWED_OUT, None)),
        ('beta/tests/test_b.py', FileSelection(False, SelectionReason.POLICY_LEG_NOT_RUN, None)),
        ('gamma/tests/test_g.py', FileSelection(False, SelectionReason.CACHED, None)),
    ])
    def test_the_row_decodes_per_file(self, path, expected):
        data = _row(_selection_result(), verify_evidence.VerifySite.IMPLEMENT)

        assert selection_of(TaskSelectionRecord.from_dict(data['selection']), path) == expected

    def test_a_vouch_without_a_verdict_carries_a_null_selection(self):
        data = _row(None, verify_evidence.VerifySite.MCP_MERGE_REQUEST)

        assert 'selection' in data
        assert data['selection'] is None

    def test_a_verdict_without_a_plan_carries_a_null_selection(self):
        data = _row(_selection_result(plan=None), verify_evidence.VerifySite.IMPLEMENT)

        assert 'selection' in data
        assert data['selection'] is None

    def test_the_row_is_json_native(self):
        data = _row(_selection_result(), verify_evidence.VerifySite.IMPLEMENT)

        assert json.loads(json.dumps(data)) == data

    def test_the_slice_shared_with_merge_verify_carries_no_selection(self):
        assert 'selection' not in verify_evidence.verify_event_fields(_selection_result())
