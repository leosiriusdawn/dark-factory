"""Subtracting a known red where the worktree is: the runner, the spec, the remote entry, the row (task 12439).

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13 (K4, K5). A LocalRunner handed a
WireCover subtracts on its red branch before the flake gate; a pass over a known red skips that gate
and still runs the unscoped type-check.
"""
from __future__ import annotations

import dataclasses
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from _merge_test_schedule_fixtures import SchedRepo
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT

from orchestrator import verify, verify_runner
from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.flake_ledger import FlakeVerdict
from orchestrator.known_red_wire import CoveredCheck, WireCover
from orchestrator.verify import VerifyResult
from orchestrator.verify_breadth import Breadth
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name
from orchestrator.verify_runner import (
    LocalRunner,
    MergeVerifySpec,
    VerifyRunnerPool,
    build_merge_verify_spec,
    spec_from_json,
    spec_to_json,
)

_FILES = {
    'alpha/core.py': 'x = 1\n',
    'alpha/tests/test_t.py': 'def test_t(): pass\n',
    'alpha/tests/test_v.py': 'def test_v(): pass\n',
}
MODULE = 'alpha'
T_ID = 'tests/test_t.py::test_t'
V_ID = 'tests/test_v.py::test_v'
T = CoveredCheck(module=MODULE, test_id=T_ID, file='alpha/tests/test_t.py')
ROOT = 'b' * 40
COVER = WireCover(root_sha=ROOT, checks=(T,))

WORKER_DEATH_OUTPUT = (
    '[gw0] node down: Not properly terminated\n'
    'worker gw0 crashed and worker restarting disabled\n'
    "FAILED tests/test_t.py::test_t - worker 'gw0' crashed while running 'tests/test_t.py::test_t'\n"
)


def _modules() -> list[ModuleConfig]:
    return [ModuleConfig(prefix=MODULE, test_command='true', lint_command='true', type_check_command='true')]


def _config(root) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=root, merge_verify_workspace=True, merge_verify_breadth='full',
        verify_cold_preprovision_command='',
    )


def _red(*test_ids: str, **overrides) -> VerifyResult:
    fields = {
        'passed': False,
        'test_output': ''.join(f'FAILED {test_id} - AssertionError\n' for test_id in test_ids),
        'lint_output': '', 'type_output': '', 'summary': 'red', 'category': 'test',
        'failing_test_ids': list(test_ids),
        'failing_test_ids_by_module': {MODULE: list(test_ids)},
        'failing_leg_categories': ['test_failure'],
        'incomplete_causes': [],
        'units': (VerifyUnit(module_leg_name(MODULE, Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
    }
    fields.update(overrides)
    return VerifyResult(**fields)


class _Scoped:
    def __init__(self, result: VerifyResult) -> None:
        self.result = result

    async def __call__(self, *_args, **_kwargs) -> VerifyResult:
        return self.result


class _Unscoped:
    def __init__(self) -> None:
        self.calls = 0

    async def __call__(self, *_args, **_kwargs) -> SimpleNamespace:
        self.calls += 1
        return SimpleNamespace(broken=False, failing_subprojects=[], timed_out_subprojects=[])


class _FlakeGate:
    """A stand-in for verify.apply_merge_flake_suppression that records what it judged and confirms nothing."""

    def __init__(self) -> None:
        self.judged: list[VerifyResult] = []

    async def __call__(self, failing_result: VerifyResult, **_kwargs) -> VerifyResult:
        self.judged.append(failing_result)
        return failing_result


@pytest.fixture
def flake_gate(monkeypatch) -> _FlakeGate:
    gate = _FlakeGate()
    monkeypatch.setattr(verify, 'apply_merge_flake_suppression', gate)
    return gate


def _runner(tmp_path, scoped: VerifyResult, unscoped: _Unscoped, known_red: WireCover | None) -> LocalRunner:
    return LocalRunner(
        tmp_path, _config(tmp_path), _modules(), None,
        run_scoped=_Scoped(scoped), run_unscoped=unscoped, known_red=known_red,
    )


def _spec(tmp_path) -> MergeVerifySpec:
    return build_merge_verify_spec(_config(tmp_path), _modules(), None)


@pytest.mark.asyncio
class TestLocalRunner:
    async def test_a_red_only_on_a_known_red_passes_over_it_into_the_type_check(self, tmp_path, flake_gate):
        unscoped = _Unscoped()

        result = await _runner(tmp_path, _red(T_ID), unscoped, COVER).run_merge_verify('c' * 40, _spec(tmp_path))

        assert result.passed
        assert result.over_known_red == (T,)
        assert result.breadth is Breadth.WHOLE_TREE
        assert not result.is_whole_tree_evidence
        assert result.ran_a_suite
        assert unscoped.calls == 1
        assert flake_gate.judged == []
        assert result.flake_suppression is None

    async def test_a_red_on_a_known_red_and_another_test_reruns_only_the_other(self, tmp_path):
        unscoped = _Unscoped()

        result = await _runner(tmp_path, _red(T_ID, V_ID), unscoped, COVER).run_merge_verify('c' * 40, _spec(tmp_path))

        assert not result.passed
        assert result.failing_test_ids == [V_ID]
        assert result.over_known_red == (T,)
        assert result.flake_suppression is not None
        assert result.flake_suppression.test_ids == (V_ID,)
        assert unscoped.calls == 0

    async def test_scenario_45_a_worker_death_red_is_returned_unchanged(self, tmp_path, flake_gate):
        red = _red(T_ID, test_output=WORKER_DEATH_OUTPUT)

        result = await _runner(tmp_path, red, _Unscoped(), COVER).run_merge_verify('c' * 40, _spec(tmp_path))

        assert not result.passed
        assert result.failing_test_ids == [T_ID]
        assert result.over_known_red == ()

    async def test_no_cover_is_byte_identical_to_today(self, tmp_path, flake_gate):
        red = _red(T_ID)

        result = await _runner(tmp_path, red, _Unscoped(), None).run_merge_verify('c' * 40, _spec(tmp_path))

        # Equal, not identical: the local runner stamps its host on a copy (task 10240).
        assert result == red
        assert result.over_known_red == ()
        assert [judged.failing_test_ids for judged in flake_gate.judged] == [[T_ID]]


class TestSpecCarriesTheCover:
    def test_round_trips_as_a_wire_cover(self, tmp_path):
        spec = dataclasses.replace(_spec(tmp_path), known_red=COVER)

        restored = spec_from_json(spec_to_json(spec))

        assert isinstance(restored.known_red, WireCover)
        assert restored.known_red == COVER

    def test_a_spec_without_a_cover_leaves_the_key_out(self, tmp_path):
        spec = _spec(tmp_path)

        assert spec.known_red is None
        assert 'known_red' not in spec.to_dict()
        assert MergeVerifySpec.from_dict(spec.to_dict()).known_red is None


@pytest.mark.medium
@pytest.mark.asyncio
async def test_the_remote_entry_hands_the_spec_cover_to_its_local_runner(tmp_path, flake_gate):
    repo = SchedRepo.init(tmp_path / 'repo', _FILES)
    spec = dataclasses.replace(build_merge_verify_spec(_config(repo.root), _modules(), None), known_red=COVER)

    result = await verify_runner.run_merge_verify_on_worktree(
        repo.root, _config(repo.root), spec, merge_sha=repo.head(),
        run_scoped=_Scoped(_red(T_ID)), run_unscoped=_Unscoped(),
    )

    assert result.passed
    assert result.over_known_red == (T,)


@pytest.mark.medium
@pytest.mark.asyncio
async def test_the_merge_verify_row_carries_breadth_and_the_bounded_cover(tmp_path, flake_gate):
    repo = SchedRepo.init(tmp_path / 'repo', _FILES)
    store = EventStore(tmp_path / 'runs.db', run_id='r')
    config = _config(repo.root)
    local = LocalRunner(
        repo.root, config, _modules(), None,
        run_scoped=_Scoped(_red(T_ID)), run_unscoped=_Unscoped(), known_red=COVER,
    )
    pool = VerifyRunnerPool([local], event_store=store, task_id='12439')

    await pool.dispatch(repo.head(), build_merge_verify_spec(config, _modules(), None))

    (row,) = store.fetch_events_by_type(EventType.merge_verify)
    assert row['data']['passed'] is True
    assert row['data']['breadth'] == 'whole_tree'
    assert row['data']['over_known_red'] == json.loads(json.dumps(
        {'checks': [{'file': T.file, 'test_id': T.test_id}], 'overflow': 0},
    ))


def _real_pytest_config(worktree: Path) -> OrchestratorConfig:
    """The merge gate's own path over a real bare ``pytest``, as test_merge_gate_rerun_end_to_end.py builds it."""
    return OrchestratorConfig(
        project_root=worktree,
        max_concurrent_tasks=1,
        git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
        merge_verify_breadth='full',
        verify_admission_enabled=False,
        verify_cold_preprovision_command='',
        verify_env={'PATH': f'{Path(sys.executable).parent}{os.pathsep}{os.environ["PATH"]}'},
    )


def _pkg_module() -> ModuleConfig:
    return ModuleConfig(prefix='pkg', test_command='pytest', lint_command=None, type_check_command=None)


@pytest.mark.large
@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
@pytest.mark.asyncio
async def test_a_junit_spelled_red_on_a_known_red_and_a_flake_lands_through_the_real_flake_gate(tmp_path):
    (tmp_path / 'pkg' / 'tests').mkdir(parents=True)
    (tmp_path / 'pkg' / 'tests' / 'test_t.py').write_text('def test_t():\n    assert False\n')
    (tmp_path / 'pkg' / 'tests' / 'test_v.py').write_text('def test_v():\n    assert True\n')
    printed = ('tests/test_t.py::test_t', 'tests/test_v.py::test_v')
    junit = ['tests.test_t::test_t', 'tests.test_v::test_v']
    scoped = VerifyResult(
        passed=False,
        test_output=''.join(f'FAILED {node_id} - AssertionError\n' for node_id in printed),
        lint_output='', type_output='', summary='red', category='test',
        failing_test_ids=list(junit), failing_test_ids_by_module={'pkg': list(junit)},
        failing_leg_categories=['test_failure'], incomplete_causes=[],
        units=(VerifyUnit(module_leg_name('pkg', Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
    )
    known_t = CoveredCheck('pkg', 'tests/test_t.py::test_t', 'pkg/tests/test_t.py')
    config = _real_pytest_config(tmp_path)
    unscoped = _Unscoped()
    runner = LocalRunner(
        tmp_path, config, [_pkg_module()], None,
        run_scoped=_Scoped(scoped), run_unscoped=unscoped, known_red=WireCover(ROOT, (known_t,)),
    )

    result = await runner.run_merge_verify('c' * 40, build_merge_verify_spec(config, [_pkg_module()], None))

    assert result.passed, (result.summary, result.flake_suppression)
    assert result.category == 'merge_flake_suppressed'
    assert result.flake_suppression is not None
    assert result.flake_suppression.verdict is FlakeVerdict.passes_in_isolation
    assert result.flake_suppression.test_ids == ('tests/test_v.py::test_v',)
    assert result.over_known_red == (known_t,)
    assert unscoped.calls == 1
