"""The verify-result cache's integration gate: plans/verify-result-cache-prd.md
§ Boundary-test sketch, as amended by A4-A6, run end-to-end on one fixture
workspace through the real entry points. Each test is one row of that sketch,
named ``test_row_<N>_<scenario>``."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from _verify_cache_fixtures import LOG_MODES, module_units, row_units, units_by_id
from _verify_cache_gate_fixture import KEYED_MODULES, KEYED_UNITS, NEVER_MODULE, GateWorkspace

from orchestrator import verify_plan
from orchestrator.verify import VerifyResult
from orchestrator.verify_cache import keys
from orchestrator.verify_evidence import Leg, UnitOutcome
from orchestrator.verify_plan import PlannedRun, ScopeKind

pytestmark = [pytest.mark.medium, pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)]

_NEVER_UNITS = frozenset(module_units(NEVER_MODULE))
_ALL_LEGS = {'test', 'lint', 'type'}
_PYRIGHT_INPUT = 'toolchain.tool.pyright@package-lock.json'


def _key_inputs(result: VerifyResult) -> dict[str, dict[str, str]]:
    """The inputs of every keyed unit *result* settled, by unit id."""
    assert result.cache_record is not None
    return {unit.unit.unit: dict(unit.key.inputs) for unit in result.cache_record.units if unit.key is not None}


def _test_scope(result: VerifyResult, module: str) -> ScopeKind:
    """How *result*'s plan scoped *module*'s test leg, read off the plan the result carries."""
    assert result.plan is not None
    runs = (PlannedRun(run['module_prefix'], None, ScopeKind(run['scope_kind']), run['reason'])
            for run in result.plan['runs'])
    (scope,) = (run.scope_kind for run in runs
                if run.module_prefix == module and verify_plan.planned_run_leg(run) is Leg.TEST)
    return scope


def _moved_inputs(before: dict[str, str], after: dict[str, str]) -> set[str]:
    return {name for name in before.keys() | after.keys() if before.get(name) != after.get(name)}


def _every_keyed_unit_ran(gate: GateWorkspace, result: VerifyResult) -> None:
    assert result.passed, result.summary
    units = units_by_id(result)
    assert {units[unit_id].outcome for unit_id in KEYED_UNITS} == {UnitOutcome.RAN_GREEN}
    for module in KEYED_MODULES:
        assert gate.ran_legs(module) == _ALL_LEGS, module


@pytest_asyncio.fixture
async def gate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> GateWorkspace:
    return await GateWorkspace.build(tmp_path, monkeypatch)


@pytest.mark.asyncio
async def test_row_1_first_gate_records(gate):
    result = await gate.merge()

    assert result.passed, result.summary
    units = units_by_id(result)
    assert {units[unit_id].outcome for unit_id in KEYED_UNITS | _NEVER_UNITS} == {UnitOutcome.RAN_GREEN}
    for module in (*KEYED_MODULES, NEVER_MODULE):
        assert gate.ran_legs(module) == _ALL_LEGS, module
    assert set(await gate.entries(result)) == KEYED_UNITS
    live = await gate.registry.candidates(sorted(KEYED_UNITS), per_unit=16)
    assert sorted(candidate.unit_id for candidate in live) == sorted(KEYED_UNITS)
    assert await gate.registry.candidates([*sorted(_NEVER_UNITS), keys.TREE_UNIT_ID], per_unit=16) == ()
    (row,) = gate.events()
    assert set(row_units(row)) == set(units) >= KEYED_UNITS | _NEVER_UNITS


@pytest.mark.asyncio
async def test_row_2_disjoint_change_replays(gate):
    first, first_cpu = await gate.merge_on_own_time()
    assert first.passed, first.summary
    (first_row,) = gate.events()
    gate.commit('beta/src/beta/__init__.py', 'B = 2\n')

    second, second_cpu = await gate.merge_on_own_time()

    assert second.passed, second.summary
    units = units_by_id(second)
    for unit_id in module_units('alpha'):
        assert units[unit_id].outcome is UnitOutcome.CACHE_HIT
        assert units[unit_id].evidence_event_id == first_row['id']
    assert not gate.ran_legs('alpha')
    assert {units[unit_id].outcome for unit_id in module_units('beta')} == {UnitOutcome.RAN_GREEN}
    assert gate.ran_legs('beta') == _ALL_LEGS
    assert second_cpu < first_cpu


@pytest.mark.asyncio
async def test_row_3_dep_change_misses(gate):
    await gate.recorded_gate()
    gate.commit('alpha/src/alpha/a.py', 'def f():\n    return 1  # edited\n')

    result = await gate.merge()

    _every_keyed_unit_ran(gate, result)


@pytest.mark.asyncio
async def test_row_4_root_input_change_misses_all(gate):
    first = await gate.recorded_gate()
    gate.touch_uv_lock()

    result = await gate.merge()

    _every_keyed_unit_ran(gate, result)
    before, after = _key_inputs(first), _key_inputs(result)
    for unit_id in KEYED_UNITS:
        assert before[unit_id]['root:uv.lock'] != after[unit_id]['root:uv.lock']
        assert {name: value for name, value in before[unit_id].items() if name.startswith('toolchain.tool.')} == {
            name: value for name, value in after[unit_id].items() if name.startswith('toolchain.tool.')
        }


@pytest.mark.asyncio
async def test_row_5_toolchain_change_misses_all(gate):
    await gate.recorded_gate()
    gate.bump_pyright('1.1.401')

    bumped = await gate.merge()

    _every_keyed_unit_ran(gate, bumped)
    assert {inputs[_PYRIGHT_INPUT] for inputs in _key_inputs(bumped).values()} == {'1.1.401'}


@pytest.mark.asyncio
async def test_row_5_an_interpreter_change_alone_misses_all(gate):
    first = await gate.recorded_gate()
    gate.repin('3.13.10.final.0')

    result = await gate.merge()

    _every_keyed_unit_ran(gate, result)
    before, after = _key_inputs(first), _key_inputs(result)
    for unit_id in KEYED_UNITS:
        assert _moved_inputs(before[unit_id], after[unit_id]) == {'toolchain.interpreter'}, unit_id


_ALPHA_TEST = 'module:alpha:test'
_ALPHA_LINT = 'module:alpha:lint'


@pytest.mark.asyncio
async def test_row_6_spec_hash_separates_roles(gate):
    scoped = await gate.task(['alpha/tests/test_alpha.py'])
    assert _test_scope(scoped, 'alpha') is ScopeKind.FILE_SCOPED
    assert {_ALPHA_TEST, _ALPHA_LINT} <= set(await gate.record(scoped))

    merge = await gate.merge()

    assert merge.passed, merge.summary
    assert units_by_id(merge)[_ALPHA_TEST].outcome is UnitOutcome.RAN_GREEN
    assert 'test' in gate.ran_legs('alpha')

    full = await gate.task(['alpha/tests/conftest.py'])

    assert full.passed, full.summary
    assert _test_scope(full, 'alpha') is ScopeKind.FULL_SUITE
    units = units_by_id(full)
    assert {units[unit_id].outcome for unit_id in (_ALPHA_TEST, _ALPHA_LINT)} == {UnitOutcome.RAN_GREEN}
    assert {'test', 'lint'} <= gate.ran_legs('alpha')
    assert _moved_inputs(_key_inputs(scoped)[_ALPHA_LINT], _key_inputs(full)[_ALPHA_LINT]) == {'spec'}


@pytest.mark.asyncio
async def test_row_9_log_mode_runs_anyway(gate):
    recorded = await gate.entries(await gate.recorded_gate())
    gate.commit('beta/src/beta/__init__.py', 'B = 2\n')

    result = await gate.merge(LOG_MODES)

    assert result.passed, result.summary
    units = units_by_id(result)
    for unit_id in module_units('alpha'):
        assert units[unit_id].outcome is UnitOutcome.WOULD_HIT
        assert units[unit_id].evidence_event_id == recorded[unit_id].evidence_event_id
    assert gate.ran_legs('alpha') == _ALL_LEGS


@pytest.mark.asyncio
async def test_row_9_a_log_mode_verdict_comes_from_the_run_not_the_entry(gate):
    await gate.recorded_gate()
    gate.flag('alpha', 'red')

    result = await gate.merge(LOG_MODES)

    assert not result.passed
    assert units_by_id(result)[_ALPHA_TEST].outcome is UnitOutcome.RAN_RED


@pytest.mark.asyncio
async def test_row_10_registry_unavailable(gate):
    await gate.recorded_gate()

    with gate.locked_registry() as locked:
        result = await gate.merge_unrecorded(locked)

    assert result.passed, result.summary
    units = units_by_id(result)
    for unit_id in KEYED_UNITS:
        assert units[unit_id].outcome is UnitOutcome.UNAVAILABLE
        assert 'locked' in (units[unit_id].reason or ''), units[unit_id].reason
    for module in (*KEYED_MODULES, NEVER_MODULE):
        assert gate.ran_legs(module) == _ALL_LEGS, module


@pytest.mark.asyncio
async def test_row_11_guard_module_never_hits(gate):
    never_recorded = [*sorted(_NEVER_UNITS), keys.TREE_UNIT_ID]
    for gate_number in (1, 2):
        result = await gate.merge()

        assert result.passed, result.summary
        units = units_by_id(result)
        assert {units[unit_id].outcome for unit_id in _NEVER_UNITS} == {UnitOutcome.RAN_GREEN}, gate_number
        assert gate.ran_legs(NEVER_MODULE) == _ALL_LEGS, gate_number
        assert await gate.registry.candidates(never_recorded, per_unit=16) == (), gate_number
    assert {units[unit_id].outcome for unit_id in KEYED_UNITS} == {UnitOutcome.CACHE_HIT}


@pytest.mark.asyncio
async def test_row_19_kill_switch_honoured_everywhere(gate):
    task_files = ['alpha/tests/test_alpha.py', 'beta/tests/test_beta.py']
    task_recorded = await gate.record(await gate.task(task_files))
    assert set(task_recorded) >= KEYED_UNITS
    await gate.recorded_gate()
    gate.commit('plans/x.yaml', 'x: 2\n')
    await gate.disable(datetime.now(UTC) + timedelta(days=1), 'two attributable leaks')

    task = await gate.task(task_files)
    task_ran = {module: gate.ran_legs(module) for module in KEYED_MODULES}
    merge = await gate.merge()
    merge_ran = {module: gate.ran_legs(module) for module in KEYED_MODULES}

    assert task.passed and merge.passed, (task.summary, merge.summary)
    assert task_ran == merge_ran == dict.fromkeys(KEYED_MODULES, _ALL_LEGS)
    for result in (task, merge):
        units = units_by_id(result)
        for unit_id in KEYED_UNITS:
            assert units[unit_id].outcome is not UnitOutcome.CACHE_HIT, unit_id
            assert 'verify cache disabled until' in (units[unit_id].reason or ''), units[unit_id].reason


@pytest.mark.asyncio
async def test_row_7_flake_suppressed_green_not_recorded(gate):
    gate.arm_flaky()

    result = await gate.merge()

    assert result.passed, result.summary
    assert result.flake_suppression is not None
    assert await gate.registry.candidates([*sorted(KEYED_UNITS), keys.TREE_UNIT_ID], per_unit=16) == ()


@pytest.mark.asyncio
async def test_row_8_truncated_session_not_recorded(gate):
    gate.arm_truncation()

    result = await gate.merge_unrecorded(gate.access())
    outcome = await gate.record_outcome(result)

    assert result.passed, result.summary
    recorded = {entry.unit_id for entry in outcome.recorded}
    assert _ALPHA_TEST not in recorded
    assert await gate.registry.candidates([_ALPHA_TEST], per_unit=16) == ()
    assert set(module_units('beta')) <= recorded
    assert _ALPHA_TEST in outcome.reason and 'collected' in outcome.reason, outcome.reason


_ALPHA_C = 'alpha/src/alpha/c.py'


@pytest.mark.asyncio
async def test_row_15_covered_file_change_reruns_only_dependents(gate):
    await gate.record_tests()
    await gate.recorded_gate()
    (recording_row,) = gate.events()
    gate.commit('alpha/src/alpha/b.py', 'def g():\n    return 2  # edited\n')

    result = await gate.merge()

    assert result.passed, result.summary
    assert 't2' in gate.ran_tests('alpha')
    assert 't1' not in gate.ran_tests('alpha')
    assert gate.hits(result, 'alpha')['t1'] == recording_row['id']


@pytest.mark.asyncio
async def test_row_16_observed_repo_read_keyed(gate):
    await gate.record_tests()
    await gate.recorded_gate()
    gate.commit('alpha/src/alpha/b.py', 'def g():\n    return 2  # edited\n')
    decided_test_by_test = await gate.merge()
    assert decided_test_by_test.passed, decided_test_by_test.summary
    assert 't1' in gate.hits(decided_test_by_test, 'alpha')
    gate.commit('plans/x.yaml', 'x: 2\n')

    result = await gate.merge()

    assert result.passed, result.summary
    assert 't3' in gate.ran_tests('alpha')
    assert not {'t1', 't2'} & gate.ran_tests('alpha')
    assert {'t1', 't2'} <= set(gate.hits(result, 'alpha'))


@pytest.mark.asyncio
async def test_row_17_unkeyable_read_without_marker_fails(gate):
    gate.add_unmarked_git_test()

    result = await gate.task([_ALPHA_C], gate.enforcing())

    assert not result.passed
    failed = [line for line in result.test_output.splitlines() if line.startswith('FAILED')]
    assert any('::test_t4' in line for line in failed), failed
    assert not any('::test_control' in line for line in failed), failed
    assert 'repo_state' in result.test_output
    assert {'t4', 'control'} <= gate.ran_tests('alpha')


@pytest.mark.asyncio
async def test_row_18_new_test_always_runs(gate):
    await gate.record_tests()
    await gate.recorded_gate()
    gate.add_new_test()

    result = await gate.merge()

    assert result.passed, result.summary
    assert 't5' in gate.ran_tests('alpha')
    assert 't5' not in gate.hits(result, 'alpha')
    assert not any(nodeid.endswith('::test_t5') for nodeid in await gate.registry.test_recordings('alpha'))
    await gate.record_tests()
    assert any(nodeid.endswith('::test_t5') for nodeid in await gate.registry.test_recordings('alpha'))


@pytest.mark.asyncio
async def test_row_20_branch_edited_test_ignores_mains_recording(gate):
    await gate.record_tests()
    await gate.record(await gate.task([_ALPHA_C]))
    await gate.recorded_gate()
    gate.edit_t1_to_call_c()
    gate.commit(_ALPHA_C, 'def h():\n    return 3  # edited\n')

    task = await gate.task([_ALPHA_C])
    task_ran = gate.ran_tests('alpha')
    merge = await gate.merge()

    assert task.passed and merge.passed, (task.summary, merge.summary)
    assert 't1' in task_ran
    assert 't1' in gate.ran_tests('alpha')
    assert 't1' not in gate.hits(task, 'alpha')
    assert 't1' not in gate.hits(merge, 'alpha')
