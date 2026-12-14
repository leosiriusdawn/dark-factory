"""The verify-result cache's integration gate: plans/verify-result-cache-prd.md
§ Boundary-test sketch, as amended by A4-A6, run end-to-end on one fixture
workspace through the real entry points. Each test is one row of that sketch,
named ``test_row_<N>_<scenario>``.

Rows 12-14 and 25 are marked ``large``, off the gate, by the gate 12872 ruling
(option B): they are the slowest rows, each driving real offline-lane audit
passes. The other rows spawn nested pytest sessions too, through a ``pytest``
shim under the session's temp root that the cost-class plugin reads as a fake;
they stay ``medium`` by that ruling, not because docs/test-cost-classes.md
classes them so. Every row runs, from ``orchestrator/``, with
``pytest -m "large or not large" tests/test_verify_cache_integration_gate.py``."""

from __future__ import annotations

import math
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple

import pytest
import pytest_asyncio
from _offline_lane_red_path_fixtures import COMMIT_SPAWNS, DRIVE_BOUND_SECS, SETUP_SPAWNS
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT, required_timeout_secs
from _shared_baseline import BaselineSlot
from _verify_cache_fixtures import (
    LOG_MODES,
    ON_MODES,
    head_of,
    module_units,
    row_units,
    units_by_id,
)
from _verify_cache_gate_fixture import (
    KEYED_MODULES,
    KEYED_UNITS,
    NEVER_MODULE,
    GateLane,
    GateWorkspace,
    replayed_tests,
)
from _verify_cache_remote_host import LAPTOP, shipped_view

from orchestrator.verify import VerifyResult
from orchestrator.verify_cache import keys
from orchestrator.verify_cache.modes import CacheMode
from orchestrator.verify_cache.registry import Entry
from orchestrator.verify_evidence import Leg, UnitOutcome, module_leg_name
from orchestrator.verify_plan import ScopeKind
from orchestrator.verify_runner import RunnerUnavailable

pytestmark = [pytest.mark.medium, pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)]

_NEVER_UNITS = frozenset(module_units(NEVER_MODULE))
#: The rows that start from the one recorded gate at the seed HEAD, built once per worker.
_BASELINE_GROUP = 'verify_cache_gate_baseline'
#: The rows that start from recorded tests and then a recorded gate at the seed HEAD.
_TESTS_BASELINE_GROUP = 'verify_cache_gate_tests_baseline'
_ALL_LEGS = {'test', 'lint', 'type'}
_PYRIGHT_INPUT = 'toolchain.tool.pyright@package-lock.json'


def _key_inputs(result: VerifyResult) -> dict[str, dict[str, str]]:
    """The inputs of every keyed unit *result* settled, by unit id."""
    assert result.cache_record is not None
    return {unit.unit.unit: dict(unit.key.inputs) for unit in result.cache_record.units if unit.key is not None}


def _test_scope(result: VerifyResult, module: str) -> ScopeKind:
    """How *result*'s plan scoped *module*'s test leg, read off ``VerifyPlan.to_dict``'s shape,
    where a run's reason prefix is its only record of its leg."""
    assert result.plan is not None
    (scope,) = (ScopeKind(run['scope_kind']) for run in result.plan['runs']
                if run['module_prefix'] == module and run['reason'].startswith('pytest:'))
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


class Recorded(NamedTuple):
    """A gate workspace restored to a baseline, and the verify result that built that baseline."""

    gate: GateWorkspace
    baseline: VerifyResult


@pytest.fixture(scope='module')
def gate_baseline_slot(tmp_path_factory: pytest.TempPathFactory) -> BaselineSlot[VerifyResult]:
    return BaselineSlot(tmp_path_factory.mktemp('gate_baseline'))


@pytest.fixture(scope='module')
def gate_tests_baseline_slot(tmp_path_factory: pytest.TempPathFactory) -> BaselineSlot[VerifyResult]:
    return BaselineSlot(tmp_path_factory.mktemp('gate_tests_baseline'))


@pytest_asyncio.fixture
async def recorded(gate_baseline_slot: BaselineSlot[VerifyResult], monkeypatch: pytest.MonkeyPatch) -> Recorded:
    """The workspace at the seed HEAD after one recorded gate, and that gate's result."""
    async def build(root: Path) -> VerifyResult:
        GateWorkspace.seed(root)
        return await (await GateWorkspace.attach(root, monkeypatch)).recorded_gate()

    return await _checkout(gate_baseline_slot, build, monkeypatch)


@pytest_asyncio.fixture
async def tests_recorded(
    gate_tests_baseline_slot: BaselineSlot[VerifyResult], monkeypatch: pytest.MonkeyPatch,
) -> Recorded:
    """The workspace at the seed HEAD after recording its tests and then one recorded gate, and that gate's result."""
    async def build(root: Path) -> VerifyResult:
        GateWorkspace.seed(root)
        gate = await GateWorkspace.attach(root, monkeypatch)
        await gate.record_tests()
        return await gate.recorded_gate()

    return await _checkout(gate_tests_baseline_slot, build, monkeypatch)


async def _checkout(
    slot: BaselineSlot[VerifyResult], build: Callable[[Path], Awaitable[VerifyResult]], monkeypatch: pytest.MonkeyPatch,
) -> Recorded:
    baseline = await slot.checkout(build)
    return Recorded(await GateWorkspace.attach(slot.directory, monkeypatch), baseline)


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_1_first_gate_records(recorded):
    gate, result = recorded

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


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_2_disjoint_change_replays(recorded):
    gate, first = recorded
    assert first.passed, first.summary
    first_legs = gate.leg_runs()
    (first_row,) = gate.events()
    gate.commit('beta/src/beta/__init__.py', 'B = 2\n')

    second = await gate.merge()

    assert second.passed, second.summary
    units = units_by_id(second)
    for unit_id in module_units('alpha'):
        assert units[unit_id].outcome is UnitOutcome.CACHE_HIT
        assert units[unit_id].evidence_event_id == first_row['id']
    assert not gate.ran_legs('alpha')
    assert {units[unit_id].outcome for unit_id in module_units('beta')} == {UnitOutcome.RAN_GREEN}
    assert gate.ran_legs('beta') == _ALL_LEGS
    assert gate.leg_runs() < first_legs


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_3_dep_change_misses(recorded):
    gate, _ = recorded
    gate.commit('alpha/src/alpha/a.py', 'def f():\n    return 1  # edited\n')

    result = await gate.merge()

    _every_keyed_unit_ran(gate, result)


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_4_root_input_change_misses_all(recorded):
    gate, first = recorded
    gate.touch_uv_lock()

    result = await gate.merge()

    _every_keyed_unit_ran(gate, result)
    before, after = _key_inputs(first), _key_inputs(result)
    for unit_id in KEYED_UNITS:
        assert before[unit_id]['root:uv.lock'] != after[unit_id]['root:uv.lock']
        assert {name: value for name, value in before[unit_id].items() if name.startswith('toolchain.tool.')} == {
            name: value for name, value in after[unit_id].items() if name.startswith('toolchain.tool.')
        }


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_5_toolchain_change_misses_all(recorded):
    gate, _ = recorded
    gate.bump_pyright('1.1.401')

    bumped = await gate.merge()

    _every_keyed_unit_ran(gate, bumped)
    assert {inputs[_PYRIGHT_INPUT] for inputs in _key_inputs(bumped).values()} == {'1.1.401'}


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_5_an_interpreter_change_alone_misses_all(recorded):
    gate, first = recorded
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
    """Mutation check: a constant spec hash in verify_cache/keys.py::module_unit_keys turns its same-role leg red."""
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


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_9_log_mode_runs_anyway(recorded):
    gate, first = recorded
    entries = await gate.entries(first)
    gate.commit('beta/src/beta/__init__.py', 'B = 2\n')

    result = await gate.merge(LOG_MODES)

    assert result.passed, result.summary
    units = units_by_id(result)
    for unit_id in module_units('alpha'):
        assert units[unit_id].outcome is UnitOutcome.WOULD_HIT
        assert units[unit_id].evidence_event_id == entries[unit_id].evidence_event_id
    assert gate.ran_legs('alpha') == _ALL_LEGS


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_9_a_log_mode_verdict_comes_from_the_run_not_the_entry(recorded):
    gate, _ = recorded
    gate.flag('alpha', 'red')

    result = await gate.merge(LOG_MODES)

    assert not result.passed
    assert units_by_id(result)[_ALPHA_TEST].outcome is UnitOutcome.RAN_RED


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_10_registry_unavailable(recorded):
    gate, _ = recorded

    with gate.locked_registry() as locked:
        result = await gate.merge_unrecorded(locked)

    assert result.passed, result.summary
    units = units_by_id(result)
    for unit_id in KEYED_UNITS:
        assert units[unit_id].outcome is UnitOutcome.UNAVAILABLE
        assert 'locked' in (units[unit_id].reason or ''), units[unit_id].reason
    for module in (*KEYED_MODULES, NEVER_MODULE):
        assert gate.ran_legs(module) == _ALL_LEGS, module


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_11_guard_module_never_hits(recorded):
    gate, first = recorded
    await _guard_module_ran_unrecorded(gate, first)

    second = await gate.merge()

    await _guard_module_ran_unrecorded(gate, second)
    assert {units_by_id(second)[unit_id].outcome for unit_id in KEYED_UNITS} == {UnitOutcome.CACHE_HIT}


async def _guard_module_ran_unrecorded(gate: GateWorkspace, result: VerifyResult) -> None:
    assert result.passed, result.summary
    assert {units_by_id(result)[unit_id].outcome for unit_id in _NEVER_UNITS} == {UnitOutcome.RAN_GREEN}
    assert gate.ran_legs(NEVER_MODULE) == _ALL_LEGS
    assert await gate.registry.candidates([*sorted(_NEVER_UNITS), keys.TREE_UNIT_ID], per_unit=16) == ()


_KILL_SWITCH_TASK_FILES = ['alpha/tests/test_alpha.py', 'beta/tests/test_beta.py']


def _ran_under_the_kill_switch(gate: GateWorkspace, result: VerifyResult) -> None:
    assert result.passed, result.summary
    units = units_by_id(result)
    for unit_id in KEYED_UNITS:
        assert units[unit_id].outcome is UnitOutcome.UNAVAILABLE, unit_id
        assert 'verify cache disabled until' in (units[unit_id].reason or ''), units[unit_id].reason
    for module in KEYED_MODULES:
        assert gate.ran_legs(module) == _ALL_LEGS, module


@pytest.mark.asyncio
async def test_row_19_kill_switch_honoured_everywhere(gate):
    task_recorded = await gate.record(await gate.task(_KILL_SWITCH_TASK_FILES))
    assert set(task_recorded) >= KEYED_UNITS
    await gate.recorded_gate()
    gate.commit('plans/x.yaml', 'x: 2\n')
    await gate.disable(datetime.now(UTC) + timedelta(days=1), 'two attributable leaks')

    _ran_under_the_kill_switch(gate, await gate.task(_KILL_SWITCH_TASK_FILES))
    _ran_under_the_kill_switch(gate, await gate.merge())


@pytest.mark.asyncio
async def test_row_7_flake_suppressed_green_not_recorded(gate):
    """Mutation check: verify_cache/policy.py::admissible admitting every leg turns this red."""
    gate.arm_flaky()

    result = await gate.merge()

    assert result.passed, result.summary
    assert result.flake_suppression is not None
    assert gate.leg_runs()['alpha:test'] == 2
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


@pytest.mark.xdist_group(_TESTS_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_15_covered_file_change_reruns_only_dependents(tests_recorded):
    gate, _ = tests_recorded
    (recording_row,) = gate.events()
    gate.commit('alpha/src/alpha/b.py', 'def g():\n    return 2  # edited\n')

    result = await gate.merge()

    assert result.passed, result.summary
    assert 't2' in gate.ran_tests('alpha')
    assert 't1' not in gate.ran_tests('alpha')
    assert replayed_tests(result, 'alpha')['t1'] == recording_row['id']


@pytest.mark.xdist_group(_TESTS_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_16_observed_repo_read_keyed(tests_recorded):
    gate, _ = tests_recorded
    gate.commit('alpha/src/alpha/b.py', 'def g():\n    return 2  # edited\n')
    decided_test_by_test = await gate.merge()
    assert decided_test_by_test.passed, decided_test_by_test.summary
    assert 't1' in replayed_tests(decided_test_by_test, 'alpha')
    gate.commit('plans/x.yaml', 'x: 2\n')

    result = await gate.merge()

    assert result.passed, result.summary
    assert 't3' in gate.ran_tests('alpha')
    assert not {'t1', 't2'} & gate.ran_tests('alpha')
    assert {'t1', 't2'} <= set(replayed_tests(result, 'alpha'))


@pytest.mark.xdist_group(_TESTS_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_18_new_test_always_runs(tests_recorded):
    gate, _ = tests_recorded
    gate.add_new_test()

    result = await gate.merge()

    assert result.passed, result.summary
    assert 't5' in gate.ran_tests('alpha')
    assert 't5' not in replayed_tests(result, 'alpha')
    assert not any(nodeid.endswith('::test_t5') for nodeid in await gate.registry.test_recordings('alpha'))
    await gate.record_tests()
    assert any(nodeid.endswith('::test_t5') for nodeid in await gate.registry.test_recordings('alpha'))


@pytest.mark.asyncio
async def test_row_20_branch_edited_test_ignores_mains_recording(gate):
    """Mutation check: verify_cache/keys.py::test_unit_key pinning no test-file or conftest oid (no A4) turns this red."""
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
    assert 't1' not in replayed_tests(task, 'alpha')
    assert 't1' not in replayed_tests(merge, 'alpha')


#: The dispatcher's modes for a remote gate: the merge role and its remote replay both on.
_REMOTE_ON = ON_MODES.model_copy(update={'remote_task_mode': CacheMode.ON, 'remote_merge_mode': CacheMode.ON})
#: R's own host modes, which a shipped view's mode overrides.
_HOST_ON = ON_MODES
_BETA_EDIT = ('beta/src/beta/__init__.py', 'B = 2\n')


def _entry_ids(entries: tuple[Entry, ...] | list[Entry]) -> dict[str, int]:
    return {entry.unit_id: entry.entry_id for entry in entries}


def _alpha_entry_ids(recorded: dict[str, Entry]) -> dict[str, int]:
    return {unit_id: recorded[unit_id].entry_id for unit_id in module_units('alpha')}


@pytest.mark.asyncio
async def test_row_21_remote_green_recorded_then_replayed_and_consumed(gate):
    pool = gate.remote_pool(gate.add_remote_host(), _REMOTE_ON)
    first = await gate.dispatch(pool)
    assert first.passed, first.summary
    first_entries = await gate.entries(first)
    gate.commit(*_BETA_EDIT)
    merge_sha = head_of(gate.repo)

    result = await gate.dispatch(pool)

    assert result.passed, result.summary
    first_row, row = gate.events()
    assert (first_row['data']['runner'], row['data']['runner']) == (LAPTOP, LAPTOP)
    units = row_units(row)
    for unit_id in module_units('alpha'):
        assert units[unit_id]['outcome'] == 'cache_hit'
        assert units[unit_id]['evidence_event_id'] == first_entries[unit_id].evidence_event_id == first_row['id']
    assert _entry_ids(await gate.registry.consumed_for(merge_sha)) == _alpha_entry_ids(first_entries)
    assert not gate.ran_legs('alpha')
    assert gate.ran_legs('beta') == _ALL_LEGS
    recorded = await gate.entries(result)
    for unit_id in module_units('beta'):
        assert (recorded[unit_id].evidence_event_id, recorded[unit_id].sha) == (row['id'], merge_sha)


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_22a_local_green_replays_on_a_remote_whose_keyed_inputs_agree(recorded):
    """Mutation check: keying each unit by the checkout that verified it (verify_cache/toolchain.py::read_toolchain) turns this red."""
    gate, first = recorded
    entries = await gate.entries(first)
    gate.commit(*_BETA_EDIT)
    merge_sha = head_of(gate.repo)

    result = await gate.dispatch(gate.remote_pool(gate.add_remote_host(), _REMOTE_ON))

    assert result.passed, result.summary
    units = units_by_id(result)
    for unit_id in module_units('alpha'):
        assert units[unit_id].outcome is UnitOutcome.CACHE_HIT
        assert units[unit_id].evidence_event_id == entries[unit_id].evidence_event_id
    assert not gate.ran_legs('alpha')
    assert _entry_ids(await gate.registry.consumed_for(merge_sha)) == _alpha_entry_ids(entries)


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_22b_local_green_misses_on_a_remote_whose_interpreter_differs(recorded):
    gate, _ = recorded
    gate.commit(*_BETA_EDIT)
    merge_sha = head_of(gate.repo)

    result = await gate.dispatch(gate.remote_pool(gate.add_remote_host(interpreter='3.99.0.final.0'), _REMOTE_ON))

    assert result.passed, result.summary
    assert {units_by_id(result)[unit_id].outcome for unit_id in module_units('alpha')} == {UnitOutcome.RAN_GREEN}
    assert gate.ran_legs('alpha') == _ALL_LEGS
    assert await gate.registry.consumed_for(merge_sha) == ()
    assert len(await gate.registry.candidates([_ALPHA_TEST], per_unit=16)) == 2


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_23_log_role_runs_every_unit_on_the_remote_and_consumes_nothing(recorded):
    gate, first = recorded
    entries = await gate.entries(first)
    gate.commit(*_BETA_EDIT)
    merge_sha = head_of(gate.repo)
    logging_role = _REMOTE_ON.model_copy(update={'merge_mode': CacheMode.LOG})

    result = await gate.dispatch(gate.remote_pool(gate.add_remote_host(modes=_HOST_ON), logging_role))

    assert result.passed, result.summary
    for module in KEYED_MODULES:
        assert gate.ran_legs(module) == _ALL_LEGS, module
    local_row, row = gate.events()
    assert local_row['data']['runner'] != row['data']['runner'] == LAPTOP
    units = row_units(row)
    for unit_id in module_units('alpha'):
        assert units[unit_id]['outcome'] == 'would_hit'
        assert units[unit_id]['evidence_event_id'] == entries[unit_id].evidence_event_id == local_row['id']
    assert await gate.registry.consumed_for(merge_sha) == ()


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.asyncio
async def test_row_24_green_evicted_between_ship_and_answer_is_no_verdict_and_never_reshipped(recorded):
    """Mutation check: verify_cache/remote_view.py::RemoteCache.settle skipping its consume_replayed re-read turns this red."""
    gate, first = recorded
    evicted = (await gate.entries(first))[_ALPHA_TEST]
    gate.commit(*_BETA_EDIT)
    remote = gate.add_remote_host()

    async def evict_once() -> None:
        remote.before_answer = None
        await gate.registry.evict_key(evicted.key, 'row 24: evicted between ship and answer')

    remote.before_answer = evict_once
    pool = gate.remote_pool(remote, _REMOTE_ON)

    with pytest.raises(RunnerUnavailable) as raised:
        await gate.dispatch(pool)

    assert raised.value.kind == 'no_verdict'
    assert _ALPHA_TEST in str(raised.value) and evicted.key in str(raised.value)
    shipped = shipped_view(remote.commands[0])
    assert shipped is not None and evicted.candidate in shipped.candidates

    result = await gate.dispatch(pool)

    assert result.passed, result.summary
    reshipped = shipped_view(remote.commands[-1])
    assert reshipped is not None
    assert evicted.key not in {candidate.key for candidate in reshipped.candidates}
    assert units_by_id(result)[_ALPHA_TEST].outcome is UnitOutcome.RAN_GREEN
    assert 'test' in gate.ran_legs('alpha')


_BETA_TEST = 'module:beta:test'
#: What one verify-cache audit-run sub-run may cost: the CLI's import and one traced pytest session
#: per module. Measured at 17 to 33 s a sub-run, three audit rows on three workers at load-per-core 9
#: (2026-12-05); priced at three times the worst.
_AUDIT_SUB_RUN_SECS = 100
#: Sub-runs one lane pass makes: the detection, then its confirm.
_AUDIT_SUB_RUNS_PER_PASS = 2
#: What one merge gate or task verify of the workspace may cost: a pytest session and two leg shells per module.
_VERIFY_SECS = 60


def _audit_row_timeout(*, passes: int, verifies: int) -> int:
    """An audit row's ``pytest.mark.timeout``, on the 60 s grid: its lane passes' own launches, as
    _offline_lane_red_path_fixtures.py::lane_test_timeout prices them, plus the audit sub-runs and
    verifies the row waits on, priced by what they cost rather than by their spawns."""
    work = passes * (DRIVE_BOUND_SECS + _AUDIT_SUB_RUNS_PER_PASS * _AUDIT_SUB_RUN_SECS) + verifies * _VERIFY_SECS
    bill = required_timeout_secs(work, SETUP_SPAWNS + COMMIT_SPAWNS * passes)
    return max(VERIFY_CLI_PER_TEST_TIMEOUT, math.ceil(bill / 60) * 60)


@pytest.fixture
def lane(recorded: Recorded) -> GateLane:
    return GateLane.build(recorded.gate)


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.large
@pytest.mark.timeout(_audit_row_timeout(passes=2, verifies=2))
@pytest.mark.asyncio
async def test_row_12_audit_leak_evicts_and_files_fix_task(recorded, lane):
    gate, first = recorded
    leaked = (await gate.entries(first))[_ALPHA_TEST]
    gate.flag('alpha', 'red')
    landing, l1 = await gate.land()
    assert landing.passed, landing.summary
    assert units_by_id(landing)[_ALPHA_TEST].outcome is UnitOutcome.CACHE_HIT
    assert leaked.entry_id in _entry_ids(await gate.registry.consumed_for(l1)).values()

    await lane.audit_pass()

    assert await gate.registry.candidates([_ALPHA_TEST], per_unit=16) == ()
    assert (await gate.registry.policy_state()).streak == 1
    assert lane.filed == []

    await lane.audit_pass(minutes=30)

    (fix_task,) = lane.filed
    for named in (_ALPHA_TEST, leaked.key, f'entry {leaked.entry_id}', l1):
        assert named in fix_task['details'], fix_task['details']


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.large
@pytest.mark.timeout(_audit_row_timeout(passes=2, verifies=5))
@pytest.mark.asyncio
async def test_row_13_streak_disables_and_files_l2(recorded, lane):
    """Mutation check: verify_cache/audit.py::_next_state never tripping the disable turns this red."""
    gate, _ = recorded
    gate.flag('alpha', 'red')
    await gate.land()
    await lane.audit_pass()
    assert (await gate.registry.policy_state()).streak == 1
    gate.flags(alpha='green', beta='red')
    landing, _l2 = await gate.land()
    assert landing.passed, landing.summary
    units = units_by_id(landing)
    assert (units[_ALPHA_TEST].outcome, units[_BETA_TEST].outcome) == (UnitOutcome.RAN_GREEN, UnitOutcome.CACHE_HIT)

    await lane.audit_pass()

    state = await gate.registry.policy_state()
    assert state.disabled_until is not None and state.disabled_until > datetime.now(UTC)
    assert state.reason and _ALPHA_TEST in state.reason and _BETA_TEST in state.reason, state.reason
    assert len(lane.blockers()) == 1
    gate.flag('beta', 'green')
    _ran_under_the_kill_switch(gate, await gate.task(_KILL_SWITCH_TASK_FILES))
    _ran_under_the_kill_switch(gate, await gate.merge())


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.large
@pytest.mark.timeout(_audit_row_timeout(passes=2, verifies=2))
@pytest.mark.asyncio
async def test_row_14_non_attributable_audit_red(recorded, lane):
    gate, _ = recorded
    gate.commit('alpha/src/alpha/a.py', 'def f():\n    return 1  # edited\n')
    landing, _l1 = await gate.land()
    _every_keyed_unit_ran(gate, landing)
    entries = await gate.entries(landing)
    assert set(entries) >= KEYED_UNITS
    gate.control.write_text('red\n')

    await lane.audit_pass()

    assert await gate.entries(landing) == entries
    state = await gate.registry.policy_state()
    assert (state.streak, state.disabled_until) == (0, None)
    assert lane.blockers() == []
    assert lane.filed == []

    await lane.audit_pass(minutes=30)

    (fix_task,) = lane.filed
    assert 'test_control' in fix_task['details'], fix_task['details']
    assert not [entry.key for entry in entries.values() if entry.key in fix_task['details']], fix_task['details']


@pytest.mark.xdist_group(_BASELINE_GROUP)
@pytest.mark.large
@pytest.mark.timeout(_audit_row_timeout(passes=2, verifies=2))
@pytest.mark.asyncio
@pytest.mark.parametrize('leg', [Leg.LINT, Leg.TYPE])
async def test_row_25_audit_leak_on_a_lint_or_type_leg_evicts_and_files_fix_task(recorded, lane, leg):
    gate, first = recorded
    unit = module_leg_name('alpha', leg)
    leaked = (await gate.entries(first))[unit]
    gate.leg_flag(leg, 'red')
    landing, l1 = await gate.land()
    assert landing.passed, landing.summary
    assert units_by_id(landing)[unit].outcome is UnitOutcome.CACHE_HIT
    assert leaked.entry_id in _entry_ids(await gate.registry.consumed_for(l1)).values()

    await lane.audit_pass()

    assert await gate.registry.candidates([unit], per_unit=16) == ()
    assert await gate.registry.candidates([_ALPHA_TEST], per_unit=16) != ()
    assert (await gate.registry.policy_state()).streak == 1
    assert lane.filed == []

    await lane.audit_pass(minutes=30)

    (fix_task,) = lane.filed
    for named in (unit, leaked.key, f'entry {leaked.entry_id}', l1, f'alpha::__leg__.py::{leg}'):
        assert named in fix_task['details'], fix_task['details']
