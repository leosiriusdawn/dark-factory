"""The verify-result cache's integration gate: plans/verify-result-cache-prd.md
§ Boundary-test sketch, as amended by A4-A6, run end-to-end on one fixture
workspace through the real entry points. Each test is one row of that sketch,
named ``test_row_<N>_<scenario>``."""

from __future__ import annotations

from pathlib import Path

import pytest
import pytest_asyncio
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from _verify_cache_fixtures import module_units, row_units, units_by_id
from _verify_cache_gate_fixture import KEYED_MODULES, NEVER_MODULE, GateWorkspace

from orchestrator.verify import VerifyResult
from orchestrator.verify_cache import keys
from orchestrator.verify_evidence import UnitOutcome

pytestmark = [pytest.mark.medium, pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)]

_KEYED_UNITS = frozenset(unit_id for module in KEYED_MODULES for unit_id in module_units(module))
_NEVER_UNITS = frozenset(module_units(NEVER_MODULE))
_ALL_LEGS = {'test', 'lint', 'type'}
_PYRIGHT_INPUT = 'toolchain.tool.pyright@package-lock.json'


def _key_inputs(result: VerifyResult) -> dict[str, dict[str, str]]:
    """The inputs of every keyed unit *result* settled, by unit id."""
    assert result.cache_record is not None
    return {unit.unit.unit: dict(unit.key.inputs) for unit in result.cache_record.units if unit.key is not None}


def _every_keyed_unit_ran(gate: GateWorkspace, result: VerifyResult) -> None:
    assert result.passed, result.summary
    units = units_by_id(result)
    assert {units[unit_id].outcome for unit_id in _KEYED_UNITS} == {UnitOutcome.RAN_GREEN}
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
    assert {units[unit_id].outcome for unit_id in _KEYED_UNITS | _NEVER_UNITS} == {UnitOutcome.RAN_GREEN}
    for module in (*KEYED_MODULES, NEVER_MODULE):
        assert gate.ran_legs(module) == _ALL_LEGS, module
    assert set(await gate.entries(result)) == _KEYED_UNITS
    live = await gate.registry.candidates(sorted(_KEYED_UNITS), per_unit=16)
    assert sorted(candidate.unit_id for candidate in live) == sorted(_KEYED_UNITS)
    assert await gate.registry.candidates([*sorted(_NEVER_UNITS), keys.TREE_UNIT_ID], per_unit=16) == ()
    (row,) = gate.events()
    assert set(row_units(row)) == set(units) >= _KEYED_UNITS | _NEVER_UNITS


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
    for unit_id in _KEYED_UNITS:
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
    for unit_id in _KEYED_UNITS:
        moved = {name for name in before[unit_id].keys() | after[unit_id].keys()
                 if before[unit_id].get(name) != after[unit_id].get(name)}
        assert moved == {'toolchain.interpreter'}, (unit_id, moved)
