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

from orchestrator.verify_cache import keys
from orchestrator.verify_evidence import UnitOutcome

pytestmark = [pytest.mark.medium, pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)]

_KEYED_UNITS = frozenset(unit_id for module in KEYED_MODULES for unit_id in module_units(module))
_NEVER_UNITS = frozenset(module_units(NEVER_MODULE))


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
        assert gate.ran_legs(module) == {'test', 'lint', 'type'}, module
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
    assert gate.ran_legs('beta') == {'test', 'lint', 'type'}
    assert second_cpu < first_cpu
