"""``module_leg_of`` is the one inverse of ``module_leg_name``.

A module leg's unit name is ``module:<prefix>:<leg>``; any other unit name has
no module leg.
"""

from __future__ import annotations

import pytest

from orchestrator.verify_evidence import (
    GLOBAL_MODULE,
    Leg,
    module_leg_name,
    module_leg_of,
    per_test_unit_id,
)


@pytest.mark.parametrize('leg', list(Leg))
@pytest.mark.parametrize('prefix', ['orchestrator', 'fused-memory', None])
def test_a_module_leg_name_maps_back_to_its_module_and_leg(prefix: str | None, leg: Leg) -> None:
    assert module_leg_of(module_leg_name(prefix, leg)) == (prefix or GLOBAL_MODULE, leg)


@pytest.mark.parametrize(
    'name',
    [
        per_test_unit_id('a/b.py::t'),
        per_test_unit_id('a/b.py::test_x[module:y:test]'),
        'module:x',
        'module:x:bogus',
        'module::test',
        'tree:whole',
        'x:y:test',
        '',
    ],
)
def test_a_name_that_is_not_a_module_leg_has_none(name: str) -> None:
    assert module_leg_of(name) is None
