"""How a refused events-db row names what is wrong: a bad field by its path, a broken invariant at its value's.

Driven through the public readers of ``merge_lane/wire.py``.
"""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest
from shared.merge_evidence import Check, CheckKind, MergeEvidenceDecodeError

from orchestrator.merge_lane import wire


class _Broken(ValueError):
    """The violation a value type raises for an invariant it breaks."""


def _raising(exc: Exception) -> Callable[[], Any]:
    def build() -> Any:
        raise exc
    return build


def _refusal(read: Callable[[], object]) -> MergeEvidenceDecodeError:
    with pytest.raises(MergeEvidenceDecodeError) as raised:
        read()
    return raised.value


class TestConstructed:
    def test_a_value_that_holds_is_returned(self) -> None:
        assert wire.constructed('plan', lambda: 7, _Broken) == 7

    @pytest.mark.parametrize(('at', 'field'), [('plan', 'plan'), ('', '<row>')])
    def test_a_broken_invariant_is_refused_at_the_path(self, at: str, field: str) -> None:
        refusal = _refusal(lambda: wire.constructed(at, _raising(_Broken('cost_positive: cost=-1')), _Broken))

        assert refusal.field == field
        assert 'cost_positive: cost=-1' in str(refusal)

    def test_a_bad_field_keeps_its_own_path(self) -> None:
        refusal = _refusal(lambda: wire.constructed('plan', lambda: wire.field({}, 'plan', 'cost', int), _Broken))

        assert refusal.field == 'plan.cost'

    def test_an_exception_not_named_a_violation_propagates(self) -> None:
        with pytest.raises(KeyError):
            wire.constructed('plan', _raising(KeyError('cost')), _Broken)


class TestNested:
    def test_a_value_that_holds_is_returned(self) -> None:
        assert wire.nested('facts', lambda: wire.field({'host': 'local'}, '', 'host', str), _Broken) == 'local'

    def test_a_bad_field_is_refused_by_its_path_from_the_row(self) -> None:
        refusal = _refusal(lambda: wire.nested('facts', lambda: wire.field({'host': 3}, '', 'host', str), _Broken))

        assert (refusal.field, refusal.value) == ('facts.host', 3)

    def test_a_broken_invariant_is_refused_at_the_path_once(self) -> None:
        refusal = _refusal(lambda: wire.nested('tree', _raising(_Broken('one_owner: owners=0')), _Broken))

        assert refusal.field == 'tree'
        assert 'one_owner: owners=0' in str(refusal)


class TestNumber:
    @pytest.mark.parametrize('value', [-1.5, 0, 3])
    def test_a_finite_number_reads_as_a_float(self, value: float) -> None:
        number = wire.number({'cost': value}, 'plan', 'cost')

        assert (type(number), number) == (float, value)

    @pytest.mark.parametrize(
        'row',
        [{}, *({'cost': value} for value in (None, True, '1', float('nan'), float('inf')))],
        ids=['missing', 'null', 'bool', 'str', 'nan', 'inf'],
    )
    def test_anything_else_is_refused_by_its_path(self, row: dict[str, object]) -> None:
        assert _refusal(lambda: wire.number(row, 'plan', 'cost')).field == 'plan.cost'


class TestCheckFromWire:
    def test_a_written_check_reads_back(self) -> None:
        check = Check(CheckKind.LINT, 'orchestrator', None)

        assert wire.check_from_wire(check.to_event_data(), 'checks[0]') == check

    @pytest.mark.parametrize(
        ('data', 'field'),
        [
            pytest.param({'kind': 'vibes', 'module': None, 'test_id': None}, 'checks[0].kind', id='bad-field'),
            pytest.param({'kind': 'test', 'module': None, 'test_id': None}, 'checks[0]', id='broken-invariant'),
        ],
    )
    def test_a_bad_check_is_refused_by_its_path(self, data: dict[str, object], field: str) -> None:
        assert _refusal(lambda: wire.check_from_wire(data, 'checks[0]')).field == field
