"""The row-default and omission rules the dashboard's compact payloads share: dashboard.data.wire_defaults."""

from __future__ import annotations

from typing import Any

import pytest

from dashboard.data.wire_defaults import omit_defaults, shared_scalars, typed


def test_a_key_equal_to_its_default_is_left_out():
    assert omit_defaults({'status': 'pending', 'loops': 3}, {'status': 'pending', 'loops': 0}) == {'loops': 3}


def test_a_key_without_a_default_always_crosses():
    assert omit_defaults({'id': None}, {'status': None}) == {'id': None}


@pytest.mark.parametrize(('value', 'default'), [(False, 0), (0, False), (1, True), (1.0, 1)])
def test_values_equal_in_python_but_apart_in_the_client_both_cross(value: object, default: object):
    kept = omit_defaults({'key': value}, {'key': default})

    assert kept == {'key': value}
    assert type(kept['key']) is type(value)
    assert typed(value) != typed(default)


def test_an_unhashable_default_is_compared_by_value():
    assert omit_defaults({'deps': [], 'locks': [1]}, {'deps': [], 'locks': []}) == {'locks': [1]}


def test_the_entry_is_not_mutated():
    entry = {'status': 'pending'}

    omit_defaults(entry, {'status': 'pending'})

    assert entry == {'status': 'pending'}


def _rows(key: str, *values: object) -> list[dict[str, Any]]:
    """One row per value, holding it under *key*."""
    return [{key: value} for value in values]


@pytest.mark.parametrize(
    ('values', 'shared'), [((None, None, 2), None), ((2, None, 2), 2), (('a', 'b', 'b'), 'b')],
)
def test_the_scalar_most_rows_hold_is_shared(values: tuple[object, ...], shared: object):
    assert shared_scalars(_rows('loops', *values), ['loops']) == {'loops': shared}


@pytest.mark.parametrize('values', [(), (1,), (1, 2, 3)])
def test_a_value_only_one_row_holds_is_not_shared(values: tuple[object, ...]):
    assert shared_scalars(_rows('loops', *values), ['loops']) == {}


@pytest.mark.parametrize(
    ('values', 'shared'), [((False, 0, 0), 0), ((0, False, False), False), ((1, True, 1.0, 1.0), 1.0)],
)
def test_values_equal_in_python_but_apart_in_the_client_are_counted_apart(
    values: tuple[object, ...], shared: object,
):
    derived = shared_scalars(_rows('loops', *values), ['loops'])['loops']

    assert typed(derived) == typed(shared)


@pytest.mark.parametrize('container', [[], [1], {}, {'id': 'T1'}])
def test_an_object_or_array_is_never_shared(container: object):
    assert shared_scalars(_rows('train', container, container, container), ['train']) == {}
    assert shared_scalars(
        _rows('train', container, container, container, None, None), ['train'],
    ) == {'train': None}


def test_only_the_keys_asked_for_are_considered():
    rows = [{'status': 'pending', 'deferral': None}, {'status': 'pending', 'deferral': None}]

    assert shared_scalars(rows, ['status']) == {'status': 'pending'}
