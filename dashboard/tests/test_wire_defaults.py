"""The omission rule the dashboard's compact payloads share: dashboard.data.wire_defaults."""

from __future__ import annotations

import pytest

from dashboard.data.wire_defaults import omit_defaults, typed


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
