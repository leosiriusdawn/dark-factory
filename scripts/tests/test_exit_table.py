"""Tests for scripts/_exit_table.py: rendering an IntEnum exit ladder.

Driven through synthetic IntEnums defined here, so the renderer's contract is
pinned independently of any real script's ladder.
"""
from enum import IntEnum

import pytest
from _exit_table import never_clean, render_exit_table


class Three(IntEnum):
    A = 0
    B = 1
    C = 2


class Six(IntEnum):
    OK = 0
    ONE = 1
    TWO = 2
    THREE = 3
    FOUR = 4
    FIVE = 5


class Other(IntEnum):
    # A value no Three member has: IntEnum members are equal to (and hash as)
    # their int, so an Other member valued 0 would silently REPLACE Three.A's
    # value in a dict literal instead of adding a second-class key.
    X = 7


def test_render_orders_members_by_value_whatever_the_insertion_order():
    meanings = {Three.C: 'z', Three.A: 'x', Three.B: 'y'}

    assert render_exit_table(meanings) == 'exit codes: 0 = x; 1 = y; 2 = z.'


def test_render_covers_a_longer_ladder():
    meanings = {m: f'm{int(m)}' for m in reversed(list(Six))}

    assert render_exit_table(meanings) == (
        'exit codes: 0 = m0; 1 = m1; 2 = m2; 3 = m3; 4 = m4; 5 = m5.'
    )


def test_render_refuses_a_mapping_missing_a_member_and_names_it():
    with pytest.raises(ValueError) as excinfo:
        render_exit_table({Six.OK: 'a', Six.ONE: 'b', Six.TWO: 'c', Six.FIVE: 'f'})

    message = str(excinfo.value)
    assert 'Six' in message
    assert 'THREE' in message
    assert 'FOUR' in message


def test_render_refuses_members_of_two_enum_classes_and_names_both():
    with pytest.raises(ValueError) as excinfo:
        render_exit_table({Three.A: 'a', Three.B: 'b', Three.C: 'c', Other.X: 'x'})

    message = str(excinfo.value)
    assert 'Three' in message
    assert 'Other' in message


def test_render_refuses_an_empty_mapping():
    with pytest.raises(ValueError):
        render_exit_table({})


def test_never_clean_renders_one_code():
    assert never_clean(Three.C) == 'never treat 2 as a clean run'


def test_never_clean_renders_two_codes_ascending_whatever_the_argument_order():
    assert never_clean(Three.C, Three.B) == 'never treat 1 or 2 as a clean run'


def test_never_clean_renders_a_longer_list_with_commas_and_a_final_or():
    assert never_clean(Six.FIVE, Six.TWO, Six.FOUR, Six.THREE) == (
        'never treat 2, 3, 4 or 5 as a clean run'
    )


def test_never_clean_refuses_no_codes():
    with pytest.raises(ValueError):
        never_clean()
