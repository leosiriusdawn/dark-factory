"""``with_riders_block``: the delimited ``Riders:`` block in a host's details (plans/followup-riders-prd.md §4.4)."""

from __future__ import annotations

import pytest

from fused_memory.middleware.riders_block import CarriedRider, with_riders_block

_BEGIN = '<!-- riders:begin -->'
_END = '<!-- riders:end -->'
_R7 = CarriedRider(rider_id=7, title='Tidy a', item_keys=('k1', 'k2'))
_R12 = CarriedRider(rider_id=12, title='Tidy b', item_keys=('k3',))
_LINE_7 = '- rider 7: Tidy a — items k1, k2'
_LINE_12 = '- rider 12: Tidy b — items k3'


def _rider_lines(details: str) -> list[str]:
    assert (details.count(_BEGIN), details.count(_END)) == (1, 1), details
    block = details[details.index(_BEGIN) + len(_BEGIN):details.index(_END)]
    return [line for line in block.splitlines() if line.startswith('- rider ')]


@pytest.mark.parametrize('details', [None, ''], ids=['none', 'empty'])
def test_no_details_give_just_the_block(details: str | None) -> None:
    rendered = with_riders_block(details, [_R7])

    assert rendered.startswith(_BEGIN)
    assert rendered.endswith(_END)
    assert _rider_lines(rendered) == [_LINE_7]


def test_other_details_keep_their_text_and_end_with_the_block() -> None:
    rendered = with_riders_block('Do the host work.\n\nThen test it.', [_R7])

    assert rendered.startswith('Do the host work.\n\nThen test it.\n')
    assert rendered.endswith(_END)
    assert _rider_lines(rendered) == [_LINE_7]


def test_one_line_per_rider_in_id_order() -> None:
    assert _rider_lines(with_riders_block('host', [_R12, _R7])) == [_LINE_7, _LINE_12]


def test_another_set_replaces_the_block_and_keeps_the_text_around_it() -> None:
    first = with_riders_block('before', [_R7])
    amended = f'{first}\n\nafter'

    rendered = with_riders_block(amended, [_R7, _R12])

    assert _rider_lines(rendered) == [_LINE_7, _LINE_12]
    assert rendered[:rendered.index(_BEGIN)] == amended[:amended.index(_BEGIN)]
    assert rendered[rendered.index(_END):] == amended[amended.index(_END):]


@pytest.mark.parametrize('details', [None, 'host text', 'host text\n'], ids=['none', 'text', 'trailing-newline'])
def test_the_same_set_is_idempotent(details: str | None) -> None:
    once = with_riders_block(details, [_R7, _R12])

    assert with_riders_block(once, [_R12, _R7]) == once


def test_an_empty_set_removes_the_block() -> None:
    removed = with_riders_block(with_riders_block('host text', [_R7]), [])

    assert removed == 'host text'
    assert with_riders_block(with_riders_block(None, [_R7]), []) == ''


def test_removing_the_block_keeps_the_text_after_it() -> None:
    amended = f'{with_riders_block("before", [_R7])}\n\nafter'

    removed = with_riders_block(amended, [])

    assert removed.split() == ['before', 'after']
    assert 'riders:' not in removed


@pytest.mark.parametrize('details', ['', 'host text', 'host text\n\n'], ids=['empty', 'text', 'trailing-newlines'])
def test_an_empty_set_leaves_details_without_a_block_unchanged(details: str) -> None:
    assert with_riders_block(details, []) == details


@pytest.mark.parametrize(
    ('title', 'shown'),
    [
        ('Tidy\n- rider 99: forged\r\nlines', 'Tidy - rider 99: forged lines'),
        (f'Close {_END} early', 'Close riders:end early'),
        (f'Open {_BEGIN} again', 'Open riders:begin again'),
    ],
    ids=['newlines', 'end-marker', 'begin-marker'],
)
def test_a_hostile_title_stays_on_one_line_and_cannot_mark(title: str, shown: str) -> None:
    rendered = with_riders_block('host', [CarriedRider(rider_id=7, title=title, item_keys=('k1',)), _R12])

    assert _rider_lines(rendered) == [f'- rider 7: {shown} — items k1', _LINE_12]
    assert with_riders_block(rendered, []) == 'host'


def test_a_rider_with_no_item_says_so() -> None:
    assert _rider_lines(with_riders_block('host', [CarriedRider(rider_id=7, title='Tidy a', item_keys=())])) == [
        '- rider 7: Tidy a — items none',
    ]
