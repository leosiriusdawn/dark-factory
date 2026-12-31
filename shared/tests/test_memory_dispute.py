"""The one reader of the memory dispute mark's value."""

from __future__ import annotations

from typing import Any

import pytest

from shared.memory_dispute import DISPUTED_BY_METADATA_KEY, disputing_record_ids

FIRST = '11111111-2222-3333-4444-555555555555'
SECOND = '66666666-7777-4888-9999-aaaaaaaaaaaa'


def test_the_ids_come_back_in_stored_order():
    assert disputing_record_ids({DISPUTED_BY_METADATA_KEY: [SECOND, FIRST]}) == (SECOND, FIRST)


@pytest.mark.parametrize(
    'metadata',
    [
        None,
        'not a mapping',
        [DISPUTED_BY_METADATA_KEY],
        {},
        {'topic': 't'},
        {DISPUTED_BY_METADATA_KEY: None},
        {DISPUTED_BY_METADATA_KEY: FIRST},
        {DISPUTED_BY_METADATA_KEY: {FIRST: True}},
        {DISPUTED_BY_METADATA_KEY: []},
    ],
    ids=[
        'none', 'str', 'list', 'empty', 'absent-key', 'null-value', 'str-value', 'mapping-value',
        'empty-list',
    ],
)
def test_no_readable_mark_names_nobody(metadata: Any):
    assert disputing_record_ids(metadata) == ()


@pytest.mark.parametrize('bad', ['', '  ', None, 7, [SECOND], {'id': SECOND}])
def test_a_malformed_member_is_skipped_and_its_neighbours_are_kept(bad: Any):
    metadata = {DISPUTED_BY_METADATA_KEY: [FIRST, bad, SECOND]}

    assert disputing_record_ids(metadata) == (FIRST, SECOND)
