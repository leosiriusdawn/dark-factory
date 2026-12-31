"""The dispute mark: its two keys' standing in the metadata vocabulary."""

from __future__ import annotations

from typing import Any

import pytest

from fused_memory.memory_metadata import (
    DISPUTED_BY_METADATA_KEY,
    DISPUTES_METADATA_KEY,
    child_parent_id,
    classify_unknown_keys,
    disputed_record_id,
    validate_memory_metadata,
)

NEW_ID = '0f6c2a4e-8b1d-4c3e-9a7f-5d2e1b0c9a8f'
OLD = '11111111-2222-3333-4444-555555555555'


class TestTheMarkKeysAreQuietVocabulary:
    @pytest.mark.parametrize(
        'metadata',
        [{DISPUTED_BY_METADATA_KEY: [NEW_ID]}, {DISPUTES_METADATA_KEY: OLD}],
        ids=['disputed-by', 'disputes'],
    )
    def test_neither_key_is_a_violation_or_an_unknown_key(self, metadata):
        assert validate_memory_metadata(metadata) == []
        assert classify_unknown_keys(metadata) == []

    def test_the_disputed_record_is_read_back(self):
        assert disputed_record_id({DISPUTES_METADATA_KEY: OLD}) == OLD

    @pytest.mark.parametrize(
        'metadata',
        [
            None,
            OLD,
            {},
            {'topic': 't'},
            {DISPUTES_METADATA_KEY: None},
            {DISPUTES_METADATA_KEY: ''},
            {DISPUTES_METADATA_KEY: [OLD]},
        ],
        ids=['none', 'str', 'empty', 'absent-key', 'null-value', 'empty-str', 'list-value'],
    )
    def test_anything_else_names_no_disputed_record(self, metadata: Any):
        assert disputed_record_id(metadata) is None

    def test_the_disputed_record_is_not_a_parent(self):
        assert child_parent_id({DISPUTES_METADATA_KEY: OLD, 'kind': 'amendment'}) is None
