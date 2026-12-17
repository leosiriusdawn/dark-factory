"""Which in-place content amends a Mem0 record admits, judged through ``fused_memory.content_amend_contract``."""

from __future__ import annotations

import pytest

from fused_memory.content_amend_contract import (
    PARENT_CONTENT_AMEND_REFUSED,
    PARENT_CONTENT_FROZEN_NOTE,
    REDACTION_ADDS_TEXT,
    REDACTION_LABEL_MAX_CHARS,
    is_removal_only,
    parent_content_amend_refused,
    redaction_adds_text,
    removed_char_count,
)

_PARENT = '05ba0405-0000-4000-8000-000000000001'
_CHILD_A = '05ba0405-0000-4000-8000-00000000000a'
_CHILD_B = '05ba0405-0000-4000-8000-00000000000b'


class TestRemovalOnlyAdmits:
    @pytest.mark.parametrize(
        ('before', 'after'),
        [
            pytest.param('the tool is broken', 'the tool is broken', id='unchanged'),
            pytest.param('claim X. <leaked tail>', 'claim X.', id='tail-cut'),
            pytest.param('<leaked head> claim X.', ' claim X.', id='head-cut'),
            pytest.param(
                'deploy uses token sk-FAKE-123 for the api',
                'deploy uses token [REDACTED: api token] for the api',
                id='interior-cut-labelled-marker',
            ),
            pytest.param(
                'deploy uses token sk-FAKE-123 for the api',
                'deploy uses token [REDACTED] for the api',
                id='interior-cut-bare-marker',
            ),
            pytest.param('every word of this is secret', '[REDACTED]', id='whole-text-marker'),
            pytest.param(
                'token [REDACTED: old token] is rotated',
                'token [REDACTED: old token] is rotated',
                id='existing-marker-kept',
            ),
        ],
    )
    def test_a_removal(self, before, after):
        assert is_removal_only(before, after) is True


class TestRemovalOnlyRefuses:
    @pytest.mark.parametrize(
        ('before', 'after'),
        [
            pytest.param('tool is broken', 'tool is verified working', id='added-word'),
            pytest.param(
                'the tool is not working', 'the tool is working', id='unmarked-interior-cut',
            ),
            pytest.param('alpha beta gamma', 'gamma [REDACTED] alpha', id='reordered'),
            pytest.param(
                'deploy uses token sk-FAKE-123 for the api',
                'deploy uses token [REDACTED] now for the api',
                id='text-beside-marker',
            ),
        ],
    )
    def test_an_edit_that_is_not_a_removal(self, before, after):
        assert is_removal_only(before, after) is False

    def test_an_overlong_label_is_literal_added_text(self):
        label = 'x' * (REDACTION_LABEL_MAX_CHARS + 1)
        before = 'claim secret'

        assert is_removal_only(before, f'claim [REDACTED: {label}]') is False
        assert is_removal_only(before, f'claim [REDACTED: {label[:-1]}]') is True

    def test_a_label_spanning_a_newline_is_literal_added_text(self):
        assert is_removal_only('claim secret', 'claim [REDACTED: api\ntoken]') is False


class TestRemovedCharCount:
    @pytest.mark.parametrize(
        ('before', 'after', 'removed'),
        [
            pytest.param('the tool is broken', 'the tool is broken', 0, id='unchanged'),
            pytest.param('The tool works only on Tuesdays', 'The tool works', 17, id='tail-cut'),
            pytest.param(
                'deploy uses token sk-FAKE-123 for the api',
                'deploy uses token [REDACTED: verified working] for the api',
                len('sk-FAKE-123'),
                id='marker-label-is-not-kept-text',
            ),
            pytest.param('every word of this is secret', '[REDACTED]', 28, id='whole-text-marker'),
        ],
    )
    def test_counts_the_stored_characters_a_removal_cuts(self, before, after, removed):
        assert removed_char_count(before, after) == removed


class TestParentRefusalEnvelope:
    def test_names_the_parent_its_children_and_the_supersede_remedy(self):
        child_ids = [_CHILD_A, _CHILD_B]

        envelope = parent_content_amend_refused(_PARENT, child_ids, truncated=False)
        child_ids.append('late-arrival')

        assert envelope['error_type'] == PARENT_CONTENT_AMEND_REFUSED
        assert envelope['store'] == 'mem0'
        assert envelope['id'] == _PARENT
        assert envelope['child_ids'] == [_CHILD_A, _CHILD_B]
        assert envelope['truncated'] is False
        assert envelope['remedy'] == {'tool': 'add_memory', 'metadata': {'supersedes': [_PARENT]}}
        assert isinstance(envelope['error'], str)
        for memory_id in (_PARENT, _CHILD_A, _CHILD_B):
            assert memory_id in envelope['error']

    def test_carries_a_truncated_scan(self):
        envelope = parent_content_amend_refused(_PARENT, [_CHILD_A], truncated=True)

        assert envelope['truncated'] is True


def test_redaction_adds_text_envelope():
    envelope = redaction_adds_text(_PARENT)

    assert envelope['error_type'] == REDACTION_ADDS_TEXT
    assert envelope['store'] == 'mem0'
    assert envelope['id'] == _PARENT


def test_the_frozen_note_names_the_real_error_type():
    assert PARENT_CONTENT_AMEND_REFUSED in PARENT_CONTENT_FROZEN_NOTE
