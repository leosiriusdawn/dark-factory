"""A related note's write side: the reference vocabulary, its protection, its index and its sweep.

PRD ``plans/write-triage-shadow-prd.md`` §3, leaf δ (task 14597). The source
note carries a server-only ``related_note`` reference naming an earlier record;
the write journal indexes it under the actual stored id.
"""

from __future__ import annotations

import pytest
from _related_note_fixtures import PROJECT, new_id, reference_for

from fused_memory.maintenance.link_heal import LinkImage
from fused_memory.memory_metadata import (
    DECLARED_LINK_KEYS,
    RELATED_NOTE,
    SERVER_OWNED_KEYS,
    SERVER_STAMPED_KEYS,
    RelatedNoteReference,
    classify_unknown_keys,
    related_note_reference,
    stamp_related_note,
)
from fused_memory.server.grouped_read import child_parent_id

_HEX = 'a' * 64
_FIXED_ID = '0b7e2c1a-4f3d-4c5e-9a8b-7c6d5e4f3a2b'


def _valid(**overrides) -> dict:
    fields = {
        'earlier_id': _FIXED_ID,
        'scope': PROJECT,
        'source_digest': _HEX,
        'earlier_digest': 'b' * 64,
        'policy_version': 'write_triage_candidate_prompts_v1',
    }
    fields.update(overrides)
    return fields


class TestReferenceVocabulary:
    def test_the_key_is_server_stamped_and_server_owned(self):
        assert RELATED_NOTE == 'related_note'
        assert RELATED_NOTE in SERVER_STAMPED_KEYS
        assert RELATED_NOTE in SERVER_OWNED_KEYS
        assert DECLARED_LINK_KEYS <= SERVER_OWNED_KEYS
        assert classify_unknown_keys({RELATED_NOTE: {'earlier_id': new_id()}}) == []

    @pytest.mark.parametrize(('field', 'value'), [
        ('earlier_id', 'abc123'),
        ('earlier_id', _FIXED_ID.replace('-', '')),
        ('source_digest', 'A' * 64),
        ('source_digest', 'a' * 63),
        ('earlier_digest', 'g' * 64),
        ('earlier_digest', ''),
        ('scope', ''),
        ('policy_version', ''),
    ])
    def test_a_malformed_field_is_refused_naming_field_and_value(self, field, value):
        with pytest.raises(ValueError) as caught:
            RelatedNoteReference(**_valid(**{field: value}))
        assert field in str(caught.value)
        assert repr(value) in str(caught.value)

    def test_stamp_writes_the_payload_form_and_the_reader_returns_it(self):
        ref = reference_for(earlier_id=new_id(), earlier_text='earlier', source_text='source')
        meta: dict = {'category': 'observations_and_summaries'}

        stamp_related_note(meta, ref)

        assert meta[RELATED_NOTE] == ref.to_payload()
        assert isinstance(meta[RELATED_NOTE], dict)
        assert related_note_reference(meta) == ref
        assert RelatedNoteReference.from_payload(ref.to_payload()) == ref

    def test_stamping_none_removes_a_caller_value(self):
        meta = {RELATED_NOTE: _valid(), 'category': 'observations_and_summaries'}

        stamp_related_note(meta, None)

        assert meta == {'category': 'observations_and_summaries'}

    @pytest.mark.parametrize('stored', [
        'not a mapping',
        ['a', 'list'],
        {key: value for key, value in _valid().items() if key != 'scope'},
        _valid(source_digest='not-hex'),
        _valid(earlier_id=7),
    ])
    def test_a_malformed_stored_value_reads_as_none_and_reports_once(self, stored):
        reports: list[str] = []

        assert related_note_reference({RELATED_NOTE: stored}, on_malformed=reports.append) is None
        assert len(reports) == 1

    def test_an_absent_key_reads_as_none_without_a_report(self):
        reports: list[str] = []

        assert related_note_reference({}, on_malformed=reports.append) is None
        assert reports == []

    def test_a_reference_is_not_a_link(self):
        payload = {RELATED_NOTE: _valid(), 'category': 'observations_and_summaries'}

        assert child_parent_id(payload) is None
        assert LinkImage.from_metadata(payload).as_dict() == {}
