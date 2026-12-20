"""A related note's write side: the reference vocabulary, its protection, its index and its sweep.

PRD ``plans/write-triage-shadow-prd.md`` §3, leaf δ (task 14597). The source
note carries a server-only ``related_note`` reference naming an earlier record;
the write journal indexes it under the actual stored id.
"""

from __future__ import annotations

from typing import Any

import pytest
import pytest_asyncio
from _related_note_fixtures import (
    PROJECT,
    build_service,
    new_id,
    new_notes,
    open_journal,
    reference_for,
    seed,
)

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
from fused_memory.server.tools import create_mcp_server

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


_EARLIER_TEXT = 'On 2026-12-20 the merge lane parked behind verify for an hour.'
_SOURCE_TEXT = 'On 2026-12-20 the verify host was also short of disk; a separate cause.'
_NOTES_CATEGORY = 'observations_and_summaries'


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = await open_journal(tmp_path)
    yield j
    await j.close()


@pytest.fixture
def notes():
    return new_notes()


@pytest.fixture
def service(mock_config, build_memory_service, journal, notes):
    return build_service(build_memory_service, mock_config, notes=notes, journal=journal)


def _seed_earlier(notes) -> str:
    return seed(notes, _EARLIER_TEXT)


def _ref(earlier_id: str):
    return reference_for(earlier_id=earlier_id, earlier_text=_EARLIER_TEXT, source_text=_SOURCE_TEXT)


async def _write_source(service, earlier_id: str, **overrides: Any) -> str:
    arguments = {
        'content': _SOURCE_TEXT,
        'category': _NOTES_CATEGORY,
        'project_id': PROJECT,
        'agent_id': 'claude-task-14597',
        'related_note': _ref(earlier_id),
    }
    arguments.update(overrides)
    written = await service.add_memory(**arguments)
    [memory_id] = written.memory_ids
    return memory_id


class TestProtectedAtEveryEntryPoint:
    @pytest.mark.asyncio
    async def test_mcp_add_memory_discards_a_caller_reference(self, service, journal, notes):
        earlier_id = _seed_earlier(notes)
        server = create_mcp_server(service, write_journal=journal)

        written = await server._tool_manager.call_tool('add_memory', {
            'content': _SOURCE_TEXT,
            'category': _NOTES_CATEGORY,
            'project_id': PROJECT,
            'agent_id': 'claude-task-14597',
            'metadata': {RELATED_NOTE: _ref(earlier_id).to_payload()},
        })

        [memory_id] = written['memory_ids']
        assert RELATED_NOTE not in notes.points[memory_id]

    @pytest.mark.asyncio
    async def test_the_service_stamps_a_server_reference_without_making_a_child(self, service, notes):
        earlier_id = _seed_earlier(notes)
        ref = _ref(earlier_id)

        memory_id = await _write_source(service, earlier_id)

        stored = notes.points[memory_id]
        assert stored[RELATED_NOTE] == ref.to_payload()
        assert stored['data'] == _SOURCE_TEXT
        assert child_parent_id(stored) is None
        assert await service.count_memories_by_metadata(PROJECT, {'parent_id': earlier_id}) == 0

    @pytest.mark.parametrize('overrides', [
        {'category': 'decisions_and_rationale'},
        {'metadata': {'parent_id': '0b7e2c1a-4f3d-4c5e-9a8b-7c6d5e4f3a2b', 'kind': 'amendment'}},
    ], ids=['graphiti-primary', 'child'])
    @pytest.mark.asyncio
    async def test_a_reference_on_a_write_that_keeps_no_standalone_is_refused_before_any_write(
        self, service, journal, notes, overrides,
    ):
        earlier_id = _seed_earlier(notes)
        before = dict(notes.points)

        with pytest.raises(ValueError, match='related_note'):
            await _write_source(service, earlier_id, **overrides)

        assert notes.points == before
        assert await journal.get_mem0_intents() == []

    @pytest.mark.asyncio
    async def test_add_system_record_discards_a_caller_reference(self, service, notes):
        earlier_id = _seed_earlier(notes)

        written = await service.add_system_record(
            _SOURCE_TEXT,
            project_id=PROJECT,
            agent_id='claude-task-14597',
            category=_NOTES_CATEGORY,
            metadata={RELATED_NOTE: _ref(earlier_id).to_payload()},
        )

        [memory_id] = written.memory_ids
        assert RELATED_NOTE not in notes.points[memory_id]

    async def _update(self, server, memory_id: str, **arguments: Any) -> dict:
        updated = await server._tool_manager.call_tool('update_memory', {
            'memory_id': memory_id, 'store': 'mem0', 'project_id': PROJECT,
            'agent_id': 'claude-task-14597', **arguments,
        })
        assert updated.get('status') == 'updated', updated
        return updated

    @pytest.mark.parametrize('arguments', [
        {'metadata_patch': {RELATED_NOTE: {'earlier_id': 'forged'}, 'topic': 'related-note'}},
        {'metadata_patch': {'topic': 'related-note'}, 'metadata_delete_keys': [RELATED_NOTE]},
    ], ids=['patch', 'delete'])
    @pytest.mark.asyncio
    async def test_update_memory_can_neither_set_nor_remove_the_reference(
        self, service, journal, notes, arguments,
    ):
        earlier_id = _seed_earlier(notes)
        memory_id = await _write_source(service, earlier_id)
        server = create_mcp_server(service, write_journal=journal)

        updated = await self._update(server, memory_id, **arguments)

        assert updated['ignored_metadata_keys'] == [RELATED_NOTE]
        assert notes.points[memory_id][RELATED_NOTE] == _ref(earlier_id).to_payload()
        assert notes.points[memory_id]['topic'] == 'related-note'

    @pytest.mark.asyncio
    async def test_a_replace_carries_the_reference_over(self, service, journal, notes):
        earlier_id = _seed_earlier(notes)
        memory_id = await _write_source(service, earlier_id)
        server = create_mcp_server(service, write_journal=journal)

        await self._update(server, memory_id, metadata_mode='replace', metadata_patch={'topic': 'related-note'})

        assert notes.points[memory_id][RELATED_NOTE] == _ref(earlier_id).to_payload()
        assert notes.points[memory_id]['topic'] == 'related-note'
