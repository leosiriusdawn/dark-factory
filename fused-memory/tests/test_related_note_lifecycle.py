"""A related note's write side: the reference vocabulary, its protection, its index and its sweep.

PRD ``plans/write-triage-shadow-prd.md`` §3, leaf δ (task 14597). The source
note carries a server-only ``related_note`` reference naming an earlier record;
the write journal indexes it under the actual stored id.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import openai
import pytest
import pytest_asyncio
from _related_note_fixtures import (
    EARLIER_TEXT,
    OTHER_PROJECT,
    PROJECT,
    SOURCE_CATEGORY,
    SOURCE_TEXT,
    FailingIncidentIndex,
    IndexSpy,
    RelatedNotesStore,
    new_id,
    open_journal,
    reference_for,
    seed_earlier,
    write_source,
)
from _related_note_fixtures import index_store_fixture as index_store_fixture
from _related_note_fixtures import journal_fixture as journal_fixture
from _related_note_fixtures import notes_fixture as notes_fixture
from _related_note_fixtures import service_fixture as service_fixture

from fused_memory.maintenance.link_heal import LinkImage
from fused_memory.memory_metadata import (
    DECLARED_LINK_KEYS,
    RELATED_NOTE,
    SERVER_OWNED_KEYS,
    SERVER_STAMPED_KEYS,
    MemoryMetadataValidationError,
    RelatedNoteReference,
    child_parent_id,
    classify_unknown_keys,
    related_note_reference,
    stamp_related_note,
)
from fused_memory.server.related_notes import RelatedNotes
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.related_note_index import (
    RELATED_NOTE_LOOKUP_CAP,
    RelatedNoteIncident,
    RelatedNoteStaleness,
)
from fused_memory.services.write_journal import (
    Mem0IntentStatus,
    Mem0WriteMethod,
    WriteJournal,
    decode_mem0_intent_metadata,
)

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


def _ref(earlier_id: str):
    return reference_for(earlier_id=earlier_id, earlier_text=EARLIER_TEXT, source_text=SOURCE_TEXT)


class TestProtectedAtEveryEntryPoint:
    @pytest.mark.asyncio
    async def test_mcp_add_memory_discards_a_caller_reference(self, service, journal, notes):
        earlier_id = seed_earlier(notes)
        server = create_mcp_server(service, write_journal=journal)

        written = await server._tool_manager.call_tool('add_memory', {
            'content': SOURCE_TEXT,
            'category': SOURCE_CATEGORY,
            'project_id': PROJECT,
            'agent_id': 'claude-task-14597',
            'metadata': {RELATED_NOTE: _ref(earlier_id).to_payload()},
        })

        [memory_id] = written['memory_ids']
        assert RELATED_NOTE not in notes.points[memory_id]

    @pytest.mark.asyncio
    async def test_the_service_stamps_a_server_reference_without_making_a_child(self, service, notes):
        earlier_id = seed_earlier(notes)
        ref = _ref(earlier_id)

        memory_id = await write_source(service, earlier_id)

        stored = notes.points[memory_id]
        assert stored[RELATED_NOTE] == ref.to_payload()
        assert stored['data'] == SOURCE_TEXT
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
        earlier_id = seed_earlier(notes)
        before = dict(notes.points)

        with pytest.raises(ValueError, match='related_note'):
            await write_source(service, earlier_id, **overrides)

        assert notes.points == before
        assert await journal.get_mem0_intents() == []

    @pytest.mark.asyncio
    async def test_a_non_str_kind_is_refused_by_the_kind_validator_not_the_child_rule(
        self, mock_config, build_memory_service, journal, notes,
    ):
        mock_config.memory_metadata.enforce = True
        service = build_memory_service(mock_config, mem0=notes, write_journal=journal)
        earlier_id = seed_earlier(notes)
        before = dict(notes.points)

        with pytest.raises(MemoryMetadataValidationError) as raised:
            await write_source(
                service, earlier_id, metadata={'kind': ['amendment'], 'parent_id': _FIXED_ID},
            )

        assert 'invalid_kind_type' in {v.code for v in raised.value.violations}
        assert notes.points == before
        assert await journal.get_mem0_intents() == []

    @pytest.mark.asyncio
    async def test_a_non_str_kind_is_not_a_child_so_the_reference_is_kept(self, service, notes):
        earlier_id = seed_earlier(notes)

        memory_id = await write_source(
            service, earlier_id, metadata={'kind': ['amendment'], 'parent_id': _FIXED_ID},
        )

        assert notes.points[memory_id][RELATED_NOTE] == _ref(earlier_id).to_payload()
        assert child_parent_id(notes.points[memory_id]) is None

    @pytest.mark.asyncio
    async def test_add_system_record_discards_a_caller_reference(self, service, notes):
        earlier_id = seed_earlier(notes)

        written = await service.add_system_record(
            SOURCE_TEXT,
            project_id=PROJECT,
            agent_id='claude-task-14597',
            category=SOURCE_CATEGORY,
            metadata={RELATED_NOTE: _ref(earlier_id).to_payload()},
        )

        [memory_id] = written.memory_ids
        assert RELATED_NOTE not in notes.points[memory_id]

    async def _update(self, server, memory_id: str, **arguments: Any) -> dict:
        updated = await server._tool_manager.call_tool('update_memory', {
            'memory_id': memory_id, 'store': 'mem0', 'project_id': PROJECT,
            # A reconciliation stage: an agent id the metadata arms authorize.
            'agent_id': 'recon-stage-14597', **arguments,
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
        earlier_id = seed_earlier(notes)
        memory_id = await write_source(service, earlier_id)
        server = create_mcp_server(service, write_journal=journal)

        updated = await self._update(server, memory_id, **arguments)

        assert updated['ignored_metadata_keys'] == [RELATED_NOTE]
        assert notes.points[memory_id][RELATED_NOTE] == _ref(earlier_id).to_payload()
        assert notes.points[memory_id]['topic'] == 'related-note'

    @pytest.mark.asyncio
    async def test_a_replace_carries_the_reference_over(self, service, journal, notes):
        earlier_id = seed_earlier(notes)
        memory_id = await write_source(service, earlier_id)
        server = create_mcp_server(service, write_journal=journal)

        await self._update(server, memory_id, metadata_mode='replace', metadata_patch={'topic': 'related-note'})

        assert notes.points[memory_id][RELATED_NOTE] == _ref(earlier_id).to_payload()
        assert notes.points[memory_id]['topic'] == 'related-note'


def _rate_limited() -> openai.RateLimitError:
    request = httpx.Request('POST', 'https://api.openai.com/v1/embeddings')
    return openai.RateLimitError(
        'rate limited', response=httpx.Response(429, request=request), body=None,
    )


class _FirstAddRateLimited(RelatedNotesStore):
    """Raises a transient provider error on the first add, then stores normally."""

    def __init__(self) -> None:
        super().__init__()
        self.adds = 0

    async def add(self, content: str, scope: Any, metadata: dict | None = None) -> dict:
        self.adds += 1
        if self.adds == 1:
            raise _rate_limited()
        return await super().add(content, scope, metadata)


async def _index_by_intent(
    journal, *, source_id: str, ref, project: str = PROJECT, memory_ids: Any = 'source',
) -> None:
    """Journal a completed Mem0 intent carrying *ref*, as a landed write would."""
    intent_id = new_id()
    await journal.log_mem0_intent(
        intent_id=intent_id,
        write_op_id=new_id(),
        project_id=project,
        category=SOURCE_CATEGORY,
        content=SOURCE_TEXT,
        metadata={RELATED_NOTE: ref.to_payload()},
        payload_digest=None,
        write_method=Mem0WriteMethod.ADD,
    )
    await journal.resolve_mem0_intent(
        intent_id,
        Mem0IntentStatus.COMPLETED,
        memory_ids=[source_id] if memory_ids == 'source' else memory_ids,
    )


class TestBindingIndex:
    @pytest.mark.asyncio
    async def test_a_landed_write_indexes_its_actual_stored_id(self, service, journal, index_store, notes):
        earlier_id = seed_earlier(notes)
        ref = _ref(earlier_id)

        source_id = await write_source(service, earlier_id)

        rows = await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2)
        assert list(rows) == [earlier_id]
        [row] = rows[earlier_id]
        assert row.source_id == source_id
        assert row.project_id == PROJECT
        assert row.reference == ref
        [intent] = await journal.get_mem0_intents()
        assert decode_mem0_intent_metadata(intent)[RELATED_NOTE] == ref.to_payload()

    @pytest.mark.asyncio
    async def test_a_retried_write_indexes_once_under_the_landed_id(
        self, mock_config, build_memory_service, journal, index_store,
    ):
        notes = _FirstAddRateLimited()
        service = build_memory_service(mock_config, mem0=notes, write_journal=journal)
        earlier_id = seed_earlier(notes)

        written = await service.add_memory(
            content=SOURCE_TEXT, category=SOURCE_CATEGORY, project_id=PROJECT,
            agent_id='claude-task-14597', related_note=_ref(earlier_id),
        )

        assert written.memory_ids == []
        assert written.stores_pending_retry, written
        assert await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2) == {}

        later = datetime.now(UTC) + timedelta(hours=1)
        await service.retry_due_mem0_intents(now=later)

        [landed_id] = [memory_id for memory_id in notes.points if memory_id != earlier_id]
        [row] = (await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2))[earlier_id]
        assert row.source_id == landed_id

        await service.retry_due_mem0_intents(now=later + timedelta(hours=1))

        assert len((await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2))[earlier_id]) == 1

    @pytest.mark.asyncio
    async def test_a_completion_naming_no_ids_indexes_nothing(self, journal, index_store):
        earlier_id = new_id()

        await _index_by_intent(journal, source_id=new_id(), ref=_ref(earlier_id), memory_ids=None)

        assert await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2) == {}

    @pytest.mark.asyncio
    async def test_a_caller_forged_reference_indexes_nothing(self, service, journal, index_store, notes):
        earlier_id = seed_earlier(notes)
        server = create_mcp_server(service, write_journal=journal)

        await server._tool_manager.call_tool('add_memory', {
            'content': SOURCE_TEXT,
            'category': SOURCE_CATEGORY,
            'project_id': PROJECT,
            'agent_id': 'claude-task-14597',
            'metadata': {RELATED_NOTE: _ref(earlier_id).to_payload()},
        })

        assert await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2) == {}

    @pytest.mark.asyncio
    async def test_a_reference_scoped_to_another_project_indexes_nothing(self, service, index_store, notes):
        earlier_id = seed_earlier(notes)
        foreign = reference_for(
            earlier_id=earlier_id, earlier_text=EARLIER_TEXT, source_text=SOURCE_TEXT,
            scope=OTHER_PROJECT,
        )

        await write_source(service, earlier_id, related_note=foreign)

        assert await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2) == {}
        assert await index_store.related_note_sources(OTHER_PROJECT, [earlier_id], per_earlier=2) == {}

    @pytest.mark.asyncio
    async def test_lookup_is_bounded_per_earlier_newest_first_and_per_project(self, tmp_path):
        earlier_id, lone_earlier = new_id(), new_id()
        tied = sorted([new_id(), new_id()])
        oldest = new_id()
        clock = iter([
            datetime(2026, 12, 20, 9, 0, tzinfo=UTC),   # oldest
            datetime(2026, 12, 20, 10, 0, tzinfo=UTC),  # tied[1]
            datetime(2026, 12, 20, 10, 0, tzinfo=UTC),  # tied[0]
            datetime(2026, 12, 20, 11, 0, tzinfo=UTC),  # lone
            datetime(2026, 12, 20, 12, 0, tzinfo=UTC),  # another project's row
        ])
        journal = WriteJournal(tmp_path / 'lookup', index_clock=lambda: next(clock))
        await journal.initialize()
        try:
            await _index_by_intent(journal, source_id=oldest, ref=_ref(earlier_id))
            await _index_by_intent(journal, source_id=tied[1], ref=_ref(earlier_id))
            await _index_by_intent(journal, source_id=tied[0], ref=_ref(earlier_id))
            lone = new_id()
            await _index_by_intent(journal, source_id=lone, ref=_ref(lone_earlier))
            foreign = reference_for(
                earlier_id=earlier_id, earlier_text=EARLIER_TEXT, source_text=SOURCE_TEXT,
                scope=OTHER_PROJECT,
            )
            await _index_by_intent(journal, source_id=new_id(), ref=foreign, project=OTHER_PROJECT)

            store = journal.related_note_index_store()
            rows = await store.related_note_sources(PROJECT, [earlier_id, lone_earlier], per_earlier=2)

            assert [row.source_id for row in rows[earlier_id]] == tied
            assert [row.source_id for row in rows[lone_earlier]] == [lone]
            everything = await store.related_note_sources(PROJECT, [earlier_id], per_earlier=10)
            assert [row.source_id for row in everything[earlier_id]] == [*tied, oldest]
            with pytest.raises(ValueError, match='RELATED_NOTE_LOOKUP_CAP|1000'):
                await store.related_note_sources(
                    PROJECT, [new_id() for _ in range(RELATED_NOTE_LOOKUP_CAP + 1)], per_earlier=2,
                )
        finally:
            await journal.close()

    @pytest.mark.asyncio
    async def test_an_incident_opens_once_and_is_listed_with_its_reason(self, index_store):
        incident = RelatedNoteIncident(
            source_id=new_id(), project_id=PROJECT, earlier_id=new_id(),
            reason=RelatedNoteStaleness.MISSING,
        )

        assert await index_store.open_related_note_incidents([incident]) == 1
        assert await index_store.open_related_note_incidents([incident]) == 0

        assert list(await index_store.related_note_incidents(limit=10)) == [incident]

    @pytest.mark.asyncio
    async def test_the_index_pages_by_rowid_and_erases_named_rows(self, journal, index_store):
        earlier_id = new_id()
        sources = [new_id() for _ in range(3)]
        for source_id in sources:
            await _index_by_intent(journal, source_id=source_id, ref=_ref(earlier_id))

        first = await index_store.related_note_index_page(after=0, limit=2)
        rest = await index_store.related_note_index_page(after=first[-1].rowid, limit=2)

        assert [row.source_id for row in (*first, *rest)] == sources
        assert await index_store.erase_related_notes([sources[0], sources[2]]) == 2
        remaining = await index_store.related_note_index_page(after=0, limit=10)
        assert [row.source_id for row in remaining] == [sources[1]]


class TestIndexGuards:
    @pytest.mark.parametrize('limit', [0, -1])
    @pytest.mark.asyncio
    async def test_a_non_positive_limit_is_refused_naming_it(self, index_store, limit):
        with pytest.raises(ValueError, match=repr(limit)):
            await index_store.related_note_index_page(after=0, limit=limit)
        with pytest.raises(ValueError, match=repr(limit)):
            await index_store.related_note_incidents(limit=limit)

    @pytest.mark.asyncio
    async def test_an_undecodable_intent_is_logged_and_indexes_nothing(self, journal, index_store, caplog):
        earlier_id, source_id, intent_id = new_id(), new_id(), new_id()
        await journal.log_mem0_intent(
            intent_id=intent_id, write_op_id=new_id(), project_id=PROJECT,
            category=SOURCE_CATEGORY, content=SOURCE_TEXT,
            metadata={RELATED_NOTE: _ref(earlier_id).to_payload()},
            payload_digest=None, write_method=Mem0WriteMethod.ADD,
        )
        with sqlite3.connect(journal.db_path) as raw:
            raw.execute("UPDATE mem0_intents SET metadata = 'not json' WHERE id = ?", (intent_id,))
        raw.close()

        with caplog.at_level(logging.WARNING, logger='fused_memory.services.write_journal'):
            resolved = await journal.resolve_mem0_intent(
                intent_id, Mem0IntentStatus.COMPLETED, memory_ids=[source_id],
            )

        assert resolved
        assert await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2) == {}
        [record] = [r for r in caplog.records if 'does not decode' in r.getMessage()]
        assert intent_id in record.getMessage()
        assert source_id in record.getMessage()

    @pytest.mark.asyncio
    async def test_an_index_fault_never_unresolves_a_landed_intent(self, faulty_journal, caplog):
        earlier_id, source_id, intent_id = new_id(), new_id(), new_id()
        await faulty_journal.log_mem0_intent(
            intent_id=intent_id, write_op_id=new_id(), project_id=PROJECT,
            category=SOURCE_CATEGORY, content=SOURCE_TEXT,
            metadata={RELATED_NOTE: _ref(earlier_id).to_payload()},
            payload_digest=None, write_method=Mem0WriteMethod.ADD,
        )

        with caplog.at_level(logging.WARNING, logger='fused_memory.services.write_journal'):
            resolved = await faulty_journal.resolve_mem0_intent(
                intent_id, Mem0IntentStatus.COMPLETED, memory_ids=[source_id],
            )

        assert resolved is True
        [intent] = await faulty_journal.get_mem0_intents()
        assert intent['status'] == Mem0IntentStatus.COMPLETED
        store = faulty_journal.related_note_index_store()
        assert await store.related_note_sources(PROJECT, [earlier_id], per_earlier=2) == {}
        assert faulty_journal.journal_drop_stats()['by_operation'] == {'related_note_index': 1}
        naming_both = [
            r for r in caplog.records if intent_id in r.getMessage() and source_id in r.getMessage()
        ]
        assert len(naming_both) == 1
        # The log names the fault's class only: its message could carry record text.
        assert _INDEX_FAULT_TEXT not in caplog.text


#: The message every index fault below carries; the journal's log must never repeat it.
_INDEX_FAULT_TEXT = 'fault text the journal log must not repeat'


async def _journal_with_the_index_clock_down(tmp_path: Path) -> WriteJournal:
    """The index step raises before it runs any statement."""

    def clock_down() -> datetime:
        raise RuntimeError(_INDEX_FAULT_TEXT)

    journal = WriteJournal(tmp_path / 'faulty', index_clock=clock_down)
    await journal.initialize()
    return journal


async def _journal_failing_after_the_row_is_written(tmp_path: Path) -> WriteJournal:
    """The index step raises after its row is written.

    ``RAISE(FAIL)`` keeps the changes its statement already made, so only the
    rollback to the index savepoint takes the row out again.
    """
    journal = await open_journal(tmp_path, 'faulty')
    with sqlite3.connect(journal.db_path) as raw:
        raw.execute(
            'CREATE TRIGGER related_note_refs_fault AFTER INSERT ON related_note_refs '
            f"BEGIN SELECT RAISE(FAIL, '{_INDEX_FAULT_TEXT}'); END"
        )
    raw.close()
    return journal


@pytest_asyncio.fixture(
    name='faulty_journal',
    params=[_journal_with_the_index_clock_down, _journal_failing_after_the_row_is_written],
    ids=['clock', 'after_insert'],
)
async def faulty_journal_fixture(
    request: pytest.FixtureRequest, tmp_path: Path,
) -> AsyncIterator[WriteJournal]:
    opened = await request.param(tmp_path)
    yield opened
    await opened.close()


class _IncidentBeforeErase(IndexSpy):
    """Records the order of incident opening and erasure."""

    def __init__(self, store) -> None:
        super().__init__(store)
        self.calls: list[str] = []

    async def open_related_note_incidents(self, incidents):
        self.calls.append('open')
        return await super().open_related_note_incidents(incidents)

    async def erase_related_notes(self, source_ids):
        self.calls.append('erase')
        return await super().erase_related_notes(source_ids)


class TestOrphanSweep:
    @pytest.mark.asyncio
    async def test_a_deleted_source_opens_an_incident_before_its_row_is_erased(
        self, service, index_store, notes,
    ):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        notes.points.pop(source_id)
        spy = _IncidentBeforeErase(index_store)
        related = RelatedNotes(spy, service)

        report = await related.sweep_orphans(after=0, limit=10)

        assert (report.scanned, report.erased, report.incidents_opened) == (1, 1, 1)
        assert spy.calls == ['open', 'erase']
        [incident] = await index_store.related_note_incidents(limit=10)
        assert (incident.source_id, incident.earlier_id, incident.reason) == (
            source_id, earlier_id, RelatedNoteStaleness.MISSING,
        )
        assert await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2) == {}

        again = await related.sweep_orphans(after=0, limit=10)
        assert (again.erased, again.incidents_opened) == (0, 0)
        assert len(await index_store.related_note_incidents(limit=10)) == 1

    @pytest.mark.asyncio
    async def test_a_deleted_earlier_erases_the_row_without_an_incident(self, service, index_store, notes):
        earlier_id = seed_earlier(notes)
        await write_source(service, earlier_id)
        notes.points.pop(earlier_id)

        report = await RelatedNotes(index_store, service).sweep_orphans(after=0, limit=10)

        assert (report.scanned, report.erased, report.incidents_opened) == (1, 1, 0)
        assert await index_store.related_note_incidents(limit=10) == ()
        assert await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2) == {}

    @pytest.mark.asyncio
    async def test_rows_whose_ends_are_valid_are_untouched(self, service, index_store, notes):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)

        report = await RelatedNotes(index_store, service).sweep_orphans(after=0, limit=10)

        assert (report.scanned, report.erased, report.incidents_opened) == (1, 0, 0)
        [row] = (await index_store.related_note_sources(PROJECT, [earlier_id], per_earlier=2))[earlier_id]
        assert row.source_id == source_id

    @pytest.mark.asyncio
    async def test_limit_bounds_each_pass_and_next_after_pages_through(self, service, index_store, notes):
        sources = [await write_source(service, seed_earlier(notes)) for _ in range(3)]
        notes.points.pop(sources[2])
        related = RelatedNotes(index_store, service)

        first = await related.sweep_orphans(after=0, limit=2)
        second = await related.sweep_orphans(after=first.next_after, limit=2)
        third = await related.sweep_orphans(after=second.next_after, limit=2)

        assert (first.scanned, first.erased) == (2, 0)
        assert (second.scanned, second.erased) == (1, 1)
        assert (third.scanned, third.erased, third.next_after) == (0, 0, second.next_after)
        remaining = await index_store.related_note_index_page(after=0, limit=10)
        assert [row.source_id for row in remaining] == sources[:2]

    @pytest.mark.asyncio
    async def test_status_reflects_the_sweep(self, service, index_store, notes):
        orphaned_source = await write_source(service, seed_earlier(notes))
        gone_earlier = seed_earlier(notes)
        await write_source(service, gone_earlier)
        notes.points.pop(orphaned_source)
        notes.points.pop(gone_earlier)
        related = RelatedNotes(index_store, service)

        await related.sweep_orphans(after=0, limit=10)

        status = related.status()
        assert status.orphans_erased == 2
        assert status.incidents_opened == 1

    @pytest.mark.asyncio
    async def test_an_incident_that_fails_to_open_raises_and_erases_nothing(
        self, service, index_store, notes,
    ):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        notes.points.pop(source_id)
        index = FailingIncidentIndex(index_store)
        related = RelatedNotes(index, service)

        with pytest.raises(RuntimeError, match='incident table locked'):
            await related.sweep_orphans(after=0, limit=10)

        assert index.attempts == 1
        [row] = await index_store.related_note_index_page(after=0, limit=10)
        assert row.source_id == source_id
        assert related.status().orphans_erased == 0
