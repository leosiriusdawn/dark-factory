"""A related note's read side: the pure renderer and the live decoration of reads.

PRD ``plans/write-triage-shadow-prd.md`` §3, leaf δ (task 14597). A standalone
note that a write-triage separation bound to an earlier record is shown beside
that earlier record, in a labelled ``related_notes`` field, without grouping
the standalone hit under it.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Sequence
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _related_note_fixtures import (
    EARLIER_CATEGORY,
    EARLIER_TEXT,
    OTHER_PROJECT,
    PROJECT,
    SOURCE_CATEGORY,
    SOURCE_TEXT,
    CountingIncidentIndex,
    FailingIncidentIndex,
    IndexSpy,
    LookupCountingIndex,
    call_tool,
    new_id,
    reference_for,
    seed,
    seed_earlier,
    write_source,
)
from _related_note_fixtures import index_store_fixture as index_store_fixture
from _related_note_fixtures import journal_fixture as journal_fixture
from _related_note_fixtures import notes_fixture as notes_fixture
from _related_note_fixtures import service_fixture as service_fixture
from mcp.server.fastmcp import FastMCP

from fused_memory.memory_metadata import RELATED_NOTE
from fused_memory.server.grouped_read import (
    DEFAULT_AMENDMENT_TEXT_CHARS,
    MATCHED_CHILDREN_KEY,
    amendment_text,
)
from fused_memory.server.related_notes import (
    CANDIDATES_PER_EARLIER,
    HYDRATION_CAP,
    PER_EARLIER_LIMIT,
    PER_REPLY_LIMIT,
    RELATED_NOTE_LABEL,
    RELATED_NOTES_KEY,
    RELATED_NOTES_UNAVAILABLE_KEY,
    Projection,
    ReadSurface,
    RelatedNote,
    RelatedNotes,
    project_related_notes,
)
from fused_memory.server.tools import create_mcp_server
from fused_memory.server.write_triage_judge import resolve_judge_field_chars
from fused_memory.services.related_note_index import (
    RelatedNoteIncident,
    RelatedNoteIndexStore,
    RelatedNoteStaleness,
)
from fused_memory.utils.clip_disclosure import TRUNCATION_FACTS_KEY

CAP = DEFAULT_AMENDMENT_TEXT_CHARS


def _hit(memory_id: str, text: str = 'earlier advice', **extra: Any) -> dict[str, Any]:
    """A search-reply-shaped Mem0 entry."""
    return {
        'id': memory_id,
        'content': text,
        'source_store': 'mem0',
        'metadata': {'category': 'observations_and_summaries'},
        'relevance_score': 0.5,
        **extra,
    }


def _note(
    earlier_id: str,
    *,
    source_id: str | None = None,
    text: str = 'a separate warning about the same advice',
    created_at: str = '2026-12-01T00:00:00+00:00',
    origin: dict[str, str] | None = None,
) -> RelatedNote:
    return RelatedNote(
        source_id=source_id or new_id(),
        earlier_id=earlier_id,
        text=text,
        created_at=created_at,
        origin=origin or {},
    )


def _project(entries: list[dict[str, Any]], notes: list[RelatedNote], *,
             surface: ReadSurface = ReadSurface.SEARCH, text_cap: int = CAP) -> Projection:
    return project_related_notes(entries, notes, surface=surface, text_cap=text_cap)


def _previews(entry: dict[str, Any]) -> list[dict[str, Any]]:
    return entry.get(RELATED_NOTES_KEY, [])


def _filler(length: int) -> str:
    """*length* chars of single-spaced words: no whitespace run, so a raw position is a normalized one."""
    return ('lorem ' * (length // 6 + 1))[:length]


def _text_with_spans(ends: list[int], length: int) -> tuple[str, list[str]]:
    """A text of *length* chars whose quoted safety spans end at each of *ends*."""
    parts: list[str] = []
    spans: list[str] = []
    position = 0
    for index, end in enumerate(ends):
        span = f'"warning {index}: never run the migration twice"'
        parts.append(_filler(end - len(span) - position))
        parts.append(span)
        spans.append(span)
        position = end
    parts.append(_filler(length - position))
    text = ''.join(parts)
    assert len(text) == length
    for span, end in zip(spans, ends, strict=True):
        assert text.index(span) + len(span) == end
    return text, spans


class TestProjection:
    def test_an_earlier_alone_gains_one_labelled_preview_and_the_input_is_untouched(self) -> None:
        earlier = new_id()
        entries = [_hit(earlier)]
        before = copy.deepcopy(entries)
        note = RelatedNote.from_record(earlier, {
            'id': new_id(),
            'content': 'a separate warning',
            'metadata': {
                'data': 'a separate warning',
                'created_at': '2026-12-02T00:00:00+00:00',
                'src_project': 'reify',
                'hash': 'abc123',
                'user_id': PROJECT,
                'category': 'observations_and_summaries',
            },
        })

        projection = _project(entries, [note])

        assert entries == before
        assert projection.entries is not entries
        [entry] = projection.entries
        assert {key: value for key, value in entry.items() if key != RELATED_NOTES_KEY} == before[0]
        assert _previews(entry) == [{
            'label': RELATED_NOTE_LABEL,
            'id': note.source_id,
            'content': amendment_text('a separate warning', CAP),
            'created_at': '2026-12-02T00:00:00+00:00',
            'metadata': {'src_project': 'reify'},
        }]
        assert projection.capacity_suppressed == 0

    def test_a_source_with_no_origin_tags_carries_no_metadata_key(self) -> None:
        earlier = new_id()
        [entry] = _project([_hit(earlier)], [_note(earlier)]).entries
        [preview] = _previews(entry)
        assert 'metadata' not in preview
        assert TRUNCATION_FACTS_KEY not in preview

    @pytest.mark.parametrize('source_first', [True, False])
    def test_a_visible_source_suppresses_the_preview_in_either_hit_order(self, source_first: bool) -> None:
        earlier, source = new_id(), new_id()
        hits = [_hit(source, 'the warning'), _hit(earlier)]
        entries = hits if source_first else list(reversed(hits))
        before = copy.deepcopy(entries)

        projection = _project(entries, [_note(earlier, source_id=source)])

        assert projection.entries == before
        assert projection.capacity_suppressed == 0

    @pytest.mark.parametrize('block_key', ['amendments', MATCHED_CHILDREN_KEY])
    def test_a_source_inside_the_earliers_grouped_block_suppresses_the_preview(self, block_key: str) -> None:
        earlier, source = new_id(), new_id()
        entries = [_hit(earlier, grouped={block_key: [{'id': source, 'content': 'the warning'}]})]
        before = copy.deepcopy(entries)

        assert _project(entries, [_note(earlier, source_id=source)]).entries == before

    def test_two_newest_per_earlier_with_a_source_id_tie_break(self) -> None:
        earlier = new_id()
        ids = sorted(new_id() for _ in range(3))
        notes = [
            _note(earlier, source_id=ids[2], created_at='2026-12-03T00:00:00+00:00'),
            _note(earlier, source_id=ids[1], created_at='2026-12-03T00:00:00+00:00'),
            _note(earlier, source_id=ids[0], created_at='2026-12-01T00:00:00+00:00'),
        ]

        projection = _project([_hit(earlier)], notes)

        assert [preview['id'] for preview in _previews(projection.entries[0])] == [ids[1], ids[2]]
        assert PER_EARLIER_LIMIT == 2
        assert projection.capacity_suppressed == 1

    def test_four_previews_per_reply_filled_in_rank_order(self) -> None:
        earliers = [new_id() for _ in range(3)]
        notes = [
            _note(earlier, created_at=f'2026-12-0{day}T00:00:00+00:00')
            for earlier in reversed(earliers)
            for day in (1, 2)
        ]

        projection = _project([_hit(earlier) for earlier in earliers], notes)

        assert [len(_previews(entry)) for entry in projection.entries] == [2, 2, 0]
        assert RELATED_NOTES_KEY not in projection.entries[2]
        assert PER_REPLY_LIMIT == 4
        assert projection.capacity_suppressed == 2

    def test_one_hop_only(self) -> None:
        earlier, first, second = new_id(), new_id(), new_id()
        notes = [
            _note(earlier, source_id=first, text='first warning'),
            _note(first, source_id=second, text='second warning'),
        ]

        [entry] = _project([_hit(earlier)], notes).entries

        [preview] = _previews(entry)
        assert preview['id'] == first
        assert RELATED_NOTES_KEY not in preview
        assert 'second warning' not in repr(entry)

    def test_a_long_warning_shows_every_span_within_the_cap_verbatim(self) -> None:
        earlier = new_id()
        text, spans = _text_with_spans([324, 665, 924, 3990], CAP)

        [entry] = _project([_hit(earlier)], [_note(earlier, text=text)]).entries

        [preview] = _previews(entry)
        assert preview['content'] == text
        for span in spans:
            assert span in preview['content']
        assert TRUNCATION_FACTS_KEY not in preview

    def test_a_warning_longer_than_the_cap_is_cut_and_says_so(self) -> None:
        earlier = new_id()
        text, spans = _text_with_spans([324, 665, 924, 3990, CAP + 400], CAP + 500)

        [entry] = _project([_hit(earlier)], [_note(earlier, text=text)]).entries

        [preview] = _previews(entry)
        assert preview['content'] == amendment_text(text, CAP)
        assert preview['content'] != text
        for span in spans[:4]:
            assert span in preview['content']
        assert spans[4] not in preview['content']
        assert preview[TRUNCATION_FACTS_KEY] == [{'field': 'content', 'cap': CAP, 'elided': 500}]

    def test_exact_surface_reads_memory_id_and_treats_the_parent_group_as_visible(self) -> None:
        earlier, parent, sibling, matched, unrelated = (new_id() for _ in range(5))
        reply = {
            'found': True,
            'memory_id': earlier,
            'project_id': PROJECT,
            'content': 'earlier advice',
            'metadata': {'parent_id': parent, 'kind': 'amendment'},
            'grouped': {'parent': {
                'id': parent,
                'amendments': [{'id': sibling, 'content': 'sibling'}],
                MATCHED_CHILDREN_KEY: [{'id': matched, 'content': 'matched'}],
            }},
        }
        notes = [
            _note(earlier, source_id=parent),
            _note(earlier, source_id=sibling),
            _note(earlier, source_id=matched),
            _note(earlier, source_id=unrelated),
        ]

        [entry] = _project([reply], notes, surface=ReadSurface.EXACT).entries

        assert [preview['id'] for preview in _previews(entry)] == [unrelated]
        assert entry['grouped'] == reply['grouped']

    def test_exact_surface_ignores_an_id_key(self) -> None:
        earlier = new_id()
        [entry] = _project([_hit(earlier)], [_note(earlier)], surface=ReadSurface.EXACT).entries
        assert RELATED_NOTES_KEY not in entry

    def test_metadata_surface_reads_raw_records_by_id(self) -> None:
        earlier, source, other = new_id(), new_id(), new_id()
        records = [
            {'id': earlier, 'content': 'earlier advice', 'metadata': {'data': 'earlier advice'}},
            {'id': other, 'content': 'other', 'metadata': {'data': 'other'}},
        ]
        projection = _project(records, [_note(earlier, source_id=source)], surface=ReadSurface.METADATA)

        assert [preview['id'] for preview in _previews(projection.entries[0])] == [source]
        assert RELATED_NOTES_KEY not in projection.entries[1]

        visible = [*records, {'id': source, 'content': 'w', 'metadata': {}}]
        assert _project(visible, [_note(earlier, source_id=source)],
                        surface=ReadSurface.METADATA).entries == visible


# ---------------------------------------------------------------------------
# Live decoration through the MCP tools, over a real MemoryService and journal.
# ---------------------------------------------------------------------------

@pytest.fixture
def related(service, index_store) -> RelatedNotes:
    return RelatedNotes(index_store, service)


@pytest.fixture
def decorated(service, journal, related) -> FastMCP:
    return create_mcp_server(service, write_journal=journal, related_notes=related)


@pytest.fixture
def baseline(service, journal) -> FastMCP:
    return create_mcp_server(service, write_journal=journal)


async def _search(server: FastMCP, **arguments: Any) -> dict[str, Any]:
    return await call_tool(server, 'search', query='merge lane verify', stores=['mem0'], **arguments)


async def _search_earlier_alone(server: FastMCP, **arguments: Any) -> dict[str, Any]:
    return await _search(server, categories=[EARLIER_CATEGORY], **arguments)


def _without_previews(reply: dict[str, Any], *, key: str = 'results') -> dict[str, Any]:
    stripped = {name: value for name, value in reply.items() if name != RELATED_NOTES_UNAVAILABLE_KEY}
    stripped[key] = [
        {name: value for name, value in entry.items() if name != RELATED_NOTES_KEY}
        for entry in reply[key]
    ]
    return stripped


def _entry(reply: dict[str, Any], memory_id: str, *, key: str = 'results', id_key: str = 'id') -> dict[str, Any]:
    [entry] = [entry for entry in reply[key] if entry.get(id_key) == memory_id]
    return entry


def _decorated_entries(reply: dict[str, Any], *, key: str = 'results') -> list[dict[str, Any]]:
    return [entry for entry in reply[key] if RELATED_NOTES_KEY in entry]


def _stale(related: RelatedNotes) -> dict[RelatedNoteStaleness, int]:
    return {reason: count for reason, count in related.status().stale.items() if count}


async def _incident_reasons(index_store: RelatedNoteIndexStore) -> dict[str, RelatedNoteStaleness]:
    incidents = await index_store.related_note_incidents(limit=10)
    return {incident.source_id: incident.reason for incident in incidents}


class _BlockingIncidentIndex(IndexSpy):
    """The store, except that opening incidents waits for *release* and reports one opened.

    *all_waiting* is set once *readers* calls are parked, so two reads overlap
    inside ``open_related_note_incidents`` with no sleep.
    """

    def __init__(self, store: RelatedNoteIndexStore, *, readers: int) -> None:
        super().__init__(store)
        self._readers = readers
        self.calls = 0
        self.all_waiting = asyncio.Event()
        self.release = asyncio.Event()

    async def open_related_note_incidents(self, incidents: Any) -> int:
        self.calls += 1
        if self.calls == self._readers:
            self.all_waiting.set()
        await self.release.wait()
        return 1


class TestSearchDecoration:
    @pytest.mark.parametrize('source_first', [True, False])
    @pytest.mark.asyncio
    async def test_direct_hit_order(self, service, notes, decorated, baseline, source_first):
        earlier_id = seed(notes, EARLIER_TEXT, category=SOURCE_CATEGORY)
        source_id = await write_source(service, earlier_id)
        # The source is inserted after the earlier; moving one to the end sets the order.
        moved = earlier_id if source_first else source_id
        notes.points[moved] = notes.points.pop(moved)

        reply = await _search(decorated)

        ranked = [entry['id'] for entry in reply['results']]
        assert ranked == ([source_id, earlier_id] if source_first else [earlier_id, source_id])
        assert _decorated_entries(reply) == []
        assert reply == await _search(baseline)

    @pytest.mark.asyncio
    async def test_an_earlier_alone_shows_one_labelled_preview_and_nothing_else_changes(
        self, service, notes, decorated, baseline,
    ):
        earlier_id = seed_earlier(notes)
        seed(notes, 'An amendment child of the earlier advice.', category=SOURCE_CATEGORY,
             parent_id=earlier_id, kind='amendment')
        source_id = await write_source(service, earlier_id)

        reply = await _search_earlier_alone(decorated)
        plain = await _search_earlier_alone(baseline)

        [entry] = _decorated_entries(reply)
        assert entry['id'] == earlier_id
        [preview] = entry[RELATED_NOTES_KEY]
        assert preview['label'] == RELATED_NOTE_LABEL
        assert preview['id'] == source_id
        assert preview['content'] == SOURCE_TEXT
        assert entry['grouped']['amendments'], entry
        assert _without_previews(reply) == plain
        assert RELATED_NOTES_UNAVAILABLE_KEY not in reply

    @pytest.mark.asyncio
    async def test_a_source_with_a_non_str_kind_keeps_its_preview(self, service, notes, decorated):
        # A non-str kind is not a child (memory_metadata.child_parent_id); an
        # unrelated parent id keeps the earlier record's own grouping out of it.
        earlier_id = seed_earlier(notes)
        source_id = await write_source(
            service, earlier_id, metadata={'kind': ['amendment'], 'parent_id': new_id()},
        )

        reply = await _search_earlier_alone(decorated)

        entry = _entry(reply, earlier_id)
        assert [preview['id'] for preview in entry.get(RELATED_NOTES_KEY, [])] == [source_id]
        assert RELATED_NOTES_UNAVAILABLE_KEY not in reply

    @pytest.mark.asyncio
    async def test_a_missing_source_counts_and_opens_an_incident(self, service, notes, index_store, decorated, related):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        notes.points.pop(source_id)

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {RelatedNoteStaleness.MISSING: 1}
        assert await _incident_reasons(index_store) == {source_id: RelatedNoteStaleness.MISSING}

    @pytest.mark.asyncio
    async def test_concurrent_reads_count_every_incident_they_open(self, service, notes, journal, index_store):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        notes.points.pop(source_id)
        index = _BlockingIncidentIndex(index_store, readers=2)
        related = RelatedNotes(index, service)
        server = create_mcp_server(service, write_journal=journal, related_notes=related)

        async def release_when_both_wait() -> None:
            await index.all_waiting.wait()
            index.release.set()

        await asyncio.gather(
            _search_earlier_alone(server), _search_earlier_alone(server), release_when_both_wait(),
        )

        assert index.calls == 2
        assert related.status().incidents_opened == 2

    @pytest.mark.asyncio
    async def test_an_edited_source_counts_and_opens_an_incident(self, service, notes, index_store, decorated, related):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        notes.points[source_id]['data'] = 'An edited warning that no longer says the same thing.'

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {RelatedNoteStaleness.EDITED: 1}
        assert await _incident_reasons(index_store) == {source_id: RelatedNoteStaleness.EDITED}

    @pytest.mark.asyncio
    async def test_an_edited_earlier_counts_without_an_incident(self, service, notes, index_store, decorated, related):
        earlier_id = seed_earlier(notes)
        await write_source(service, earlier_id)
        notes.points[earlier_id]['data'] = 'The earlier advice, rewritten since the warning was bound.'

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {RelatedNoteStaleness.EDITED: 1}
        assert await _incident_reasons(index_store) == {}

    @pytest.mark.asyncio
    async def test_a_reparented_source_counts_and_opens_an_incident(
        self, service, notes, index_store, decorated, related,
    ):
        earlier_id = seed_earlier(notes)
        unrelated_id = seed(notes, 'Some unrelated record.', category=SOURCE_CATEGORY)
        source_id = await write_source(service, earlier_id)
        notes.points[source_id].update({'parent_id': unrelated_id, 'kind': 'amendment'})

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {RelatedNoteStaleness.REPARENTED: 1}
        assert await _incident_reasons(index_store) == {source_id: RelatedNoteStaleness.REPARENTED}

    @pytest.mark.parametrize('surface', ['search', 'metadata'])
    @pytest.mark.parametrize('staleness', ['edited', 'reparented'])
    @pytest.mark.asyncio
    async def test_stale_newer_sources_never_hide_an_older_valid_note(
        self, service, notes, decorated, related, surface, staleness,
    ):
        # More stale rows than the display limit, all newer than the one valid note.
        earlier_id = seed_earlier(notes)
        oldest = await write_source(service, earlier_id, text='The oldest warning, still valid.')
        newer = [
            await write_source(service, earlier_id, text=f'A newer warning, number {n}.')
            for n in range(PER_EARLIER_LIMIT)
        ]
        for source_id in newer:
            if staleness == 'edited':
                notes.points[source_id]['data'] = 'Rewritten since it was bound.'
            else:
                notes.points[source_id].update({'parent_id': earlier_id, 'kind': 'amendment'})

        if surface == 'search':
            reply = await _search_earlier_alone(decorated)
            [entry] = _decorated_entries(reply)
        else:
            reply = await _by_metadata(decorated, {'category': EARLIER_CATEGORY})
            [entry] = _decorated_entries(reply, key='memories')

        assert entry['id'] == earlier_id
        assert [preview['id'] for preview in entry[RELATED_NOTES_KEY]] == [oldest]
        assert related.status().capacity_suppressed == 0
        if staleness == 'reparented' and surface == 'search':
            # Search groups them under the earlier as amendments: visible, so never validated.
            assert {child['id'] for child in entry['grouped']['amendments']} == set(newer)
            assert _stale(related) == {}
        else:
            reason = RelatedNoteStaleness.EDITED if staleness == 'edited' else RelatedNoteStaleness.REPARENTED
            assert _stale(related) == {reason: PER_EARLIER_LIMIT}

    @pytest.mark.asyncio
    async def test_a_reference_never_indexed_is_not_shown(self, notes, decorated, related):
        earlier_id = seed_earlier(notes)
        forged = reference_for(earlier_id=earlier_id, earlier_text=EARLIER_TEXT, source_text=SOURCE_TEXT)
        seed(notes, SOURCE_TEXT, category=SOURCE_CATEGORY, related_note=forged.to_payload())

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {}

    @pytest.mark.asyncio
    async def test_a_source_payload_naming_another_earlier_is_unauthorized(
        self, service, notes, index_store, decorated, related,
    ):
        earlier_id = seed_earlier(notes)
        other_id = seed(notes, EARLIER_TEXT, category=SOURCE_CATEGORY)
        source_id = await write_source(service, earlier_id)
        notes.points[source_id][RELATED_NOTE] = reference_for(
            earlier_id=other_id, earlier_text=EARLIER_TEXT, source_text=SOURCE_TEXT,
        ).to_payload()

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {RelatedNoteStaleness.UNAUTHORIZED: 1}
        assert await _incident_reasons(index_store) == {source_id: RelatedNoteStaleness.UNAUTHORIZED}

    @pytest.mark.asyncio
    async def test_a_reference_indexed_in_one_project_is_not_shown_in_another(self, service, notes, decorated):
        earlier_id = seed_earlier(notes, project=OTHER_PROJECT)
        await write_source(service, earlier_id)

        reply = await call_tool(
            decorated, 'search', query='merge lane verify', stores=['mem0'],
            categories=[EARLIER_CATEGORY], project_id=OTHER_PROJECT,
        )

        assert [entry['id'] for entry in reply['results']] == [earlier_id]
        assert _decorated_entries(reply) == []

    @pytest.mark.asyncio
    async def test_no_index_row_costs_no_hydration_and_a_reference_costs_one(self, service, notes, decorated):
        earlier_id = seed_earlier(notes)

        await _search_earlier_alone(decorated)
        assert notes.batch_reads == 0

        await write_source(service, earlier_id)
        await _search_earlier_alone(decorated)
        assert notes.batch_reads == 1
        await _search_earlier_alone(decorated)
        assert notes.batch_reads == 2

    @pytest.mark.asyncio
    async def test_a_hydration_fault_omits_the_field_and_says_so(
        self, service, notes, decorated, baseline, related, monkeypatch,
    ):
        earlier_id = seed_earlier(notes)
        await write_source(service, earlier_id)
        plain = await _search_earlier_alone(baseline)
        monkeypatch.setattr(notes, 'get_points_by_ids', AsyncMock(side_effect=RuntimeError('qdrant down')))

        reply = await _search_earlier_alone(decorated)

        assert reply == {**plain, RELATED_NOTES_UNAVAILABLE_KEY: {'error_type': 'RuntimeError'}}
        assert related.status().faults == 1

    @pytest.mark.asyncio
    async def test_suppressed_reads_skip_the_lookup(self, service, notes, journal, index_store, baseline):
        earlier_id = seed_earlier(notes)
        await write_source(service, earlier_id)
        index = LookupCountingIndex(index_store)
        related = RelatedNotes(index, service, reads_suppressed=lambda: True)
        server = create_mcp_server(service, write_journal=journal, related_notes=related)

        reply = await _search_earlier_alone(server)

        assert reply == await _search_earlier_alone(baseline)
        assert index.lookups == 0
        assert notes.batch_reads == 0
        assert related.status().suppressed_reads == 1
        # Control: the same spy does see the lookup of a read that is not suppressed.
        live = RelatedNotes(index, service)
        await _search_earlier_alone(create_mcp_server(service, write_journal=journal, related_notes=live))
        assert index.lookups == 1

    @pytest.mark.asyncio
    async def test_the_shadow_renderer_reproduces_the_live_decoration(self, service, notes, decorated, baseline):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        stored = {'id': source_id, 'content': SOURCE_TEXT, 'metadata': dict(notes.points[source_id])}

        plain = await _search_earlier_alone(baseline)
        reply = await _search_earlier_alone(decorated)

        projection = project_related_notes(
            plain['results'], [RelatedNote.from_record(earlier_id, stored)],
            surface=ReadSurface.SEARCH, text_cap=resolve_judge_field_chars(service),
        )
        assert projection.entries == reply['results']
        assert _decorated_entries(reply)


def _without_reply_previews(reply: dict[str, Any]) -> dict[str, Any]:
    return {
        name: value for name, value in reply.items()
        if name not in (RELATED_NOTES_KEY, RELATED_NOTES_UNAVAILABLE_KEY)
    }


async def _by_id(server: FastMCP, memory_id: str) -> dict[str, Any]:
    return await call_tool(server, 'get_memory_by_id', memory_id=memory_id)


async def _by_metadata(server: FastMCP, filters: dict[str, Any]) -> dict[str, Any]:
    return await call_tool(server, 'get_memories_by_metadata', filters=filters)


class TestExactAndMetadataDecoration:
    @pytest.mark.asyncio
    async def test_an_earlier_read_by_id_gains_one_preview(self, service, notes, decorated, baseline):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)

        reply = await _by_id(decorated, earlier_id)

        [preview] = reply[RELATED_NOTES_KEY]
        assert preview['label'] == RELATED_NOTE_LABEL
        assert preview['id'] == source_id
        assert preview['content'] == SOURCE_TEXT
        assert _without_reply_previews(reply) == await _by_id(baseline, earlier_id)

    @pytest.mark.asyncio
    async def test_the_source_read_by_id_stays_itself(self, service, notes, decorated, baseline):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)

        reply = await _by_id(decorated, source_id)

        assert RELATED_NOTES_KEY not in reply
        assert reply == await _by_id(baseline, source_id)

    @pytest.mark.asyncio
    async def test_an_earlier_that_is_a_child_keeps_its_parent_block(self, service, notes, decorated, baseline):
        parent_id = seed(notes, 'The canonical record the earlier advice amends.', category=SOURCE_CATEGORY)
        earlier_id = seed(notes, EARLIER_TEXT, category=EARLIER_CATEGORY, parent_id=parent_id, kind='amendment')
        source_id = await write_source(service, earlier_id)

        reply = await _by_id(decorated, earlier_id)
        plain = await _by_id(baseline, earlier_id)

        assert reply['grouped'] == plain['grouped']
        assert reply['grouped']['parent']['id'] == parent_id
        assert [preview['id'] for preview in reply[RELATED_NOTES_KEY]] == [source_id]

    @pytest.mark.asyncio
    async def test_a_long_warning_shows_every_span_in_the_exact_reply(self, service, notes, decorated):
        earlier_id = seed_earlier(notes)
        text, spans = _text_with_spans([324, 665, 924], 1200)
        await write_source(service, earlier_id, text=text)

        reply = await _by_id(decorated, earlier_id)

        [preview] = reply[RELATED_NOTES_KEY]
        assert preview['content'] == text
        for span in spans:
            assert span in preview['content']

    @pytest.mark.asyncio
    async def test_a_visible_source_leaves_a_metadata_read_undecorated(self, service, notes, decorated, baseline):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        filters = {'project_id': PROJECT}

        reply = await _by_metadata(decorated, filters)

        assert {record['id'] for record in reply['memories']} == {earlier_id, source_id}
        assert _decorated_entries(reply, key='memories') == []
        assert reply == await _by_metadata(baseline, filters)

    @pytest.mark.asyncio
    async def test_an_earlier_alone_in_a_metadata_read_gains_one_preview(self, service, notes, decorated, baseline):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        filters = {'category': EARLIER_CATEGORY}

        reply = await _by_metadata(decorated, filters)
        plain = await _by_metadata(baseline, filters)

        [entry] = _decorated_entries(reply, key='memories')
        assert entry['id'] == earlier_id
        assert [preview['id'] for preview in entry[RELATED_NOTES_KEY]] == [source_id]
        assert reply['total'] == plain['total'] == 1
        assert _without_previews(reply, key='memories') == plain

    @pytest.mark.parametrize('surface', ['exact', 'metadata'])
    @pytest.mark.asyncio
    async def test_a_hydration_fault_yields_the_baseline_reply_and_says_so(
        self, service, notes, decorated, baseline, related, monkeypatch, surface,
    ):
        earlier_id = seed_earlier(notes)
        await write_source(service, earlier_id)

        async def read(server: FastMCP) -> dict[str, Any]:
            if surface == 'exact':
                return await _by_id(server, earlier_id)
            return await _by_metadata(server, {'category': EARLIER_CATEGORY})

        plain = await read(baseline)
        monkeypatch.setattr(notes, 'get_points_by_ids', AsyncMock(side_effect=RuntimeError('qdrant down')))

        reply = await read(decorated)

        assert reply == {**plain, RELATED_NOTES_UNAVAILABLE_KEY: {'error_type': 'RuntimeError'}}
        assert related.status().faults == 1


class _Timer:
    """A ``ReadTimer`` on a hand-moved clock: each sample is ``(elapsed, noted)``."""

    def __init__(self, *, broken: bool = False) -> None:
        self.at = 0.0
        self.samples: list[tuple[float, bool]] = []
        self._broken = broken

    def now(self) -> float:
        if self._broken:
            raise OSError('no clock')
        return self.at

    def note_read(self, since: float, *, noted: bool) -> None:
        self.samples.append((self.at - since, noted))


class _SlowIncidentIndex(CountingIncidentIndex):
    """Opening an incident takes two seconds of *timer*."""

    def __init__(self, store: RelatedNoteIndexStore, timer: _Timer) -> None:
        super().__init__(store)
        self._timer = timer

    async def open_related_note_incidents(self, incidents: Sequence[RelatedNoteIncident]) -> int:
        self._timer.at += 2.0
        return await super().open_related_note_incidents(incidents)


class TestReadTiming:
    @pytest.mark.asyncio
    async def test_a_reply_with_nothing_to_consider_is_a_plain_sample(self, service, notes, journal, index_store):
        seed_earlier(notes)
        timer = _Timer()
        server = create_mcp_server(
            service, write_journal=journal, related_notes=RelatedNotes(index_store, service, timer=timer),
        )

        await _search_earlier_alone(server)

        assert timer.samples == [(0.0, False)]

    @pytest.mark.asyncio
    async def test_a_reply_that_considered_a_note_is_timed_to_its_incident(self, service, notes, journal, index_store):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        notes.points.pop(source_id)
        timer = _Timer()
        related = RelatedNotes(_SlowIncidentIndex(index_store, timer), service, timer=timer)

        await _search_earlier_alone(create_mcp_server(service, write_journal=journal, related_notes=related))

        assert timer.samples == [(2.0, True)]

    @pytest.mark.asyncio
    async def test_a_failed_decoration_is_a_noted_sample(self, service, notes, journal, index_store, monkeypatch):
        earlier_id = seed_earlier(notes)
        await write_source(service, earlier_id)
        monkeypatch.setattr(service, 'get_memories_by_ids', AsyncMock(side_effect=RuntimeError('store away')))
        timer = _Timer()
        related = RelatedNotes(index_store, service, timer=timer)

        reply = await _search_earlier_alone(create_mcp_server(service, write_journal=journal, related_notes=related))

        assert RELATED_NOTES_UNAVAILABLE_KEY in reply
        assert timer.samples == [(0.0, True)]

    @pytest.mark.asyncio
    async def test_a_suppressed_read_is_no_sample(self, service, notes, journal, index_store):
        seed_earlier(notes)
        timer = _Timer()
        related = RelatedNotes(index_store, service, reads_suppressed=lambda: True, timer=timer)

        await _search_earlier_alone(create_mcp_server(service, write_journal=journal, related_notes=related))

        assert timer.samples == []
        assert not related.showing()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('broken', [False, True])
    async def test_a_timer_changes_no_reply_even_when_it_fails(
        self, service, notes, journal, index_store, decorated, related, broken: bool,
    ):
        await write_source(service, seed_earlier(notes))
        timer = _Timer(broken=broken)
        timed = create_mcp_server(
            service, write_journal=journal, related_notes=RelatedNotes(index_store, service, timer=timer),
        )

        assert await _search_earlier_alone(timed) == await _search_earlier_alone(decorated)

        assert len(timer.samples) == (0 if broken else 1)
        assert related.showing()


class TestFaultsAndBounds:
    @pytest.mark.asyncio
    async def test_an_incident_that_fails_to_open_still_returns_the_decorated_reply(
        self, service, notes, journal, index_store,
    ):
        earlier_id = seed_earlier(notes)
        valid_id = await write_source(service, earlier_id, text='The warning that is still valid.')
        missing_id = await write_source(service, earlier_id, text='A warning since deleted.')
        notes.points.pop(missing_id)
        index = FailingIncidentIndex(index_store)
        related = RelatedNotes(index, service)
        server = create_mcp_server(service, write_journal=journal, related_notes=related)

        reply = await _search_earlier_alone(server)

        [entry] = _decorated_entries(reply)
        assert [preview['id'] for preview in entry[RELATED_NOTES_KEY]] == [valid_id]
        assert RELATED_NOTES_UNAVAILABLE_KEY not in reply
        assert index.attempts == 1
        status = related.status()
        assert (status.incident_faults, status.incidents_opened, status.faults) == (1, 0, 0)
        assert status.previews_shown == 1
        assert await index_store.related_note_incidents(limit=10) == ()

    @pytest.mark.asyncio
    async def test_an_open_incident_is_written_once_across_reads(self, service, notes, journal, index_store):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        notes.points.pop(source_id)
        index = CountingIncidentIndex(index_store)
        related = RelatedNotes(index, service)
        server = create_mcp_server(service, write_journal=journal, related_notes=related)

        await _search_earlier_alone(server)
        await _search_earlier_alone(server)

        assert index.opened_calls == [[source_id]]
        assert _stale(related) == {RelatedNoteStaleness.MISSING: 2}
        assert related.status().incidents_opened == 1
        assert await _incident_reasons(index_store) == {source_id: RelatedNoteStaleness.MISSING}

    @pytest.mark.asyncio
    async def test_a_failed_open_is_retried_on_the_next_read(self, service, notes, journal, index_store):
        earlier_id = seed_earlier(notes)
        source_id = await write_source(service, earlier_id)
        notes.points.pop(source_id)
        index = FailingIncidentIndex(index_store)
        server = create_mcp_server(
            service, write_journal=journal, related_notes=RelatedNotes(index, service),
        )

        await _search_earlier_alone(server)
        await _search_earlier_alone(server)

        assert index.attempts == 2

    @pytest.mark.asyncio
    async def test_rows_past_the_hydration_cap_are_counted_as_hydration_overflow_and_never_read(
        self, service, notes, decorated, related, monkeypatch,
    ):
        # Each row hydrates two ids, so one earlier more than HYDRATION_CAP // 2 overflows.
        count = HYDRATION_CAP // 2 + 1
        sources = {}
        for n in range(count):
            earlier_id = seed_earlier(notes)
            sources[earlier_id] = await write_source(service, earlier_id, text=f'Warning number {n}.')
        requested: list[str] = []
        read_points = notes.get_points_by_ids

        async def recording(memory_ids: Any, scope: Any) -> dict[str, dict[str, Any]]:
            requested.extend(memory_ids)
            return await read_points(memory_ids, scope)

        monkeypatch.setattr(notes, 'get_points_by_ids', recording)

        reply = await _by_metadata(decorated, {'category': EARLIER_CATEGORY})

        assert reply['total'] == count
        assert notes.batch_reads == 1
        assert len(requested) == HYDRATION_CAP
        assert len([source for source in sources.values() if source not in requested]) == 1
        status = related.status()
        assert status.previews_shown == PER_REPLY_LIMIT
        assert len(_decorated_entries(reply, key='memories')) == PER_REPLY_LIMIT  # one note per earlier
        # The row never hydrated was never validated, so it is not a valid note the limits left out.
        assert status.hydration_overflow == 1
        assert status.capacity_suppressed == count - 1 - PER_REPLY_LIMIT

    @pytest.mark.parametrize(('extra', 'exhausted'), [(0, 0), (1, 1)])
    @pytest.mark.asyncio
    async def test_an_earlier_past_the_candidate_window_is_counted(
        self, service, notes, decorated, related, extra, exhausted,
    ):
        earlier_id = seed_earlier(notes)
        for n in range(CANDIDATES_PER_EARLIER + extra):
            await write_source(service, earlier_id, text=f'Warning number {n} on one record.')

        reply = await _search_earlier_alone(decorated)

        [entry] = _decorated_entries(reply)
        assert len(entry[RELATED_NOTES_KEY]) == PER_EARLIER_LIMIT
        status = related.status()
        assert status.window_exhausted == exhausted
        assert status.previews_shown == PER_EARLIER_LIMIT
        assert status.capacity_suppressed == CANDIDATES_PER_EARLIER - PER_EARLIER_LIMIT
