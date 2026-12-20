"""A related note's read side: the pure renderer and the live decoration of reads.

PRD ``plans/write-triage-shadow-prd.md`` §3, leaf δ (task 14597). A standalone
note that a write-triage separation bound to an earlier record is shown beside
that earlier record, in a labelled ``related_notes`` field, without grouping
the standalone hit under it.
"""

from __future__ import annotations

import asyncio
import copy
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _related_note_fixtures import (
    OTHER_PROJECT,
    PROJECT,
    build_service,
    new_id,
    new_notes,
    open_journal,
    reference_for,
    seed,
)
from _triage_observer_fixtures import (
    CHILD_TEXT,
    PARENT_TEXT,
    ParentReader,
    SettableClock,
    capture,
    journal_intent,
    journal_write_op,
    shadow_store,
)
from mcp.server.fastmcp import FastMCP
from server.notes_store_harness import NotesStore

from fused_memory.memory_metadata import RELATED_NOTE
from fused_memory.server.grouped_read import (
    DEFAULT_AMENDMENT_TEXT_CHARS,
    MATCHED_CHILDREN_KEY,
    amendment_text,
)
from fused_memory.server.related_notes import (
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
from fused_memory.server.triage_observer import TriageObserver
from fused_memory.server.write_triage_judge import resolve_judge_field_chars
from fused_memory.services.related_note_index import RelatedNoteStaleness
from fused_memory.services.triage_evidence import Tally
from fused_memory.services.write_journal import Mem0IntentStatus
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
        assert RELATED_NOTE_LABEL == 'Related note (separate record)'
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

_EARLIER_TEXT = 'On 2026-12-20 the merge lane parked behind verify for an hour.'
_SOURCE_TEXT = 'On 2026-12-20 the verify host was also short of disk; a separate cause.'
_EARLIER_CATEGORY = 'procedural_knowledge'
_SOURCE_CATEGORY = 'observations_and_summaries'


@pytest_asyncio.fixture
async def journal(tmp_path):
    opened = await open_journal(tmp_path)
    yield opened
    await opened.close()


@pytest.fixture
def notes():
    return new_notes()


@pytest.fixture
def service(mock_config, build_memory_service, journal, notes):
    return build_service(build_memory_service, mock_config, notes=notes, journal=journal)


@pytest.fixture
def related(service, journal) -> RelatedNotes:
    return RelatedNotes(journal, service)


@pytest.fixture
def decorated(service, journal, related) -> FastMCP:
    return create_mcp_server(service, write_journal=journal, related_notes=related)


@pytest.fixture
def baseline(service, journal) -> FastMCP:
    return create_mcp_server(service, write_journal=journal)


async def _call(server: FastMCP, tool: str, **arguments: Any) -> dict[str, Any]:
    reply = await server._tool_manager.call_tool(tool, {'project_id': PROJECT, **arguments})
    assert 'error' not in reply, reply
    return reply


async def _search(server: FastMCP, **arguments: Any) -> dict[str, Any]:
    return await _call(server, 'search', query='merge lane verify', stores=['mem0'], **arguments)


async def _search_earlier_alone(server: FastMCP, **arguments: Any) -> dict[str, Any]:
    return await _search(server, categories=[_EARLIER_CATEGORY], **arguments)


def _seed_earlier(notes: NotesStore, *, project: str = PROJECT) -> str:
    return seed(notes, _EARLIER_TEXT, project=project, category=_EARLIER_CATEGORY)


async def _write_source(service: Any, earlier_id: str, *, text: str = _SOURCE_TEXT) -> str:
    written = await service.add_memory(
        content=text,
        category=_SOURCE_CATEGORY,
        project_id=PROJECT,
        agent_id='claude-task-14597',
        related_note=reference_for(earlier_id=earlier_id, earlier_text=_EARLIER_TEXT, source_text=text),
    )
    [memory_id] = written.memory_ids
    return memory_id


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


async def _incident_reasons(journal: Any) -> dict[str, RelatedNoteStaleness]:
    return {incident.source_id: incident.reason for incident in await journal.related_note_incidents(limit=10)}


class _BlockingIncidentIndex:
    """The journal, except that opening incidents waits for *release* and reports one opened.

    *all_waiting* is set once *readers* calls are parked, so two reads overlap
    inside ``open_related_note_incidents`` with no sleep.
    """

    def __init__(self, journal: Any, *, readers: int) -> None:
        self._journal = journal
        self._readers = readers
        self.calls = 0
        self.all_waiting = asyncio.Event()
        self.release = asyncio.Event()

    async def related_note_sources(self, project_id: str, earlier_ids: Any, *, per_earlier: int) -> Any:
        return await self._journal.related_note_sources(project_id, earlier_ids, per_earlier=per_earlier)

    async def related_note_index_page(self, *, after: int, limit: int) -> Any:
        return await self._journal.related_note_index_page(after=after, limit=limit)

    async def erase_related_notes(self, source_ids: Any) -> int:
        return await self._journal.erase_related_notes(source_ids)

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
        earlier_id = seed(notes, _EARLIER_TEXT, category=_SOURCE_CATEGORY)
        source_id = await _write_source(service, earlier_id)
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
        earlier_id = _seed_earlier(notes)
        seed(notes, 'An amendment child of the earlier advice.', category=_SOURCE_CATEGORY,
             parent_id=earlier_id, kind='amendment')
        source_id = await _write_source(service, earlier_id)

        reply = await _search_earlier_alone(decorated)
        plain = await _search_earlier_alone(baseline)

        [entry] = _decorated_entries(reply)
        assert entry['id'] == earlier_id
        [preview] = entry[RELATED_NOTES_KEY]
        assert preview['label'] == RELATED_NOTE_LABEL
        assert preview['id'] == source_id
        assert preview['content'] == _SOURCE_TEXT
        assert entry['grouped']['amendments'], entry
        assert _without_previews(reply) == plain
        assert RELATED_NOTES_UNAVAILABLE_KEY not in reply

    @pytest.mark.asyncio
    async def test_a_missing_source_counts_and_opens_an_incident(self, service, notes, journal, decorated, related):
        earlier_id = _seed_earlier(notes)
        source_id = await _write_source(service, earlier_id)
        notes.points.pop(source_id)

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {RelatedNoteStaleness.MISSING: 1}
        assert await _incident_reasons(journal) == {source_id: RelatedNoteStaleness.MISSING}

    @pytest.mark.asyncio
    async def test_concurrent_reads_count_every_incident_they_open(self, service, notes, journal):
        earlier_id = _seed_earlier(notes)
        source_id = await _write_source(service, earlier_id)
        notes.points.pop(source_id)
        index = _BlockingIncidentIndex(journal, readers=2)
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
    async def test_an_edited_source_counts_and_opens_an_incident(self, service, notes, journal, decorated, related):
        earlier_id = _seed_earlier(notes)
        source_id = await _write_source(service, earlier_id)
        notes.points[source_id]['data'] = 'An edited warning that no longer says the same thing.'

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {RelatedNoteStaleness.EDITED: 1}
        assert await _incident_reasons(journal) == {source_id: RelatedNoteStaleness.EDITED}

    @pytest.mark.asyncio
    async def test_an_edited_earlier_counts_without_an_incident(self, service, notes, journal, decorated, related):
        earlier_id = _seed_earlier(notes)
        await _write_source(service, earlier_id)
        notes.points[earlier_id]['data'] = 'The earlier advice, rewritten since the warning was bound.'

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {RelatedNoteStaleness.EDITED: 1}
        assert await _incident_reasons(journal) == {}

    @pytest.mark.asyncio
    async def test_a_reparented_source_counts_and_opens_an_incident(
        self, service, notes, journal, decorated, related,
    ):
        earlier_id = _seed_earlier(notes)
        unrelated_id = seed(notes, 'Some unrelated record.', category=_SOURCE_CATEGORY)
        source_id = await _write_source(service, earlier_id)
        notes.points[source_id].update({'parent_id': unrelated_id, 'kind': 'amendment'})

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {RelatedNoteStaleness.REPARENTED: 1}
        assert await _incident_reasons(journal) == {source_id: RelatedNoteStaleness.REPARENTED}

    @pytest.mark.parametrize('surface', ['search', 'metadata'])
    @pytest.mark.parametrize('staleness', ['edited', 'reparented'])
    @pytest.mark.asyncio
    async def test_stale_newer_sources_never_hide_an_older_valid_note(
        self, service, notes, decorated, related, surface, staleness,
    ):
        # More stale rows than the display limit, all newer than the one valid note.
        earlier_id = _seed_earlier(notes)
        oldest = await _write_source(service, earlier_id, text='The oldest warning, still valid.')
        newer = [
            await _write_source(service, earlier_id, text=f'A newer warning, number {n}.')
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
            reply = await _by_metadata(decorated, {'category': _EARLIER_CATEGORY})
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
        earlier_id = _seed_earlier(notes)
        forged = reference_for(earlier_id=earlier_id, earlier_text=_EARLIER_TEXT, source_text=_SOURCE_TEXT)
        seed(notes, _SOURCE_TEXT, category=_SOURCE_CATEGORY, related_note=forged.to_payload())

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {}

    @pytest.mark.asyncio
    async def test_a_source_payload_naming_another_earlier_is_unauthorized(
        self, service, notes, journal, decorated, related,
    ):
        earlier_id = _seed_earlier(notes)
        other_id = seed(notes, _EARLIER_TEXT, category=_SOURCE_CATEGORY)
        source_id = await _write_source(service, earlier_id)
        notes.points[source_id][RELATED_NOTE] = reference_for(
            earlier_id=other_id, earlier_text=_EARLIER_TEXT, source_text=_SOURCE_TEXT,
        ).to_payload()

        reply = await _search_earlier_alone(decorated)

        assert _decorated_entries(reply) == []
        assert _stale(related) == {RelatedNoteStaleness.UNAUTHORIZED: 1}
        assert await _incident_reasons(journal) == {source_id: RelatedNoteStaleness.UNAUTHORIZED}

    @pytest.mark.asyncio
    async def test_a_reference_indexed_in_one_project_is_not_shown_in_another(self, service, notes, decorated):
        earlier_id = _seed_earlier(notes, project=OTHER_PROJECT)
        await _write_source(service, earlier_id)

        reply = await _call(
            decorated, 'search', query='merge lane verify', stores=['mem0'],
            categories=[_EARLIER_CATEGORY], project_id=OTHER_PROJECT,
        )

        assert [entry['id'] for entry in reply['results']] == [earlier_id]
        assert _decorated_entries(reply) == []

    @pytest.mark.asyncio
    async def test_no_index_row_costs_no_hydration_and_a_reference_costs_one(self, service, notes, decorated):
        earlier_id = _seed_earlier(notes)

        await _search_earlier_alone(decorated)
        assert notes.batch_reads == 0

        await _write_source(service, earlier_id)
        await _search_earlier_alone(decorated)
        assert notes.batch_reads == 1
        await _search_earlier_alone(decorated)
        assert notes.batch_reads == 2

    @pytest.mark.asyncio
    async def test_a_hydration_fault_omits_the_field_and_says_so(
        self, service, notes, decorated, baseline, related, monkeypatch,
    ):
        earlier_id = _seed_earlier(notes)
        await _write_source(service, earlier_id)
        plain = await _search_earlier_alone(baseline)
        monkeypatch.setattr(notes, 'get_points_by_ids', AsyncMock(side_effect=RuntimeError('qdrant down')))

        reply = await _search_earlier_alone(decorated)

        assert reply == {**plain, RELATED_NOTES_UNAVAILABLE_KEY: {'error_type': 'RuntimeError'}}
        assert related.status().faults == 1

    @pytest.mark.asyncio
    async def test_suppressed_reads_skip_the_lookup(self, service, notes, journal, baseline, monkeypatch):
        earlier_id = _seed_earlier(notes)
        await _write_source(service, earlier_id)
        lookup = AsyncMock(side_effect=journal.related_note_sources)
        monkeypatch.setattr(journal, 'related_note_sources', lookup)
        related = RelatedNotes(journal, service, reads_suppressed=lambda: True)
        server = create_mcp_server(service, write_journal=journal, related_notes=related)

        reply = await _search_earlier_alone(server)

        assert reply == await _search_earlier_alone(baseline)
        lookup.assert_not_awaited()
        assert notes.batch_reads == 0
        assert related.status().suppressed_reads == 1

    @pytest.mark.asyncio
    async def test_the_shadow_renderer_reproduces_the_live_decoration(self, service, notes, decorated, baseline):
        earlier_id = _seed_earlier(notes)
        source_id = await _write_source(service, earlier_id)
        stored = {'id': source_id, 'content': _SOURCE_TEXT, 'metadata': dict(notes.points[source_id])}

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
    return await _call(server, 'get_memory_by_id', memory_id=memory_id)


async def _by_metadata(server: FastMCP, filters: dict[str, Any]) -> dict[str, Any]:
    return await _call(server, 'get_memories_by_metadata', filters=filters)


class TestExactAndMetadataDecoration:
    @pytest.mark.asyncio
    async def test_an_earlier_read_by_id_gains_one_preview(self, service, notes, decorated, baseline):
        earlier_id = _seed_earlier(notes)
        source_id = await _write_source(service, earlier_id)

        reply = await _by_id(decorated, earlier_id)

        [preview] = reply[RELATED_NOTES_KEY]
        assert preview['label'] == RELATED_NOTE_LABEL
        assert preview['id'] == source_id
        assert preview['content'] == _SOURCE_TEXT
        assert _without_reply_previews(reply) == await _by_id(baseline, earlier_id)

    @pytest.mark.asyncio
    async def test_the_source_read_by_id_stays_itself(self, service, notes, decorated, baseline):
        earlier_id = _seed_earlier(notes)
        source_id = await _write_source(service, earlier_id)

        reply = await _by_id(decorated, source_id)

        assert RELATED_NOTES_KEY not in reply
        assert reply == await _by_id(baseline, source_id)

    @pytest.mark.asyncio
    async def test_an_earlier_that_is_a_child_keeps_its_parent_block(self, service, notes, decorated, baseline):
        parent_id = seed(notes, 'The canonical record the earlier advice amends.', category=_SOURCE_CATEGORY)
        earlier_id = seed(notes, _EARLIER_TEXT, category=_EARLIER_CATEGORY, parent_id=parent_id, kind='amendment')
        source_id = await _write_source(service, earlier_id)

        reply = await _by_id(decorated, earlier_id)
        plain = await _by_id(baseline, earlier_id)

        assert reply['grouped'] == plain['grouped']
        assert reply['grouped']['parent']['id'] == parent_id
        assert [preview['id'] for preview in reply[RELATED_NOTES_KEY]] == [source_id]

    @pytest.mark.asyncio
    async def test_a_long_warning_shows_every_span_in_the_exact_reply(self, service, notes, decorated):
        earlier_id = _seed_earlier(notes)
        text, spans = _text_with_spans([324, 665, 924], 1200)
        await _write_source(service, earlier_id, text=text)

        reply = await _by_id(decorated, earlier_id)

        [preview] = reply[RELATED_NOTES_KEY]
        assert preview['content'] == text
        for span in spans:
            assert span in preview['content']

    @pytest.mark.asyncio
    async def test_a_visible_source_leaves_a_metadata_read_undecorated(self, service, notes, decorated, baseline):
        earlier_id = _seed_earlier(notes)
        source_id = await _write_source(service, earlier_id)
        filters = {'project_id': PROJECT}

        reply = await _by_metadata(decorated, filters)

        assert {record['id'] for record in reply['memories']} == {earlier_id, source_id}
        assert _decorated_entries(reply, key='memories') == []
        assert reply == await _by_metadata(baseline, filters)

    @pytest.mark.asyncio
    async def test_an_earlier_alone_in_a_metadata_read_gains_one_preview(self, service, notes, decorated, baseline):
        earlier_id = _seed_earlier(notes)
        source_id = await _write_source(service, earlier_id)
        filters = {'category': _EARLIER_CATEGORY}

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
        earlier_id = _seed_earlier(notes)
        await _write_source(service, earlier_id)

        async def read(server: FastMCP) -> dict[str, Any]:
            if surface == 'exact':
                return await _by_id(server, earlier_id)
            return await _by_metadata(server, {'category': _EARLIER_CATEGORY})

        plain = await read(baseline)
        monkeypatch.setattr(notes, 'get_points_by_ids', AsyncMock(side_effect=RuntimeError('qdrant down')))

        reply = await read(decorated)

        assert reply == {**plain, RELATED_NOTES_UNAVAILABLE_KEY: {'error_type': 'RuntimeError'}}
        assert related.status().faults == 1


# ---------------------------------------------------------------------------
# Pre-repair redirects: search hands folded child ids to the triage observer.
# ---------------------------------------------------------------------------

_REDIRECT_QUERY = 'velvet-heron redirect probe 14597'
_CHILD_CATEGORY = 'observations_and_summaries'
_PARENT_CATEGORY = 'procedural_knowledge'


@pytest_asyncio.fixture
async def triage_live(tmp_path):
    store, epoch = await shadow_store(tmp_path / 'triage')
    try:
        yield store, epoch
    finally:
        await store.close()


@pytest_asyncio.fixture
async def linked_trial(triage_live, journal, notes):
    """An observer holding one settled, linked trial whose stored id is child C of parent P."""
    store, epoch = triage_live
    observer = TriageObserver(
        store, parent_reader=ParentReader(), journal=journal,
        clock=SettableClock(datetime.now(UTC)), settle_grace=timedelta(minutes=10), read_deadline_s=1.0,
    )
    try:
        parent_id = seed(notes, PARENT_TEXT, category=_PARENT_CATEGORY)
        child_id = seed(notes, CHILD_TEXT, category=_CHILD_CATEGORY, parent_id=parent_id, kind='amendment')
        op = observer.offer(capture())
        observer.start()
        await observer.drained()
        await journal_write_op(journal, op)
        await journal_intent(
            journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=(child_id,), parent_id=parent_id,
        )
        await observer.settle_offered(10)
        yield observer, store, epoch, parent_id, child_id
    finally:
        await observer.aclose()


class TestRedirectCount:
    @pytest.mark.asyncio
    async def test_a_folded_child_counts_one_redirect(self, service, journal, linked_trial):
        observer, store, epoch, parent_id, child_id = linked_trial
        server = create_mcp_server(service, write_journal=journal, triage_observer=observer)
        before = (await store.tallies(epoch.epoch_id))[Tally.REDIRECT]

        reply = await _call(server, 'search', query=_REDIRECT_QUERY, stores=['mem0'])
        await observer.drained()

        [entry] = reply['results']
        assert entry['id'] == parent_id
        matched = [
            nested['id']
            for nested in [*entry['grouped'].get('amendments', []), *entry['grouped'].get(MATCHED_CHILDREN_KEY, [])]
            if nested.get('matched')
        ]
        assert matched == [child_id]
        assert (await store.tallies(epoch.epoch_id))[Tally.REDIRECT] == before + 1

    @pytest.mark.asyncio
    async def test_a_search_folding_no_child_leaves_the_tally(self, service, journal, linked_trial):
        observer, store, epoch, parent_id, _child_id = linked_trial
        server = create_mcp_server(service, write_journal=journal, triage_observer=observer)
        before = (await store.tallies(epoch.epoch_id))[Tally.REDIRECT]

        reply = await _call(
            server, 'search', query=_REDIRECT_QUERY, stores=['mem0'], categories=[_PARENT_CATEGORY],
        )
        await observer.drained()

        assert [entry['id'] for entry in reply['results']] == [parent_id]
        assert (await store.tallies(epoch.epoch_id))[Tally.REDIRECT] == before

    @pytest.mark.asyncio
    async def test_no_query_text_reaches_the_observer_or_its_store(
        self, service, journal, linked_trial, tmp_path, caplog,
    ):
        observer, store, epoch, _parent_id, _child_id = linked_trial
        server = create_mcp_server(service, write_journal=journal, triage_observer=observer)

        with caplog.at_level('DEBUG', logger='fused_memory.server.triage_observer'):
            await _call(server, 'search', query=_REDIRECT_QUERY, stores=['mem0'])
            await observer.drained()

        assert (await store.tallies(epoch.epoch_id))[Tally.REDIRECT] >= 1
        # The store keeps its database and WAL files directly in its data dir.
        held = b''.join(path.read_bytes() for path in (tmp_path / 'triage').iterdir() if path.is_file())
        assert held
        assert _REDIRECT_QUERY.encode() not in held
        assert _REDIRECT_QUERY not in repr(vars(observer))
        assert all(_REDIRECT_QUERY not in record.getMessage() for record in caplog.records)
