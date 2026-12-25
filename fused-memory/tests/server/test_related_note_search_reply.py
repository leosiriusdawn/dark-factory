"""Pin the recorded related-note ``search`` replies to the real producer.

The orchestrator renders related-note previews from bytes recorded in
``orchestrator/tests/fixtures/related_notes/replies.json``. Those bytes are only
worth testing against if this producer still emits them, so each recorded
scenario is re-produced here through the real ``search`` tool, decorated by a
real ``server/related_notes.py::RelatedNotes`` over a stub service, index and
store, and compared for equality. See that directory's ``PROVENANCE.md``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from pydantic_core import to_jsonable_python

from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.memory_metadata import RELATED_NOTE, RelatedNoteReference
from fused_memory.models.enums import MemoryCategory, SourceStore
from fused_memory.models.memory import MemoryResult
from fused_memory.server.grouped_read import CONTESTED_METADATA_KEY
from fused_memory.server.related_notes import RelatedNotes
from fused_memory.server.tools import create_mcp_server
from fused_memory.server.triage_prompts import PROMPTS_VERSION
from fused_memory.services.memory_reads import SearchResults
from fused_memory.services.related_note_index import IndexedRelatedNote, RelatedNoteIncident

pytestmark = [pytest.mark.whole_tree_guard]

_PROJECT_ID = 'dark_factory'

_FIXTURE = (
    Path(__file__).resolve().parents[3]
    / 'orchestrator' / 'tests' / 'fixtures' / 'related_notes' / 'replies.json'
)

_EARLIER_ID = '11111111-1111-4111-8111-111111111111'
_EARLIER_TEXT = 'Run the schema migration from the merge lane, never from a task worktree.'
_EARLIER_CREATED_AT = '2026-12-01T00:00:00+00:00'

_PLAIN_EARLIER_ID = '11111111-1111-4111-8111-111111111112'
_PLAIN_EARLIER_TEXT = 'Rotate the fleet heartbeat directory only while every unit is drained.'

_AMENDMENT_ID = '22222222-2222-4222-8222-222222222221'
_AMENDMENT_TEXT = 'The merge lane runs it after the verify passes.'
_CONTESTING_ID = '22222222-2222-4222-8222-222222222222'
_CONTESTING_TEXT = 'Correction: since the train rollout the migration runs in the coalesce train.'

_WARNING_ID = '33333333-3333-4333-8333-333333333331'
_LONG_WARNING_ID = '33333333-3333-4333-8333-333333333332'
_FOREIGN_WARNING_ID = '33333333-3333-4333-8333-333333333333'
_WARNING_CREATED_AT = '2026-12-18T00:00:00+00:00'


def _filler(length: int) -> str:
    """*length* chars of single-spaced words: no whitespace run, so a raw position is a normalized one."""
    return ('lorem ' * (length // 6 + 1))[:length]


def _text_with_spans(ends: Sequence[int], length: int) -> str:
    """A text of *length* chars whose quoted safety spans end at each of *ends*."""
    parts: list[str] = []
    position = 0
    for index, end in enumerate(ends):
        span = f'"warning {index}: never run the migration twice"'
        parts.append(_filler(end - len(span) - position))
        parts.append(span)
        position = end
    parts.append(_filler(length - position))
    text = ''.join(parts)
    assert len(text) == length
    return text


#: Spans ending where the three necessary passages of the PRD's study ended.
_WARNING_TEXT = _text_with_spans([324, 665, 924], 1000)
#: One span inside the 4000-char amendment cap and one past it.
_LONG_WARNING_TEXT = _text_with_spans([3990, 4400], 4600)
_FOREIGN_WARNING_TEXT = 'A reify note: the heartbeat directory is shared with reify units too.'


def _reference(earlier_id: str, earlier_text: str, source_text: str) -> RelatedNoteReference:
    return RelatedNoteReference(
        earlier_id=earlier_id,
        scope=_PROJECT_ID,
        source_digest=text_sha256(source_text),
        earlier_digest=text_sha256(earlier_text),
        policy_version=PROMPTS_VERSION,
    )


def _source_payload(earlier_id: str, earlier_text: str, text: str, **origin: str) -> dict[str, Any]:
    return {
        'data': text,
        'category': 'observations_and_summaries',
        'project_id': _PROJECT_ID,
        **origin,
        'created_at': _WARNING_CREATED_AT,
        RELATED_NOTE: _reference(earlier_id, earlier_text, text).to_payload(),
    }


_SOURCES: Mapping[str, tuple[str, str, dict[str, Any]]] = {
    _WARNING_ID: (
        _WARNING_TEXT, _EARLIER_ID,
        _source_payload(_EARLIER_ID, _EARLIER_TEXT, _WARNING_TEXT),
    ),
    _LONG_WARNING_ID: (
        _LONG_WARNING_TEXT, _PLAIN_EARLIER_ID,
        _source_payload(_PLAIN_EARLIER_ID, _PLAIN_EARLIER_TEXT, _LONG_WARNING_TEXT),
    ),
    _FOREIGN_WARNING_ID: (
        _FOREIGN_WARNING_TEXT, _PLAIN_EARLIER_ID,
        _source_payload(_PLAIN_EARLIER_ID, _PLAIN_EARLIER_TEXT, _FOREIGN_WARNING_TEXT, src_project='reify'),
    ),
}

_EARLIERS = {
    _EARLIER_ID: {'id': _EARLIER_ID, 'content': _EARLIER_TEXT, 'metadata': {'data': _EARLIER_TEXT}},
    _PLAIN_EARLIER_ID: {
        'id': _PLAIN_EARLIER_ID, 'content': _PLAIN_EARLIER_TEXT, 'metadata': {'data': _PLAIN_EARLIER_TEXT},
    },
}


def _hit(memory_id: str, content: str, metadata: dict[str, Any], created_at: str) -> MemoryResult:
    return MemoryResult(
        id=memory_id,
        content=content,
        category=MemoryCategory.procedural_knowledge,
        source_store=SourceStore.mem0,
        relevance_score=0.9,
        metadata=metadata,
        created_at=created_at,
    )


_EARLIER_HIT = _hit(_EARLIER_ID, _EARLIER_TEXT, {}, _EARLIER_CREATED_AT)
_PLAIN_EARLIER_HIT = _hit(_PLAIN_EARLIER_ID, _PLAIN_EARLIER_TEXT, {}, _EARLIER_CREATED_AT)
_WARNING_HIT = _hit(
    _WARNING_ID, _WARNING_TEXT,
    {key: value for key, value in _SOURCES[_WARNING_ID][2].items() if key != 'data'},
    _WARNING_CREATED_AT,
)


class _Scenario:
    """The hits one search returns, which sources the index names, and whether hydration fails."""

    def __init__(self, hits: list[MemoryResult], sources: Sequence[str], *, hydration_fails: bool = False):
        self.hits = hits
        self.sources = sources
        self.hydration_fails = hydration_fails


_SCENARIOS: Mapping[str, _Scenario] = {
    'earlier-with-warning': _Scenario([_EARLIER_HIT], [_WARNING_ID]),
    'source-alone': _Scenario([_WARNING_HIT], [_WARNING_ID]),
    'warning-over-the-cap': _Scenario([_PLAIN_EARLIER_HIT], [_LONG_WARNING_ID]),
    'foreign-warning': _Scenario([_PLAIN_EARLIER_HIT], [_FOREIGN_WARNING_ID]),
    'decoration-failed': _Scenario([_EARLIER_HIT], [_WARNING_ID], hydration_fails=True),
}


class _Index:
    """The related-note index over this module's fixed sources."""

    def __init__(self, sources: Sequence[str]) -> None:
        self._sources = sources

    async def related_note_sources(
        self, project_id: str, earlier_ids: Sequence[str], *, per_earlier: int,
    ) -> Mapping[str, tuple[IndexedRelatedNote, ...]]:
        rows: dict[str, list[IndexedRelatedNote]] = {}
        for rowid, source_id in enumerate(self._sources, start=1):
            text, earlier_id, _payload = _SOURCES[source_id]
            if earlier_id not in earlier_ids:
                continue
            reference = _reference(earlier_id, _EARLIERS[earlier_id]['content'], text)
            rows.setdefault(earlier_id, []).append(
                IndexedRelatedNote(rowid, source_id, project_id, reference, _WARNING_CREATED_AT),
            )
        return {earlier_id: tuple(found[:per_earlier]) for earlier_id, found in rows.items()}

    async def open_related_note_incidents(self, incidents: Sequence[RelatedNoteIncident]) -> int:
        return 0

    async def related_note_index_page(self, *, after: int, limit: int) -> tuple[IndexedRelatedNote, ...]:
        return ()

    async def erase_related_notes(self, source_ids: Sequence[str]) -> int:
        return 0


class _Store:
    """``get_memories_by_ids`` over the fixed records; raises when hydration is to fail."""

    def __init__(self, *, fails: bool) -> None:
        self._fails = fails

    async def get_memories_by_ids(self, project_id: str, memory_ids: Sequence[str]) -> dict[str, dict]:
        if self._fails:
            raise RuntimeError('qdrant unavailable')
        records: dict[str, dict] = {}
        for memory_id in memory_ids:
            if memory_id in _EARLIERS:
                records[memory_id] = _EARLIERS[memory_id]
            elif memory_id in _SOURCES:
                text, _earlier, payload = _SOURCES[memory_id]
                records[memory_id] = {'id': memory_id, 'content': text, 'metadata': payload}
        return records


def _child_row(memory_id: str, body: str, *, contested: bool) -> dict[str, Any]:
    metadata: dict[str, Any] = {'data': body, 'kind': 'amendment', 'parent_id': _EARLIER_ID}
    if contested:
        metadata[CONTESTED_METADATA_KEY] = True
    return {'id': memory_id, 'created_at': _EARLIER_CREATED_AT, 'metadata': metadata}


def _service(hits: list[MemoryResult]) -> AsyncMock:
    """A service whose earlier record carries one plain and one contesting amendment."""
    rows = [
        _child_row(_AMENDMENT_ID, _AMENDMENT_TEXT, contested=False),
        _child_row(_CONTESTING_ID, _CONTESTING_TEXT, contested=True),
    ]
    counts = {'': 2, 'amendment': 2, 'sighting': 0}

    def _count(*, project_id: str, filters: dict) -> int:
        return counts[filters.get('kind', '')] if filters.get('parent_id') == _EARLIER_ID else 0

    def _scroll(*, project_id: str, filters: dict, limit: int = 1000) -> list[dict]:
        return rows[:limit] if filters.get('parent_id') == _EARLIER_ID else []

    service = AsyncMock()
    service.search = AsyncMock(return_value=SearchResults(hits))
    service.count_memories_by_metadata = AsyncMock(side_effect=_count)
    service.get_memories_by_metadata = AsyncMock(side_effect=_scroll)
    return service


async def produce(name: str) -> Any:
    """The JSON-able reply the real ``search`` tool gives for scenario *name*."""
    scenario = _SCENARIOS[name]
    related = RelatedNotes(_Index(scenario.sources), _Store(fails=scenario.hydration_fails))
    server = create_mcp_server(_service(scenario.hits), related_notes=related)
    result = await server._tool_manager.call_tool(
        'search', {'query': 'schema migration merge lane', 'project_id': _PROJECT_ID},
    )
    return to_jsonable_python(result)


@pytest.mark.asyncio
async def test_the_recorded_replies_are_what_search_produces():
    assert _FIXTURE.is_file(), f'recorded replies missing at {_FIXTURE}'
    produced = {name: await produce(name) for name in sorted(_SCENARIOS)}

    assert produced == json.loads(_FIXTURE.read_text(encoding='utf-8')), (
        f'{_FIXTURE} is a recording of this producer and no longer matches it. '
        'Re-record it from the output below and fix the CONSUMER '
        '(orchestrator/src/orchestrator/agents/related_notes.py); never '
        'hand-edit the fixture.\n'
        + json.dumps(produced, indent=2, ensure_ascii=False)
    )
