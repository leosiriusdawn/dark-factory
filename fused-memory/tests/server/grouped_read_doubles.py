"""Test doubles for the Mem0 read primitives ``server/grouped_read.py`` composes.

Import as ``from server.grouped_read_doubles import ...``, as with
``server.write_triage_harness``.  Every id is a canonical full-UUID (36-char
dashed): the shape ``memory_metadata``'s ``invalid_parent_id_shape`` check
requires of every ``parent_id``.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

from fused_memory.models.enums import SourceStore
from fused_memory.models.memory import MemoryResult
from fused_memory.server.grouped_read import AMENDMENT_KIND, SIGHTING_KIND

PROJECT_ID = 'dark_factory'

CANONICAL_ID = '11111111-1111-4111-8111-111111111111'
AMEND_1 = '22222222-2222-4222-8222-222222222221'
AMEND_2 = '22222222-2222-4222-8222-222222222222'
SIGHT_1 = '33333333-3333-4333-8333-333333333331'
SIGHT_2 = '33333333-3333-4333-8333-333333333332'
SIGHT_3 = '33333333-3333-4333-8333-333333333333'

#: The *counts* / *count_errors* key of :func:`stub_service` for the "no kind
#: filter" (total children) count.
TOTAL_COUNT_KEY = '__total__'


def childless_read_service() -> AsyncMock:
    """An AsyncMock service whose read-tool probes answer "nothing there".

    A bare AsyncMock answers the child-count probe with a truthy mock, which
    drives the search and get_memory_by_id tools down the has-children path.
    """
    service = AsyncMock()
    service.count_memories_by_metadata = AsyncMock(return_value=0)
    service.get_memories_by_metadata = AsyncMock(return_value=[])
    service.get_mem0_deletion_tombstone = AsyncMock(return_value=None)
    return service


def child_row(
    memory_id: str,
    parent_id: str,
    kind: str,
    text: str,
    created_at: str | None = None,
    **extra_meta,
) -> dict:
    """A scrolled child row, shaped exactly as ``get_memories_by_metadata`` returns.

    ``metadata`` is the FULL raw Qdrant payload — so the body lives under the
    mem0 content key ``data`` (the first of
    ``fused_memory/utils/mem0_content_keys.py::MEM0_CONTENT_KEYS``), not under
    a separate 'content' field.
    """
    return {
        'id': memory_id,
        'created_at': created_at,
        'metadata': {
            'data': text,
            'parent_id': parent_id,
            'kind': kind,
            **extra_meta,
        },
    }


def stub_service(
    children: list[dict],
    *,
    counts: dict | None = None,
    parents: dict | None = None,
    scroll_error: Exception | None = None,
    count_errors: dict | None = None,
    parent_errors: dict | None = None,
) -> AsyncMock:
    """AsyncMock service dispatching the three Mem0 read primitives over *children*.

    *counts* overrides the derived counts per ``kind`` filter value (or
    ``TOTAL_COUNT_KEY`` for the un-kinded total) so a test can model a scroll
    bounded below the exact count.  *count_errors* raises per count filter,
    keyed the same way, so a test can fault ONE of the counts.  *parents* maps
    memory id → raw record for ``get_memory_by_id``, and *parent_errors* maps
    memory id → the exception ``get_memory_by_id`` raises for it.
    """
    service = AsyncMock()

    def _matches(child: dict, filters: dict) -> bool:
        meta = child['metadata']
        return all(meta.get(key) == value for key, value in filters.items())

    def _count(*, project_id: str, filters: dict):
        key = filters.get('kind', TOTAL_COUNT_KEY)
        if count_errors is not None and key in count_errors:
            raise count_errors[key]
        if counts is not None and key in counts:
            return counts[key]
        return len([c for c in children if _matches(c, filters)])

    def _scroll(*, project_id: str, filters: dict, limit: int = 1000):
        matched = [c for c in children if _matches(c, filters)]
        return matched[:limit]

    def _get_by_id(*, project_id: str, memory_id: str):
        if parent_errors is not None and memory_id in parent_errors:
            raise parent_errors[memory_id]
        return (parents or {}).get(memory_id)

    service.count_memories_by_metadata = AsyncMock(side_effect=_count)
    service.get_memories_by_metadata = AsyncMock(side_effect=scroll_error or _scroll)
    service.get_memory_by_id = AsyncMock(side_effect=_get_by_id)
    return service


def two_amendments_three_sightings() -> list[dict]:
    return [
        child_row(AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'first correction', '2026-08-01T00:00:00+00:00'),
        child_row(AMEND_2, CANONICAL_ID, AMENDMENT_KIND, 'second correction', '2026-08-02T00:00:00+00:00'),
        child_row(SIGHT_1, CANONICAL_ID, SIGHTING_KIND, 'seen again', '2026-08-03T00:00:00+00:00'),
        child_row(SIGHT_2, CANONICAL_ID, SIGHTING_KIND, 'seen again', '2026-08-04T00:00:00+00:00'),
        child_row(SIGHT_3, CANONICAL_ID, SIGHTING_KIND, 'seen again', '2026-08-05T00:00:00+00:00'),
    ]


def search_hit(
    memory_id: str,
    content: str,
    score: float,
    *,
    metadata: dict | None = None,
    created_at: str | None = None,
    source_store: SourceStore = SourceStore.mem0,
) -> MemoryResult:
    """A search hit, exactly as ``MemoryService.search`` returns them."""
    return MemoryResult(
        id=memory_id,
        content=content,
        source_store=source_store,
        relevance_score=score,
        metadata=metadata or {},
        created_at=created_at,
    )


def child_search_hit(
    memory_id: str, score: float, kind: str = AMENDMENT_KIND, **extra_meta
) -> MemoryResult:
    """A child search hit pointing at ``CANONICAL_ID``, with body 'a correction'."""
    return search_hit(
        memory_id,
        'a correction',
        score,
        metadata={'parent_id': CANONICAL_ID, 'kind': kind, **extra_meta},
    )


def parent_record(memory_id: str = CANONICAL_ID, text: str = 'the canonical claim') -> dict:
    """A raw ``get_memory_by_id`` record for the parent."""
    return {
        'id': memory_id,
        'content': text,
        'metadata': {'data': text, 'kind': 'canonical', 'topic': 'merge-lane'},
    }
