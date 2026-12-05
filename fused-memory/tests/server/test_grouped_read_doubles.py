"""Contract suite for ``server/grouped_read_doubles.py``.

``childless_read_service`` is the one copy of the read-tool service stand-in
whose probes answer "nothing there".  These contracts are read back through
the production MCP tools, so a probe the factory forgets to stub fails here
rather than silently steering every importer down the has-children path.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from fused_memory.models.enums import SourceStore
from fused_memory.models.memory import MemoryResult
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.memory_service import SearchResults
from server.grouped_read_doubles import CANONICAL_ID, PROJECT_ID, childless_read_service


def _plain_hit() -> MemoryResult:
    return MemoryResult(
        id=CANONICAL_ID,
        content='a plain memory',
        source_store=SourceStore.mem0,
        relevance_score=0.5,
        metadata={'kind': 'canonical'},
    )


@pytest.mark.asyncio
async def test_a_search_over_it_returns_the_hit_ungrouped() -> None:
    service = childless_read_service()
    hit = _plain_hit()
    service.search = AsyncMock(return_value=SearchResults([hit]))

    result = await create_mcp_server(service)._tool_manager.call_tool(
        'search', {'query': 'q', 'project_id': PROJECT_ID},
    )

    assert result['results'] == [hit.model_dump()], (
        'A childless service must leave a plain hit exactly as dumped: no '
        f"'grouped' key and no children_unavailable, got {result['results']!r}"
    )


@pytest.mark.asyncio
async def test_a_found_point_read_over_it_carries_no_grouped_block() -> None:
    service = childless_read_service()
    record = {
        'id': CANONICAL_ID,
        'content': 'a plain memory',
        'metadata': {'data': 'a plain memory', 'kind': 'canonical'},
    }
    service.get_memory_by_id = AsyncMock(return_value=record)

    result = await create_mcp_server(service)._tool_manager.call_tool(
        'get_memory_by_id', {'project_id': PROJECT_ID, 'memory_id': CANONICAL_ID},
    )

    assert result == {
        'found': True,
        'memory_id': CANONICAL_ID,
        'project_id': PROJECT_ID,
        'content': 'a plain memory',
        'metadata': record['metadata'],
    }, f'A childless canonical must read back ungrouped, got {result!r}'


@pytest.mark.asyncio
async def test_a_missed_point_read_over_it_finds_no_tombstone() -> None:
    service = childless_read_service()
    service.get_memory_by_id = AsyncMock(return_value=None)

    result = await create_mcp_server(service)._tool_manager.call_tool(
        'get_memory_by_id', {'project_id': PROJECT_ID, 'memory_id': CANONICAL_ID},
    )

    assert result == {
        'found': False,
        'memory_id': CANONICAL_ID,
        'project_id': PROJECT_ID,
    }, f'A miss must be a plain not-found, never a phantom tombstone, got {result!r}'
