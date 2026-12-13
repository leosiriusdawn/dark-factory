"""A note's declared links are found by the lookup tool (task 12464, PRD C2 rows B1, B5, B7).

Through ``create_mcp_server`` tool calls on a real ``MemoryService`` whose Mem0
double keeps its points and answers ``scroll_by_metadata`` with Qdrant's
MatchValue semantics: a filter value matches an equal scalar or a member of a
list payload (pinned against real Qdrant by
``tests/test_mem0_client.py::TestScrollByMetadataMatchesAListMember``).
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from fused_memory.models.enums import MemoryCategory
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.write_journal import WriteJournal
from server.write_triage_harness import T_HIGH, search_candidate

_PROJECT_ID = 'dark_factory'
_TASK = 3127
_REF = f'{_PROJECT_ID}:{_TASK}'
_PATH = 'orchestrator/src/orchestrator/verify.py'
_CONTENT = f'On 2026-12-13 task {_TASK} kept the merge lane parked behind verify.'
_DECLARED = [{'id': _TASK, 'relation': 'blocker'}, {'kind': 'file', 'path': _PATH}]


def _matches(payload_value: Any, wanted: Any) -> bool:
    return payload_value == wanted or (isinstance(payload_value, list) and wanted in payload_value)


class NotesStore:
    """Mem0 at the backend seam: keeps points and serves a MatchValue payload-filter scroll."""

    def __init__(self) -> None:
        self.points: dict[str, dict[str, Any]] = {}

    def put(self, memory_id: str, payload: dict[str, Any]) -> None:
        self.points[memory_id] = payload

    async def add(self, content: str, scope: Any, metadata: dict[str, Any] | None = None) -> dict:
        memory_id = str(uuid.uuid4())
        self.put(memory_id, {
            **(metadata or {}),
            'project_id': scope.project_id,
            'data': content,
            'created_at': datetime.now(UTC).isoformat(),
        })
        return {'results': [{'id': memory_id, 'memory': content, 'event': 'ADD'}]}

    async def get_point_by_id(self, memory_id: str, scope: Any) -> dict | None:
        payload = self.points.get(memory_id)
        return None if payload is None else dict(payload)

    async def scroll_by_metadata(
        self, scope: Any, filters: dict[str, Any], limit: int = 1000, *, with_vectors: bool = False,
    ) -> list[dict[str, Any]]:
        rows = [
            {'id': memory_id, 'created_at': payload['created_at'], 'metadata': dict(payload)}
            for memory_id, payload in self.points.items()
            if payload['project_id'] == scope.project_id
            and all(_matches(payload.get(key), value) for key, value in filters.items())
        ]
        return rows[:limit]


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = WriteJournal(tmp_path / 'declared_links_wj')
    await j.initialize()
    yield j
    await j.close()


@pytest.fixture
def notes() -> NotesStore:
    return NotesStore()


@pytest.fixture
def service(mock_config, build_memory_service, journal, notes):
    return build_memory_service(mock_config, mem0=notes, write_journal=journal)


async def _add_memory(server, **overrides) -> dict:
    args = {
        'content': _CONTENT,
        'category': 'observations_and_summaries',
        'agent_id': 'claude-task-12464',
        'project_id': _PROJECT_ID,
        'entities': _DECLARED,
    }
    args.update(overrides)
    return await server._tool_manager.call_tool('add_memory', args)


async def _found(server, filters: dict[str, Any]) -> list[dict]:
    result = await server._tool_manager.call_tool(
        'get_memories_by_metadata', {'project_id': _PROJECT_ID, 'filters': filters},
    )
    return result['memories']


@pytest.mark.asyncio
async def test_a_note_is_found_by_its_task_and_carries_the_relation(service, journal):
    server = create_mcp_server(service, write_journal=journal)

    written = await _add_memory(server)

    assert 'error' not in written, written
    [found] = await _found(server, {'task_links': _REF})
    assert found['id'] in written['memory_ids']
    assert found['metadata']['task_link_relations'] == {_REF: 'blocker'}


@pytest.mark.asyncio
async def test_a_note_is_found_by_its_file(service, journal):
    server = create_mcp_server(service, write_journal=journal)

    written = await _add_memory(server)

    [found] = await _found(server, {'file_links': _PATH})
    assert found['id'] in written['memory_ids']


@pytest.mark.asyncio
async def test_a_caller_supplied_link_key_is_not_stored(service, journal, notes):
    server = create_mcp_server(service, write_journal=journal)

    written = await _add_memory(
        server, entities=None, metadata={'task_links': [f'{_PROJECT_ID}:1']},
    )

    assert 'error' not in written, written
    assert await _found(server, {'task_links': f'{_PROJECT_ID}:1'}) == []
    assert all('task_links' not in payload for payload in notes.points.values())


@pytest.mark.asyncio
async def test_a_write_triage_attach_child_keeps_its_links(mock_config, service, journal, notes):
    canonical_id = str(uuid.uuid4())
    notes.put(canonical_id, {
        'project_id': _PROJECT_ID,
        'data': _CONTENT,
        'category': 'observations_and_summaries',
        'created_at': datetime.now(UTC).isoformat(),
    })
    mock_config.write_triage.enabled = True
    mock_config.write_triage.judge_enabled = False
    service.search = AsyncMock(return_value=[search_candidate(
        id_=canonical_id,
        score=min(T_HIGH + 0.05, 0.99),
        content=_CONTENT,
        category=MemoryCategory.observations_and_summaries,
    )])
    server = create_mcp_server(service, write_journal=journal)

    written = await _add_memory(server)

    assert written.get('canonical_id') == canonical_id, written
    [child] = await _found(server, {'task_links': _REF})
    assert child['metadata']['parent_id'] == canonical_id
    assert child['metadata']['task_link_relations'] == {_REF: 'blocker'}
    assert child['metadata']['file_links'] == [_PATH]
