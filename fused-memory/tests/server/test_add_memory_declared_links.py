"""A note's declared links are found by the lookup tool and survive update_memory (plans/fused-recall-relations-and-routes-prd.md C2, rows B1, B5, B7 and B15).

Through ``create_mcp_server`` tool calls on a real ``MemoryService`` whose Mem0
double is ``server/notes_store_harness.py::NotesStore``.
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
from server.notes_store_harness import NotesStore
from server.write_triage_harness import T_HIGH, search_candidate

_PROJECT_ID = 'dark_factory'
_TASK = 3127
_REF = f'{_PROJECT_ID}:{_TASK}'
_PATH = 'orchestrator/src/orchestrator/verify.py'
_CONTENT = f'On 2026-12-13 task {_TASK} kept the merge lane parked behind verify.'
_DECLARED = [{'id': _TASK, 'relation': 'blocker'}, {'kind': 'file', 'path': _PATH}]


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


class TestB15UpdateMemoryCannotTouchLinks:
    _FORGED = f'{_PROJECT_ID}:1'

    async def _update(self, server, memory_id: str, **arguments: Any) -> None:
        updated = await server._tool_manager.call_tool('update_memory', {
            'memory_id': memory_id, 'store': 'mem0', 'project_id': _PROJECT_ID,
            'agent_id': 'recon-stage-12467', **arguments,
        })
        assert updated.get('status') == 'updated', updated

    async def _assert_links_unchanged(self, server, memory_id: str) -> None:
        [found] = await _found(server, {'task_links': _REF})
        assert found['id'] == memory_id
        assert found['metadata']['topic'] == 'cgl-omega'
        assert found['metadata']['task_link_relations'] == {_REF: 'blocker'}
        assert found['metadata']['file_links'] == [_PATH]
        assert await _found(server, {'task_links': self._FORGED}) == []

    @pytest.mark.asyncio
    async def test_a_merge_patch_naming_a_link_key_changes_no_link(self, service, journal):
        server = create_mcp_server(service, write_journal=journal)
        [memory_id] = (await _add_memory(server))['memory_ids']

        await self._update(server, memory_id, metadata_patch={'task_links': [self._FORGED], 'topic': 'cgl-omega'})

        await self._assert_links_unchanged(server, memory_id)

    @pytest.mark.asyncio
    async def test_a_replace_omitting_the_link_keys_keeps_every_link(self, service, journal):
        server = create_mcp_server(service, write_journal=journal)
        [memory_id] = (await _add_memory(server))['memory_ids']

        await self._update(server, memory_id, metadata_mode='replace', metadata_patch={'topic': 'cgl-omega'})

        await self._assert_links_unchanged(server, memory_id)
