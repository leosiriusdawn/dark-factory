"""The curator-retain refusal at the MCP boundary, for both tools that retire Mem0 records.

``delete_memory`` and ``consolidate_memories`` ask the service's
``refuse_if_curator_retained`` before any gate that can mutate task metadata
and before anything is written, so a refused call leaves the corpus and the
task store as it found them. ``consolidate_memories`` reports each retained
supersede as a ``blocked[]`` entry beside its other blockers.

Harness per ``tests/test_delete_memory_citation_guard.py``:
``create_mcp_server`` + ``_tool_manager.call_tool``, read through
``_fastmcp_tool_result.tool_result_dict``. Every awaited service child is
declared explicitly (``tests/test_check_bare_magicmock_config.py``).
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _citation_gate_harness import make_delete_service, make_task_interceptor, task_record
from _fastmcp_tool_result import tool_result_dict

from fused_memory.config.schema import Mem0UpdateConfig
from fused_memory.curator_retain import CuratorRetainedError
from fused_memory.models.memory import AddMemoryResponse
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.memory_mutations import DescendantScan

pytestmark = [pytest.mark.whole_tree_guard]

PROJECT_ID = 'dark_factory'
PROJECT_ROOT = '/tmp/root'
KNOWN_PROJECTS = {PROJECT_ID: PROJECT_ROOT}
# On the default allowlist for both mem0_update arms and a recon deleter.
AGENT = 'recon-stage-memory_consolidator'

RETAINED = '4521c0de-1111-4aaa-8bbb-000000000001'
PLAIN = '4521c0de-2222-4aaa-8bbb-000000000002'
SURVIVOR = '4521c0de-3333-4aaa-8bbb-000000000003'
CANONICAL = '4521c0de-4444-4aaa-8bbb-000000000004'

TOPIC = 'curator-retain-gate'
CONTENT = 'Consolidation folds a duplicate cluster into one canonical claim.'
RUN_ID = 'run-4521'


def _preflight(retained: Sequence[str]) -> AsyncMock:
    """``refuse_if_curator_retained``: raises naming the *retained* ids it is asked about."""

    async def _refuse(memory_ids, *, project_id, cascade=False):
        hits = {memory_id: True for memory_id in memory_ids if memory_id in retained}
        if hits:
            raise CuratorRetainedError(retained=hits)

    return AsyncMock(side_effect=_refuse)


async def _call(server, tool: str, args: dict[str, Any]) -> dict[str, Any]:
    return tool_result_dict(await server._tool_manager.call_tool(tool, args))


def _delete_server(svc, interceptor=None):
    return create_mcp_server(
        svc, task_interceptor=interceptor, known_projects=KNOWN_PROJECTS,
    )


async def _call_delete(server, **overrides) -> dict[str, Any]:
    args = {
        'memory_id': RETAINED,
        'store': 'mem0',
        'project_id': PROJECT_ID,
        'agent_id': AGENT,
    }
    args.update(overrides)
    return await _call(server, 'delete_memory', args)


class TestDeleteMemoryRefusesARetainedRecord:
    @pytest.mark.asyncio
    async def test_a_plain_delete_of_a_retained_record_is_refused(self):
        svc = make_delete_service(deleted_id=RETAINED, resolvable=(SURVIVOR,))
        svc.refuse_if_curator_retained = _preflight([RETAINED])

        result = await _call_delete(_delete_server(svc))

        assert result['error_type'] == 'CuratorRetainedError'
        assert RETAINED in result['error']
        svc.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_cited_retained_record_is_refused_before_any_citation_is_repointed(self):
        svc = make_delete_service(deleted_id=RETAINED, resolvable=(SURVIVOR,))
        svc.refuse_if_curator_retained = _preflight([RETAINED])
        interceptor = make_task_interceptor([
            task_record('101', 'pending', {'mem0_canonical_entry': RETAINED}),
        ])

        result = await _call_delete(
            _delete_server(svc, interceptor), replacement_memory_id=SURVIVOR,
        )

        assert result['error_type'] == 'CuratorRetainedError'
        interceptor.update_task.assert_not_awaited()
        svc.refuse_if_children.assert_not_awaited()
        svc.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_cascade_asks_the_service_to_check_the_whole_set(self):
        svc = make_delete_service(deleted_id=RETAINED, resolvable=(SURVIVOR,))
        svc.refuse_if_curator_retained = _preflight([RETAINED])

        result = await _call_delete(_delete_server(svc), cascade=True)

        assert result['error_type'] == 'CuratorRetainedError'
        svc.refuse_if_curator_retained.assert_awaited_once_with(
            [RETAINED], project_id=PROJECT_ID, cascade=True,
        )
        svc.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_graphiti_delete_never_asks(self):
        svc = make_delete_service(deleted_id=RETAINED)
        svc.delete_memory = AsyncMock(
            return_value={'status': 'deleted', 'store': 'graphiti', 'id': RETAINED},
        )
        svc.refuse_if_curator_retained = _preflight([RETAINED])

        result = await _call_delete(_delete_server(svc), store='graphiti')

        assert result['status'] == 'deleted'
        svc.refuse_if_curator_retained.assert_not_awaited()
        svc.delete_memory.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_an_unretained_uncited_delete_still_reaches_the_service(self):
        svc = make_delete_service(deleted_id=PLAIN)
        svc.refuse_if_curator_retained = _preflight([RETAINED])

        result = await _call_delete(_delete_server(svc), memory_id=PLAIN)

        assert result['status'] == 'deleted'
        svc.refuse_if_curator_retained.assert_awaited_once_with(
            [PLAIN], project_id=PROJECT_ID, cascade=False,
        )
        svc.delete_memory.assert_awaited_once()


def _consolidate_service(retained: Sequence[str]) -> AsyncMock:
    """A MemoryService for ``consolidate_memories`` whose every record resolves and stays put.

    The ``mem0_update`` leaves are a REAL ``Mem0UpdateConfig``: a bare Mock
    leaf is rejected by the fail-closed authz resolver, which would make a
    case pass for the wrong reason.
    """
    svc = AsyncMock()
    svc.config.mem0_update = Mem0UpdateConfig()
    svc.refuse_if_curator_retained = _preflight(retained)
    svc.add_memory = AsyncMock(
        return_value=AddMemoryResponse(memory_ids=[CANONICAL], message='ok'),
    )
    svc.delete_memory = AsyncMock(
        side_effect=lambda **kwargs: {
            'status': 'deleted', 'store': 'mem0', 'id': kwargs.get('memory_id'),
        },
    )

    async def _get(project_id=None, memory_id=None, **_):
        return {
            'id': memory_id,
            'content': f'record {memory_id}',
            'metadata': {'topic': TOPIC, 'created_at': '2026-01-01T00:00:00+00:00'},
        }

    svc.get_memory_by_id = AsyncMock(side_effect=_get)

    async def _update(memory_id=None, **_):
        return {'status': 'updated', 'store': 'mem0', 'id': memory_id, 'metadata_patched': True}

    svc.update_memory = AsyncMock(side_effect=_update)
    svc.list_child_ids = AsyncMock(return_value=DescendantScan(ids=[], truncated=False))
    svc.get_memories_by_metadata = AsyncMock(return_value=[])
    svc.count_memories_by_metadata = AsyncMock(return_value=0)
    return svc


async def _call_consolidate(svc, interceptor=None, **overrides) -> dict[str, Any]:
    server = create_mcp_server(
        svc, task_interceptor=interceptor, known_projects=KNOWN_PROJECTS,
    )
    args = {
        'canonical_content': CONTENT,
        'topic': TOPIC,
        'project_id': PROJECT_ID,
        'supersedes': [PLAIN, RETAINED],
        'run_id': RUN_ID,
        'agent_id': AGENT,
    }
    args.update(overrides)
    return await _call(server, 'consolidate_memories', args)


class TestConsolidateMemoriesRefusesARetainedSupersede:
    @pytest.mark.asyncio
    async def test_a_retained_supersede_refuses_with_the_corpus_untouched(self):
        svc = _consolidate_service([RETAINED])
        interceptor = make_task_interceptor([
            task_record('201', 'pending', {'mem0_canonical_entry': RETAINED}),
        ])

        result = await _call_consolidate(svc, interceptor)

        assert result['error_type'] == 'ConsolidationCitationGateRejected'
        assert [(b['memory_id'], b['error_type'], b['curator_retain']) for b in result['blocked']] == [
            (RETAINED, 'CuratorRetainedError', True),
        ]
        svc.add_memory.assert_not_awaited()
        svc.delete_memory.assert_not_awaited()
        svc.update_memory.assert_not_awaited()
        interceptor.update_task.assert_not_awaited()
        svc.refuse_if_curator_retained.assert_awaited_once_with(
            [PLAIN, RETAINED], project_id=PROJECT_ID,
        )

    @pytest.mark.asyncio
    async def test_every_blocker_arrives_in_one_refusal(self):
        svc = _consolidate_service([RETAINED])
        interceptor = make_task_interceptor([])
        interceptor.get_tasks = AsyncMock(side_effect=RuntimeError('task db down'))

        result = await _call_consolidate(svc, interceptor)

        assert result['error_type'] == 'ConsolidationCitationGateRejected'
        assert [(b['memory_id'], b['error_type']) for b in result['blocked']] == [
            (PLAIN, 'CitationScanFailed'),
            (RETAINED, 'CuratorRetainedError'),
            (RETAINED, 'CitationScanFailed'),
        ]
        svc.add_memory.assert_not_awaited()
        svc.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_retain_only_call_is_not_refused_for_the_marker(self):
        svc = _consolidate_service([RETAINED])

        result = await _call_consolidate(
            svc, supersedes=[], run_id=None, retain=[RETAINED],
        )

        assert result.get('error_type') != 'CuratorRetainedError'
        assert result['status'] == 'consolidated'
        assert result['retained'] == [RETAINED]
        svc.delete_memory.assert_not_awaited()
