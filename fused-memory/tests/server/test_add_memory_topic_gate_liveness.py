"""add_memory renders a topic cluster's gate only while the live registry reports it open (task 5541).

Driven through the real tool over a real task store: a gate that is terminal,
absent, unverifiable or unregistered never reaches the blocked writer, and a
block on an ungated cluster adds no registry read.
"""

from __future__ import annotations

import logging
from unittest.mock import AsyncMock

import pytest
from _task_facts_store import TaskFactsStore

from fused_memory.config.qualified_task_ref import QualifiedTaskRef
from fused_memory.server.tools import create_mcp_server
from server.task_facts_harness import served, task_facts_store_fixture
from server.write_triage_harness import (
    TOPIC_MATCH_CONTENT,
    configure_pass_through_add_memory,
    configure_reject_guard_config,
    topic_cluster,
)

_PROJECT_ID = 'dark_factory'
_GATE_TITLE = 'Human gate: consolidate test-topic'
_GUARD_LOGGER = 'fused_memory.server.near_duplicate_guard'

store = task_facts_store_fixture(_PROJECT_ID)


def _service(gate: QualifiedTaskRef | None) -> AsyncMock:
    mock_service = AsyncMock()
    configure_reject_guard_config(
        mock_service,
        near_dup_guard_enabled=True,
        near_dup_threshold=0.92,
        topic_clusters=[topic_cluster(gate=gate)],
    )
    configure_pass_through_add_memory(mock_service)
    return mock_service


async def _write(server) -> dict:
    return await server._tool_manager.call_tool(
        'add_memory',
        {
            'content': TOPIC_MATCH_CONTENT,
            'category': 'procedural_knowledge',
            'agent_id': 'claude-task-1-implementer',
            'project_id': _PROJECT_ID,
        },
    )


def _not_routed_warnings(caplog) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.name == _GUARD_LOGGER and r.getMessage().startswith('topic_cluster_gate.not_routed')
    ]


def _assert_blocked_without_gate(result: dict, mock_service: AsyncMock) -> None:
    assert result.get('error_type') == 'ProceduralKnowledgeKnownTopicClusterWriteRejected', f'{result!r}'
    assert result['gate'] is None, f'{result!r}'
    mock_service.add_memory.assert_not_called()


class TestTopicClusterGateLiveness:
    @pytest.mark.asyncio
    async def test_a_live_gate_is_rendered_into_the_block(self, store: TaskFactsStore):
        tid = await store.add(_GATE_TITLE, status='blocked')
        mock_service = _service(QualifiedTaskRef(project_id=_PROJECT_ID, task_id=int(tid)))
        server, interceptor = served(store, mock_service)

        result = await _write(server)

        assert result.get('error_type') == 'ProceduralKnowledgeKnownTopicClusterWriteRejected', f'{result!r}'
        assert result['gate']['qualified_id'] == f'{_PROJECT_ID}:{tid}'
        assert result['gate']['status'] == 'blocked'
        assert result['gate']['project_root'] == store.root
        assert f'{_PROJECT_ID}:{tid}' in result['hint']
        assert _GATE_TITLE in result['hint']
        interceptor.get_task_facts.assert_awaited_once()
        mock_service.add_memory.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    async def test_a_terminal_gate_is_dropped_and_warned(self, store: TaskFactsStore, status, caplog):
        tid = await store.add(_GATE_TITLE, status=status)
        mock_service = _service(QualifiedTaskRef(project_id=_PROJECT_ID, task_id=int(tid)))
        server, _ = served(store, mock_service)

        with caplog.at_level(logging.WARNING, logger=_GUARD_LOGGER):
            result = await _write(server)

        _assert_blocked_without_gate(result, mock_service)
        assert f'{_PROJECT_ID}:{tid}' not in result['hint']
        [warning] = _not_routed_warnings(caplog)
        assert 'test-topic' in warning
        assert f'{_PROJECT_ID}:{tid}' in warning

    @pytest.mark.asyncio
    async def test_an_absent_gate_is_dropped_and_warned(self, store: TaskFactsStore, caplog):
        never_minted = int(await store.add('some other task')) + 1000
        mock_service = _service(QualifiedTaskRef(project_id=_PROJECT_ID, task_id=never_minted))
        server, _ = served(store, mock_service)

        with caplog.at_level(logging.WARNING, logger=_GUARD_LOGGER):
            result = await _write(server)

        _assert_blocked_without_gate(result, mock_service)
        assert f'{_PROJECT_ID}:{never_minted}' not in result['hint']
        [warning] = _not_routed_warnings(caplog)
        assert 'test-topic' in warning
        assert f'{_PROJECT_ID}:{never_minted}' in warning

    @pytest.mark.asyncio
    async def test_no_task_store_still_blocks_without_a_gate(self):
        mock_service = _service(QualifiedTaskRef(project_id=_PROJECT_ID, task_id=1))
        server = create_mcp_server(mock_service)

        _assert_blocked_without_gate(await _write(server), mock_service)

    @pytest.mark.asyncio
    async def test_a_failing_read_still_blocks_without_a_gate(self, store: TaskFactsStore):
        tid = await store.add(_GATE_TITLE, status='blocked')
        mock_service = _service(QualifiedTaskRef(project_id=_PROJECT_ID, task_id=int(tid)))
        server, interceptor = served(store, mock_service)
        interceptor.get_task_facts.side_effect = RuntimeError('boom')

        _assert_blocked_without_gate(await _write(server), mock_service)

    @pytest.mark.asyncio
    async def test_an_unregistered_gate_project_is_not_read(self, store: TaskFactsStore):
        mock_service = _service(QualifiedTaskRef(project_id='reify', task_id=1))
        server, interceptor = served(store, mock_service)

        _assert_blocked_without_gate(await _write(server), mock_service)
        interceptor.get_task_facts.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_ungated_block_adds_no_registry_read(self, store: TaskFactsStore):
        mock_service = _service(None)
        server, interceptor = served(store, mock_service)

        _assert_blocked_without_gate(await _write(server), mock_service)
        interceptor.get_task_facts.assert_not_called()
