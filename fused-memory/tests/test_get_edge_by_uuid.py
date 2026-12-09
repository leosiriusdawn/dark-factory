"""The get_edge_by_uuid MCP tool over a real MemoryService (task 5451).

A read-only uuid lookup returning one RELATES_TO edge, active or retired,
with its topology endpoints and validity: the sound check before reading an
edge's absence from get_entity as a node-identity problem.
"""

from __future__ import annotations

import dataclasses
from unittest.mock import AsyncMock, MagicMock

import pytest
from _edge_detail_builder import EDGE_UUID, edge_detail
from _injected_backends import injected_backends
from graphiti_core.errors import EdgeNotFoundError

from fused_memory.server.tools import create_mcp_server


@pytest.fixture
def service(mock_config, build_memory_service):
    svc = build_memory_service(mock_config, graphiti=MagicMock())
    injected_backends(svc).graphiti.get_edge_detail = AsyncMock(return_value=edge_detail())
    return svc


def _backend_read(svc) -> AsyncMock:
    return injected_backends(svc).graphiti.get_edge_detail


async def _call(svc, edge_uuid: str, project_id: str = 'dark_factory') -> dict:
    return await create_mcp_server(svc)._tool_manager.call_tool(
        'get_edge_by_uuid', {'edge_uuid': edge_uuid, 'project_id': project_id},
    )


class TestGetEdgeByUuid:
    @pytest.mark.asyncio
    async def test_a_hit_replies_with_the_edge_detail(self, service):
        detail = edge_detail()
        _backend_read(service).return_value = detail

        result = await _call(service, EDGE_UUID)

        assert result == dataclasses.asdict(detail)
        assert set(result['source']) == {'uuid', 'name'}
        _backend_read(service).assert_awaited_once_with(EDGE_UUID, group_id='dark_factory')

    @pytest.mark.asyncio
    async def test_the_read_is_scoped_to_the_callers_project(self, service):
        await _call(service, EDGE_UUID, project_id='solar_challenge')

        _backend_read(service).assert_awaited_once_with(EDGE_UUID, group_id='solar_challenge')

    @pytest.mark.asyncio
    async def test_a_retired_edge_replies_as_data(self, service):
        retired = edge_detail(active=False, invalid_at='2026-08-24T00:00:00+00:00')
        _backend_read(service).return_value = retired

        result = await _call(service, EDGE_UUID)

        assert 'error' not in result
        assert result == dataclasses.asdict(retired)

    @pytest.mark.asyncio
    async def test_a_miss_replies_with_an_error_dict(self, service):
        _backend_read(service).side_effect = EdgeNotFoundError(
            f'RELATES_TO edge not found: {EDGE_UUID}',
        )

        result = await _call(service, EDGE_UUID)

        assert result == {
            'error': f'RELATES_TO edge not found: {EDGE_UUID}',
            'error_type': 'EdgeNotFoundError',
        }

    @pytest.mark.asyncio
    async def test_a_prefix_is_refused_before_any_read(self, service):
        result = await _call(service, EDGE_UUID[:8])

        assert result['error_type'] == 'ValidationError'
        assert result['hint']
        _backend_read(service).assert_not_awaited()
