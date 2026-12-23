"""The get_edge_by_uuid MCP tool over a real MemoryService (task 5451).

A read-only uuid lookup returning one RELATES_TO edge, active or retired,
with its topology endpoints and validity: the sound check before reading an
edge's absence from get_entity as a node-identity problem.
"""

from __future__ import annotations

import dataclasses
from unittest.mock import AsyncMock, MagicMock

import pytest
from _edge_detail_builder import EDGE_UUID, SOURCE_UUID, TARGET_UUID, edge_detail
from _id_resolver_fakes import FakeGraphiti, make_resolver
from _injected_backends import injected_backends
from graphiti_core.errors import EdgeNotFoundError

from fused_memory.backends.edge_detail import EdgeUuidNotUniqueError
from fused_memory.server.boundary_guards import install_boundary_guards
from fused_memory.server.tools import create_mcp_server, per_use_prefix_resolver
from fused_memory.services.write_journal import WriteJournal


@pytest.fixture
def service(mock_config, build_memory_service):
    svc = build_memory_service(mock_config, graphiti=MagicMock())
    injected_backends(svc).graphiti.get_edge_detail = AsyncMock(return_value=edge_detail())
    return svc


def _backend_read(svc) -> AsyncMock:
    return injected_backends(svc).graphiti.get_edge_detail


async def _call(
    svc, edge_uuid: str, project_id: str = 'dark_factory', *, write_journal: WriteJournal | None = None,
) -> dict:
    return await create_mcp_server(svc, write_journal=write_journal)._tool_manager.call_tool(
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
        _backend_read(service).side_effect = EdgeNotFoundError(EDGE_UUID)

        result = await _call(service, EDGE_UUID)

        assert result == {'error': f'edge {EDGE_UUID} not found', 'error_type': 'EdgeNotFoundError'}

    @pytest.mark.asyncio
    @pytest.mark.parametrize('failure', [
        pytest.param(
            EdgeUuidNotUniqueError(f'RELATES_TO edge uuid {EDGE_UUID!r} matched 2 rows'), id='duplicate-uuid',
        ),
        pytest.param(TimeoutError('FalkorDB query timed out'), id='backend-timeout'),
    ])
    async def test_a_backend_failure_replies_with_an_error_dict_and_journals_a_failed_read(
        self, service, tmp_path, failure,
    ):
        _backend_read(service).side_effect = failure
        journal = WriteJournal(tmp_path / 'wj')
        await journal.initialize()
        try:
            result = await _call(service, EDGE_UUID, write_journal=journal)
            rows = await journal.get_stored_ops_since('', kind='read')
        finally:
            await journal.close()

        assert result == {'error': str(failure), 'error_type': type(failure).__name__}
        (row,) = [row for row in rows if row['operation'] == 'get_edge_by_uuid']
        assert row['success'] == 0
        assert row['error'] == str(failure)

    @pytest.mark.asyncio
    async def test_a_prefix_is_refused_before_any_read(self, service):
        result = await _call(service, EDGE_UUID[:8])

        assert result['error_type'] == 'ValidationError'
        assert result['hint']
        _backend_read(service).assert_not_awaited()


class TestAPrefixIsExpandedAtTheServedBoundary:
    """The reify acceptance case (task 3010): a unique 8-char edge prefix reads the edge.

    The bare tool refuses a prefix (above), but the served server installs the
    boundary uuid-prefix guard, which expands a prefix naming exactly one
    graphiti edge before the tool runs. Exempting get_edge_by_uuid from that
    guard (``boundary_guards.py::UUID_PREFIX_EXEMPT_TOOLS``), or dropping the
    guard, fails this.
    """

    @pytest.mark.asyncio
    async def test_a_unique_edge_prefix_reaches_the_read_as_the_full_uuid(self, service):
        server = create_mcp_server(service)
        resolver = make_resolver(graphiti=FakeGraphiti(edges={EDGE_UUID: 'fact'}))
        install_boundary_guards(
            server,
            known_projects={'dark_factory': '/df'},
            prefix_resolver=per_use_prefix_resolver(service, resolver),
        )

        result = await server._tool_manager.call_tool(
            'get_edge_by_uuid', {'edge_uuid': EDGE_UUID[:8], 'project_id': 'dark_factory'},
        )

        _backend_read(service).assert_awaited_once_with(EDGE_UUID, group_id='dark_factory')
        assert result['source']['uuid'] == SOURCE_UUID
        assert result['target']['uuid'] == TARGET_UUID
        [substitution] = result['uuid_prefix_repair']['substitutions']
        assert (substitution['from'], substitution['to'], substitution['namespace']) == (
            EDGE_UUID[:8], EDGE_UUID, 'graphiti_edge',
        )
