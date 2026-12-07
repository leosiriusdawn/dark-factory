"""MemoryService's C7 read surface and journaled remove_edges (task 9203, S26 μ).

Every case drives a real ``MemoryService`` built over doubles the test holds:
``g`` is a ``make_backend`` GraphitiBackend with stubbed reads, ``m`` a
``MagicMock(spec=Mem0Backend)``.  Assertions are made on those held doubles,
never through the service.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.models.scope import Scope
from fused_memory.services.id_resolver import IdResolver
from fused_memory.services.memory_service import RemoveEdgesResult, StoreInventory
from fused_memory.services.write_journal import WriteJournal

_PROJECT = 'reify'


@pytest.fixture
def g(make_backend, mock_config):
    return make_backend(mock_config)


@pytest.fixture
def m():
    return MagicMock(spec=Mem0Backend)


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = WriteJournal(tmp_path / 'wj_read_surface')
    await j.initialize()
    yield j
    await j.close()


@pytest.fixture
def svc(build_memory_service, mock_config, g, m, journal):
    return build_memory_service(mock_config, graphiti=g, mem0=m, write_journal=journal)


async def _write_ops(journal: WriteJournal, operation: str) -> list[dict]:
    rows = await journal.get_stored_ops_since('2000-01-01T00:00:00')
    return [r for r in rows if r['operation'] == operation]


class TestGraphReadDelegates:
    @pytest.mark.asyncio
    async def test_valid_edges_for_node(self, svc, g):
        edges = [{'uuid': 'e1'}]
        g.get_valid_edges_for_node = AsyncMock(return_value=edges)

        assert await svc.valid_edges_for_node('n1', project_id=_PROJECT) is edges
        g.get_valid_edges_for_node.assert_awaited_once_with('n1', group_id=_PROJECT)

    @pytest.mark.asyncio
    async def test_enumerate_valid_edges(self, svc, g):
        answer = ({'n': []}, object())
        g.enumerate_all_valid_edges = AsyncMock(return_value=answer)

        assert await svc.enumerate_valid_edges(project_id=_PROJECT) is answer
        g.enumerate_all_valid_edges.assert_awaited_once_with(group_id=_PROJECT)

    @pytest.mark.asyncio
    async def test_enumerate_valid_edges_mentioning(self, svc, g):
        answer = ({'n': []}, object())
        g.enumerate_valid_edges_mentioning = AsyncMock(return_value=answer)

        assert await svc.enumerate_valid_edges_mentioning('42', project_id=_PROJECT) is answer
        g.enumerate_valid_edges_mentioning.assert_awaited_once_with('42', group_id=_PROJECT)

    @pytest.mark.asyncio
    async def test_find_duplicate_entity_nodes(self, svc, g):
        nodes = [{'uuid': 'u1', 'edge_count': 0}]
        g.find_duplicate_entity_nodes = AsyncMock(return_value=nodes)

        assert await svc.find_duplicate_entity_nodes('tasks 42', project_id=_PROJECT) is nodes
        g.find_duplicate_entity_nodes.assert_awaited_once_with('tasks 42', group_id=_PROJECT)

    @pytest.mark.asyncio
    async def test_list_graph_indices(self, svc, g):
        records = [{'label': 'Entity', 'field': 'name'}]
        g.list_indices = AsyncMock(return_value=records)

        assert await svc.list_graph_indices(project_id=_PROJECT) is records
        g.list_indices.assert_awaited_once_with(group_id=_PROJECT)


class TestListMemories:
    @pytest.mark.asyncio
    async def test_reads_mem0_get_all_for_the_project_scope(self, svc, m):
        answer = {'results': [{'id': 'x'}]}
        m.get_all = AsyncMock(return_value=answer)

        assert await svc.list_memories(project_id=_PROJECT, limit=7) is answer
        m.get_all.assert_awaited_once_with(Scope(project_id=_PROJECT), limit=7)


class TestStoreInventory:
    @pytest.mark.asyncio
    async def test_both_stores_answer(self, svc, g, m):
        g.list_graphs = AsyncMock(return_value=['reify', 'dark_factory'])
        m.list_projects = AsyncMock(return_value=[('reify', 'fm_reify')])

        inventory = await svc.store_inventory()

        assert inventory == StoreInventory(
            graph_ids=('reify', 'dark_factory'), graphiti_error=None,
            mem0_projects=(('reify', 'fm_reify'),), mem0_error=None,
        )

    @pytest.mark.asyncio
    async def test_graphiti_failure_leaves_mem0_half_intact(self, svc, g, m):
        g.list_graphs = AsyncMock(side_effect=ConnectionError('falkor down'))
        m.list_projects = AsyncMock(return_value=[('reify', 'fm_reify')])

        inventory = await svc.store_inventory()

        assert inventory.graph_ids is None
        assert inventory.graphiti_error == 'falkor down'
        assert inventory.mem0_projects == (('reify', 'fm_reify'),)
        assert inventory.mem0_error is None

    @pytest.mark.asyncio
    async def test_mem0_failure_leaves_graphiti_half_intact(self, svc, g, m):
        g.list_graphs = AsyncMock(return_value=['reify'])
        m.list_projects = AsyncMock(side_effect=ConnectionError('qdrant down'))

        inventory = await svc.store_inventory()

        assert inventory.graph_ids == ('reify',)
        assert inventory.graphiti_error is None
        assert inventory.mem0_projects is None
        assert inventory.mem0_error == 'qdrant down'

    @pytest.mark.asyncio
    async def test_a_store_past_its_timeout_is_a_failed_half(self, svc, g, m):
        import asyncio

        async def hang():
            await asyncio.Event().wait()

        g.list_graphs = AsyncMock(side_effect=hang)
        m.list_projects = AsyncMock(return_value=[])

        inventory = await svc.store_inventory(timeout_seconds=0.01)

        assert inventory.graph_ids is None
        assert inventory.graphiti_error
        assert inventory.mem0_projects == ()

    def test_both_halves_of_a_pair_set_is_refused_naming_both_values(self):
        with pytest.raises(ValueError, match=r"graphiti.*\('a',\).*'x'"):
            StoreInventory(
                graph_ids=('a',), graphiti_error='x', mem0_projects=(), mem0_error=None,
            )

    def test_neither_half_of_a_pair_set_is_refused(self):
        with pytest.raises(ValueError, match='mem0'):
            StoreInventory(
                graph_ids=(), graphiti_error=None, mem0_projects=None, mem0_error=None,
            )


class TestIdResolver:
    @pytest.mark.asyncio
    async def test_resolves_prefixes_over_the_services_own_stores(self, svc, g, m, mock_config):
        full = 'bff81530-0000-4000-8000-000000000001'

        async def pages(*_args, **_kwargs):
            yield MagicMock(id=full)

        m.scroll_collection_pages = MagicMock(side_effect=pages)
        m.get_points_by_ids = AsyncMock(return_value={full: {'data': 'hello'}})
        g.entity_uuids_with_prefix = AsyncMock(return_value=[])
        g.edge_uuids_with_prefix = AsyncMock(return_value=[])

        resolver = svc.id_resolver()
        resolution = await resolver.resolve_prefix(_PROJECT, 'bff81530')

        assert isinstance(resolver, IdResolver)
        assert resolution.outcome == 'unique'
        assert m.scroll_collection_pages.call_args.args[0] == (
            f'{mock_config.mem0.collection_prefix}_{_PROJECT}'
        )
        g.entity_uuids_with_prefix.assert_awaited_once_with('bff81530', group_id=_PROJECT)
        g.edge_uuids_with_prefix.assert_awaited_once_with('bff81530', group_id=_PROJECT)


class TestRemoveEdges:
    @pytest.mark.asyncio
    async def test_delegates_and_journals_one_row(self, svc, g, journal):
        g.bulk_remove_edges = AsyncMock(return_value=1)

        result = await svc.remove_edges(('e1', 'e2'), project_id=_PROJECT, reason='cleanup_stale_edges')

        assert result == RemoveEdgesResult(requested=2, removed=1)
        g.bulk_remove_edges.assert_awaited_once_with(['e1', 'e2'], group_id=_PROJECT)
        rows = await _write_ops(journal, 'remove_edges')
        assert len(rows) == 1
        assert rows[0]['success'] == 1
        assert rows[0]['project_id'] == _PROJECT
        assert json.loads(rows[0]['params']) == {
            'uuids': ['e1', 'e2'], 'reason': 'cleanup_stale_edges',
        }

    @pytest.mark.asyncio
    async def test_a_raising_backend_journals_failure_and_reraises(self, svc, g, journal):
        g.bulk_remove_edges = AsyncMock(side_effect=RuntimeError('boom'))

        with pytest.raises(RuntimeError, match='boom'):
            await svc.remove_edges(['e1'], project_id=_PROJECT, reason='verify_zombie_edges')

        rows = await _write_ops(journal, 'remove_edges')
        assert len(rows) == 1
        assert rows[0]['success'] == 0
        assert 'boom' in rows[0]['error']

    @pytest.mark.asyncio
    async def test_empty_uuids_touch_nothing(self, svc, g, journal):
        g.bulk_remove_edges = AsyncMock(return_value=0)

        result = await svc.remove_edges([], project_id=_PROJECT, reason='cleanup_stale_edges')

        assert result == RemoveEdgesResult(requested=0, removed=0)
        g.bulk_remove_edges.assert_not_awaited()
        assert await _write_ops(journal, 'remove_edges') == []


class TestGetStatusOverStoreInventory:
    @pytest.mark.asyncio
    async def test_connected_sections_and_counts(self, svc, g, m):
        g.list_graphs = AsyncMock(return_value=['reify'])
        g.node_count = AsyncMock(return_value=5)
        m.list_projects = AsyncMock(return_value=[('reify', 'fm_reify')])
        m.count = AsyncMock(return_value=3)

        status = await svc.get_status()

        assert status['graphiti']['connected'] is True
        assert status['mem0'] == {'connected': True}
        assert status['projects'] == {'reify': {'graphiti_nodes': 5, 'mem0_memories': 3}}

    @pytest.mark.asyncio
    async def test_disconnected_sections_carry_the_error(self, svc, g, m):
        g.list_graphs = AsyncMock(side_effect=ConnectionError('falkor down'))
        m.list_projects = AsyncMock(side_effect=ConnectionError('qdrant down'))

        status = await svc.get_status()

        assert status['graphiti']['connected'] is False
        assert status['graphiti']['error'] == 'falkor down'
        assert 'server_settings' in status['graphiti']
        assert status['mem0'] == {'connected': False, 'error': 'qdrant down'}
        assert status['projects'] == {}
