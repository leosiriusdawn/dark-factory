"""GraphitiBackend's direct-Cypher graph primitives: record texts, a node vector, indices, counts and graph listing."""
from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
from _fm_helpers import assert_ro_query_only, extract_cypher, extract_params
from _graph_access_fake import FakeGraphAccess, wait_forever, with_backend_budgets

from fused_memory.backends.graphiti_client import (
    EdgeNotFoundError,
    GraphitiBackend,
    NodeNotFoundError,
)

# ---------------------------------------------------------------------------
# get_node_text / get_edge_text
# ---------------------------------------------------------------------------

class TestGetNodeText:
    """GraphitiBackend.get_node_text(uuid) returns (name, summary) tuple."""

    @pytest.mark.asyncio
    async def test_returns_name_and_summary(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([['Alice', 'Alice is a person']])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        name, summary = await backend.get_node_text('uuid-1', group_id='test')
        assert name == 'Alice'
        assert summary == 'Alice is a person'

    @pytest.mark.asyncio
    async def test_raises_node_not_found(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([])  # empty result
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        with pytest.raises(NodeNotFoundError):
            await backend.get_node_text('missing-uuid', group_id='test')

    @pytest.mark.asyncio
    async def test_raises_when_not_initialized(self, mock_config):
        backend = GraphitiBackend(mock_config)
        with pytest.raises(RuntimeError, match='not initialized'):
            await backend.get_node_text('uuid-1', group_id='test')

    @pytest.mark.asyncio
    async def test_passes_uuid_to_query(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([['Node', 'Summary']])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        await backend.get_node_text('specific-uuid', group_id='test')
        params = extract_params(graph.ro_query.call_args)
        assert params.get('uuid') == 'specific-uuid'

    @pytest.mark.asyncio
    async def test_uses_ro_query_not_query(self, mock_config, make_backend, make_graph_mock):
        """get_node_text uses ro_query (read-only path) and never calls graph.query."""
        graph = make_graph_mock([['Node', 'Summary']])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        await assert_ro_query_only(graph, backend.get_node_text('uuid-1', group_id='test'))


class TestGetEdgeText:
    """GraphitiBackend.get_edge_text(uuid) returns (name, fact) tuple."""

    @pytest.mark.asyncio
    async def test_returns_name_and_fact(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([['edge-name', 'Some fact about the edge']])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        name, fact = await backend.get_edge_text('edge-uuid-1', group_id='test')
        assert name == 'edge-name'
        assert fact == 'Some fact about the edge'

    @pytest.mark.asyncio
    async def test_raises_edge_not_found(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        with pytest.raises(EdgeNotFoundError):
            await backend.get_edge_text('missing-edge-uuid', group_id='test')

    @pytest.mark.asyncio
    async def test_raises_when_not_initialized(self, mock_config):
        backend = GraphitiBackend(mock_config)
        with pytest.raises(RuntimeError, match='not initialized'):
            await backend.get_edge_text('edge-uuid-1', group_id='test')

    @pytest.mark.asyncio
    async def test_passes_uuid_to_query(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([['name', 'fact']])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        await backend.get_edge_text('specific-edge-uuid', group_id='test')
        params = extract_params(graph.ro_query.call_args)
        assert params.get('uuid') == 'specific-edge-uuid'

    @pytest.mark.asyncio
    async def test_uses_ro_query_not_query(self, mock_config, make_backend, make_graph_mock):
        """get_edge_text uses ro_query (read-only path) and never calls graph.query."""
        graph = make_graph_mock([['edge-name', 'Some fact']])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        await assert_ro_query_only(graph, backend.get_edge_text('edge-uuid-1', group_id='test'))


# ---------------------------------------------------------------------------
# update_node_embedding
# ---------------------------------------------------------------------------

class TestUpdateNodeEmbedding:
    """GraphitiBackend.update_node_embedding(uuid, embedding) stores new vector."""

    @pytest.mark.asyncio
    async def test_calls_set_with_embedding(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        embedding = [0.1] * 1536
        await backend.update_node_embedding('uuid-1', embedding, group_id='test')
        assert graph.query.called

    @pytest.mark.asyncio
    async def test_passes_uuid_and_embedding_to_query(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        embedding = [0.5] * mock_config.embedder.dimensions
        await backend.update_node_embedding('my-uuid', embedding, group_id='test')
        params = extract_params(graph.query.call_args)
        assert params.get('uuid') == 'my-uuid'
        assert params.get('embedding') == embedding

    @pytest.mark.asyncio
    async def test_raises_when_not_initialized(self, mock_config):
        backend = GraphitiBackend(mock_config)
        with pytest.raises(RuntimeError, match='not initialized'):
            await backend.update_node_embedding('uuid-1', [0.1] * 10, group_id='test')



# ---------------------------------------------------------------------------
# list_indices / drop_index
# ---------------------------------------------------------------------------

#: The MEASURED live ``CALL db.indexes()`` header (task 3706, 2026-08-06), taken
#: read-only via ``GRAPH.RO_QUERY dark_factory "CALL db.indexes()"``.  Note that
#: ``entitytype`` is index 6 and ``options`` is index 3 — the gap that hid the
#: pre-3706 ``entity_type: row[3]`` mis-binding.  ``list_indices()`` now resolves
#: these by NAME, so the order here is data, not a contract.
LIVE_INDEXES_HEADER = [
    [1, 'label'], [1, 'properties'], [1, 'types'], [1, 'options'], [1, 'language'],
    [1, 'stopwords'], [1, 'entitytype'], [1, 'status'], [1, 'info'],
]


class TestListIndices:
    """GraphitiBackend.list_indices() returns parsed index records.

    These unit tests pin the Cypher string and ro_query usage with a mocked
    FalkorDB graph.  The empirical verification that FalkorDB actually accepts
    ``CALL db.indexes()`` on the ``GRAPH.RO_QUERY`` path lives in
    ``fused-memory/tests/test_list_indices_integration.py``
    (Task 530 / esc-486-49).

    Column-binding and normalizer-composition tests live in
    ``tests/test_falkor_indices.py::TestListIndicesColumnBinding`` (task 3706).
    """

    @pytest.mark.asyncio
    async def test_returns_index_list(self, mock_config, make_backend, make_graph_mock):
        # The MEASURED live shape (task 3706, 2026-08-06, read-only via
        # `GRAPH.RO_QUERY dark_factory "CALL db.indexes()"`): a 9-column header,
        # `properties` a LIST, `types` a DICT of property -> list of index-type
        # strings, and `entitytype` the string 'NODE'/'RELATIONSHIP' at index 6.
        #
        # This previously mocked 4-column rows with SCALAR type values
        # (['Entity', 'name_embedding', 'VECTOR', 'NODE']) — a shape live
        # FalkorDB never emits. Do not reintroduce it: that fiction is what let
        # list_indices() bind entity_type to the `options` column unnoticed.
        rows = [
            [
                'Entity', ['name_embedding'], {'name_embedding': ['VECTOR']},
                {'name_embedding': {}}, 'english', [], 'NODE', 'OPERATIONAL', {},
            ],
            [
                'Entity', ['name'], {'name': ['FULLTEXT']},
                {'name': {}}, 'english', [], 'NODE', 'OPERATIONAL', {},
            ],
        ]
        graph = make_graph_mock(rows, header=LIVE_INDEXES_HEADER)
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        result = await backend.list_indices(group_id='test')
        assert len(result) == 2
        assert result[0]['label'] == 'Entity'
        assert result[0]['field'] == ['name_embedding']
        assert result[0]['type'] == {'name_embedding': ['VECTOR']}
        assert result[0]['entity_type'] == 'NODE'

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_indices(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([], header=LIVE_INDEXES_HEADER)
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        result = await backend.list_indices(group_id='test')
        assert result == []

    @pytest.mark.asyncio
    async def test_raises_when_not_initialized(self, mock_config):
        backend = GraphitiBackend(mock_config)
        with pytest.raises(RuntimeError, match='not initialized'):
            await backend.list_indices(group_id='test')

    @pytest.mark.asyncio
    async def test_uses_ro_query_not_query(self, mock_config, make_backend, make_graph_mock):
        """list_indices uses ro_query (read-only path) and never calls graph.query."""
        graph = make_graph_mock([], header=LIVE_INDEXES_HEADER)
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        await assert_ro_query_only(graph, backend.list_indices(group_id='test'))
        cypher = extract_cypher(graph.ro_query.call_args)
        assert 'db.indexes' in cypher



class TestDropIndex:
    """GraphitiBackend.drop_index(label, field) generates correct DROP Cypher."""

    @pytest.mark.asyncio
    async def test_drop_index_calls_query(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        await backend.drop_index('Entity', 'name_embedding', group_id='test')
        assert graph.query.called

    @pytest.mark.asyncio
    async def test_drop_index_cypher_contains_label_and_field(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        await backend.drop_index('MyLabel', 'my_field', group_id='test')
        call_args = graph.query.call_args
        cypher = extract_cypher(call_args)
        assert 'MyLabel' in cypher
        assert 'my_field' in cypher

    @pytest.mark.asyncio
    async def test_raises_when_not_initialized(self, mock_config):
        backend = GraphitiBackend(mock_config)
        with pytest.raises(RuntimeError, match='not initialized'):
            await backend.drop_index('Entity', 'name_embedding', group_id='test')



# ---------------------------------------------------------------------------
# node_count
# ---------------------------------------------------------------------------

class TestNodeCount:
    """GraphitiBackend.node_count(graph_name) returns node count for the named graph."""

    @pytest.mark.asyncio
    async def test_returns_count(self, mock_config, make_backend, make_graph_mock):
        """Returns the integer count from result_set[0][0]."""
        graph = make_graph_mock([[42]])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'my_graph': graph}))
        result = await backend.node_count('my_graph')
        assert result == 42

    @pytest.mark.asyncio
    async def test_returns_zero_when_empty(self, mock_config, make_backend, make_graph_mock):
        """Returns 0 when result_set is empty."""
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'empty_graph': graph}))
        result = await backend.node_count('empty_graph')
        assert result == 0

    @pytest.mark.asyncio
    async def test_raises_when_not_initialized(self, mock_config):
        """Raises RuntimeError when backend is not initialized (both client and _driver are None)."""
        backend = GraphitiBackend(mock_config)  # client is None
        with pytest.raises(RuntimeError, match='not initialized'):
            await backend.node_count('some_graph')

    @pytest.mark.asyncio
    async def test_raises_when_client_set_but_no_driver_attached(self, mock_config):
        """Raises RuntimeError when no driver attached (client is set but driver is not)."""
        backend = GraphitiBackend(mock_config)
        backend.client = MagicMock()
        with pytest.raises(RuntimeError, match='not initialized'):
            await backend.node_count('some_graph')

    @pytest.mark.asyncio
    async def test_uses_ro_query_not_query(self, mock_config, make_backend, make_graph_mock):
        """node_count uses ro_query (read-only path) and never calls graph.query."""
        graph = make_graph_mock([[7]])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test_graph': graph}))
        await backend.node_count('test_graph')
        graph.ro_query.assert_awaited_once()
        graph.query.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_resolves_its_graph_through_graph_access(
        self, mock_config, make_backend, make_graph_mock,
    ):
        """The count comes from the injected provider's graph for exactly the name given."""
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({
            'my_graph': make_graph_mock([[42]]),
            'other_graph': make_graph_mock([[9]]),
        }))
        result = await backend.node_count('my_graph')
        assert result == 42


class TestListGraphs:
    """GraphitiBackend.list_graphs() returns non-system FalkorDB graph names."""

    @pytest.mark.asyncio
    async def test_filters_system_graphs_from_the_providers_listing(self, mock_config, make_backend):
        """Filters out 'default_db' and names ending in '_db' from the provider's listing."""
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({
            'proj_a': MagicMock(),
            'default_db': MagicMock(),
            'proj_b': MagicMock(),
            'internal_db': MagicMock(),
        }))

        assert await backend.list_graphs() == ['proj_a', 'proj_b']

    @pytest.mark.asyncio
    @pytest.mark.timing(reason='the list_graphs read budget expiring is the behaviour under test')
    async def test_a_hanging_listing_fails_on_the_read_budget(
        self, mock_config, make_backend, make_graph_driver,
    ):
        driver = make_graph_driver({})
        driver.client.list_graphs = AsyncMock(side_effect=wait_forever)
        backend = make_backend(
            with_backend_budgets(mock_config, read_s=0.05, write_s=0.08), driver=driver,
        )

        with pytest.raises(TimeoutError) as raised:
            await asyncio.wait_for(backend.list_graphs(), 5.0)

        assert str(raised.value) == 'Graphiti list_graphs timed out after 0.05s'

    @pytest.mark.asyncio
    async def test_raises_when_not_initialized(self, mock_config):
        """Raises RuntimeError when backend is not initialized (_driver is None)."""
        backend = GraphitiBackend(mock_config)
        with pytest.raises(RuntimeError, match='not initialized'):
            await backend.list_graphs()
