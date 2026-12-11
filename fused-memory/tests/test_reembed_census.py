"""The re-embed census: per in-scope container and graph vector property, widths, counts and completeness."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from _reembed_fixtures import (
    ScriptedGraph,
    SeededCollection,
    engine_stores,
    entity_nodes,
    points_of_width,
    project_root,
    qdrant_snapshot,
    relates_to_edges,
    resolved_registry,
    seeded_qdrant,
)

from fused_memory.backends.graphiti_client import IncompleteEnumerationError
from fused_memory.config.embedder_scope import EmbedderScopeConfig, ExcludedContainerPattern
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.width import ContainerFamily, Store
from fused_memory.maintenance.reembed.census import Census, CensusRow, run_census
from fused_memory.maintenance.reembed.graph_vectors import (
    ENTITY_NAME,
    RELATES_TO_FACT,
    SERVER_TIMEOUT_MS,
    GraphPaging,
)

PREFIX = '_test_reembed'
MEM0 = f'{PREFIX}_alpha'
CURATOR = 'task_curator_alpha'
UNIFORM = '_test_reembed_uniform'
MIXED = '_test_reembed_mixed'
EMPTY = '_test_reembed_empty'
W = 4


def _config(mock_config: FusedMemoryConfig, *graphs: str) -> FusedMemoryConfig:
    config = mock_config.model_copy(deep=True)
    config.mem0.collection_prefix = PREFIX
    config.embedder_scope = EmbedderScopeConfig(
        extra_projects=list(graphs),
        excluded=[ExcludedContainerPattern(pattern='evalmem_*', reason='frozen eval reference')],
    )
    return config


def _uniform_graph() -> ScriptedGraph:
    nodes = entity_nodes(['alice', 'bob', 'carol'], width=W)
    return ScriptedGraph(nodes=nodes, edges=relates_to_edges(['f1', 'f2', 'f3', 'f4', 'f5'], width=W, nodes=nodes))


def _mixed_graph(**kwargs) -> ScriptedGraph:
    nodes = entity_nodes(['alice', 'bob'], width=W)
    edges = relates_to_edges(['f1', 'f2', 'f3'], width=W, nodes=nodes)
    odd = relates_to_edges(['odd'], width=W - 1, nodes=nodes, prefix='x')
    return ScriptedGraph(nodes=nodes, edges=edges + odd, **kwargs)


_MEM0_PAYLOADS = (
    {'data': 'one\ntwo'},
    {'data': 'three'},
    {},
    {'data': None},
    {'data': ''},
    {'data': 7},
)


@pytest.fixture
def alpha_root(tmp_path: Path) -> Path:
    return project_root(tmp_path, 'alpha')


async def _qdrant(*extra: SeededCollection):
    return await seeded_qdrant([
        SeededCollection(MEM0, W, points_of_width(W, _MEM0_PAYLOADS)),
        SeededCollection(CURATOR, W, points_of_width(W, [{'task_id': '1'}, {'task_id': '2'}])),
        *extra,
    ])


def _row(census: Census, container: str, prop=None) -> CensusRow:
    matches = [r for r in census.rows if r.container == container and r.vector_property == prop]
    assert len(matches) == 1, f'{container} {prop}: {census.rows}'
    return matches[0]


class TestQdrantRows:
    @pytest.mark.asyncio
    async def test_a_mem0_collection_reports_its_width_count_and_textless_points(self, mock_config, alpha_root):
        stores = engine_stores({}, await _qdrant())

        census = await run_census(_config(mock_config), resolved_registry(alpha_root), stores)

        row = _row(census, MEM0)
        assert row.family is ContainerFamily.QDRANT_MEM0
        assert row.widths == ((W, len(_MEM0_PAYLOADS)),)
        assert row.count == len(_MEM0_PAYLOADS)
        assert row.complete is True
        assert row.textless == 4

    @pytest.mark.asyncio
    async def test_a_rooted_curator_collection_reports_its_width_and_count(self, mock_config, alpha_root):
        stores = engine_stores({}, await _qdrant())

        census = await run_census(_config(mock_config), resolved_registry(alpha_root), stores)

        row = _row(census, CURATOR)
        assert row.family is ContainerFamily.QDRANT_CURATOR
        assert (row.widths, row.count, row.complete, row.textless) == (((W, 2),), 2, True, None)


class TestGraphRows:
    @pytest.mark.asyncio
    async def test_a_uniform_graph_is_answered_by_a_sample_and_one_typed_count(self, mock_config, alpha_root):
        graph = _uniform_graph()
        stores = engine_stores({UNIFORM: graph}, await _qdrant())

        census = await run_census(_config(mock_config, UNIFORM), resolved_registry(alpha_root), stores)

        names, facts = _row(census, UNIFORM, ENTITY_NAME), _row(census, UNIFORM, RELATES_TO_FACT)
        assert (names.widths, names.count, names.complete) == (((W, 3),), 3, True)
        assert (facts.widths, facts.count, facts.complete) == (((W, 5),), 5, True)
        assert names.family is ContainerFamily.GRAPH
        assert not [call for call in graph.reads if 'SKIP' in call.cypher]
        assert len([call for call in graph.reads if 'euclideanDistance' in call.cypher]) == 2

    @pytest.mark.asyncio
    async def test_a_mixed_width_property_falls_back_to_the_paged_vector_read(self, mock_config, alpha_root):
        graph = _mixed_graph()
        stores = engine_stores({MIXED: graph}, await _qdrant())

        census = await run_census(_config(mock_config, MIXED), resolved_registry(alpha_root), stores)

        facts = _row(census, MIXED, RELATES_TO_FACT)
        assert facts.widths == ((W - 1, 1), (W, 3))
        assert facts.count == 4
        assert facts.complete is True
        assert _row(census, MIXED, ENTITY_NAME).widths == ((W, 2),)
        assert [call for call in graph.reads if 'SKIP' in call.cypher]

    @pytest.mark.asyncio
    async def test_every_graph_read_carries_the_engine_server_timeout(self, mock_config, alpha_root):
        uniform, mixed = _uniform_graph(), _mixed_graph()
        stores = engine_stores({UNIFORM: uniform, MIXED: mixed}, await _qdrant())

        await run_census(_config(mock_config, UNIFORM, MIXED), resolved_registry(alpha_root), stores)

        reads = uniform.reads + mixed.reads
        assert reads
        assert {call.server_timeout_ms for call in reads} == {SERVER_TIMEOUT_MS}

    @pytest.mark.asyncio
    async def test_an_empty_property_reports_an_empty_histogram_complete(self, mock_config, alpha_root):
        graph = ScriptedGraph(nodes=entity_nodes(['solo'], width=W))
        stores = engine_stores({EMPTY: graph}, await _qdrant())

        census = await run_census(_config(mock_config, EMPTY), resolved_registry(alpha_root), stores)

        facts = _row(census, EMPTY, RELATES_TO_FACT)
        assert (facts.widths, facts.count, facts.complete) == ((), 0, True)

    @pytest.mark.asyncio
    async def test_a_structural_incompleteness_on_the_fallback_raises(self, mock_config, alpha_root):
        stores = engine_stores({MIXED: _mixed_graph()}, await _qdrant())

        with pytest.raises(IncompleteEnumerationError):
            await run_census(
                _config(mock_config, MIXED), resolved_registry(alpha_root), stores,
                paging=GraphPaging(page_size=2, max_pages=1),
            )

    @pytest.mark.asyncio
    async def test_an_empirical_short_read_on_the_fallback_is_reported_incomplete(self, mock_config, alpha_root):
        stores = engine_stores({MIXED: _mixed_graph(census_extra={'RELATES_TO': 2})}, await _qdrant())

        census = await run_census(_config(mock_config, MIXED), resolved_registry(alpha_root), stores)

        facts = _row(census, MIXED, RELATES_TO_FACT)
        assert (facts.complete, facts.incomplete_kind) == (False, 'short_read')
        assert census.clean is False


class TestScopeListing:
    @pytest.mark.asyncio
    async def test_it_lists_excluded_unrooted_and_unclassified_containers(self, mock_config, alpha_root):
        stores = engine_stores({}, await _qdrant(
            SeededCollection('evalmem_frozen', W, points_of_width(W, [{}])),
            SeededCollection('task_curator_ghost', W, points_of_width(W, [{}])),
            SeededCollection('stray', W, points_of_width(W, [{}])),
        ))

        census = await run_census(_config(mock_config), resolved_registry(alpha_root), stores)

        [excluded] = census.scope.excluded
        assert (excluded.container, excluded.store, excluded.pattern, excluded.reason) == (
            'evalmem_frozen', Store.QDRANT, 'evalmem_*', 'frozen eval reference',
        )
        assert census.scope.unrooted_curator == ('task_curator_ghost',)
        assert [u.container for u in census.scope.unclassified] == ['stray']
        assert {r.container for r in census.rows} == {MEM0, CURATOR}
        assert census.clean is False
        rendered = census.render_text()
        for name in ('evalmem_frozen', 'frozen eval reference', 'task_curator_ghost', 'stray'):
            assert name in rendered


class TestReadOnly:
    @pytest.mark.asyncio
    async def test_it_issues_no_write(self, mock_config, alpha_root):
        uniform, mixed = _uniform_graph(), _mixed_graph()
        qdrant = await _qdrant()
        before = await qdrant_snapshot(qdrant)

        await run_census(
            _config(mock_config, UNIFORM, MIXED), resolved_registry(alpha_root),
            engine_stores({UNIFORM: uniform, MIXED: mixed}, qdrant),
        )

        assert uniform.writes == [] and mixed.writes == []
        assert await qdrant_snapshot(qdrant) == before


class TestOutput:
    @pytest.mark.asyncio
    async def test_json_and_text_open_with_the_registry(self, mock_config, alpha_root):
        registry = resolved_registry(alpha_root, source='scratch registry')
        stores = engine_stores({UNIFORM: _uniform_graph()}, await _qdrant())

        census = await run_census(_config(mock_config, UNIFORM), registry, stores)

        document = census.as_json()
        assert next(iter(document)) == 'registry'
        assert document['registry'] == registry.as_status()
        assert json.loads(json.dumps(document)) == document
        assert census.render_text().splitlines()[0] == registry.header()

    @pytest.mark.asyncio
    async def test_a_complete_classified_census_is_clean(self, mock_config, alpha_root):
        stores = engine_stores({UNIFORM: _uniform_graph(), MIXED: _mixed_graph()}, await _qdrant())

        census = await run_census(_config(mock_config, UNIFORM, MIXED), resolved_registry(alpha_root), stores)

        assert census.clean is True
