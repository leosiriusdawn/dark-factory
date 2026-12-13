"""B15a: census and prepare page a real graph past FalkorDB's result-set cap, one row per edge (task 6802).

Runs against the SCRATCH FalkorDB only. Every node has outgoing and incoming edges, and some node
pairs carry parallel edges, so an undirected pattern or a ``count(*)`` census would miscount.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from _fm_falkor_live import FALKOR_HOST, FALKOR_PORT, falkor_skipif, unique_graph_name
from _mock_openai_server import mock_openai_server
from _reembed_fixtures import resolved_registry, seeded_qdrant

from fused_memory.backends.paged_read import RESULTSET_SIZE
from fused_memory.config.embedder_scope import EmbedderScopeConfig
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed.cache import CacheKey, EmbeddingCache
from fused_memory.maintenance.reembed.census import Census, CensusRow, run_census
from fused_memory.maintenance.reembed.context import EngineStores, open_engine_stores
from fused_memory.maintenance.reembed.derivation import graph_record_text
from fused_memory.maintenance.reembed.graph_vectors import ENTITY_NAME, RELATES_TO_FACT
from fused_memory.maintenance.reembed.prepare import run_prepare
from fused_memory.maintenance.reembed.spec import EmbedderSpec, SpecClient

pytestmark = [
    pytest.mark.integration,
    pytest.mark.timeout(60),
    falkor_skipif(),
]

NODES = 2_000
OUT_DEGREE = 5
PARALLEL = 200
EDGES = NODES * OUT_DEGREE + PARALLEL
TEXT_RUN = 100
W = 4
MODEL = 'granite-test'
_OP = 'test.reembed_paging'
_BATCH = 2_000
_UUID_DIGITS = 5
assert NODES <= 10**_UUID_DIGITS


def _node_uuid(ordinal: int) -> str:
    return f'n{ordinal:0{_UUID_DIGITS}d}'


async def _write_graph(stores: EngineStores, name: str) -> None:
    graph = stores.graph_access.graph(name)
    for start in range(0, NODES, _BATCH):
        await graph.query(
            'UNWIND $rows AS row CREATE (:Entity {uuid: row.uuid, name: row.name, name_embedding: vecf32(row.v)})',
            {'rows': [
                {'uuid': _node_uuid(i), 'name': f'entity {i // TEXT_RUN}', 'v': [float(i % 7 + 1)] * W}
                for i in range(start, min(start + _BATCH, NODES))
            ]},
            op=_OP,
        )
    edges = [
        (i, (i + step) % NODES) for i in range(NODES) for step in range(1, OUT_DEGREE + 1)
    ] + [(i, (i + 1) % NODES) for i in range(PARALLEL)]
    for start in range(0, len(edges), _BATCH):
        await graph.query(
            'MATCH (n:Entity) WITH n ORDER BY n.uuid WITH collect(n) AS nodes '
            'UNWIND $rows AS row WITH nodes[row.a] AS a, nodes[row.b] AS b, row '
            'CREATE (a)-[:RELATES_TO {uuid: row.uuid, fact: row.fact, fact_embedding: vecf32(row.v)}]->(b)',
            {'rows': [
                {'a': a, 'b': b, 'uuid': f'e{k:06d}', 'fact': f'fact {k // TEXT_RUN}', 'v': [float(k % 5 + 1)] * W}
                for k, (a, b) in enumerate(edges[start:start + _BATCH], start=start)
            ]},
            op=_OP,
        )


@pytest_asyncio.fixture
async def live(mock_config: FusedMemoryConfig) -> AsyncIterator[tuple[FusedMemoryConfig, EngineStores, str]]:
    name = unique_graph_name('6802_reembed_paging')
    config = mock_config.model_copy(deep=True)
    config.mem0.collection_prefix = '_test_reembed_paging'
    config.embedder_scope = EmbedderScopeConfig(extra_projects=[name], excluded=[])
    qdrant = await seeded_qdrant([])
    async with open_engine_stores(f'redis://{FALKOR_HOST}:{FALKOR_PORT}', 'http://127.0.0.1:9', config=config) as opened:
        stores = EngineStores(graph_access=opened.graph_access, qdrant=qdrant)
        try:
            await _write_graph(stores, name)
            yield config, stores, name
        finally:
            await stores.graph_access.graph(name).delete(op=_OP)
            await qdrant.close()


def _row(census: Census, name: str, prop) -> CensusRow:
    [row] = [r for r in census.rows if r.container == name and r.vector_property == prop]
    return row


@pytest.mark.asyncio
async def test_census_counts_every_node_and_edge(live, tmp_path: Path):
    config, stores, name = live
    assert EDGES > RESULTSET_SIZE

    census = await run_census(config, resolved_registry(tmp_path / 'none'), stores)

    assert _row(census, name, ENTITY_NAME).widths == ((W, NODES),)
    facts = _row(census, name, RELATES_TO_FACT)
    assert (facts.widths, facts.count, facts.complete) == (((W, EDGES),), EDGES, True)


@pytest.mark.asyncio
async def test_prepare_reads_every_record_and_caches_each_distinct_text(live, tmp_path: Path):
    config, stores, name = live
    last_fact_run = EDGES // TEXT_RUN - 1
    assert last_fact_run * TEXT_RUN >= RESULTSET_SIZE
    last_fact_text = graph_record_text(f'fact {last_fact_run}')
    assert last_fact_text is not None
    with mock_openai_server() as server, EmbeddingCache.open(tmp_path / 'c.sqlite', model=MODEL, dims=W) as cache:
        server.served_models = [MODEL]
        server.embedding_len = W
        spec = EmbedderSpec(model=MODEL, base_url=server.base_url, dims=W)
        async with SpecClient(spec, api_key='k', batch_size=256) as client:
            report = await run_prepare(config, resolved_registry(tmp_path / 'none'), stores, client=client, cache=cache)

        assert len(cache) == NODES // TEXT_RUN + EDGES // TEXT_RUN
        assert cache.get(CacheKey.of(MODEL, ContainerFamily.GRAPH, last_fact_text)) is not None
    rows = {row.vector_property: row for row in report.rows if row.container == name}
    entities, facts = rows[ENTITY_NAME], rows[RELATES_TO_FACT]
    assert (entities.records, entities.textless, entities.distinct_keys, entities.complete) == (
        NODES, 0, NODES // TEXT_RUN, True,
    )
    assert (facts.records, facts.textless, facts.distinct_keys, facts.complete) == (
        EDGES, 0, EDGES // TEXT_RUN, True,
    )


@pytest.mark.asyncio
async def test_one_narrower_fact_vector_takes_the_paged_fallback(live, tmp_path: Path):
    config, stores, name = live
    await stores.graph_access.graph(name).query(
        "MATCH ()-[e:RELATES_TO {uuid: 'e000042'}]->() SET e.fact_embedding = vecf32([1.0, 2.0, 3.0])", op=_OP,
    )

    census = await run_census(config, resolved_registry(tmp_path / 'none'), stores)

    facts = _row(census, name, RELATES_TO_FACT)
    assert (facts.widths, facts.count, facts.complete) == (((W - 1, 1), (W, EDGES - 1)), EDGES, True)
