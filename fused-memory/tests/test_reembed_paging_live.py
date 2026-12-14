"""B15a and B15b: census, prepare, backup and apply page a real graph past FalkorDB's result-set cap,
one row per edge (tasks 6802 and 6803).

Runs against the SCRATCH FalkorDB only. Every node has outgoing and incoming edges, and some node
pairs carry parallel edges, so an undirected pattern or a ``count(*)`` census would miscount.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from _fm_falkor_live import (
    FALKOR_HOST,
    FALKOR_PORT,
    await_index_operational,
    falkor_skipif,
    unique_graph_name,
)
from _mock_openai_server import mock_openai_server
from _reembed_fixtures import resolved_registry, seeded_qdrant
from falkordb.asyncio import FalkorDB

from fused_memory.backends.paged_read import RESULTSET_SIZE
from fused_memory.config.embedder_scope import EmbedderScopeConfig
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed.apply import ApplyMode, run_apply
from fused_memory.maintenance.reembed.backup import run_backup
from fused_memory.maintenance.reembed.backup_store import BackupStore
from fused_memory.maintenance.reembed.cache import CacheKey, EmbeddingCache
from fused_memory.maintenance.reembed.census import Census, CensusRow, run_census
from fused_memory.maintenance.reembed.context import EngineStores, open_engine_stores
from fused_memory.maintenance.reembed.derivation import graph_record_text
from fused_memory.maintenance.reembed.graph_vectors import ENTITY_NAME, RELATES_TO_FACT
from fused_memory.maintenance.reembed.prepare import run_prepare
from fused_memory.maintenance.reembed.sources import CacheSource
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
MODEL_2 = 'granite-test-2'
PARALLEL_PAIR = ('e000035', f'e{NODES * OUT_DEGREE + 7:06d}')
"""Edge 7 * OUT_DEGREE runs n00007 -> n00008, and so does the 8th parallel edge."""
INTO_HIGH_IN_DEGREE = f'e{(NODES - 1) * OUT_DEGREE + 1:06d}'
"""n01999 -> n00001, a node with a parallel edge in as well: the highest in-degree."""
PREPARED_ONLY = f'e{TEXT_RUN + 42:06d}'
"""An edge whose fact text none of the sampled edges shares, so its cache entry is prepare's own."""
_OP = 'test.reembed_paging'
_BATCH = 2_000
_UUID_DIGITS = 5
assert NODES <= 10**_UUID_DIGITS


def _node_uuid(ordinal: int) -> str:
    return f'n{ordinal:0{_UUID_DIGITS}d}'

UUID_INDEXES = (
    'CREATE INDEX FOR (n:Entity) ON (n.uuid)',
    'CREATE INDEX FOR ()-[e:RELATES_TO]-() ON (e.uuid)',
)
"""The uuid range indexes every live graph carries (read from production dark_factory's db.indexes(),
2026-12-12). Apply matches each written row by uuid; without them every row scans its population,
which measured 97 s against 0.6 s for this fixture's edges."""


async def _write_graph(stores: EngineStores, name: str) -> None:
    graph = stores.graph_access.graph(name)
    for statement in UUID_INDEXES:
        await graph.query(statement, op=_OP)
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
            raw = FalkorDB(host=FALKOR_HOST, port=FALKOR_PORT)
            try:
                await await_index_operational(raw.select_graph(name))
            finally:
                await raw.aclose()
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


def _fact_run(edge: str) -> int:
    return int(edge.removeprefix('e')) // TEXT_RUN


def _fact_key(edge: str) -> CacheKey:
    return CacheKey.of(MODEL_2, ContainerFamily.GRAPH, f'fact {_fact_run(edge)}')


async def _fact_vector(stores: EngineStores, name: str, edge: str) -> list[float]:
    result = await stores.graph_access.graph(name).ro_query(
        'MATCH ()-[e:RELATES_TO {uuid: $uuid}]->() RETURN e.fact_embedding', {'uuid': edge}, op=_OP,
    )
    [[vector]] = result.result_set
    return list(vector)


def _shape(census: Census, name: str) -> dict[str, tuple[tuple[tuple[int, int], ...], int, bool]]:
    return {
        prop.name: (row.widths, row.count, row.complete)
        for prop in (ENTITY_NAME, RELATES_TO_FACT)
        for row in [_row(census, name, prop)]
    }


@pytest.mark.asyncio
async def test_backup_then_apply_rewrites_every_node_and_edge_from_a_same_width_cache(live, tmp_path: Path):
    base, stores, name = live
    assert EDGES > RESULTSET_SIZE
    config = base.model_copy(deep=True)
    config.embedder.model = MODEL
    config.embedder.dimensions = W
    registry = resolved_registry(tmp_path / 'none')
    samples = (*PARALLEL_PAIR, INTO_HIGH_IN_DEGREE)
    assert len({_fact_run(edge) for edge in (*samples, PREPARED_ONLY)}) == len(samples) + 1
    distinct = {edge: [float(index + 2), 0.5, 0.25, 0.125] for index, edge in enumerate(samples)}
    pre = await run_census(config, registry, stores)
    out = tmp_path / 'artifacts' / 'b.sqlite'
    await run_backup(config, registry, stores, out=out)

    with (
        mock_openai_server() as server,
        EmbeddingCache.open(tmp_path / 'artifacts' / 'c.sqlite', model=MODEL_2, dims=W) as cache,
        BackupStore.open_existing(out) as backup,
    ):
        server.served_models = [MODEL_2]
        server.embedding_len = W
        spec = EmbedderSpec(model=MODEL_2, base_url=server.base_url, dims=W)
        async with SpecClient(spec, api_key='k', batch_size=256) as client:
            await run_prepare(config, registry, stores, client=client, cache=cache)
            cache.put_many({_fact_key(edge): vector for edge, vector in distinct.items()})
            report = await run_apply(
                config, registry, stores, target=spec, backup=backup, source=CacheSource(cache), client=client,
            )
        untouched = cache.get(_fact_key(PREPARED_ONLY))

    assert (report.mode, report.embedded) == (ApplyMode.REEMBED, 0)
    written = {row.vector_property: row.records for row in report.rows if row.container == name}
    assert written == {ENTITY_NAME.name: NODES, RELATES_TO_FACT.name: EDGES}
    assert _shape(await run_census(config, registry, stores), name) == _shape(pre, name)
    for edge, vector in distinct.items():
        assert await _fact_vector(stores, name, edge) == vector, edge
    assert untouched is not None
    assert await _fact_vector(stores, name, PREPARED_ONLY) == untouched
