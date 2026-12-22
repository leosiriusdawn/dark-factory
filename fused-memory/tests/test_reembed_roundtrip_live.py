"""B10a: a forward re-embed, then a restore from its backup, round-trip real stores (task 6803).

Server Qdrant is reached only through a FencedQdrant that lists and writes this run's own
collections, so C0 classifies nothing else and no step can touch a live container. FalkorDB is
the SCRATCH server. In-memory Qdrant ignores payload indexes, so only here can a recreate be
shown to bring them back.
"""

from __future__ import annotations

import math
import struct
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_falkor_live import FALKOR_HOST, FALKOR_PORT, falkor_skipif, unique_graph_name
from _fm_qdrant_live import QDRANT_URL, qdrant_skipif
from _mock_openai_server import mock_openai_server
from _reembed_fixtures import (
    FencedQdrant,
    TaskSeed,
    closed_port_url,
    project_root,
    resolved_registry,
    stored_tasks,
    write_task_store,
)
from qdrant_client.models import (
    CollectionParams,
    Distance,
    HnswConfig,
    HnswConfigDiff,
    IntegerIndexParams,
    IntegerIndexType,
    PayloadSchemaType,
    PointStruct,
    VectorParams,
)

from fused_memory.config.embedder_scope import EmbedderScopeConfig
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance.reembed.apply import ApplyMode, run_apply
from fused_memory.maintenance.reembed.backup import run_backup, verify_backup_covers
from fused_memory.maintenance.reembed.backup_store import BackupStore
from fused_memory.maintenance.reembed.cache import EmbeddingCache
from fused_memory.maintenance.reembed.census import Census, run_census
from fused_memory.maintenance.reembed.context import EngineStores, open_engine_stores
from fused_memory.maintenance.reembed.prepare import run_prepare
from fused_memory.maintenance.reembed.profiles import ResolvedRegistry
from fused_memory.maintenance.reembed.sources import BackupSource, CacheSource
from fused_memory.maintenance.reembed.spec import EmbedderSpec, SpecClient
from fused_memory.middleware.task_curator import TaskCurator

B10A_TIMEOUT_S = 900
"""About 27 Qdrant collection meta-ops (creates, deletes, payload-index builds) run here, each 3-22 s
under xdist load by the lane measurements of tasks 10936 and 11650; point ops stay under 0.5 s."""

QDRANT_CLIENT_TIMEOUT_S = 121
"""Above one meta-op's worst under load, as task 10348 chose."""

pytestmark = [
    pytest.mark.integration,
    pytest.mark.timeout(B10A_TIMEOUT_S),
    falkor_skipif(),
    qdrant_skipif(),
]

W = 1536
W2 = 768
SOURCE_MODEL = 'rt-source-model'
TARGET_MODEL = 'granite-test'
QDRANT_TOLERANCE = 1e-6
API_KEY = 'test-key'
_OP = 'test.reembed_roundtrip'

TASKS = {'master': (TaskSeed('Fix the parser', 'it drops quotes', ('a.py',)), TaskSeed('   '), TaskSeed('Add a cache'))}
NODES = ('n0', 'n1', 'n2')
EDGES = (('e0', 'n0', 'n1'), ('e1', 'n1', 'n2'), ('e2', 'n2', 'n0'))
NULL_EDGE = ('e3', 'n0', 'n2')


def _unit(seed: int, width: int = W) -> list[float]:
    raw = [math.sin(seed * 7.0 + index * 0.37) + 1.1 for index in range(width)]
    norm = math.sqrt(sum(component * component for component in raw))
    return [component / norm for component in raw]


@dataclass(frozen=True)
class CollectionState:
    points: dict[Any, tuple[dict[str, Any], list[float]]]
    payload_schema: dict[str, tuple[Any, Any]]
    params: CollectionParams
    hnsw: HnswConfig


@dataclass(frozen=True)
class Live:
    config: FusedMemoryConfig
    registry: ResolvedRegistry
    stores: EngineStores
    qdrant: FencedQdrant
    graph: str
    project_id: str
    root: Path
    mem0: str
    rooted: str
    unrooted: str

    @property
    def collections(self) -> tuple[str, str, str]:
        return (self.mem0, self.rooted, self.unrooted)


async def _seed_qdrant(live: Live) -> None:
    qdrant = live.qdrant
    await qdrant.create_collection(
        live.mem0, vectors_config=VectorParams(size=W, distance=Distance.COSINE),
        hnsw_config=HnswConfigDiff(m=20, ef_construct=120),
    )
    await qdrant.create_payload_index(live.mem0, 'user_id', field_schema=PayloadSchemaType.KEYWORD, wait=True)
    await qdrant.create_payload_index(
        live.mem0, 'n', field_schema=IntegerIndexParams(type=IntegerIndexType.INTEGER, lookup=True, range=False),
        wait=True,
    )
    await qdrant.upsert(live.mem0, points=[
        PointStruct(id=str(uuid.UUID(int=k + 1)), vector=_unit(k), payload={'data': f'memory {k}', 'user_id': f'u{k}', 'n': k})
        for k in range(3)
    ], wait=True)

    await qdrant.create_collection(live.rooted, vectors_config=VectorParams(size=W, distance=Distance.COSINE))
    await qdrant.create_payload_index(live.rooted, 'project_id', field_schema=PayloadSchemaType.KEYWORD, wait=True)
    titled = [task for task in await stored_tasks(live.root) if str(task.get('title', '')).strip()]
    await qdrant.upsert(live.rooted, points=[
        TaskCurator._corpus_point(
            live.project_id, str(task['id']), title=task['title'], description=task.get('description', ''),
            files=None, priority=None, vector=_unit(10 + offset),
        )
        for offset, task in enumerate(titled)
    ], wait=True)

    await qdrant.create_collection(live.unrooted, vectors_config=VectorParams(size=W, distance=Distance.COSINE))
    await qdrant.create_payload_index(live.unrooted, 'task_id', field_schema=PayloadSchemaType.KEYWORD, wait=True)
    await qdrant.upsert(live.unrooted, points=[
        PointStruct(id=str(uuid.UUID(int=100 + k)), vector=_unit(20 + k), payload={'task_id': str(k), 'project_id': 'gone'})
        for k in range(2)
    ], wait=True)


async def _seed_graph(live: Live) -> None:
    graph = live.stores.graph_access.graph(live.graph)
    await graph.query(
        'UNWIND $rows AS row CREATE (:Entity {uuid: row.uuid, name: row.name, name_embedding: vecf32(row.v)})',
        {'rows': [{'uuid': node, 'name': f'entity {node}', 'v': _unit(30 + k)} for k, node in enumerate(NODES)]},
        op=_OP,
    )
    await graph.query(
        'UNWIND $rows AS row MATCH (a:Entity {uuid: row.a}) MATCH (b:Entity {uuid: row.b}) '
        'CREATE (a)-[:RELATES_TO {uuid: row.uuid, fact: row.fact, fact_embedding: vecf32(row.v)}]->(b)',
        {'rows': [
            {'uuid': edge, 'a': a, 'b': b, 'fact': f'fact {edge}', 'v': _unit(40 + k)}
            for k, (edge, a, b) in enumerate(EDGES)
        ]},
        op=_OP,
    )
    edge, a, b = NULL_EDGE
    await graph.query(
        'MATCH (a:Entity {uuid: $a}) MATCH (b:Entity {uuid: $b}) CREATE (a)-[:RELATES_TO {uuid: $uuid, fact: $fact}]->(b)',
        {'a': a, 'b': b, 'uuid': edge, 'fact': f'fact {edge}'},
        op=_OP,
    )


@pytest_asyncio.fixture
async def live(tmp_path: Path, mock_config: FusedMemoryConfig) -> AsyncIterator[Live]:
    run = uuid.uuid4().hex[:8]
    prefix = f'_test_reembed_rt_{run}'
    project_id = f'test_rt_{run}'
    names = (f'{prefix}_alpha', f'task_curator_{project_id}', f'task_curator_{project_id}_gone')
    graph = unique_graph_name('6803_reembed_rt')
    root = project_root(tmp_path / 'roots', project_id)
    await write_task_store(root, TASKS)
    config = mock_config.model_copy(deep=True)
    config.embedder.model = SOURCE_MODEL
    config.embedder.dimensions = W
    config.mem0.collection_prefix = prefix
    config.embedder_scope = EmbedderScopeConfig(extra_projects=[graph], excluded=[])
    qdrant = FencedQdrant(allowed=names, url=QDRANT_URL, timeout=QDRANT_CLIENT_TIMEOUT_S)
    async with open_engine_stores(f'redis://{FALKOR_HOST}:{FALKOR_PORT}', 'http://127.0.0.1:9', config=config) as opened:
        stores = EngineStores(graph_access=opened.graph_access, qdrant=qdrant)
        state = Live(config, resolved_registry(root), stores, qdrant, graph, project_id, root, *names)
        try:
            await _seed_qdrant(state)
            await _seed_graph(state)
            yield state
        finally:
            for name in names:
                if await qdrant.collection_exists(name):
                    await qdrant.delete_collection(name)
            await stores.graph_access.graph(graph).delete(op=_OP)
            await qdrant.close()


def _dense(vector: object) -> list[float]:
    assert isinstance(vector, list), vector
    return [float(component) for component in vector]


def _packed(vector: list[float] | None) -> bytes | None:
    return None if vector is None else struct.pack(f'<{len(vector)}f', *vector)


async def _graph_vectors(live: Live) -> dict[tuple[str, str], bytes | None]:
    graph = live.stores.graph_access.graph(live.graph)
    nodes = await graph.ro_query('MATCH (n:Entity) RETURN n.uuid, n.name_embedding', op=_OP)
    edges = await graph.ro_query('MATCH ()-[e:RELATES_TO]->() RETURN e.uuid, e.fact_embedding', op=_OP)
    return {
        **{('node', str(node)): _packed(vector) for node, vector in nodes.result_set},
        **{('edge', str(edge)): _packed(vector) for edge, vector in edges.result_set},
    }


async def _collection_state(live: Live, name: str) -> CollectionState:
    info = await live.qdrant.get_collection(name)
    points, offset = await live.qdrant.scroll(name, limit=100, with_payload=True, with_vectors=True)
    assert offset is None
    return CollectionState(
        {point.id: (dict(point.payload or {}), _dense(point.vector)) for point in points},
        {field: (index.data_type, index.params) for field, index in info.payload_schema.items()},
        info.config.params,
        info.config.hnsw_config,
    )


def _census_rows(census: Census) -> dict[tuple[str, str | None], tuple[tuple[tuple[int, int], ...], int]]:
    return {
        (row.container, None if row.vector_property is None else row.vector_property.name): (row.widths, row.count)
        for row in census.rows
    }


async def _vector_size(live: Live, name: str) -> int:
    vectors = (await live.qdrant.get_collection(name)).config.params.vectors
    assert isinstance(vectors, VectorParams)
    return vectors.size


@pytest.mark.asyncio
async def test_a_forward_reembed_then_a_restore_round_trip_every_container(live: Live, tmp_path: Path):
    graph_before = await _graph_vectors(live)
    qdrant_before = {name: await _collection_state(live, name) for name in live.collections}
    assert set(qdrant_before[live.mem0].payload_schema) == {'user_id', 'n'}
    assert qdrant_before[live.mem0].payload_schema['n'][1] is not None
    assert qdrant_before[live.mem0].hnsw.m == 20
    pre = await run_census(live.config, live.registry, live.stores)
    out = tmp_path / 'artifacts' / 'b.sqlite'
    await run_backup(live.config, live.registry, live.stores, out=out)

    with BackupStore.open_existing(out) as backup:
        verify_backup_covers(backup, pre)

        with mock_openai_server() as server, EmbeddingCache.open(
            tmp_path / 'artifacts' / 'c.sqlite', model=TARGET_MODEL, dims=W2,
        ) as cache:
            server.served_models = [TARGET_MODEL]
            server.embedding_len = W2
            forward = EmbedderSpec(model=TARGET_MODEL, base_url=server.base_url, dims=W2)
            async with SpecClient(forward, api_key=API_KEY) as client:
                await run_prepare(live.config, live.registry, live.stores, client=client, cache=cache)
                report = await run_apply(
                    live.config, live.registry, live.stores,
                    target=forward, backup=backup, source=CacheSource(cache), client=client,
                )

        assert report.mode is ApplyMode.REEMBED
        pre_rows = _census_rows(pre)
        post_rows = _census_rows(await run_census(live.config, live.registry, live.stores))
        assert set(post_rows) == set(pre_rows)
        for key, (_widths, count) in pre_rows.items():
            assert post_rows[key] == (((W2, count),), count), key
        for name in (live.mem0, live.rooted):
            assert await _vector_size(live, name) == W2
            assert (await _collection_state(live, name)).payload_schema == qdrant_before[name].payload_schema
        assert not await live.qdrant.collection_exists(live.unrooted)
        titled = [task for task in await stored_tasks(live.root) if str(task.get('title', '')).strip()]
        assert set((await _collection_state(live, live.rooted)).points) == {
            TaskCurator._point_id(live.project_id, str(task['id'])) for task in titled
        }

        source = EmbedderSpec(model=SOURCE_MODEL, base_url=closed_port_url(), dims=W)
        async with SpecClient(source, api_key=API_KEY) as client:
            restored = await run_apply(
                live.config, live.registry, live.stores,
                target=source, backup=backup, source=BackupSource(backup), client=client,
            )

    assert (restored.mode, restored.embedded) == (ApplyMode.RESTORE, 0)
    assert await _graph_vectors(live) == graph_before
    assert graph_before['edge', NULL_EDGE[0]] is None
    for name in live.collections:
        after = await _collection_state(live, name)
        before = qdrant_before[name]
        assert set(after.points) == set(before.points), name
        for point_id, (payload, vector) in after.points.items():
            assert payload == before.points[point_id][0], (name, point_id)
            assert vector == pytest.approx(before.points[point_id][1], abs=QDRANT_TOLERANCE), (name, point_id)
        assert after.payload_schema == before.payload_schema, name
        assert after.params == before.params, name
        assert after.hnsw == before.hnsw, name
