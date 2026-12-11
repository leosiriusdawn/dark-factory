"""Re-embed prepare: every in-scope text derived, embedded once against the SPEC, and written only to the cache."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest
from _mock_openai_server import MockOpenAIServer, mock_openai_server
from _reembed_fixtures import (
    ScriptedGraph,
    SeededCollection,
    TaskSeed,
    engine_stores,
    entity_nodes,
    points_of_width,
    project_root,
    qdrant_snapshot,
    relates_to_edges,
    resolved_registry,
    seeded_qdrant,
    write_task_store,
)
from shared.project_layout import tasks_db

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.embedder_scope import EmbedderScopeConfig
from fused_memory.config.schema import FusedMemoryConfig, TaskmasterConfig
from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed.cache import CacheIdentityMismatch, CacheKey, EmbeddingCache
from fused_memory.maintenance.reembed.census import run_census
from fused_memory.maintenance.reembed.context import EngineStores, RunContext
from fused_memory.maintenance.reembed.derivation import curator_text, graph_text, mem0_text
from fused_memory.maintenance.reembed.prepare import (
    PrepareReport,
    prepare_command_flow,
    run_prepare,
)
from fused_memory.maintenance.reembed.profiles import ResolvedRegistry
from fused_memory.maintenance.reembed.spec import (
    EmbedderSpec,
    SpecClient,
    SpecEmbedError,
    SpecRefused,
)
from fused_memory.middleware.task_curator import flatten_task_tree

pytestmark = pytest.mark.medium

MODEL = 'granite-test'
W = 4
PREFIX = '_test_reembed'
MEM0 = f'{PREFIX}_alpha'
GRAPH = '_test_reembed_graph'
API_KEY = 'test-key'

MEM0_PAYLOADS = ({'data': 'one\ntwo'}, {'data': 'three'}, {'data': 'three'}, {}, {'data': ''})
NAMES = ('alice', 'bob', 'carol\nsmith', None)
FACTS = ('f1', 'f2 has\na newline', 'f1')
TASKS = {
    'master': (TaskSeed('Fix the parser', 'it drops quotes', ('a.py',)), TaskSeed('   ')),
    'feature': (TaskSeed('Add a cache', 'keyed on text'),),
}


class RecordingSleep:
    def __init__(self) -> None:
        self.delays: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)


@dataclass
class Scene:
    config: FusedMemoryConfig
    registry: ResolvedRegistry
    stores: EngineStores
    graph: ScriptedGraph
    alpha: Path

    @property
    def context(self) -> RunContext:
        return RunContext(self.config, self.registry, self.stores)


async def _scene(tmp_path: Path, mock_config: FusedMemoryConfig, *, absent_store_root: bool = False) -> Scene:
    alpha = project_root(tmp_path, 'alpha')
    await write_task_store(alpha, TASKS)
    roots = [alpha]
    collections = [
        SeededCollection(MEM0, W, points_of_width(W, MEM0_PAYLOADS)),
        SeededCollection('task_curator_alpha', W, points_of_width(W, [{}, {}, {}])),
    ]
    if absent_store_root:
        roots.append(project_root(tmp_path, 'beta'))
        collections.append(SeededCollection('task_curator_beta', W, points_of_width(W, [{}])))
    nodes = entity_nodes(NAMES, width=W)
    graph = ScriptedGraph(nodes=nodes, edges=relates_to_edges(FACTS, width=W, nodes=nodes))
    config = mock_config.model_copy(deep=True)
    config.mem0.collection_prefix = PREFIX
    config.embedder_scope = EmbedderScopeConfig(extra_projects=[GRAPH], excluded=[])
    stores = engine_stores({GRAPH: graph}, await seeded_qdrant(collections))
    return Scene(config, resolved_registry(*roots), stores, graph, alpha)


async def _stored_tasks(root: Path) -> list[dict]:
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=str(root)))
    await backend.start()
    try:
        return [
            task
            for tag in await backend.list_tags(str(root))
            for task in flatten_task_tree(await backend.get_tasks(str(root), tag=tag))
        ]
    finally:
        await backend.close()


async def _expected_keys(scene: Scene) -> set[CacheKey]:
    mem0 = {mem0_text(p['data']) for p in MEM0_PAYLOADS if p.get('data')}
    graph = {graph_text(t) for t in (*NAMES, *FACTS) if t}
    curator = {text for task in await _stored_tasks(scene.alpha) if (text := curator_text(task)) is not None}
    assert len(curator) == 2
    return {
        *(CacheKey.of(MODEL, ContainerFamily.QDRANT_MEM0, t) for t in mem0),
        *(CacheKey.of(MODEL, ContainerFamily.GRAPH, t) for t in graph),
        *(CacheKey.of(MODEL, ContainerFamily.QDRANT_CURATOR, t) for t in curator),
    }


def _client(server: MockOpenAIServer, **kwargs) -> SpecClient:
    server.served_models = [MODEL]
    server.embedding_len = W
    spec = EmbedderSpec(model=MODEL, base_url=server.base_url, dims=W)
    return SpecClient(spec, api_key=API_KEY, sleep=RecordingSleep(), **kwargs)


def _embedding_bodies(server: MockOpenAIServer) -> list[dict]:
    return [r['json_body'] for r in server.requests_to('/embeddings')]


def _ok_body() -> tuple[int, dict]:
    return (200, {
        'object': 'list',
        'data': [{'object': 'embedding', 'index': 0, 'embedding': [0.25] * W}],
        'model': MODEL,
        'usage': {'prompt_tokens': 1, 'total_tokens': 1},
    })


async def _prepare(scene: Scene, client: SpecClient, cache: EmbeddingCache) -> PrepareReport:
    return await run_prepare(scene.config, scene.registry, scene.stores, client=client, cache=cache)


class TestPrepareFillsTheCache:
    @pytest.mark.asyncio
    async def test_the_cache_holds_one_entry_per_distinct_derived_key(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        with mock_openai_server() as server, EmbeddingCache.open(tmp_path / 'c.sqlite', model=MODEL, dims=W) as cache:
            async with _client(server) as client:
                report = await _prepare(scene, client, cache)

            expected = await _expected_keys(scene)
            assert len(cache) == len(expected)
            assert cache.missing(expected) == []
        assert report.embedded == len(expected)
        assert report.cache_hits == 0

    @pytest.mark.asyncio
    async def test_textless_records_are_skipped_and_counted(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        with mock_openai_server() as server, EmbeddingCache.open(tmp_path / 'c.sqlite', model=MODEL, dims=W) as cache:
            async with _client(server) as client:
                report = await _prepare(scene, client, cache)

        rows = {(row.container, row.vector_property and row.vector_property.name): row for row in report.rows}
        assert (rows[MEM0, None].records, rows[MEM0, None].textless, rows[MEM0, None].distinct_keys) == (5, 2, 2)
        curator = rows['task_curator_alpha', None]
        assert (curator.records, curator.textless, curator.distinct_keys) == (3, 1, 2)
        names = rows[GRAPH, 'name_embedding']
        assert (names.records, names.textless, names.distinct_keys) == (4, 1, 3)
        facts = rows[GRAPH, 'fact_embedding']
        assert (facts.records, facts.textless, facts.distinct_keys) == (3, 0, 2)
        assert all(row.complete and row.failure is None for row in report.rows)
        sent = [text for body in _embedding_bodies(server) for text in body['input']]
        assert '' not in sent

    @pytest.mark.asyncio
    async def test_a_second_run_embeds_nothing_and_hits_every_key(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        with mock_openai_server() as server, EmbeddingCache.open(tmp_path / 'c.sqlite', model=MODEL, dims=W) as cache:
            async with _client(server) as client:
                first = await _prepare(scene, client, cache)
                sent = len(server.requests_to('/embeddings'))
                second = await _prepare(scene, client, cache)

            assert len(server.requests_to('/embeddings')) == sent
        assert second.embedded == 0
        assert second.cache_hits == first.embedded

    @pytest.mark.asyncio
    async def test_requests_respect_the_batch_size_and_never_send_dimensions(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        with mock_openai_server() as server, EmbeddingCache.open(tmp_path / 'c.sqlite', model=MODEL, dims=W) as cache:
            async with _client(server, batch_size=2, concurrency=2) as client:
                await _prepare(scene, client, cache)

        bodies = _embedding_bodies(server)
        assert bodies
        assert max(len(body['input']) for body in bodies) <= 2
        assert all('dimensions' not in body for body in bodies)


class TestPrepareWritesOnlyTheCache:
    @pytest.mark.asyncio
    async def test_no_store_is_written(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        qdrant_before = await qdrant_snapshot(scene.stores.qdrant)
        store_before = tasks_db(scene.alpha).read_bytes()
        with mock_openai_server() as server, EmbeddingCache.open(tmp_path / 'c.sqlite', model=MODEL, dims=W) as cache:
            async with _client(server) as client:
                await _prepare(scene, client, cache)

        assert scene.graph.writes == []
        assert await qdrant_snapshot(scene.stores.qdrant) == qdrant_before
        assert tasks_db(scene.alpha).read_bytes() == store_before

    @pytest.mark.asyncio
    async def test_a_rooted_project_without_a_task_store_fails_that_container_only(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config, absent_store_root=True)
        with mock_openai_server() as server, EmbeddingCache.open(tmp_path / 'c.sqlite', model=MODEL, dims=W) as cache:
            async with _client(server) as client:
                report = await _prepare(scene, client, cache)

        [failed] = [row for row in report.rows if row.failure is not None]
        assert failed.container == 'task_curator_beta'
        assert str(tmp_path / 'beta') in (failed.failure or '')
        assert not tasks_db(tmp_path / 'beta').exists()
        assert report.clean is False
        assert len([row for row in report.rows if row.failure is None]) == 4


class TestPrepareCommandFlow:
    @pytest.mark.asyncio
    async def test_a_refused_spec_stops_before_any_store_read_or_cache_open(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        cache_path = tmp_path / 'cache' / 'c.sqlite'
        with mock_openai_server() as server:
            server.served_models = ['some-other-model']
            server.embedding_len = W
            spec = EmbedderSpec(model=MODEL, base_url=server.base_url, dims=W)
            with pytest.raises(SpecRefused):
                await prepare_command_flow(scene.context, spec, cache_path, api_key=API_KEY)

        assert scene.graph.calls == []
        assert not cache_path.exists()

    @pytest.mark.asyncio
    async def test_a_cache_of_another_model_is_refused_before_any_embed(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        cache_path = tmp_path / 'c.sqlite'
        EmbeddingCache.open(cache_path, model='another-model', dims=W).close()
        with mock_openai_server() as server:
            server.served_models = [MODEL]
            server.embedding_len = W
            spec = EmbedderSpec(model=MODEL, base_url=server.base_url, dims=W)
            with pytest.raises(CacheIdentityMismatch):
                await prepare_command_flow(scene.context, spec, cache_path, api_key=API_KEY)

            probe_only = server.requests_to('/embeddings')
        assert len(probe_only) == 1
        assert scene.graph.calls == []

    @pytest.mark.asyncio
    async def test_the_flow_fills_the_cache(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        cache_path = tmp_path / 'c.sqlite'
        with mock_openai_server() as server:
            server.served_models = [MODEL]
            server.embedding_len = W
            spec = EmbedderSpec(model=MODEL, base_url=server.base_url, dims=W)
            report = await prepare_command_flow(scene.context, spec, cache_path, api_key=API_KEY)

        with EmbeddingCache.open_existing(cache_path) as cache:
            assert len(cache) == len(await _expected_keys(scene))
        assert report.clean is True


class TestPrepareFailures:
    @pytest.mark.asyncio
    async def test_an_endpoint_failing_past_the_retry_bound_keeps_the_landed_batches(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        cache_path = tmp_path / 'c.sqlite'
        with mock_openai_server() as server:
            server.set_response_sequence('/embeddings', [
                _ok_body(), _ok_body(), (500, {'error': {'message': 'down', 'type': 'x', 'code': None}}),
            ])
            with EmbeddingCache.open(cache_path, model=MODEL, dims=W) as cache, pytest.raises(SpecEmbedError):
                async with _client(server, batch_size=1, concurrency=1, attempts=2) as client:
                    await _prepare(scene, client, cache)

        with EmbeddingCache.open_existing(cache_path) as cache:
            assert len(cache) == 2


class TestPrepareReport:
    @pytest.mark.asyncio
    async def test_record_counts_equal_the_census_for_the_records_it_counts(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        with mock_openai_server() as server, EmbeddingCache.open(tmp_path / 'c.sqlite', model=MODEL, dims=W) as cache:
            async with _client(server) as client:
                report = await _prepare(scene, client, cache)
        census = await run_census(scene.config, scene.registry, scene.stores)

        counted = {
            (row.container, row.vector_property): row.count
            for row in census.rows if row.family is not ContainerFamily.QDRANT_CURATOR
        }
        prepared = {
            (row.container, row.vector_property): row.records
            for row in report.rows if row.family is not ContainerFamily.QDRANT_CURATOR
        }
        assert prepared == counted

    @pytest.mark.asyncio
    async def test_its_text_opens_with_the_registry_header(self, tmp_path, mock_config):
        scene = await _scene(tmp_path, mock_config)
        with mock_openai_server() as server, EmbeddingCache.open(tmp_path / 'c.sqlite', model=MODEL, dims=W) as cache:
            async with _client(server) as client:
                report = await _prepare(scene, client, cache)

        assert report.render_text().splitlines()[0] == scene.registry.header()
