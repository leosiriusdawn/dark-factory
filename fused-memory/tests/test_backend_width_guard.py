"""The width guard wired into the stores: each probes over its OWN connection (task 6800, PRD C2).

Every backend here gets its probe answers from the same doubles that serve its
ordinary traffic: GraphitiBackend from a ``FakeGraphAccess`` raw graph,
Mem0Backend from ``_stub_qdrant_server.py`` over a real socket, TaskCurator from
its injected Qdrant client. A container is put in scope by a test-local
``embedder_scope`` or registry, never by creating it under a live in-scope name.
"""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from _fm_helpers import extract_cypher
from _fm_qdrant_live import EPHEMERAL_COLLECTION_PREFIX
from _graph_access_fake import FakeGraphAccess
from _stub_qdrant_server import stub_qdrant_server
from qdrant_client.models import Distance, VectorParams
from redis.exceptions import ResponseError

from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.config.embedder_scope import EmbedderScopeConfig, ExcludedContainerPattern
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.scope import ProjectRegistry, ScopeRules
from fused_memory.embedder.width import (
    ContainerFamily,
    EmbedderWidthMismatch,
    EmbedderWidthUnverified,
)
from fused_memory.embedder.width_guard import EmbedderWidthGuard
from fused_memory.middleware import task_interceptor
from fused_memory.middleware.curator_types import CandidateTask
from fused_memory.middleware.task_curator import CorpusSearchError, TaskCurator
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.models.scope import Scope

SCOPED_GRAPH = 'width_scoped_graph'
UNSCOPED_GRAPH = 'width_unscoped_graph'
EXCLUDED_GRAPH = '_test_width_excluded_graph'
MEM0_SCOPE = Scope(project_id='width_guard_probe')
MISMATCH_REPLY = 'Vector dimension mismatch, expected 1536 but got 768'
NARROW = 768
WIDE = 1536


def _config(mock_config: FusedMemoryConfig, *, width: int, extra_projects: tuple[str, ...] = ()) -> FusedMemoryConfig:
    config = mock_config.model_copy(deep=True)
    config.embedder.dimensions = width
    config.mem0.collection_prefix = EPHEMERAL_COLLECTION_PREFIX
    config.embedder_scope = EmbedderScopeConfig(
        extra_projects=list(extra_projects),
        excluded=[ExcludedContainerPattern(pattern='_test_*', reason='test fixtures')],
    )
    return config


def _guard(config: FusedMemoryConfig, registry: ProjectRegistry | None = None) -> EmbedderWidthGuard:
    rules = ScopeRules.from_config(config, registry or ProjectRegistry(primary_root=''))
    return EmbedderWidthGuard(rules, configured_width=config.embedder.dimensions)


def _raw_graph(ro_query_error: Exception | None = None) -> MagicMock:
    raw = MagicMock()
    raw.ro_query = AsyncMock(side_effect=ro_query_error, return_value=SimpleNamespace(result_set=[[0]]))
    raw.query = AsyncMock(return_value=SimpleNamespace(result_set=[]))
    return raw


class _Graphiti:
    """A GraphitiBackend over scripted raw graphs, with a graphiti_core client double answering every call."""

    def __init__(
        self, config: FusedMemoryConfig, graphs: dict[str, MagicMock], *, width_guard: EmbedderWidthGuard | None,
        monkeypatch: pytest.MonkeyPatch, driver: object | None = None,
    ) -> None:
        self.graphs = graphs
        self.access = FakeGraphAccess(graphs)
        self.client = MagicMock()
        self.client.add_episode = AsyncMock(return_value=None)
        self.client.search = AsyncMock(return_value=[])
        self.backend = GraphitiBackend.with_driver(
            config, MagicMock() if driver is None else driver, registered_graph_ids=(),
            graph_access=self.access, width_guard=width_guard,
        )
        self.backend.client = self.client
        monkeypatch.setattr(self.backend, '_client_for', lambda _group_id: self.client)

    async def add_episode(self, group_id: str) -> None:
        await self.backend.add_episode(name='e', content='c', group_id=group_id)

    async def search(self, group_id: str) -> None:
        await self.backend.search('q', group_ids=[group_id])

    async def update_node_embedding(self, group_id: str, width: int) -> None:
        await self.backend.update_node_embedding('n-1', [0.0] * width, group_id=group_id)


def _assert_mismatch(exc: EmbedderWidthMismatch, *, family: ContainerFamily, container: str, configured: int) -> None:
    assert (exc.family, exc.container, exc.configured) == (family, container, configured)


# Keyed by graphiti's get_entity_edge_return_query projection, as EntityEdge.get_by_uuid reads it.
_EDGE_ROW = {
    'uuid': 'e-1',
    'source_node_uuid': 'src',
    'target_node_uuid': 'tgt',
    'group_id': SCOPED_GRAPH,
    'created_at': '2026-01-01T00:00:00+00:00',
    'name': 'rel',
    'fact': 'original fact',
    'episodes': ['ep-1'],
    'expired_at': None,
    'valid_at': None,
    'invalid_at': None,
    'attributes': {},
}


# graphiti's get_by_uuid READ projects ``fact_embedding: NULL``; only an assignment or vecf32 is a vector write.
_FACT_EMBEDDING_WRITE = re.compile(r'fact_embedding\s*=|vecf32\(')


class TestGraphitiBackendGates:
    @pytest.fixture
    def config(self, mock_config) -> FusedMemoryConfig:
        return _config(mock_config, width=NARROW, extra_projects=(SCOPED_GRAPH,))

    @pytest.mark.asyncio
    @pytest.mark.parametrize('call', ['add_episode', 'search', 'update_node_embedding'])
    async def test_a_mismatched_in_scope_graph_refuses_vector_writes_and_searches(self, config, monkeypatch, call):
        graphiti = _Graphiti(
            config, {SCOPED_GRAPH: _raw_graph(ResponseError(MISMATCH_REPLY))},
            width_guard=_guard(config), monkeypatch=monkeypatch,
        )
        operation = {
            'add_episode': lambda: graphiti.add_episode(SCOPED_GRAPH),
            'search': lambda: graphiti.search(SCOPED_GRAPH),
            'update_node_embedding': lambda: graphiti.update_node_embedding(SCOPED_GRAPH, NARROW),
        }[call]

        with pytest.raises(EmbedderWidthMismatch) as refused:
            await operation()

        _assert_mismatch(refused.value, family=ContainerFamily.GRAPH, container=SCOPED_GRAPH, configured=NARROW)
        assert refused.value.live is None
        graphiti.client.add_episode.assert_not_awaited()
        graphiti.client.search.assert_not_awaited()
        graphiti.graphs[SCOPED_GRAPH].query.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_out_of_scope_graph_is_never_probed(self, config, monkeypatch):
        raw = _raw_graph(ResponseError(MISMATCH_REPLY))
        graphiti = _Graphiti(config, {UNSCOPED_GRAPH: raw}, width_guard=_guard(config), monkeypatch=monkeypatch)

        await graphiti.add_episode(UNSCOPED_GRAPH)
        await graphiti.search(UNSCOPED_GRAPH)
        await graphiti.update_node_embedding(UNSCOPED_GRAPH, NARROW)

        raw.ro_query.assert_not_awaited()
        graphiti.client.add_episode.assert_awaited_once()
        graphiti.client.search.assert_awaited_once()
        raw.query.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_timed_out_probe_refuses_a_write_but_lets_a_search_through(self, config, monkeypatch):
        graphiti = _Graphiti(
            config, {SCOPED_GRAPH: _raw_graph(TimeoutError('probe timed out'))},
            width_guard=_guard(config), monkeypatch=monkeypatch,
        )

        with pytest.raises(EmbedderWidthUnverified) as refused:
            await graphiti.add_episode(SCOPED_GRAPH)
        await graphiti.search(SCOPED_GRAPH)

        assert refused.value.container == SCOPED_GRAPH
        assert 'TimeoutError' in refused.value.cause
        graphiti.client.add_episode.assert_not_awaited()
        graphiti.client.search.assert_awaited_once()

    @pytest.fixture
    def over_mismatched_graph(self, config, monkeypatch, make_graph_driver, make_graph_mock):
        edge_graph = make_graph_mock([list(_EDGE_ROW.values())], header=[[1, k] for k in _EDGE_ROW])
        graphiti = _Graphiti(
            config, {SCOPED_GRAPH: _raw_graph(ResponseError(MISMATCH_REPLY))},
            width_guard=_guard(config), monkeypatch=monkeypatch,
            driver=make_graph_driver({SCOPED_GRAPH: edge_graph}),
        )
        graphiti.backend.refresh_entity_summary = AsyncMock(return_value={})
        graphiti.client.embedder.create = AsyncMock(return_value=[0.0] * NARROW)
        return graphiti, edge_graph

    @pytest.mark.asyncio
    async def test_a_fact_update_on_a_mismatched_in_scope_graph_is_refused_before_any_embedding_or_save(
        self, over_mismatched_graph,
    ):
        graphiti, edge_graph = over_mismatched_graph

        with pytest.raises(EmbedderWidthMismatch) as refused:
            await graphiti.backend.update_edge('e-1', 'new fact', group_id=SCOPED_GRAPH)

        _assert_mismatch(refused.value, family=ContainerFamily.GRAPH, container=SCOPED_GRAPH, configured=NARROW)
        graphiti.client.embedder.create.assert_not_awaited()
        issued = [extract_cypher(c) for c in edge_graph.query.call_args_list + edge_graph.ro_query.call_args_list]
        assert not [cypher for cypher in issued if _FACT_EMBEDDING_WRITE.search(cypher)]

    @pytest.mark.asyncio
    async def test_an_invalid_at_only_update_on_the_same_graph_is_not_gated(self, over_mismatched_graph):
        graphiti, _edge_graph = over_mismatched_graph
        probe_graph = graphiti.graphs[SCOPED_GRAPH]

        await graphiti.backend.update_edge('e-1', group_id=SCOPED_GRAPH, invalid_at=datetime(2026, 6, 1, tzinfo=UTC))

        probe_graph.ro_query.assert_not_awaited()
        invalid_at_writes = [
            c for c in probe_graph.query.await_args_list if 'SET e.invalid_at' in extract_cypher(c)
        ]
        assert len(invalid_at_writes) == 1
        graphiti.client.embedder.create.assert_not_awaited()


def _qdrant_info(size: int) -> SimpleNamespace:
    return SimpleNamespace(config=SimpleNamespace(params=SimpleNamespace(
        vectors=VectorParams(size=size, distance=Distance.COSINE),
    )))


@pytest.mark.medium
class TestMem0BackendGates:
    @pytest.fixture
    def config(self, mock_config, monkeypatch) -> FusedMemoryConfig:
        monkeypatch.setattr('mem0.memory.main.capture_event', lambda *a, **kw: None)
        monkeypatch.setattr('mem0.memory.main.MEM0_TELEMETRY', False)
        return _config(mock_config, width=NARROW)

    @pytest.fixture
    def collection(self, config) -> str:
        name = MEM0_SCOPE.mem0_collection_name(config.mem0.collection_prefix)
        assert not name.startswith('fused_')
        return name

    @pytest.mark.asyncio
    @pytest.mark.parametrize('call', ['add', 'add_system_record', 'update', 'search', 'nearest_points'])
    async def test_a_mismatched_in_scope_collection_refuses_vector_writes_and_searches(
        self, config, collection, call,
    ):
        with stub_qdrant_server(preexisting=[collection], collection_sizes={collection: WIDE}) as stub:
            config.mem0.qdrant_url = stub.url
            backend = Mem0Backend(config, width_guard=_guard(config))
            operation = {
                'add': lambda: backend.add('fact', MEM0_SCOPE),
                'add_system_record': lambda: backend.add_system_record('fact', MEM0_SCOPE),
                'update': lambda: backend.update('00000000-0000-4000-8000-000000000001', 'fact', MEM0_SCOPE),
                'search': lambda: backend.search('q', MEM0_SCOPE),
                'nearest_points': lambda: backend.nearest_points(MEM0_SCOPE, [0.0] * NARROW, limit=3),
            }[call]
            try:
                with pytest.raises(EmbedderWidthMismatch) as refused:
                    await operation()
            finally:
                await backend.close()

            assert stub.upserts(collection) == 0
        _assert_mismatch(
            refused.value, family=ContainerFamily.QDRANT_MEM0, container=collection, configured=NARROW,
        )
        assert refused.value.live == WIDE

    @pytest.mark.asyncio
    async def test_get_and_delete_are_not_gated(self, config, collection):
        memory_id = '00000000-0000-4000-8000-000000000001'
        with stub_qdrant_server(preexisting=[collection], collection_sizes={collection: WIDE}) as stub:
            config.mem0.qdrant_url = stub.url
            backend = Mem0Backend(config, width_guard=_guard(config))
            try:
                assert await backend.get(memory_id, MEM0_SCOPE) is None
                with pytest.raises(ValueError, match='not found'):
                    await backend.delete(memory_id, MEM0_SCOPE)
            finally:
                await backend.close()

            assert stub.collection_info_requests(collection) == 0


def _curator_qdrant(size: int) -> MagicMock:
    client = MagicMock()
    client.collection_exists = AsyncMock(return_value=True)
    client.get_collection = AsyncMock(return_value=_qdrant_info(size))
    client.create_collection = AsyncMock()
    client.upsert = AsyncMock()
    client.query_points = AsyncMock(return_value=SimpleNamespace(points=[]))
    client.retrieve = AsyncMock(return_value=[])
    client.close = AsyncMock()
    return client


def _embedder(width: int) -> MagicMock:
    embedder = MagicMock()
    embedder.create = AsyncMock(return_value=[0.0] * width)
    return embedder


def _rooted_registry(tmp_path: Path) -> tuple[ProjectRegistry, str]:
    root = tmp_path / 'width_curated_project'
    root.mkdir()
    registry = ProjectRegistry(primary_root=str(root))
    [project_id] = registry.projects()
    return registry, project_id


class TestTaskCuratorGates:
    @pytest.mark.asyncio
    async def test_a_mismatched_corpus_refuses_every_write_and_is_never_memoised(self, mock_config, tmp_path, caplog):
        config = _config(mock_config, width=NARROW)
        registry, project_id = _rooted_registry(tmp_path)
        qdrant = _curator_qdrant(WIDE)
        curator = TaskCurator(
            config, embedder=_embedder(NARROW), qdrant_client=qdrant, width_guard=_guard(config, registry),
        )
        candidate = CandidateTask(title='t', description='d', files_to_modify=[], priority='low')

        with caplog.at_level(logging.WARNING, logger='fused_memory.middleware.task_curator'):
            await curator.record_task('1', candidate, project_id)
            await curator.record_task('2', candidate, project_id)

        refusals = [r for r in caplog.records if r.exc_info and isinstance(r.exc_info[1], EmbedderWidthMismatch)]
        assert len(refusals) == 2
        refused = refusals[0].exc_info[1]
        _assert_mismatch(
            refused, family=ContainerFamily.QDRANT_CURATOR,
            container=f'task_curator_{project_id}', configured=NARROW,
        )
        qdrant.upsert.assert_not_awaited()
        qdrant.create_collection.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_mismatched_corpus_search_is_a_corpus_search_error_naming_the_refusal(
        self, mock_config, tmp_path,
    ):
        config = _config(mock_config, width=NARROW)
        registry, project_id = _rooted_registry(tmp_path)
        qdrant = _curator_qdrant(WIDE)
        curator = TaskCurator(
            config, embedder=_embedder(NARROW), qdrant_client=qdrant, width_guard=_guard(config, registry),
        )

        with pytest.raises(CorpusSearchError) as refused:
            await curator.search_corpus('q', project_id)
        with pytest.raises(CorpusSearchError) as refused_near:
            await curator.search_corpus_near_task('1', project_id, limit=3, score_threshold=0.3)

        assert refused.value.error_type == 'EmbedderWidthMismatch'
        assert refused_near.value.error_type == 'EmbedderWidthMismatch'
        qdrant.query_points.assert_not_awaited()


class TestLazyGuardFromConfig:
    """A store built with no injected guard builds its own from config and probes on first gated use."""

    @pytest.mark.asyncio
    async def test_a_graphiti_backend_probes_lazily_in_scope_only_and_refuses_a_narrower_graph(
        self, mock_config, monkeypatch,
    ):
        config = _config(mock_config, width=WIDE, extra_projects=(SCOPED_GRAPH,))
        scoped = _raw_graph(ResponseError('Vector dimension mismatch, expected 768 but got 1536'))
        excluded = _raw_graph(ResponseError(MISMATCH_REPLY))
        graphiti = _Graphiti(
            config, {SCOPED_GRAPH: scoped, EXCLUDED_GRAPH: excluded}, width_guard=None, monkeypatch=monkeypatch,
        )
        assert graphiti.access.requested_group_ids == ()

        await graphiti.search(EXCLUDED_GRAPH)
        with pytest.raises(EmbedderWidthMismatch) as refused:
            await graphiti.search(SCOPED_GRAPH)

        assert refused.value.configured == WIDE
        excluded.ro_query.assert_not_awaited()
        probe_params = [call.args[1] for call in scoped.ro_query.await_args_list]
        assert probe_params and all(params == {'zeros': [0.0] * WIDE} for params in probe_params)

    @pytest.mark.asyncio
    async def test_a_registry_less_graphiti_backend_refuses_a_write_to_an_unregistered_graph_of_another_width(
        self, mock_config, monkeypatch,
    ):
        config = _config(mock_config, width=WIDE)
        raw = _raw_graph(ResponseError('Vector dimension mismatch, expected 768 but got 1536'))
        graphiti = _Graphiti(config, {UNSCOPED_GRAPH: raw}, width_guard=None, monkeypatch=monkeypatch)

        with pytest.raises(EmbedderWidthMismatch) as refused:
            await graphiti.add_episode(UNSCOPED_GRAPH)
        _assert_mismatch(refused.value, family=ContainerFamily.GRAPH, container=UNSCOPED_GRAPH, configured=WIDE)
        graphiti.client.add_episode.assert_not_awaited()

        with pytest.raises(EmbedderWidthMismatch):
            await graphiti.update_node_embedding(UNSCOPED_GRAPH, WIDE)
        raw.query.assert_not_awaited()

        probe_params = [call.args[1] for call in raw.ro_query.await_args_list]
        assert probe_params and all(params == {'zeros': [0.0] * WIDE} for params in probe_params)

        await graphiti.search(UNSCOPED_GRAPH)
        graphiti.client.search.assert_awaited_once()

    @pytest.mark.medium
    @pytest.mark.asyncio
    async def test_a_mem0_backend_refuses_a_narrower_collection(self, mock_config, monkeypatch):
        monkeypatch.setattr('mem0.memory.main.capture_event', lambda *a, **kw: None)
        monkeypatch.setattr('mem0.memory.main.MEM0_TELEMETRY', False)
        config = _config(mock_config, width=WIDE)
        collection = MEM0_SCOPE.mem0_collection_name(config.mem0.collection_prefix)
        with stub_qdrant_server(preexisting=[collection], collection_sizes={collection: NARROW}) as stub:
            config.mem0.qdrant_url = stub.url
            backend = Mem0Backend(config)
            try:
                assert stub.collection_info_requests(collection) == 0
                with pytest.raises(EmbedderWidthMismatch) as refused:
                    await backend.add('fact', MEM0_SCOPE)
            finally:
                await backend.close()

            assert stub.collection_info_requests(collection) == 1
        assert (refused.value.configured, refused.value.live) == (WIDE, NARROW)

    @pytest.mark.asyncio
    async def test_a_task_curator_refuses_a_narrower_corpus_of_the_configured_project(self, mock_config):
        config = _config(mock_config, width=WIDE)
        [project_id] = ProjectRegistry.from_environment(config.taskmaster).projects()
        qdrant = _curator_qdrant(NARROW)
        curator = TaskCurator(config, embedder=_embedder(WIDE), qdrant_client=qdrant)
        qdrant.get_collection.assert_not_awaited()

        with pytest.raises(CorpusSearchError) as refused:
            await curator.search_corpus('q', project_id)
        await curator.search_corpus('q', 'width_unrooted_project')

        assert refused.value.error_type == 'EmbedderWidthMismatch'
        qdrant.get_collection.assert_awaited_once_with(f'task_curator_{project_id}')


@pytest.mark.asyncio
async def test_the_interceptor_hands_its_guard_to_the_curator_it_builds(mock_config, monkeypatch):
    config = mock_config.model_copy(deep=True)
    config.taskmaster = None
    guard = _guard(config)
    curator_cls = MagicMock()
    monkeypatch.setattr(task_interceptor, 'TaskCurator', curator_cls)
    interceptor = TaskInterceptor(None, None, MagicMock(), config=config, width_guard=guard)

    assert await interceptor.curator() is curator_cls.return_value

    assert curator_cls.call_args.kwargs['width_guard'] is guard
