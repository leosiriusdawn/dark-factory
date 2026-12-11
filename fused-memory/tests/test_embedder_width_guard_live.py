"""The width guard against live stores: boundary rows B6, B7 and B8a (task 6800, PRD §7).

FalkorDB is the SCRATCH server (``_fm_falkor_live``); Qdrant is the local one
(``_fm_qdrant_live``). Every fixture is created under a name the tracked config
excludes (D13), and a test-local config or registry puts it back in scope, so the
live server never sees a fixture as one of its own. Each fixture is torn down in
``finally``. No test creates a ``fused_*`` collection.
"""

from __future__ import annotations

import contextlib
import logging
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _fm_falkor_live import FALKOR_HOST, FALKOR_PORT, falkor_skipif, unique_graph_name
from _fm_qdrant_live import (
    EPHEMERAL_COLLECTION_PREFIX,
    QDRANT_URL,
    assert_reapable,
    ensure_fresh_collection,
    qdrant_skipif,
)
from falkordb.asyncio import FalkorDB
from qdrant_client import AsyncQdrantClient, QdrantClient

from fused_memory.backends.graphiti_client import GraphitiBackend, _MultiTenantFalkorDriver
from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.config.embedder_scope import EmbedderScopeConfig, ExcludedContainerPattern
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.scope import ProjectRegistry, ScopeRules, in_scope
from fused_memory.embedder.width import ContainerFamily, EmbedderWidthMismatch
from fused_memory.embedder.width_guard import EmbedderWidthGuard
from fused_memory.embedder.width_probes import (
    PROBE_SERVER_TIMEOUT_MS,
    FalkorQdrantInventory,
    ProbeOutcome,
    probe_graph_width,
)
from fused_memory.embedder.width_sweep import WidthSweep
from fused_memory.middleware.curator_types import CandidateTask
from fused_memory.middleware.task_curator import CorpusSearchError, TaskCurator
from fused_memory.models.scope import ORCHESTRATOR_CONFIG_NAME, Scope

pytestmark = [
    pytest.mark.integration,
    pytest.mark.timeout(60),
    falkor_skipif(),
    qdrant_skipif(),
]

NARROW = 768
WIDE = 1536
_NO_ROOTS = ProjectRegistry(primary_root='')


def _config(
    mock_config: FusedMemoryConfig,
    *,
    width: int,
    extra_projects: tuple[str, ...] = (),
    excluded: tuple[ExcludedContainerPattern, ...] = (),
) -> FusedMemoryConfig:
    config = mock_config.model_copy(deep=True)
    config.embedder.dimensions = width
    config.mem0.qdrant_url = QDRANT_URL
    config.mem0.collection_prefix = EPHEMERAL_COLLECTION_PREFIX
    config.embedder_scope = EmbedderScopeConfig(extra_projects=list(extra_projects), excluded=list(excluded))
    return config


def _guard(config: FusedMemoryConfig, registry: ProjectRegistry = _NO_ROOTS) -> EmbedderWidthGuard:
    return EmbedderWidthGuard(ScopeRules.from_config(config, registry), configured_width=config.embedder.dimensions)


def _vector(width: int) -> list[float]:
    return [0.1] * width


@pytest_asyncio.fixture
async def falkor() -> AsyncIterator[FalkorDB]:
    client = FalkorDB(host=FALKOR_HOST, port=FALKOR_PORT)
    try:
        yield client
    finally:
        with contextlib.suppress(Exception):
            await client.aclose()


@contextlib.asynccontextmanager
async def _live_graph(falkor: FalkorDB, name: str, *, node_widths: tuple[int, ...], edge_width: int | None):
    """Graph *name* holding one Entity per node width and, optionally, one RELATES_TO edge between the first two."""
    graph = falkor.select_graph(name)
    try:
        for index, width in enumerate(node_widths):
            await graph.query(
                'CREATE (:Entity {uuid: $uuid, name: $uuid, name_embedding: vecf32($v)})',
                {'uuid': f'n{index}', 'v': _vector(width)},
            )
        if edge_width is not None:
            await graph.query(
                "MATCH (a:Entity {uuid: 'n0'}), (b:Entity {uuid: 'n1'}) "
                "CREATE (a)-[:RELATES_TO {uuid: 'e0', fact_embedding: vecf32($v)}]->(b)",
                {'v': _vector(edge_width)},
            )
        yield name
    finally:
        with contextlib.suppress(Exception):
            await graph.delete()


@contextlib.asynccontextmanager
async def _graphiti(config: FusedMemoryConfig, guard: EmbedderWidthGuard | None):
    """A GraphitiBackend over a real scratch driver, with a graphiti_core client double behind the guard."""
    backend = GraphitiBackend.with_driver(
        config, _MultiTenantFalkorDriver(host=FALKOR_HOST, port=FALKOR_PORT),
        registered_graph_ids=(), width_guard=guard,
    )
    client = MagicMock()
    client.add_episode = AsyncMock(return_value=None)
    client.search = AsyncMock(return_value=[])
    backend.client = client
    try:
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(backend, '_client_for', lambda _group_id: client)
            yield backend, client
    finally:
        await backend.close()


class TestB7GraphWidth:
    @pytest.mark.asyncio
    async def test_a_mixed_width_graph_is_a_mismatch_and_its_writes_and_searches_are_refused(
        self, mock_config, falkor,
    ):
        name = unique_graph_name('6800_b7')
        config = _config(mock_config, width=NARROW, extra_projects=(name,))
        async with (
            _live_graph(falkor, name, node_widths=(NARROW, NARROW, WIDE), edge_width=NARROW),
            _graphiti(config, _guard(config)) as (backend, client),
        ):
            probed = await probe_graph_width(
                backend.graph_access, name, width=NARROW, server_timeout_ms=PROBE_SERVER_TIMEOUT_MS,
            )
            with pytest.raises(EmbedderWidthMismatch) as refused_write:
                await backend.add_episode(name='e', content='c', group_id=name)
            with pytest.raises(EmbedderWidthMismatch) as refused_search:
                await backend.search('q', group_ids=[name])

        assert probed.outcome is ProbeOutcome.MISMATCH
        for refused in (refused_write.value, refused_search.value):
            assert (refused.family, refused.container, refused.configured) == (ContainerFamily.GRAPH, name, NARROW)
        client.add_episode.assert_not_awaited()
        client.search.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_single_width_graph_answers_ok_and_its_operations_pass(self, mock_config, falkor):
        name = unique_graph_name('6800_b7')
        config = _config(mock_config, width=NARROW, extra_projects=(name,))
        async with (
            _live_graph(falkor, name, node_widths=(NARROW, NARROW), edge_width=NARROW),
            _graphiti(config, _guard(config)) as (backend, client),
        ):
            probed = await probe_graph_width(
                backend.graph_access, name, width=NARROW, server_timeout_ms=PROBE_SERVER_TIMEOUT_MS,
            )
            await backend.search('q', group_ids=[name])

        assert probed.outcome is ProbeOutcome.OK
        client.search.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_backend_configured_wide_refuses_a_narrow_graph(self, mock_config, falkor):
        name = unique_graph_name('6800_b7')
        config = _config(mock_config, width=WIDE, extra_projects=(name,))
        async with (
            _live_graph(falkor, name, node_widths=(NARROW, NARROW), edge_width=NARROW),
            _graphiti(config, None) as (backend, client),
        ):
            with pytest.raises(EmbedderWidthMismatch) as refused:
                await backend.add_episode(name='e', content='c', group_id=name)

        assert (refused.value.container, refused.value.configured) == (name, WIDE)
        client.add_episode.assert_not_awaited()


@contextlib.contextmanager
def _live_collection(name: str, *, size: int):
    client = QdrantClient(url=QDRANT_URL, timeout=10)
    try:
        ensure_fresh_collection(client, name, size=size)
        yield client
    finally:
        with contextlib.suppress(Exception):
            client.delete_collection(name)
        client.close()


def _declared_root(tmp_path: Path, project_id: str) -> ProjectRegistry:
    root = tmp_path / 'b6_registry_root'
    root.mkdir()
    (root / ORCHESTRATOR_CONFIG_NAME).write_text(f'project_id: {project_id}\n')
    return ProjectRegistry(primary_root=str(root))


class TestB6CollectionWidth:
    @pytest.mark.asyncio
    async def test_a_wide_curator_corpus_refuses_a_narrow_curator(self, mock_config, tmp_path, caplog):
        project_id = f'test_6800_b6_{uuid.uuid4().hex[:8]}'
        collection = f'task_curator_{project_id}'
        registry = _declared_root(tmp_path, project_id)
        assert list(registry.projects()) == [project_id]
        config = _config(mock_config, width=NARROW)
        embedder = MagicMock()
        embedder.create = AsyncMock(return_value=_vector(NARROW))
        candidate = CandidateTask(title='t', description='d', files_to_modify=[], priority='low')

        with _live_collection(collection, size=WIDE) as qdrant:
            curator = TaskCurator(
                config, embedder=embedder, qdrant_client=AsyncQdrantClient(url=QDRANT_URL, timeout=10),
                width_guard=_guard(config, registry),
            )
            try:
                with caplog.at_level(logging.WARNING, logger='fused_memory.middleware.task_curator'):
                    await curator.record_task('1', candidate, project_id)
                with pytest.raises(CorpusSearchError) as refused_search:
                    await curator.search_corpus('q', project_id)
            finally:
                await curator.close()
            points = qdrant.count(collection, exact=True).count

        [refused] = [r.exc_info[1] for r in caplog.records if r.exc_info and isinstance(r.exc_info[1], EmbedderWidthMismatch)]
        assert (refused.family, refused.container, refused.configured, refused.live) == (
            ContainerFamily.QDRANT_CURATOR, collection, NARROW, WIDE,
        )
        assert refused_search.value.error_type == 'EmbedderWidthMismatch'
        assert points == 0

    @pytest.mark.asyncio
    async def test_a_wide_mem0_collection_refuses_a_narrow_add(self, mock_config, monkeypatch):
        monkeypatch.setattr('mem0.memory.main.capture_event', lambda *a, **kw: None)
        monkeypatch.setattr('mem0.memory.main.MEM0_TELEMETRY', False)
        config = _config(mock_config, width=NARROW)
        scope = Scope(project_id=f'width_6800_b6_{uuid.uuid4().hex[:8]}')
        collection = scope.mem0_collection_name(config.mem0.collection_prefix)
        assert_reapable(collection)

        with _live_collection(collection, size=WIDE) as qdrant:
            backend = Mem0Backend(config, width_guard=_guard(config))
            try:
                with pytest.raises(EmbedderWidthMismatch) as refused:
                    await backend.add('fact', scope)
            finally:
                await backend.close()
            points = qdrant.count(collection, exact=True).count

        assert (refused.value.family, refused.value.container, refused.value.configured, refused.value.live) == (
            ContainerFamily.QDRANT_MEM0, collection, NARROW, WIDE,
        )
        assert points == 0


class TestB8aUnclassifiedAndExcluded:
    @pytest.mark.asyncio
    async def test_a_leftover_graph_is_unclassified_an_excluded_one_carries_its_reason_and_neither_is_probed(
        self, mock_config, falkor,
    ):
        hex_ = uuid.uuid4().hex[:8]
        leftover = f'_test_unclassified_{hex_}'
        excluded = f'_probe6800_{hex_}'
        probe_rule = ExcludedContainerPattern(pattern='_probe*', reason='probe graphs are throwaway')
        config = _config(mock_config, width=WIDE, excluded=(probe_rule,))
        guard = _guard(config)

        async with (
            _live_graph(falkor, leftover, node_widths=(WIDE,), edge_width=None),
            _live_graph(falkor, excluded, node_widths=(WIDE,), edge_width=None),
            _graphiti(config, guard) as (backend, _client),
        ):
            qdrant = AsyncQdrantClient(url=QDRANT_URL, timeout=10)
            try:
                scope = await in_scope(config, _NO_ROOTS, FalkorQdrantInventory(backend.graph_access, qdrant))
            finally:
                await qdrant.close()
            sweep = WidthSweep.over_stores(
                guard, config, _NO_ROOTS, backend.graph_access, AsyncQdrantClient(url=QDRANT_URL, timeout=10),
            )
            sweep.start()
            try:
                await sweep.wait()
                block = sweep.status_block()
            finally:
                await sweep.aclose()

        for report in (scope.as_status(), block):
            unclassified = {u['container']: u for u in report['unclassified']}
            excluded_by_name = {e['container']: e for e in report['excluded']}
            assert unclassified[leftover]['store'] == 'falkordb'
            assert leftover not in excluded_by_name
            assert excluded_by_name[excluded] == {
                'container': excluded, 'store': 'falkordb', 'pattern': '_probe*', 'reason': probe_rule.reason,
            }
            assert excluded not in unclassified
        probed = {verdict.container for verdict in guard.cached_result()}
        assert not probed & {leftover, excluded}
