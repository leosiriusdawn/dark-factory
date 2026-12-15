"""Apply: one path that rewrites every in-scope vector from a backup's records and a vector source (task 6803)."""

from __future__ import annotations

import contextlib
import dataclasses
import math
import sqlite3
from collections import Counter
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _mock_openai_server import MockOpenAIServer, mock_openai_server
from _reembed_fixtures import (
    SCENE_CURATOR,
    SCENE_EXCLUDED,
    SCENE_GRAPH,
    SCENE_MEM0,
    SCENE_MODEL,
    SCENE_PREFIX,
    SCENE_PROJECT,
    SCENE_STALE_TASK_ID,
    SCENE_UNROOTED,
    SCENE_WIDTH,
    BackupScene,
    GraphCall,
    RecordingSleep,
    TaskSeed,
    backup_scene,
    closed_port_url,
    project_root,
    qdrant_snapshot,
    resolved_registry,
    stored_tasks,
    write_task_store,
)
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.width import ContainerFamily, EmbedderWidthMismatch
from fused_memory.maintenance.reembed.apply import (
    ApplyMode,
    ApplyReport,
    BackupDoesNotCover,
    BackupRoleDrift,
    CuratorTaskIdAmbiguous,
    RoleDrift,
    SourceIdentityMismatch,
    UnresolvableRecords,
    apply_mode,
    run_apply,
)
from fused_memory.maintenance.reembed.backup import run_backup
from fused_memory.maintenance.reembed.backup_store import (
    BackupIdentity,
    BackupIncomplete,
    BackupPoint,
    BackupRole,
    BackupStore,
)
from fused_memory.maintenance.reembed.cache import CacheKey, EmbeddingCache, pack_vector
from fused_memory.maintenance.reembed.derivation import (
    curator_text,
    graph_record_text,
    mem0_payload_text,
)
from fused_memory.maintenance.reembed.graph_vectors import (
    ENTITY_NAME,
    RELATES_TO_FACT,
    SERVER_TIMEOUT_MS,
)
from fused_memory.maintenance.reembed.graph_writes import GraphWriteShort
from fused_memory.maintenance.reembed.readers import RecordId, RecordText
from fused_memory.maintenance.reembed.sources import (
    BackupSource,
    CacheSource,
    SourceIdentity,
    VectorSource,
)
from fused_memory.maintenance.reembed.spec import (
    EmbedderSpec,
    SpecClient,
    SpecEmbedError,
    SpecRefused,
)
from fused_memory.middleware.task_curator import TaskCurator

pytestmark = pytest.mark.medium

TARGET_MODEL = 'granite-test'
W2 = 3
API_KEY = 'test-key'
QDRANT_TOLERANCE = 1e-6

NODE_WRITE = 'UNWIND $rows AS row MATCH (n:Entity {uuid: row.uuid}) SET n.name_embedding = vecf32(row.v) RETURN count(n)'
EDGE_WRITE = (
    'UNWIND $rows AS row MATCH ()-[e:RELATES_TO {uuid: row.uuid}]->() '
    'SET e.fact_embedding = vecf32(row.v) RETURN count(e)'
)


def _unit(seed: int) -> list[float]:
    """A unit vector, so a Cosine collection stores it unchanged within float32 rounding."""
    raw = [1.0, float(seed + 1), 0.5 * seed]
    norm = math.sqrt(sum(component * component for component in raw))
    return [component / norm for component in raw]


async def _live_points(qdrant: AsyncQdrantClient, collection: str) -> dict[Any, Any]:
    points, offset = await qdrant.scroll(collection, limit=10_000, with_payload=True, with_vectors=True)
    assert offset is None
    return {point.id: point for point in points}


def _backed_up_points(out: Path, collection: str) -> dict[Any, BackupPoint]:
    with BackupStore.open_existing(out) as backup:
        return {point.id: point for chunk in backup.iter_points(collection) for point in chunk}


async def _scene_texts(scene: BackupScene) -> list[tuple[ContainerFamily, str]]:
    """Every distinct (family, derived text) the scene's in-scope records carry."""
    derived = [
        *((ContainerFamily.QDRANT_MEM0, mem0_payload_text(point.payload))
          for point in (await _live_points(scene.qdrant, SCENE_MEM0)).values()),
        *((ContainerFamily.QDRANT_CURATOR, curator_text(task)) for task in await stored_tasks(scene.alpha)),
        *((ContainerFamily.GRAPH, graph_record_text(node.name)) for node in scene.graph.nodes),
        *((ContainerFamily.GRAPH, graph_record_text(edge.fact)) for edge in scene.graph.edges if edge.vector is not None),
    ]
    return sorted({(family, text) for family, text in derived if text is not None})


def _rows(call: GraphCall) -> list[Mapping[str, Any]]:
    assert call.params is not None
    return list(call.params['rows'])


@dataclass
class Rig:
    """A complete backup of the scene, a cache at (TARGET_MODEL, W2), and a SPEC client on a mock endpoint."""

    scene: BackupScene
    backup: BackupStore
    cache: EmbeddingCache
    server: MockOpenAIServer
    client: SpecClient
    vectors: Mapping[tuple[ContainerFamily, str], list[float]]

    async def apply(self, source: VectorSource | None = None) -> ApplyReport:
        return await run_apply(
            self.scene.config, self.scene.registry, self.scene.stores,
            target=self.client.spec,
            backup=self.backup,
            source=CacheSource(self.cache) if source is None else source,
            client=self.client,
        )

    def vector(self, family: ContainerFamily, text: str) -> list[float]:
        """The cache's vector for *text*, as the cache returns it (float32-exact)."""
        return self.vectors[family, text]


@contextlib.asynccontextmanager
async def _rig(
    scene: BackupScene,
    out: Path,
    *,
    uncached: frozenset[tuple[ContainerFamily, str]] = frozenset(),
    target_model: str = TARGET_MODEL,
    target_dims: int = W2,
) -> AsyncIterator[Rig]:
    keys = {
        (family, text): CacheKey.of(TARGET_MODEL, family, text)
        for family, text in await _scene_texts(scene)
        if (family, text) not in uncached
    }
    with (
        EmbeddingCache.open(out.parent / 'cache.sqlite', model=TARGET_MODEL, dims=W2) as cache,
        BackupStore.open_existing(out) as backup,
        mock_openai_server() as server,
    ):
        cache.put_many({key: _unit(index) for index, key in enumerate(keys.values())})
        stored = cache.get_many(keys.values())
        server.served_models = [TARGET_MODEL]
        server.embedding_len = W2
        spec = EmbedderSpec(model=target_model, base_url=server.base_url, dims=target_dims)
        async with SpecClient(spec, api_key=API_KEY, sleep=RecordingSleep()) as client:
            yield Rig(scene, backup, cache, server, client, {pair: stored[key] for pair, key in keys.items()})


async def _backup(scene: BackupScene, out: Path) -> None:
    await run_backup(scene.config, scene.registry, scene.stores, out=out)


async def _nothing_written(scene: BackupScene, before: Mapping[str, Any]) -> bool:
    return scene.graph.writes == [] and await qdrant_snapshot(scene.qdrant) == before


class _OneShortVector:
    """Wraps a source so one record's vector comes back a component short."""

    def __init__(self, inner: VectorSource, record_id: RecordId) -> None:
        self._inner = inner
        self._record_id = record_id

    @property
    def identity(self) -> SourceIdentity:
        return self._inner.identity

    def held(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> set[RecordId]:
        return self._inner.held(family, container, prop_name, records)

    def lookup(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> dict[RecordId, list[float]]:
        found = self._inner.lookup(family, container, prop_name, records)
        if self._record_id in found:
            found[self._record_id] = found[self._record_id][:-1]
        return found


class _CountingLookups:
    """Wraps a source, counting how often each record's vector is fetched through lookup."""

    def __init__(self, inner: VectorSource) -> None:
        self._inner = inner
        self.fetched: Counter[tuple[str, str | None, RecordId]] = Counter()

    @property
    def identity(self) -> SourceIdentity:
        return self._inner.identity

    def held(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> set[RecordId]:
        return self._inner.held(family, container, prop_name, records)

    def lookup(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> dict[RecordId, list[float]]:
        self.fetched.update((container, prop_name, record.record_id) for record in records)
        return self._inner.lookup(family, container, prop_name, records)


@pytest_asyncio.fixture
async def scene(tmp_path: Path, mock_config: FusedMemoryConfig) -> BackupScene:
    return await backup_scene(tmp_path / 'roots', mock_config, textless=False)


@pytest.fixture
def out(tmp_path: Path) -> Path:
    return tmp_path / 'artifacts' / 'b.sqlite'


class TestReembedQdrant:
    @pytest.mark.asyncio
    async def test_the_mem0_collection_is_recreated_at_the_target_width_with_the_backup_distance(self, scene, out):
        await _backup(scene, out)
        async with _rig(scene, out) as rig:
            await rig.apply()

        vectors = (await scene.qdrant.get_collection(SCENE_MEM0)).config.params.vectors
        assert isinstance(vectors, VectorParams)
        assert (vectors.size, vectors.distance) == (W2, Distance.COSINE)

    @pytest.mark.asyncio
    async def test_mem0_keeps_the_backup_ids_and_payloads_with_each_payload_texts_cache_vector(self, scene, out):
        await _backup(scene, out)
        async with _rig(scene, out) as rig:
            await rig.apply()

        backed_up = _backed_up_points(out, SCENE_MEM0)
        live = await _live_points(scene.qdrant, SCENE_MEM0)
        assert set(live) == set(backed_up)
        for point_id, point in live.items():
            assert point.payload == backed_up[point_id].payload
            text = mem0_payload_text(point.payload)
            assert text is not None
            assert point.vector == pytest.approx(rig.vector(ContainerFamily.QDRANT_MEM0, text), abs=QDRANT_TOLERANCE)

    @pytest.mark.asyncio
    async def test_the_rooted_curator_is_rebuilt_from_the_task_store_one_point_per_titled_task(self, scene, out):
        await _backup(scene, out)
        async with _rig(scene, out) as rig:
            await rig.apply()

        titled = {
            TaskCurator._point_id(SCENE_PROJECT, str(task['id'])): task
            for task in await stored_tasks(scene.alpha)
            if curator_text(task) is not None
        }
        payload_keys = set(TaskCurator._corpus_point(
            SCENE_PROJECT, '1', title='t', description='', files=None, priority=None, vector=[0.0],
        ).payload or {})
        live = await _live_points(scene.qdrant, SCENE_CURATOR)
        assert set(live) == set(titled)
        assert TaskCurator._point_id(SCENE_PROJECT, SCENE_STALE_TASK_ID) not in live
        for point_id, point in live.items():
            task = titled[point_id]
            payload = point.payload or {}
            assert set(payload) == payload_keys
            assert (payload['task_id'], payload['title'], payload['project_id']) == (
                str(task['id']), task['title'], SCENE_PROJECT,
            )
            text = curator_text(task)
            assert text is not None
            assert point.vector == pytest.approx(rig.vector(ContainerFamily.QDRANT_CURATOR, text), abs=QDRANT_TOLERANCE)
        vectors = (await scene.qdrant.get_collection(SCENE_CURATOR)).config.params.vectors
        assert isinstance(vectors, VectorParams) and vectors.size == W2

    @pytest.mark.asyncio
    async def test_the_unrooted_curator_is_dropped_and_an_excluded_collection_untouched(self, scene, out):
        excluded_before = (await qdrant_snapshot(scene.qdrant))[SCENE_EXCLUDED]
        await _backup(scene, out)
        async with _rig(scene, out) as rig:
            await rig.apply()

        snapshot = await qdrant_snapshot(scene.qdrant)
        assert SCENE_UNROOTED not in snapshot
        assert snapshot[SCENE_EXCLUDED] == excluded_before


class TestReembedGraphs:
    @pytest.mark.asyncio
    async def test_every_non_null_vector_becomes_its_texts_cache_vector_and_the_null_stays_null(self, scene, out):
        null_edges = [edge.uuid for edge in scene.graph.edges if edge.vector is None]
        assert len(null_edges) == 1
        await _backup(scene, out)
        async with _rig(scene, out) as rig:
            await rig.apply()

        for record, text in (
            *((node, node.name) for node in scene.graph.nodes),
            *((edge, edge.fact) for edge in scene.graph.edges if edge.uuid not in null_edges),
        ):
            assert record.vector is not None
            assert pack_vector(record.vector) == pack_vector(rig.vector(ContainerFamily.GRAPH, text)), record.uuid
        assert [edge.uuid for edge in scene.graph.edges if edge.vector is None] == null_edges

    @pytest.mark.asyncio
    async def test_each_property_is_one_unwind_batch_with_the_server_timeout_and_a_directed_edge_pattern(
        self, scene, out,
    ):
        await _backup(scene, out)
        async with _rig(scene, out) as rig:
            await rig.apply()

        writes = scene.graph.writes
        assert (ENTITY_NAME.write, RELATES_TO_FACT.write) == (NODE_WRITE, EDGE_WRITE)
        assert sorted((call.cypher, len(_rows(call))) for call in writes) == sorted([(NODE_WRITE, 2), (EDGE_WRITE, 3)])
        assert {(call.method, call.server_timeout_ms) for call in writes} == {('query', SERVER_TIMEOUT_MS)}


class TestReembedReport:
    @pytest.mark.asyncio
    async def test_the_report_counts_written_records_per_container(self, scene, out):
        await _backup(scene, out)
        async with _rig(scene, out) as rig:
            report = await rig.apply()

        written = {(row.container, row.vector_property): row.records for row in report.rows}
        assert {key: written.get(key) for key in (
            (SCENE_MEM0, None), (SCENE_CURATOR, None),
            (SCENE_GRAPH, ENTITY_NAME.name), (SCENE_GRAPH, RELATES_TO_FACT.name),
        )} == {
            (SCENE_MEM0, None): 2, (SCENE_CURATOR, None): 2,
            (SCENE_GRAPH, ENTITY_NAME.name): 2, (SCENE_GRAPH, RELATES_TO_FACT.name): 3,
        }
        assert report.mode is ApplyMode.REEMBED
        assert report.dropped == (SCENE_UNROOTED,)
        assert report.embedded == 0
        assert report.render_text().splitlines()[0] == scene.registry.header()


class TestReembedRefusals:
    @pytest.mark.asyncio
    async def test_a_backup_whose_complete_marker_is_gone_is_refused(self, scene, out):
        await _backup(scene, out)
        before = await qdrant_snapshot(scene.qdrant)
        async with _rig(scene, out) as rig:
            with contextlib.closing(sqlite3.connect(out)) as conn, conn:
                conn.execute('UPDATE manifest SET complete = 0')
            with pytest.raises(BackupIncomplete):
                await rig.apply()

        assert await _nothing_written(scene, before)

    @pytest.mark.asyncio
    async def test_a_live_in_scope_or_unrooted_container_absent_from_the_backup_is_refused_naming_it(
        self, scene, out,
    ):
        await _backup(scene, out)
        late_mem0, late_ghost = f'{SCENE_PREFIX}_late', 'task_curator_late_ghost'
        for name in (late_mem0, late_ghost):
            await scene.qdrant.create_collection(name, vectors_config=VectorParams(size=SCENE_WIDTH, distance=Distance.COSINE))
            await scene.qdrant.upsert(name, points=[PointStruct(id=1, vector=[0.5] * SCENE_WIDTH, payload={'data': 'x'})])
        before = await qdrant_snapshot(scene.qdrant)
        async with _rig(scene, out) as rig:
            with pytest.raises(BackupDoesNotCover) as refused:
                await rig.apply()

        assert set(refused.value.missing) == {
            (ContainerFamily.QDRANT_MEM0, late_mem0), (ContainerFamily.QDRANT_CURATOR, late_ghost),
        }
        assert late_mem0 in str(refused.value) and late_ghost in str(refused.value)
        assert await _nothing_written(scene, before)

    @pytest.mark.asyncio
    async def test_an_unrooted_curator_whose_project_was_registered_since_the_backup_is_refused(self, scene, out):
        await _backup(scene, out)
        ghost = project_root(scene.alpha.parent, 'ghost')
        registered = dataclasses.replace(scene, registry=resolved_registry(scene.alpha, ghost))
        before = await qdrant_snapshot(scene.qdrant)
        async with _rig(registered, out) as rig:
            with pytest.raises(BackupRoleDrift) as refused:
                await rig.apply()

        assert refused.value.drifts == (
            RoleDrift(SCENE_UNROOTED, backed_up=BackupRole.UNROOTED_CURATOR, live=BackupRole.CURATOR),
        )
        message = str(refused.value)
        assert SCENE_UNROOTED in message
        assert f'backed up as {BackupRole.UNROOTED_CURATOR}' in message and f'live as {BackupRole.CURATOR}' in message
        assert await _nothing_written(scene, before)

    @pytest.mark.asyncio
    async def test_a_rooted_curator_whose_project_left_the_registry_since_the_backup_is_refused(self, scene, out):
        await _backup(scene, out)
        unrooted = dataclasses.replace(scene, registry=resolved_registry(project_root(scene.alpha.parent, 'beta')))
        before = await qdrant_snapshot(scene.qdrant)
        async with _rig(unrooted, out) as rig:
            with pytest.raises(BackupRoleDrift) as refused:
                await rig.apply()

        assert refused.value.drifts == (
            RoleDrift(SCENE_CURATOR, backed_up=BackupRole.CURATOR, live=BackupRole.UNROOTED_CURATOR),
        )
        assert await _nothing_written(scene, before)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('model', 'dims'), [('another-model', W2), (TARGET_MODEL, W2 + 2)])
    async def test_a_source_identity_other_than_the_target_is_refused(self, scene, out, model, dims):
        await _backup(scene, out)
        before = await qdrant_snapshot(scene.qdrant)
        async with _rig(scene, out, target_model=model, target_dims=dims) as rig:
            with pytest.raises(SourceIdentityMismatch) as refused:
                await rig.apply()

        assert (refused.value.source, refused.value.target) == ((TARGET_MODEL, W2), (model, dims))
        assert await _nothing_written(scene, before)

    @pytest.mark.asyncio
    async def test_textless_records_with_no_source_vector_are_refused_listing_them(self, tmp_path, mock_config, out):
        scene = await backup_scene(tmp_path / 'roots', mock_config)
        await _backup(scene, out)
        before = await qdrant_snapshot(scene.qdrant)
        textless_node = next(node.uuid for node in scene.graph.nodes if node.name is None)
        textless_point = next(
            point_id for point_id, point in (await _live_points(scene.qdrant, SCENE_MEM0)).items()
            if mem0_payload_text(point.payload) is None
        )
        async with _rig(scene, out) as rig:
            with pytest.raises(UnresolvableRecords) as refused:
                await rig.apply()

        assert {
            (record.family, record.container, record.vector_property, record.record_id)
            for record in refused.value.records
        } == {
            (ContainerFamily.QDRANT_MEM0, SCENE_MEM0, None, textless_point),
            (ContainerFamily.GRAPH, SCENE_GRAPH, ENTITY_NAME.name, textless_node),
        }
        assert textless_node in str(refused.value) and SCENE_MEM0 in str(refused.value)
        assert await _nothing_written(scene, before)

    @pytest.mark.asyncio
    async def test_a_task_id_under_two_tags_with_different_texts_is_refused(self, tmp_path, mock_config, out):
        scene = await backup_scene(
            tmp_path / 'roots', mock_config, textless=False, feature_tasks=[TaskSeed('Rename the parser')],
        )
        assert scene.task_ids['feature'][0] == scene.task_ids['master'][0]
        await _backup(scene, out)
        before = await qdrant_snapshot(scene.qdrant)
        async with _rig(scene, out) as rig:
            with pytest.raises(CuratorTaskIdAmbiguous) as refused:
                await rig.apply()

        assert (refused.value.collection, refused.value.task_ids) == (SCENE_CURATOR, (scene.task_ids['feature'][0],))
        assert await _nothing_written(scene, before)


class TestReembedResolution:
    @pytest.mark.asyncio
    async def test_a_full_cache_needs_no_embedder_request(self, scene, out):
        await _backup(scene, out)
        async with _rig(scene, out) as rig:
            await rig.apply()

        assert rig.server.requests == []

    @pytest.mark.asyncio
    async def test_each_written_records_vector_is_fetched_from_the_source_once(self, scene, out):
        await _backup(scene, out)
        async with _rig(scene, out) as rig:
            counting = _CountingLookups(CacheSource(rig.cache))
            report = await rig.apply(counting)

        assert sum(row.records for row in report.rows) == len(counting.fetched) == 9
        assert set(counting.fetched.values()) == {1}

    @pytest.mark.asyncio
    async def test_a_cache_miss_is_embedded_once_through_the_spec_after_one_validation(self, scene, out):
        missing = next(edge.fact for edge in scene.graph.edges if edge.vector is not None and '\n' in edge.fact)
        await _backup(scene, out)
        async with _rig(scene, out, uncached=frozenset({(ContainerFamily.GRAPH, missing)})) as rig:
            report = await rig.apply()

        requests = rig.server.requests
        assert [request['path'].rsplit('/', 1)[-1] for request in requests] == ['models', 'embeddings', 'embeddings']
        assert requests[-1]['json_body']['input'] == [missing]
        assert sum(missing in request['json_body']['input'] for request in requests[1:]) == 1
        [edge] = [edge for edge in scene.graph.edges if edge.fact == missing]
        assert edge.vector is not None
        assert pack_vector(edge.vector) == pack_vector([0.01] * W2)
        assert report.embedded == 1

    @pytest.mark.asyncio
    async def test_a_source_vector_of_another_width_is_refused_before_its_batch_reaches_the_graph(self, scene, out):
        node = scene.graph.nodes[0].uuid
        await _backup(scene, out)
        async with _rig(scene, out) as rig:
            with pytest.raises(EmbedderWidthMismatch) as refused:
                await rig.apply(_OneShortVector(CacheSource(rig.cache), node))

        assert (refused.value.family, refused.value.container, refused.value.configured, refused.value.live) == (
            ContainerFamily.GRAPH, SCENE_GRAPH, W2, W2 - 1,
        )
        assert not any(row['uuid'] == node for call in scene.graph.writes for row in _rows(call))

    @pytest.mark.asyncio
    async def test_a_short_graph_write_is_refused_naming_the_graph_property_and_counts(self, scene, out):
        await _backup(scene, out)
        scene.graph.short_write = True
        async with _rig(scene, out) as rig:
            with pytest.raises(GraphWriteShort) as refused:
                await rig.apply()

        failed = refused.value
        assert (failed.graph, failed.vector_property, failed.expected, failed.matched) == (
            SCENE_GRAPH, ENTITY_NAME.name, 2, 1,
        )
        assert SCENE_GRAPH in str(failed) and ENTITY_NAME.name in str(failed)


# --- RESTORE: the target is the embedder the backup was taken with ---------------------------------


async def _forward(scene: BackupScene, out: Path) -> None:
    """Back the scene up, then re-embed it at (TARGET_MODEL, W2) from a cache of every text."""
    await _backup(scene, out)
    async with _rig(scene, out) as rig:
        await rig.apply()


async def _restore(scene: BackupScene, out: Path, base_url: str) -> ApplyReport:
    spec = EmbedderSpec(model=SCENE_MODEL, base_url=base_url, dims=SCENE_WIDTH)
    with BackupStore.open_existing(out) as backup:
        async with SpecClient(spec, api_key=API_KEY, sleep=RecordingSleep(), attempts=1) as client:
            return await run_apply(
                scene.config, scene.registry, scene.stores,
                target=spec, backup=backup, source=BackupSource(backup), client=client,
            )


def _backed_up_vectors(out: Path, prop: str) -> dict[str, bytes]:
    with BackupStore.open_existing(out) as backup:
        return {
            record.uuid: pack_vector(record.vector)
            for chunk in backup.iter_graph_records(SCENE_GRAPH, prop) for record in chunk
        }


def _packed(vector: Sequence[float] | None) -> bytes | None:
    return None if vector is None else pack_vector(vector)


class TestApplyMode:
    def test_the_mode_is_restore_exactly_when_the_target_is_the_backups_embedder(self):
        identity = BackupIdentity(SCENE_MODEL, SCENE_WIDTH)

        def spec(model: str, dims: int) -> EmbedderSpec:
            return EmbedderSpec(model=model, base_url='http://127.0.0.1:9/v1', dims=dims)

        assert apply_mode(identity, spec(SCENE_MODEL, SCENE_WIDTH)) is ApplyMode.RESTORE
        assert apply_mode(identity, spec(TARGET_MODEL, SCENE_WIDTH)) is ApplyMode.REEMBED
        assert apply_mode(identity, spec(SCENE_MODEL, W2)) is ApplyMode.REEMBED


class TestRestoreQdrant:
    @pytest.mark.asyncio
    async def test_every_backup_collection_comes_back_at_the_backup_width_verbatim(self, scene, out):
        await _forward(scene, out)
        report = await _restore(scene, out, closed_port_url())

        for collection in (SCENE_MEM0, SCENE_CURATOR, SCENE_UNROOTED):
            backed_up = _backed_up_points(out, collection)
            live = await _live_points(scene.qdrant, collection)
            assert set(live) == set(backed_up), collection
            for point_id, point in live.items():
                assert point.payload == backed_up[point_id].payload
                assert point.vector == pytest.approx(list(backed_up[point_id].vector), abs=QDRANT_TOLERANCE)
            vectors = (await scene.qdrant.get_collection(collection)).config.params.vectors
            assert isinstance(vectors, VectorParams)
            assert (vectors.size, vectors.distance) == (SCENE_WIDTH, Distance.COSINE)
        assert TaskCurator._point_id(SCENE_PROJECT, SCENE_STALE_TASK_ID) in await _live_points(scene.qdrant, SCENE_CURATOR)
        assert report.mode is ApplyMode.RESTORE
        assert report.dropped == ()

    @pytest.mark.asyncio
    async def test_restore_reads_no_live_scope_and_leaves_an_unbacked_collection_alone(self, scene, out):
        await _forward(scene, out)
        late = f'{SCENE_PREFIX}_late'
        await scene.qdrant.create_collection(late, vectors_config=VectorParams(size=W2, distance=Distance.COSINE))
        await scene.qdrant.upsert(late, points=[PointStruct(id=1, vector=_unit(1), payload={'data': 'late'})])
        late_before = (await qdrant_snapshot(scene.qdrant))[late]

        await _restore(scene, out, closed_port_url())

        assert (await qdrant_snapshot(scene.qdrant))[late] == late_before


class TestRestoreGraphs:
    @pytest.mark.asyncio
    async def test_every_graph_vector_returns_to_the_backups_and_the_null_stays_null(self, scene, out):
        null_edges = [edge.uuid for edge in scene.graph.edges if edge.vector is None]
        await _forward(scene, out)

        await _restore(scene, out, closed_port_url())

        assert {node.uuid: _packed(node.vector) for node in scene.graph.nodes} == _backed_up_vectors(out, ENTITY_NAME.name)
        assert {
            edge.uuid: _packed(edge.vector) for edge in scene.graph.edges if edge.uuid not in null_edges
        } == _backed_up_vectors(out, RELATES_TO_FACT.name)
        assert [edge.uuid for edge in scene.graph.edges if edge.vector is None] == null_edges

    @pytest.mark.asyncio
    async def test_a_textless_node_is_restored_from_its_backed_up_vector(self, tmp_path, mock_config, out):
        scene = await backup_scene(tmp_path / 'roots', mock_config)
        textless = next(node for node in scene.graph.nodes if node.name is None)
        await _backup(scene, out)

        await _restore(scene, out, closed_port_url())

        written = {row['uuid']: row['v'] for call in scene.graph.writes for row in _rows(call)}
        assert textless.vector is not None
        assert pack_vector(written[textless.uuid]) == pack_vector(textless.vector)


class TestRestoreSpec:
    @pytest.mark.asyncio
    async def test_a_complete_backup_restores_with_no_embedder_request(self, scene, out):
        await _forward(scene, out)
        with mock_openai_server() as server:
            report = await _restore(scene, out, server.base_url)

        assert server.requests == []
        assert report.embedded == 0

    @pytest.mark.asyncio
    async def test_a_text_changed_since_the_backup_is_embedded_through_the_spec_after_one_validation(
        self, scene, out,
    ):
        changed = 'a fact rewritten after the backup'
        await _forward(scene, out)
        edge = next(edge for edge in scene.graph.edges if edge.vector is not None)
        scene.graph.replace_edge(edge.uuid, fact=changed)
        with mock_openai_server() as server:
            server.served_models = [SCENE_MODEL]
            server.embedding_len = SCENE_WIDTH
            report = await _restore(scene, out, server.base_url)

        requests = server.requests
        assert [request['path'].rsplit('/', 1)[-1] for request in requests] == ['models', 'embeddings', 'embeddings']
        assert requests[-1]['json_body']['input'] == [changed]
        live = {edge.uuid: _packed(edge.vector) for edge in scene.graph.edges if edge.vector is not None}
        assert live.pop(edge.uuid) == pack_vector([0.01] * SCENE_WIDTH)
        backed_up = _backed_up_vectors(out, RELATES_TO_FACT.name)
        assert live == {uuid: vector for uuid, vector in backed_up.items() if uuid != edge.uuid}
        assert {node.uuid: _packed(node.vector) for node in scene.graph.nodes} == _backed_up_vectors(out, ENTITY_NAME.name)
        assert report.embedded == 1

    @pytest.mark.asyncio
    async def test_a_changed_text_with_no_embedder_reachable_is_refused_before_any_store_write(self, scene, out):
        await _forward(scene, out)
        edge = next(edge for edge in scene.graph.edges if edge.vector is not None)
        scene.graph.replace_edge(edge.uuid, fact='a fact rewritten after the backup')
        before = await qdrant_snapshot(scene.qdrant)
        writes_before = len(scene.graph.writes)

        with pytest.raises((SpecRefused, SpecEmbedError)):
            await _restore(scene, out, closed_port_url())

        assert len(scene.graph.writes) == writes_before
        assert await qdrant_snapshot(scene.qdrant) == before


# --- RE-EMBED from an older backup's vectors: delta's post-P6 rollback (PRD I4) -------------------

SPEC_VECTOR = [0.01] * SCENE_WIDTH
"""The mock endpoint's embedding of every text at SCENE_WIDTH."""


def _normalised(vector: Sequence[float]) -> list[float]:
    norm = math.sqrt(sum(component * component for component in vector))
    return [component / norm for component in vector]


async def _give_each_point_its_own_vector(qdrant: AsyncQdrantClient, collection: str, *, first_seed: int) -> None:
    """The scene seeds parallel vectors, which a Cosine collection stores identically to the SPEC's
    constant embedding; a distinct unit vector per point tells an older backup's vector from the SPEC's."""
    points = sorted((await _live_points(qdrant, collection)).items(), key=lambda item: str(item[0]))
    await qdrant.upsert(collection, points=[
        PointStruct(id=point_id, vector=_normalised([1.0, float(seed + 2), 0.5 * seed, -0.25]), payload=point.payload)
        for seed, (point_id, point) in enumerate(points, start=first_seed)
    ])


@dataclass(frozen=True)
class Rollback:
    """The scene backed up to B, re-embedded forward, changed, backed up again to B', and re-embedded
    back at the scene's embedder from B' with B as the vector source."""

    scene: BackupScene
    older: Path
    fresh: Path
    report: ApplyReport
    requests: list[dict[str, Any]]
    changed_point: int | str
    changed_text: str
    changed_edge: str
    changed_fact: str
    added_point: str
    added_text: str
    null_edges: tuple[str, ...]


@pytest_asyncio.fixture
async def rollback(scene: BackupScene, out: Path) -> Rollback:
    await _give_each_point_its_own_vector(scene.qdrant, SCENE_MEM0, first_seed=0)
    await _give_each_point_its_own_vector(scene.qdrant, SCENE_CURATOR, first_seed=10)
    null_edges = tuple(edge.uuid for edge in scene.graph.edges if edge.vector is None)
    await _forward(scene, out)

    changed_point = min(_backed_up_points(out, SCENE_MEM0), key=str)
    changed_payload = {'data': 'one rewritten after the cutover'}
    await scene.qdrant.set_payload(SCENE_MEM0, payload=changed_payload, points=[changed_point])
    edge = next(edge for edge in scene.graph.edges if edge.vector is not None)
    changed_fact = 'a fact rewritten after the cutover'
    scene.graph.replace_edge(edge.uuid, fact=changed_fact)
    created = await write_task_store(scene.alpha, {'master': [TaskSeed('Write the docs', 'after the cutover')]})
    [added_id] = created['master']
    [added_task] = [task for task in await stored_tasks(scene.alpha) if str(task['id']) == added_id]

    fresh = out.parent / 'b-prime.sqlite'
    cut_over = scene.config.model_copy(deep=True)
    cut_over.embedder.model = TARGET_MODEL
    cut_over.embedder.dimensions = W2
    await run_backup(cut_over, scene.registry, scene.stores, out=fresh)

    changed_text = mem0_payload_text(changed_payload)
    added_text = curator_text(added_task)
    assert changed_text is not None and added_text is not None
    with mock_openai_server() as server:
        server.served_models = [SCENE_MODEL]
        server.embedding_len = SCENE_WIDTH
        spec = EmbedderSpec(model=SCENE_MODEL, base_url=server.base_url, dims=SCENE_WIDTH)
        with BackupStore.open_existing(out) as older, BackupStore.open_existing(fresh) as backup:
            async with SpecClient(spec, api_key=API_KEY, sleep=RecordingSleep()) as client:
                report = await run_apply(
                    scene.config, scene.registry, scene.stores,
                    target=spec, backup=backup, source=BackupSource(older), client=client,
                )
        requests = server.requests
    return Rollback(
        scene, out, fresh, report, requests,
        changed_point, changed_text, edge.uuid, changed_fact,
        TaskCurator._point_id(SCENE_PROJECT, added_id), added_text, null_edges,
    )


@pytest.mark.defect('review:6803:caa6f4d142c0')
class TestReembedFromAnOlderBackup:
    @pytest.mark.asyncio
    async def test_it_is_a_reembed_that_embeds_only_the_three_changed_texts_after_one_validation(self, rollback):
        paths = [request['path'].rsplit('/', 1)[-1] for request in rollback.requests]
        inputs = [text for request in rollback.requests[2:] for text in request['json_body']['input']]

        assert rollback.report.mode is ApplyMode.REEMBED
        assert paths[:2] == ['models', 'embeddings'], 'one validation: the model list, then its probe embedding'
        assert set(paths[2:]) == {'embeddings'}
        assert sorted(inputs) == sorted([rollback.changed_text, rollback.added_text, rollback.changed_fact])
        assert rollback.report.embedded == 3

    @pytest.mark.asyncio
    async def test_mem0_holds_the_fresh_backups_records_with_the_older_backups_vectors_where_texts_are_unchanged(
        self, rollback,
    ):
        qdrant = rollback.scene.qdrant
        fresh = _backed_up_points(rollback.fresh, SCENE_MEM0)
        older = _backed_up_points(rollback.older, SCENE_MEM0)
        live = await _live_points(qdrant, SCENE_MEM0)
        changed = rollback.changed_point

        vectors = (await qdrant.get_collection(SCENE_MEM0)).config.params.vectors
        assert isinstance(vectors, VectorParams) and vectors.size == SCENE_WIDTH
        assert set(live) == set(fresh)
        assert {point_id: point.payload for point_id, point in live.items()} == {
            point_id: point.payload for point_id, point in fresh.items()
        }
        assert mem0_payload_text(live[changed].payload) == rollback.changed_text
        for point_id, point in live.items():
            if point_id != changed:
                assert point.vector == pytest.approx(list(older[point_id].vector), abs=QDRANT_TOLERANCE), point_id
        assert live[changed].vector == pytest.approx(_normalised(SPEC_VECTOR), abs=QDRANT_TOLERANCE)
        assert list(older[changed].vector) != pytest.approx(_normalised(SPEC_VECTOR), abs=QDRANT_TOLERANCE)

    @pytest.mark.asyncio
    async def test_the_rooted_curator_has_a_point_per_titled_task_with_the_older_vectors_for_unchanged_tasks(
        self, rollback,
    ):
        titled = {
            TaskCurator._point_id(SCENE_PROJECT, str(task['id']))
            for task in await stored_tasks(rollback.scene.alpha)
            if curator_text(task) is not None
        }
        older = _backed_up_points(rollback.older, SCENE_CURATOR)
        live = await _live_points(rollback.scene.qdrant, SCENE_CURATOR)

        assert set(live) == titled
        assert rollback.added_point in live and rollback.added_point not in older
        for point_id, point in live.items():
            if point_id != rollback.added_point:
                assert point.vector == pytest.approx(list(older[point_id].vector), abs=QDRANT_TOLERANCE), point_id
        assert live[rollback.added_point].vector == pytest.approx(_normalised(SPEC_VECTOR), abs=QDRANT_TOLERANCE)

    @pytest.mark.asyncio
    async def test_graph_vectors_return_to_the_older_backups_but_the_changed_edge_takes_the_specs(self, rollback):
        graph = rollback.scene.graph
        older_facts = _backed_up_vectors(rollback.older, RELATES_TO_FACT.name)
        live_facts = {edge.uuid: _packed(edge.vector) for edge in graph.edges if edge.uuid not in rollback.null_edges}

        assert {node.uuid: _packed(node.vector) for node in graph.nodes} == _backed_up_vectors(
            rollback.older, ENTITY_NAME.name,
        )
        assert live_facts.pop(rollback.changed_edge) == pack_vector(SPEC_VECTOR)
        assert live_facts == {uuid: vector for uuid, vector in older_facts.items() if uuid != rollback.changed_edge}
        assert tuple(edge.uuid for edge in graph.edges if edge.vector is None) == rollback.null_edges

    @pytest.mark.asyncio
    async def test_the_unrooted_curator_the_forward_pass_dropped_stays_absent(self, rollback):
        live = {collection.name for collection in (await rollback.scene.qdrant.get_collections()).collections}

        assert SCENE_UNROOTED not in live
        assert rollback.report.dropped == ()
