"""The re-embed backup: a record-keyed, complete restore point in one SQLite file (task 6803)."""

from __future__ import annotations

import dataclasses
import hashlib
import shutil
import uuid
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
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
    GraphNode,
    backup_scene,
    collection_config,
    stored_tasks,
)
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import (
    Distance,
    IntegerIndexParams,
    IntegerIndexType,
    PayloadIndexInfo,
    PayloadSchemaType,
    PointStruct,
    VectorParams,
)

from fused_memory.backends.graphiti_client import IncompleteEnumerationError
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.width import ContainerFamily, EmbedderWidthMismatch
from fused_memory.maintenance.reembed.backup import (
    BackupReport,
    BackupShort,
    CoverageGap,
    GapKind,
    run_backup,
    verify_backup_covers,
)
from fused_memory.maintenance.reembed.backup_store import (
    BackupContainer,
    BackupExists,
    BackupGraphRecord,
    BackupIdentity,
    BackupIncomplete,
    BackupPoint,
    BackupRole,
    BackupStore,
    BackupWriter,
    NotABackup,
    partial_path_for,
)
from fused_memory.maintenance.reembed.cache import EmbeddingCache, pack_vector
from fused_memory.maintenance.reembed.census import Census, run_census
from fused_memory.maintenance.reembed.derivation import (
    curator_text,
    graph_record_text,
    mem0_payload_text,
)
from fused_memory.maintenance.reembed.graph_vectors import (
    ENTITY_NAME,
    GRAPH_VECTOR_PROPERTIES,
    RELATES_TO_FACT,
    SERVER_TIMEOUT_MS,
    GraphPaging,
)
from fused_memory.middleware.task_curator import TaskCurator

pytestmark = pytest.mark.medium

W = 4
IDENTITY = BackupIdentity(model='source-model', dims=W)
REGISTRY_STATUS = {'source': 'test registry', 'root_count': 1, 'primary_root': '/p'}
MEM0 = '_test_reembed_backup_alpha'
CURATOR = 'task_curator_alpha'
UNROOTED = 'task_curator_gone'
GRAPH = '_test_reembed_backup_graph'
SHA_A = 'a' * 64
SHA_B = 'b' * 64


PAYLOAD_SCHEMA = {
    'user_id': PayloadIndexInfo(data_type=PayloadSchemaType.KEYWORD, points=0),
    'n': PayloadIndexInfo(
        data_type=PayloadSchemaType.INTEGER,
        params=IntegerIndexParams(type=IntegerIndexType.INTEGER, lookup=True, range=False),
        points=3,
    ),
}


def _containers() -> tuple[BackupContainer, ...]:
    config = collection_config(W)
    return (
        BackupContainer(BackupRole.MEM0, MEM0, config=config, payload_schema=PAYLOAD_SCHEMA),
        BackupContainer(
            BackupRole.CURATOR, CURATOR, project_id='alpha', project_root='/roots/alpha', config=config,
        ),
        BackupContainer(BackupRole.UNROOTED_CURATOR, UNROOTED, project_id='gone', config=config),
        BackupContainer(BackupRole.GRAPH, GRAPH),
    )


def _vector(seed: int, width: int = W) -> list[float]:
    return [0.1 * (seed + 1) + 0.01 * component for component in range(width)]


def _writer(path: Path) -> BackupWriter:
    writer = BackupWriter.create(path, identity=IDENTITY, registry_status=REGISTRY_STATUS)
    for container in _containers():
        writer.add_container(container)
    return writer


def _complete_backup(path: Path, *, points=(), records=()) -> Path:
    with _writer(path) as writer:
        writer.write_points(MEM0, list(points))
        writer.write_graph_records(GRAPH, 'name_embedding', list(records))
        writer.mark_complete()
    return path


class TestBackupStore:
    def test_create_refuses_an_existing_path_naming_it(self, tmp_path):
        out = tmp_path / 'b.sqlite'
        out.write_text('an earlier backup')

        with pytest.raises(BackupExists) as refused:
            BackupWriter.create(out, identity=IDENTITY, registry_status=REGISTRY_STATUS)

        assert str(out) in str(refused.value)
        assert not partial_path_for(out).exists()

    def test_create_refuses_a_leftover_partial_naming_it(self, tmp_path):
        out = tmp_path / 'b.sqlite'
        partial_path_for(out).write_text('a crashed run')

        with pytest.raises(BackupExists) as refused:
            BackupWriter.create(out, identity=IDENTITY, registry_status=REGISTRY_STATUS)

        assert str(partial_path_for(out)) in str(refused.value)

    def test_nothing_exists_at_the_path_until_mark_complete_renames_the_partial(self, tmp_path):
        out = tmp_path / 'b.sqlite'

        with _writer(out) as writer:
            writer.write_points(MEM0, [BackupPoint(1, {'data': 'one'}, _vector(1), SHA_A)])
            assert partial_path_for(out).is_file()
            assert not out.exists()
            writer.mark_complete()

        assert out.is_file()
        assert not partial_path_for(out).exists()
        assert sorted(path.name for path in tmp_path.iterdir()) == ['b.sqlite']

    def test_an_unfinished_writer_leaves_no_file_behind(self, tmp_path):
        out = tmp_path / 'b.sqlite'

        with pytest.raises(RuntimeError, match='store read failed'), _writer(out) as writer:
            writer.write_points(MEM0, [BackupPoint(1, {}, _vector(1), None)])
            raise RuntimeError('store read failed')

        assert list(tmp_path.iterdir()) == []

    def test_identity_and_registry_status_round_trip(self, tmp_path):
        with BackupStore.open_existing(_complete_backup(tmp_path / 'b.sqlite')) as backup:
            assert backup.identity == IDENTITY
            assert backup.registry_status == REGISTRY_STATUS

    def test_containers_round_trip_with_their_role_config_and_payload_schema(self, tmp_path):
        with BackupStore.open_existing(_complete_backup(tmp_path / 'b.sqlite')) as backup:
            containers = {container.name: container for container in backup.containers()}

        assert containers == {container.name: container for container in _containers()}
        assert containers[MEM0].payload_schema == PAYLOAD_SCHEMA
        assert containers[CURATOR].family is ContainerFamily.QDRANT_CURATOR
        assert containers[UNROOTED].family is ContainerFamily.QDRANT_CURATOR
        assert containers[GRAPH].family is ContainerFamily.GRAPH

    def test_points_keep_their_id_type_payload_and_float32_vector(self, tmp_path):
        uuid_id = str(uuid.UUID(int=7))
        written = [
            BackupPoint(3, {'data': 'three', 'n': 3, 'nested': {'k': [1, 2]}}, _vector(3), SHA_A),
            BackupPoint(uuid_id, {'data': 'uuid point'}, _vector(7), None),
        ]

        with BackupStore.open_existing(_complete_backup(tmp_path / 'b.sqlite', points=written)) as backup:
            read = [point for chunk in backup.iter_points(MEM0) for point in chunk]

        by_id = {point.id: point for point in read}
        assert set(by_id) == {3, uuid_id}
        assert isinstance(by_id[3].id, int) and isinstance(by_id[uuid_id].id, str)
        for original in written:
            point = by_id[original.id]
            assert point.payload == original.payload
            assert point.text_sha256 == original.text_sha256
            assert pack_vector(point.vector) == pack_vector(original.vector)

    def test_graph_records_round_trip_with_or_without_a_text_hash(self, tmp_path):
        written = [
            BackupGraphRecord('n0001', _vector(1), SHA_A),
            BackupGraphRecord('n0002', _vector(2), None),
        ]

        with BackupStore.open_existing(_complete_backup(tmp_path / 'b.sqlite', records=written)) as backup:
            read = [record for chunk in backup.iter_graph_records(GRAPH, 'name_embedding') for record in chunk]
            other_property = [
                record for chunk in backup.iter_graph_records(GRAPH, 'fact_embedding') for record in chunk
            ]

        assert [(record.uuid, record.text_sha256) for record in read] == [('n0001', SHA_A), ('n0002', None)]
        assert [pack_vector(record.vector) for record in read] == [pack_vector(record.vector) for record in written]
        assert other_property == []

    def test_a_point_vector_of_another_width_is_refused_naming_its_collection(self, tmp_path):
        with _writer(tmp_path / 'b.sqlite') as writer, pytest.raises(EmbedderWidthMismatch) as refused:
            writer.write_points(MEM0, [BackupPoint(1, {}, _vector(1, W + 1), None)])

        assert (refused.value.family, refused.value.container, refused.value.live) == (
            ContainerFamily.QDRANT_MEM0, MEM0, W + 1,
        )

    def test_a_graph_vector_of_another_width_is_refused_naming_its_graph(self, tmp_path):
        with _writer(tmp_path / 'b.sqlite') as writer, pytest.raises(EmbedderWidthMismatch) as refused:
            writer.write_graph_records(GRAPH, 'fact_embedding', [BackupGraphRecord('e1', _vector(1, W - 1), None)])

        assert (refused.value.family, refused.value.container, refused.value.live) == (
            ContainerFamily.GRAPH, GRAPH, W - 1,
        )

    def test_open_existing_refuses_a_file_that_is_not_a_backup(self, tmp_path):
        text = tmp_path / 'notes.sqlite'
        text.write_text('not a database')
        cache_path = tmp_path / 'cache.sqlite'
        EmbeddingCache.open(cache_path, model='m', dims=W).close()

        for path in (text, cache_path, tmp_path / 'absent.sqlite'):
            with pytest.raises(NotABackup) as refused:
                BackupStore.open_existing(path)
            assert str(path) in str(refused.value)

    def test_open_existing_refuses_a_partial_file(self, tmp_path):
        out = tmp_path / 'b.sqlite'
        writer = _writer(out)
        try:
            with pytest.raises(BackupIncomplete) as refused:
                BackupStore.open_existing(partial_path_for(out))
        finally:
            writer.close()

        assert str(partial_path_for(out)) in str(refused.value)

    def test_open_existing_refuses_a_file_without_its_complete_marker(self, tmp_path):
        out = tmp_path / 'b.sqlite'
        copied = tmp_path / 'copied.sqlite'
        writer = _writer(out)
        try:
            writer.write_points(MEM0, [BackupPoint(1, {}, _vector(1), None)])
            shutil.copyfile(partial_path_for(out), copied)
        finally:
            writer.close()

        with pytest.raises(BackupIncomplete) as refused:
            BackupStore.open_existing(copied)

        assert str(copied) in str(refused.value)

    def test_reads_stream_in_chunks_and_counts_equal_what_was_written(self, tmp_path):
        points = [BackupPoint(index, {'data': f'p{index}'}, _vector(index), None) for index in range(5)]
        records = [BackupGraphRecord(f'n{index:04d}', _vector(index), SHA_B) for index in range(3)]

        with BackupStore.open_existing(
            _complete_backup(tmp_path / 'b.sqlite', points=points, records=records),
        ) as backup:
            point_chunks = [len(chunk) for chunk in backup.iter_points(MEM0, chunk_size=2)]
            record_chunks = [len(chunk) for chunk in backup.iter_graph_records(GRAPH, 'name_embedding', chunk_size=2)]
            counts = (
                backup.point_count(MEM0),
                backup.point_count(CURATOR),
                backup.graph_record_count(GRAPH, 'name_embedding'),
                backup.graph_record_count(GRAPH, 'fact_embedding'),
            )

        assert point_chunks == [2, 2, 1]
        assert record_chunks == [2, 1]
        assert counts == (5, 0, 3, 0)

    def test_points_by_id_finds_each_held_point_by_its_typed_id_and_no_other(self, tmp_path):
        uuid_id = str(uuid.UUID(int=11))
        written = [
            BackupPoint(1, {'data': 'one', 'n': 1, 'nested': {'k': [1, 2]}}, _vector(1), SHA_A),
            BackupPoint(2, {'data': 'two'}, _vector(2), SHA_B),
            BackupPoint(uuid_id, {'data': 'uuid point'}, _vector(11), None),
        ]

        with BackupStore.open_existing(_complete_backup(tmp_path / 'b.sqlite', points=written)) as backup:
            found = backup.points_by_id(MEM0, [1, uuid_id, 7, '2'])

        assert set(found) == {1, uuid_id}
        assert '2' not in found and 2 not in found
        for original in (written[0], written[2]):
            point = found[original.id]
            assert type(point.id) is type(original.id)
            assert point.id == original.id
            assert point.payload == original.payload
            assert point.text_sha256 == original.text_sha256
            assert pack_vector(point.vector) == pack_vector(original.vector)

    def test_points_by_id_reads_only_the_named_collection(self, tmp_path):
        out = tmp_path / 'b.sqlite'
        with _writer(out) as writer:
            writer.write_points(MEM0, [BackupPoint(1, {'data': 'mem0 one'}, _vector(1), SHA_A)])
            writer.write_points(CURATOR, [BackupPoint(1, {'task_id': '1'}, _vector(9), SHA_B)])
            writer.mark_complete()

        with BackupStore.open_existing(out) as backup:
            from_mem0 = backup.points_by_id(MEM0, [1])
            from_curator = backup.points_by_id(CURATOR, [1])
            from_unrooted = backup.points_by_id(UNROOTED, [1])

        assert (from_mem0[1].payload, from_mem0[1].text_sha256) == ({'data': 'mem0 one'}, SHA_A)
        assert pack_vector(from_mem0[1].vector) == pack_vector(_vector(1))
        assert (from_curator[1].payload, from_curator[1].text_sha256) == ({'task_id': '1'}, SHA_B)
        assert pack_vector(from_curator[1].vector) == pack_vector(_vector(9))
        assert from_unrooted == {}

    def test_points_by_id_answers_a_repeated_id_once(self, tmp_path):
        written = [BackupPoint(1, {'data': 'one'}, _vector(1), SHA_A)]

        with BackupStore.open_existing(_complete_backup(tmp_path / 'b.sqlite', points=written)) as backup:
            found = backup.points_by_id(MEM0, [1, 1, 1])

        assert list(found) == [1]

    def test_points_by_id_answers_a_request_of_any_length(self, tmp_path):
        written = [BackupPoint(index, {'data': f'p{index}'}, _vector(index), None) for index in range(1200)]

        with BackupStore.open_existing(_complete_backup(tmp_path / 'b.sqlite', points=written)) as backup:
            found = backup.points_by_id(MEM0, [point.id for point in written])

        assert set(found) == set(range(1200))
        assert all(pack_vector(found[point.id].vector) == pack_vector(point.vector) for point in written)

    def test_point_digests_answer_each_held_typed_id_of_the_named_collection_with_its_recorded_digest(self, tmp_path):
        uuid_id = str(uuid.UUID(int=11))
        out = tmp_path / 'b.sqlite'
        with _writer(out) as writer:
            writer.write_points(MEM0, [
                BackupPoint(1, {'data': 'one'}, _vector(1), SHA_A),
                BackupPoint(2, {'data': 'two'}, _vector(2), SHA_B),
                BackupPoint(uuid_id, {'user_id': 'u3'}, _vector(11), None),
            ])
            writer.write_points(CURATOR, [BackupPoint(1, {'task_id': '1'}, _vector(9), SHA_B)])
            writer.mark_complete()

        with BackupStore.open_existing(out) as backup:
            found = backup.point_digests(MEM0, [1, uuid_id, 7, '2', 1])
            from_curator = backup.point_digests(CURATOR, [1, 2])

        assert found == {1: SHA_A, uuid_id: None}
        assert {type(point_id) for point_id in found} == {int, str}
        assert from_curator == {1: SHA_B}

    def test_graph_digests_answer_each_held_uuid_of_the_named_property_with_its_recorded_digest(self, tmp_path):
        records = [BackupGraphRecord('n0001', _vector(1), SHA_A), BackupGraphRecord('n0002', _vector(2), None)]

        with BackupStore.open_existing(_complete_backup(tmp_path / 'b.sqlite', records=records)) as backup:
            found = backup.graph_digests(GRAPH, 'name_embedding', ['n0001', 'n0002', 'n0009'])
            other_property = backup.graph_digests(GRAPH, 'fact_embedding', ['n0001'])

        assert found == {'n0001': SHA_A, 'n0002': None}
        assert other_property == {}

    def test_digests_answer_a_request_of_any_length(self, tmp_path):
        points = [BackupPoint(index, {'data': f'p{index}'}, _vector(index), SHA_A) for index in range(1200)]
        records = [BackupGraphRecord(f'n{index:04d}', _vector(index), SHA_B) for index in range(1200)]

        with BackupStore.open_existing(
            _complete_backup(tmp_path / 'b.sqlite', points=points, records=records),
        ) as backup:
            point_digests = backup.point_digests(MEM0, [point.id for point in points])
            graph_digests = backup.graph_digests(GRAPH, 'name_embedding', [record.uuid for record in records])

        assert point_digests == dict.fromkeys(range(1200), SHA_A)
        assert graph_digests == {record.uuid: SHA_B for record in records}


# --- Taking a backup of the scene's stores -------------------------------------------------------


def _sha(text: str | None) -> str | None:
    return None if text is None else hashlib.sha256(text.encode('utf-8')).hexdigest()


async def _backup(scene: BackupScene, out: Path, **kwargs: Any) -> BackupReport:
    return await run_backup(scene.config, scene.registry, scene.stores, out=out, **kwargs)


async def _live_points(qdrant: AsyncQdrantClient, collection: str) -> dict[Any, Any]:
    points, offset = await qdrant.scroll(collection, limit=10_000, with_payload=True, with_vectors=True)
    assert offset is None
    return {point.id: point for point in points}


def _backed_up_points(backup: BackupStore, collection: str) -> dict[Any, BackupPoint]:
    return {point.id: point for chunk in backup.iter_points(collection) for point in chunk}


def _backed_up_records(backup: BackupStore, graph: str, prop: str) -> dict[str, BackupGraphRecord]:
    return {record.uuid: record for chunk in backup.iter_graph_records(graph, prop) for record in chunk}


def _no_backup_at(out: Path) -> bool:
    return not out.exists() and not partial_path_for(out).exists()


@pytest_asyncio.fixture
async def scene(tmp_path: Path, mock_config: FusedMemoryConfig) -> BackupScene:
    return await backup_scene(tmp_path / 'roots', mock_config)


@pytest.fixture
def out(tmp_path: Path) -> Path:
    return tmp_path / 'artifacts' / 'b.sqlite'


class TestRunBackup:
    @pytest.mark.asyncio
    async def test_every_point_of_the_mem0_rooted_and_unrooted_collections_is_backed_up(self, scene, out):
        await _backup(scene, out)

        with BackupStore.open_existing(out) as backup:
            for collection in (SCENE_MEM0, SCENE_CURATOR, SCENE_UNROOTED):
                live = await _live_points(scene.qdrant, collection)
                backed_up = _backed_up_points(backup, collection)
                assert set(backed_up) == set(live), collection
                for point_id, point in live.items():
                    assert backed_up[point_id].payload == point.payload
                    assert pack_vector(backed_up[point_id].vector) == pack_vector(point.vector)

    @pytest.mark.asyncio
    async def test_each_collection_keeps_its_config_payload_schema_and_role(self, scene, out):
        await _backup(scene, out)

        with BackupStore.open_existing(out) as backup:
            containers = {container.name: container for container in backup.containers()}
        assert backup.identity == BackupIdentity(SCENE_MODEL, SCENE_WIDTH)
        for collection, role in (
            (SCENE_MEM0, BackupRole.MEM0),
            (SCENE_CURATOR, BackupRole.CURATOR),
            (SCENE_UNROOTED, BackupRole.UNROOTED_CURATOR),
        ):
            info = await scene.qdrant.get_collection(collection)
            assert containers[collection].role is role
            assert containers[collection].config == info.config
            assert dict(containers[collection].payload_schema) == info.payload_schema
        assert (containers[SCENE_CURATOR].project_id, containers[SCENE_CURATOR].project_root) == (
            SCENE_PROJECT, str(scene.alpha),
        )
        assert containers[SCENE_GRAPH].role is BackupRole.GRAPH

    @pytest.mark.asyncio
    async def test_an_excluded_collection_is_not_backed_up(self, scene, out):
        await _backup(scene, out)

        with BackupStore.open_existing(out) as backup:
            names = {container.name for container in backup.containers()}
            excluded_points = backup.point_count(SCENE_EXCLUDED)

        assert names == {SCENE_MEM0, SCENE_CURATOR, SCENE_UNROOTED, SCENE_GRAPH}
        assert excluded_points == 0

    @pytest.mark.asyncio
    async def test_graph_records_cover_every_non_null_vector_with_its_text_hash(self, scene, out):
        await _backup(scene, out)

        with BackupStore.open_existing(out) as backup:
            names = _backed_up_records(backup, SCENE_GRAPH, ENTITY_NAME.name)
            facts = _backed_up_records(backup, SCENE_GRAPH, RELATES_TO_FACT.name)

        live_nodes = {node.uuid: node for node in scene.graph.nodes}
        live_edges = {edge.uuid: edge for edge in scene.graph.edges}
        assert set(names) == set(live_nodes)
        assert set(facts) == {uuid for uuid, edge in live_edges.items() if edge.vector is not None}
        assert len(facts) == len(live_edges) - 1
        for records, live, text_of in (
            (names, live_nodes, lambda record: record.name),
            (facts, live_edges, lambda record: record.fact),
        ):
            for record_uuid, record in records.items():
                original = live[record_uuid]
                assert record.text_sha256 == _sha(graph_record_text(text_of(original)))
                assert pack_vector(record.vector) == pack_vector(original.vector)
        assert [uuid for uuid, record in names.items() if record.text_sha256 is None] == [
            node.uuid for node in scene.graph.nodes if node.name is None
        ]

    @pytest.mark.asyncio
    async def test_mem0_points_carry_the_hash_of_their_payload_text(self, scene, out):
        await _backup(scene, out)

        with BackupStore.open_existing(out) as backup:
            backed_up = _backed_up_points(backup, SCENE_MEM0)

        hashes = {point_id: point.text_sha256 for point_id, point in backed_up.items()}
        assert hashes == {point_id: _sha(mem0_payload_text(point.payload)) for point_id, point in backed_up.items()}
        assert sum(digest is None for digest in hashes.values()) == 1

    @pytest.mark.asyncio
    async def test_curator_points_carry_their_task_text_hash_and_unrooted_points_none(self, scene, out):
        await _backup(scene, out)

        with BackupStore.open_existing(out) as backup:
            rooted = _backed_up_points(backup, SCENE_CURATOR)
            unrooted = _backed_up_points(backup, SCENE_UNROOTED)

        task_texts = {
            TaskCurator._point_id(SCENE_PROJECT, str(task['id'])): curator_text(task)
            for task in await stored_tasks(scene.alpha)
        }
        stale = TaskCurator._point_id(SCENE_PROJECT, SCENE_STALE_TASK_ID)
        assert {point_id: point.text_sha256 for point_id, point in rooted.items()} == {
            point_id: None if point_id == stale else _sha(task_texts[point_id]) for point_id in rooted
        }
        assert sum(point.text_sha256 is not None for point in rooted.values()) == 2
        assert {point.text_sha256 for point in unrooted.values()} == {None}

    @pytest.mark.asyncio
    async def test_an_empirical_short_graph_read_raises_and_leaves_no_file(self, tmp_path, mock_config, out):
        scene = await backup_scene(tmp_path / 'roots', mock_config, census_extra={'RELATES_TO': 1})

        with pytest.raises(IncompleteEnumerationError):
            await _backup(scene, out)

        assert _no_backup_at(out)

    @pytest.mark.asyncio
    async def test_a_structurally_incomplete_graph_read_raises_and_leaves_no_file(self, scene, out):
        with pytest.raises(IncompleteEnumerationError):
            await _backup(scene, out, paging=GraphPaging(page_size=1, max_pages=1))

        assert _no_backup_at(out)

    @pytest.mark.asyncio
    async def test_an_existing_out_is_refused_before_any_store_read(self, scene, out):
        out.parent.mkdir(parents=True)
        out.write_text('an earlier backup')
        await scene.qdrant.close()

        with pytest.raises(BackupExists):
            await _backup(scene, out)

        assert scene.graph.calls == []
        assert out.read_text() == 'an earlier backup'
        assert not partial_path_for(out).exists()

    @pytest.mark.asyncio
    async def test_a_stored_vector_of_another_width_is_refused_and_leaves_no_file(self, tmp_path, mock_config, out):
        odd = GraphNode('n9999', 'odd one', (1.0,) * (SCENE_WIDTH - 1))
        scene = await backup_scene(tmp_path / 'roots', mock_config, extra_nodes=[odd])

        with pytest.raises(EmbedderWidthMismatch) as refused:
            await _backup(scene, out)

        assert (refused.value.family, refused.value.container, refused.value.live) == (
            ContainerFamily.GRAPH, SCENE_GRAPH, SCENE_WIDTH - 1,
        )
        assert _no_backup_at(out)

    @pytest.mark.asyncio
    async def test_graph_reads_carry_the_server_timeout(self, scene, out):
        await _backup(scene, out)

        reads = scene.graph.reads
        assert any(' SKIP ' in call.cypher for call in reads)
        assert {call.server_timeout_ms for call in reads} == {SERVER_TIMEOUT_MS}
        assert scene.graph.writes == []

    @pytest.mark.asyncio
    async def test_the_report_counts_each_container_and_opens_with_the_registry_header(self, scene, out):
        report = await _backup(scene, out)

        with BackupStore.open_existing(out) as backup:
            expected = {
                **{(name, None): backup.point_count(name) for name in (SCENE_MEM0, SCENE_CURATOR, SCENE_UNROOTED)},
                **{
                    (SCENE_GRAPH, prop.name): backup.graph_record_count(SCENE_GRAPH, prop.name)
                    for prop in GRAPH_VECTOR_PROPERTIES
                },
            }
            registry_status = backup.registry_status

        assert {(row.container, row.vector_property): row.records for row in report.rows} == expected
        assert report.render_text().splitlines()[0] == scene.registry.header()
        assert registry_status == scene.registry.as_status()


# --- Verifying a backup covers a census ------------------------------------------------------------


async def _census(scene: BackupScene) -> Census:
    return await run_census(scene.config, scene.registry, scene.stores)


def _verify(out: Path, census: Census) -> None:
    with BackupStore.open_existing(out) as backup:
        verify_backup_covers(backup, census)


class TestVerifyBackupCovers:
    @pytest.mark.asyncio
    async def test_a_backup_covers_the_census_of_the_stores_it_was_taken_from(self, scene, out):
        await _backup(scene, out)

        _verify(out, await _census(scene))

    @pytest.mark.asyncio
    async def test_a_point_added_after_the_backup_is_a_count_gap_naming_both_counts(self, scene, out):
        await _backup(scene, out)
        await scene.qdrant.upsert(SCENE_MEM0, points=[
            PointStruct(id=100, vector=[0.5] * SCENE_WIDTH, payload={'data': 'late'}),
        ])

        with pytest.raises(BackupShort) as refused:
            _verify(out, await _census(scene))

        assert refused.value.gaps == (
            CoverageGap(GapKind.COUNT, ContainerFamily.QDRANT_MEM0, SCENE_MEM0, None, census=4, backup=3),
        )
        assert SCENE_MEM0 in str(refused.value)
        assert 'census 4' in str(refused.value) and 'backup 3' in str(refused.value)

    @pytest.mark.asyncio
    async def test_an_in_scope_container_absent_from_the_backup_is_a_gap(self, scene, out):
        await _backup(scene, out)
        late = f'{SCENE_PREFIX}_late'
        await scene.qdrant.create_collection(late, vectors_config=VectorParams(size=SCENE_WIDTH, distance=Distance.COSINE))
        await scene.qdrant.upsert(late, points=[PointStruct(id=1, vector=[0.5] * SCENE_WIDTH, payload={'data': 'x'})])

        with pytest.raises(BackupShort) as refused:
            _verify(out, await _census(scene))

        assert refused.value.gaps == (
            CoverageGap(GapKind.ABSENT, ContainerFamily.QDRANT_MEM0, late, None, census=1, backup=None),
        )
        assert late in str(refused.value)

    @pytest.mark.asyncio
    async def test_an_unrooted_curator_collection_absent_from_the_backup_is_a_gap(self, scene, out):
        await _backup(scene, out)
        late = 'task_curator_late_ghost'
        await scene.qdrant.create_collection(late, vectors_config=VectorParams(size=SCENE_WIDTH, distance=Distance.COSINE))
        await scene.qdrant.upsert(late, points=[PointStruct(id=1, vector=[0.5] * SCENE_WIDTH, payload={})])

        census = await _census(scene)
        assert late in census.scope.unrooted_curator
        with pytest.raises(BackupShort) as refused:
            _verify(out, census)

        assert refused.value.gaps == (
            CoverageGap(GapKind.ABSENT, ContainerFamily.QDRANT_CURATOR, late, None, census=None, backup=None),
        )

    @pytest.mark.asyncio
    async def test_a_census_width_other_than_the_backup_identity_is_a_gap(self, scene, out):
        await _backup(scene, out)
        census = await _census(scene)
        rows = tuple(
            dataclasses.replace(row, widths=((SCENE_WIDTH + 1, row.count),))
            if row.container == SCENE_GRAPH and row.vector_property is ENTITY_NAME else row
            for row in census.rows
        )

        with pytest.raises(BackupShort) as refused:
            _verify(out, dataclasses.replace(census, rows=rows))

        assert refused.value.gaps == (
            CoverageGap(
                GapKind.WIDTH, ContainerFamily.GRAPH, SCENE_GRAPH, ENTITY_NAME.name,
                census=SCENE_WIDTH + 1, backup=SCENE_WIDTH,
            ),
        )

    @pytest.mark.asyncio
    async def test_every_gap_is_listed_in_one_error(self, scene, out):
        await _backup(scene, out)
        await scene.qdrant.upsert(SCENE_CURATOR, points=[
            PointStruct(id=str(uuid.UUID(int=99)), vector=[0.5] * SCENE_WIDTH, payload={}),
        ])
        await scene.qdrant.delete_collection(SCENE_UNROOTED)
        late = 'task_curator_late_ghost'
        await scene.qdrant.create_collection(late, vectors_config=VectorParams(size=SCENE_WIDTH, distance=Distance.COSINE))
        await scene.qdrant.upsert(late, points=[PointStruct(id=1, vector=[0.5] * SCENE_WIDTH, payload={})])

        with pytest.raises(BackupShort) as refused:
            _verify(out, await _census(scene))

        assert {(gap.kind, gap.container) for gap in refused.value.gaps} == {
            (GapKind.COUNT, SCENE_CURATOR), (GapKind.ABSENT, late),
        }
        assert SCENE_CURATOR in str(refused.value) and late in str(refused.value)
