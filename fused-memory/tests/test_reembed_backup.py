"""The re-embed backup: a record-keyed, complete restore point in one SQLite file (task 6803)."""

from __future__ import annotations

import asyncio
import shutil
import uuid
from pathlib import Path

import pytest
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import (
    CollectionConfig,
    Distance,
    IntegerIndexParams,
    IntegerIndexType,
    PayloadIndexInfo,
    PayloadSchemaType,
    VectorParams,
)

from fused_memory.embedder.width import ContainerFamily, EmbedderWidthMismatch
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


def _collection_config(width: int = W) -> CollectionConfig:
    async def read() -> CollectionConfig:
        client = AsyncQdrantClient(location=':memory:')
        await client.create_collection('probe', vectors_config=VectorParams(size=width, distance=Distance.COSINE))
        config = (await client.get_collection('probe')).config
        await client.close()
        return config

    return asyncio.run(read())


PAYLOAD_SCHEMA = {
    'user_id': PayloadIndexInfo(data_type=PayloadSchemaType.KEYWORD, points=0),
    'n': PayloadIndexInfo(
        data_type=PayloadSchemaType.INTEGER,
        params=IntegerIndexParams(type=IntegerIndexType.INTEGER, lookup=True, range=False),
        points=3,
    ),
}


def _containers() -> tuple[BackupContainer, ...]:
    config = _collection_config()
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
