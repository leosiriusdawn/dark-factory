"""The vector sources apply asks for vectors: a cache keyed by text, or a backup keyed by record (task 6803)."""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest
from _reembed_fixtures import collection_config

from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed.backup_store import (
    BackupContainer,
    BackupGraphRecord,
    BackupIdentity,
    BackupPoint,
    BackupRole,
    BackupStore,
    BackupWriter,
)
from fused_memory.maintenance.reembed.cache import CacheKey, EmbeddingCache, text_sha256
from fused_memory.maintenance.reembed.derivation import curator_text
from fused_memory.maintenance.reembed.readers import RecordText
from fused_memory.maintenance.reembed.sources import BackupSource, CacheSource, VectorSource
from fused_memory.middleware.task_curator import TaskCurator

pytestmark = pytest.mark.medium

W = 4
MODEL = 'granite-test'
GRAPH = '_test_reembed_sources_graph'
OTHER_GRAPH = '_test_reembed_sources_other'
NAMES = 'name_embedding'
FACTS = 'fact_embedding'
MEM0 = '_test_reembed_sources_mem0'
OTHER_MEM0 = '_test_reembed_sources_mem0_other'
CURATOR = 'task_curator_alpha'
UUID_ID = str(uuid.UUID(int=3))
CURATOR_POINT = TaskCurator._point_id('alpha', '1')
CURATOR_TEXT = curator_text({'id': '1', 'title': 'Fix the parser', 'description': 'it drops quotes'})


def _vector(seed: int) -> list[float]:
    """Every component is exactly representable in float32."""
    return [float(seed), 0.5, -0.25, float(seed) / 4]


@pytest.fixture
def cache(tmp_path: Path):
    with EmbeddingCache.open(tmp_path / 'cache.sqlite', model=MODEL, dims=W) as opened:
        opened.put_many({
            CacheKey.of(MODEL, ContainerFamily.GRAPH, 'alice'): _vector(1),
            CacheKey.of(MODEL, ContainerFamily.QDRANT_MEM0, 'one'): _vector(2),
        })
        yield opened


@pytest.fixture
def backup(tmp_path: Path):
    out = tmp_path / 'b.sqlite'
    config = collection_config(W)
    with BackupWriter.create(out, identity=BackupIdentity('source-model', W), registry_status={}) as writer:
        writer.add_container(BackupContainer(BackupRole.GRAPH, GRAPH))
        writer.add_container(BackupContainer(BackupRole.GRAPH, OTHER_GRAPH))
        writer.add_container(BackupContainer(BackupRole.MEM0, MEM0, config=config))
        writer.add_container(BackupContainer(BackupRole.MEM0, OTHER_MEM0, config=config))
        writer.add_container(BackupContainer(
            BackupRole.CURATOR, CURATOR, project_id='alpha', project_root='/roots/alpha', config=config,
        ))
        writer.write_points(MEM0, [
            BackupPoint(1, {'data': 'one'}, _vector(6), text_sha256('one')),
            BackupPoint(2, {'user_id': 'u2'}, _vector(7), None),
            BackupPoint(UUID_ID, {'data': 'three'}, _vector(8), text_sha256('three')),
        ])
        writer.write_points(OTHER_MEM0, [BackupPoint(1, {'data': 'one'}, _vector(9), text_sha256('one'))])
        writer.write_points(CURATOR, [
            BackupPoint(CURATOR_POINT, {'task_id': '1', 'project_id': 'alpha'}, _vector(10), text_sha256(CURATOR_TEXT)),
        ])
        writer.write_graph_records(GRAPH, NAMES, [
            BackupGraphRecord('n1', _vector(1), text_sha256('alice')),
            BackupGraphRecord('n2', _vector(2), text_sha256('alice')),
            BackupGraphRecord('n3', _vector(3), None),
            BackupGraphRecord('n4', _vector(4), text_sha256('bob')),
        ])
        writer.write_graph_records(OTHER_GRAPH, NAMES, [BackupGraphRecord('m1', _vector(5), text_sha256('alice'))])
        writer.mark_complete()
    with BackupStore.open_existing(out) as opened:
        yield opened


class TestCacheSource:
    def test_it_is_a_vector_source_with_the_cache_identity(self, cache):
        source: VectorSource = CacheSource(cache)

        assert source.identity == cache.identity

    def test_lookup_returns_the_cached_vector_of_each_records_text(self, cache):
        found = CacheSource(cache).lookup(ContainerFamily.GRAPH, GRAPH, NAMES, [
            RecordText('n1', 'alice'),
            RecordText('n2', 'alice'),
            RecordText('n3', None),
            RecordText('n4', 'uncached'),
        ])

        assert found == {'n1': _vector(1), 'n2': _vector(1)}

    def test_lookup_keys_on_the_family_as_the_cache_does(self, cache):
        found = CacheSource(cache).lookup(ContainerFamily.QDRANT_MEM0, 'mem0', None, [
            RecordText('1', 'alice'),
            RecordText('2', 'one'),
        ])

        assert found == {'2': _vector(2)}

    @pytest.mark.parametrize(
        ('family', 'container', 'prop_name', 'records', 'expected'),
        [
            pytest.param(
                ContainerFamily.GRAPH, GRAPH, NAMES,
                [RecordText('n1', 'alice'), RecordText('n2', 'alice'), RecordText('n3', None), RecordText('n4', 'x')],
                {'n1', 'n2'}, id='graph',
            ),
            pytest.param(
                ContainerFamily.QDRANT_MEM0, 'mem0', None, [RecordText(1, 'alice'), RecordText(2, 'one')], {2},
                id='keyed-on-family',
            ),
        ],
    )
    def test_held_names_exactly_the_records_lookup_returns(self, cache, family, container, prop_name, records, expected):
        source = CacheSource(cache)

        assert source.held(family, container, prop_name, records) == expected
        assert set(source.lookup(family, container, prop_name, records)) == expected


class TestBackupSource:
    def test_it_is_a_vector_source_with_the_backup_identity(self, backup):
        source: VectorSource = BackupSource(backup)

        assert source.identity == backup.identity

    def test_lookup_returns_each_records_own_vector_while_its_text_matches(self, backup):
        found = BackupSource(backup).lookup(ContainerFamily.GRAPH, GRAPH, NAMES, [
            RecordText('n1', 'alice'),
            RecordText('n2', 'alice'),
            RecordText('n3', None),
        ])

        assert found == {'n1': _vector(1), 'n2': _vector(2), 'n3': _vector(3)}

    def test_lookup_omits_a_changed_text_and_a_record_the_backup_does_not_hold(self, backup):
        found = BackupSource(backup).lookup(ContainerFamily.GRAPH, GRAPH, NAMES, [
            RecordText('n4', 'bobby'),
            RecordText('n1', None),
            RecordText('n3', 'now named'),
            RecordText('n9', 'alice'),
        ])

        assert found == {}

    def test_lookup_never_takes_another_containers_or_propertys_vector(self, backup):
        source = BackupSource(backup)

        assert source.lookup(ContainerFamily.GRAPH, GRAPH, NAMES, [RecordText('m1', 'alice')]) == {}
        assert source.lookup(ContainerFamily.GRAPH, GRAPH, FACTS, [RecordText('n1', 'alice')]) == {}
        assert source.lookup(ContainerFamily.GRAPH, OTHER_GRAPH, NAMES, [RecordText('m1', 'alice')]) == {
            'm1': _vector(5),
        }

    @pytest.mark.defect('review:6803:caa6f4d142c0')
    def test_a_mem0_lookup_returns_each_points_own_vector_by_its_typed_id_while_its_text_matches(self, backup):
        found = BackupSource(backup).lookup(ContainerFamily.QDRANT_MEM0, MEM0, None, [
            RecordText(1, 'one'),
            RecordText(2, None),
            RecordText(UUID_ID, 'three'),
        ])

        assert found == {1: _vector(6), 2: _vector(7), UUID_ID: _vector(8)}
        assert [type(record_id) for record_id in found] == [int, int, str]

    @pytest.mark.defect('review:6803:caa6f4d142c0')
    def test_a_mem0_lookup_omits_a_changed_text_a_new_text_an_unheld_id_and_an_id_of_another_type(self, backup):
        found = BackupSource(backup).lookup(ContainerFamily.QDRANT_MEM0, MEM0, None, [
            RecordText(1, 'uno'),
            RecordText(2, 'two'),
            RecordText(9, 'one'),
            RecordText('1', 'one'),
        ])

        assert found == {}

    @pytest.mark.defect('review:6803:caa6f4d142c0')
    def test_a_mem0_lookup_never_takes_another_collections_same_id_point(self, backup):
        source = BackupSource(backup)

        assert source.lookup(ContainerFamily.QDRANT_MEM0, MEM0, None, [RecordText(1, 'one')]) == {1: _vector(6)}
        assert source.lookup(ContainerFamily.QDRANT_MEM0, OTHER_MEM0, None, [RecordText(1, 'one')]) == {
            1: _vector(9),
        }

    @pytest.mark.defect('review:6803:caa6f4d142c0')
    def test_a_curator_lookup_by_point_id_returns_the_vector_while_the_task_text_matches(self, backup):
        source = BackupSource(backup)

        assert source.lookup(ContainerFamily.QDRANT_CURATOR, CURATOR, None, [
            RecordText(CURATOR_POINT, CURATOR_TEXT),
        ]) == {CURATOR_POINT: _vector(10)}
        assert source.lookup(ContainerFamily.QDRANT_CURATOR, CURATOR, None, [
            RecordText(CURATOR_POINT, 'Fix the parser and the lexer'),
        ]) == {}

    @pytest.mark.parametrize(
        ('family', 'container', 'prop_name', 'records', 'expected'),
        [
            pytest.param(
                ContainerFamily.GRAPH, GRAPH, NAMES,
                [RecordText('n1', 'alice'), RecordText('n2', 'alice'), RecordText('n3', None)],
                {'n1', 'n2', 'n3'}, id='graph-texts-unchanged',
            ),
            pytest.param(
                ContainerFamily.GRAPH, GRAPH, NAMES,
                [RecordText('n4', 'bobby'), RecordText('n1', None), RecordText('n3', 'now named'), RecordText('n9', 'a')],
                set(), id='graph-texts-changed-or-unheld',
            ),
            pytest.param(ContainerFamily.GRAPH, GRAPH, FACTS, [RecordText('n1', 'alice')], set(), id='another-property'),
            pytest.param(ContainerFamily.GRAPH, GRAPH, NAMES, [RecordText('m1', 'alice')], set(), id='another-graph'),
            pytest.param(
                ContainerFamily.QDRANT_MEM0, MEM0, None,
                [RecordText(1, 'one'), RecordText(2, None), RecordText(UUID_ID, 'three')],
                {1, 2, UUID_ID}, id='mem0-texts-unchanged',
            ),
            pytest.param(
                ContainerFamily.QDRANT_MEM0, MEM0, None,
                [RecordText(1, 'uno'), RecordText(2, 'two'), RecordText(9, 'one'), RecordText('1', 'one')],
                set(), id='mem0-texts-changed-unheld-or-of-another-type',
            ),
            pytest.param(
                ContainerFamily.QDRANT_CURATOR, CURATOR, None, [RecordText(CURATOR_POINT, CURATOR_TEXT)],
                {CURATOR_POINT}, id='curator',
            ),
        ],
    )
    def test_held_names_exactly_the_records_lookup_returns(
        self, backup, family, container, prop_name, records, expected,
    ):
        source = BackupSource(backup)

        assert source.held(family, container, prop_name, records) == expected
        assert set(source.lookup(family, container, prop_name, records)) == expected

    @pytest.mark.parametrize(
        ('family', 'prop_name'),
        [pytest.param(ContainerFamily.GRAPH, None, id='graph-without-property'),
         pytest.param(ContainerFamily.QDRANT_MEM0, NAMES, id='collection-with-property')],
    )
    def test_held_refuses_a_misaddressed_container_as_lookup_does(self, backup, family, prop_name):
        source = BackupSource(backup)

        with pytest.raises(ValueError, match='vector property'):
            source.held(family, GRAPH, prop_name, [RecordText('n1', 'alice')])
        with pytest.raises(ValueError, match='vector property'):
            source.lookup(family, GRAPH, prop_name, [RecordText('n1', 'alice')])
