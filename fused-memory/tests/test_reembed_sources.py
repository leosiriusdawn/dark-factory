"""The vector sources apply asks for vectors: a cache keyed by text, or a backup keyed by record (task 6803)."""

from __future__ import annotations

from pathlib import Path

import pytest

from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed.backup_store import (
    BackupContainer,
    BackupGraphRecord,
    BackupIdentity,
    BackupRole,
    BackupStore,
    BackupWriter,
)
from fused_memory.maintenance.reembed.cache import CacheKey, EmbeddingCache, text_sha256
from fused_memory.maintenance.reembed.readers import RecordText
from fused_memory.maintenance.reembed.sources import BackupSource, CacheSource, VectorSource

pytestmark = pytest.mark.medium

W = 4
MODEL = 'granite-test'
GRAPH = '_test_reembed_sources_graph'
OTHER_GRAPH = '_test_reembed_sources_other'
NAMES = 'name_embedding'
FACTS = 'fact_embedding'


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
    with BackupWriter.create(out, identity=BackupIdentity('source-model', W), registry_status={}) as writer:
        writer.add_container(BackupContainer(BackupRole.GRAPH, GRAPH))
        writer.add_container(BackupContainer(BackupRole.GRAPH, OTHER_GRAPH))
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

    def test_a_qdrant_lookup_is_refused_because_collections_restore_verbatim(self, backup):
        with pytest.raises(ValueError, match='verbatim'):
            BackupSource(backup).lookup(ContainerFamily.QDRANT_MEM0, 'mem0', None, [RecordText('1', 'one')])
