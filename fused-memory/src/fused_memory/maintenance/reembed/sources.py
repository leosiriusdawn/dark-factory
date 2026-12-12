"""The only thing apply asks for vectors: a source that maps records to the vectors to write.

``CacheSource`` keys by derived text through ``CacheKey.of``, so any record with a cached text
gets that text's vector. ``BackupSource`` keys by record, for every family: a graph record by
(graph, vector property, uuid), a Qdrant point by (collection, typed point id). It answers with
the record's own backed-up vector while the digest of its current text still equals the
recorded one, so a record textless when backed up gets its vector back only while still textless.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Protocol

from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed.backup_store import BackupIdentity, BackupStore
from fused_memory.maintenance.reembed.cache import (
    CacheIdentity,
    CacheKey,
    EmbeddingCache,
    text_sha256,
)
from fused_memory.maintenance.reembed.readers import RecordId, RecordText, graph_uuid

_QDRANT_FAMILIES = frozenset({ContainerFamily.QDRANT_MEM0, ContainerFamily.QDRANT_CURATOR})


class SourceIdentity(Protocol):
    @property
    def model(self) -> str: ...

    @property
    def dims(self) -> int: ...


class VectorSource(Protocol):
    @property
    def identity(self) -> SourceIdentity: ...

    def lookup(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> dict[RecordId, list[float]]:
        """The vector of each record this source holds one for, by record id; every other record is absent."""
        ...


class CacheSource:
    def __init__(self, cache: EmbeddingCache) -> None:
        self._cache = cache

    @property
    def identity(self) -> CacheIdentity:
        return self._cache.identity

    def lookup(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> dict[RecordId, list[float]]:
        keys = {
            record.record_id: CacheKey.of(self.identity.model, family, record.text)
            for record in records if record.text is not None
        }
        found = self._cache.get_many(keys.values())
        return {record_id: found[key] for record_id, key in keys.items() if key in found}


class _BackedUp(Protocol):
    @property
    def vector(self) -> Sequence[float]: ...

    @property
    def text_sha256(self) -> str | None: ...


class BackupSource:
    """Every family by record: each graph record's or Qdrant point's own vector in the backup, while its text is unchanged."""

    def __init__(self, backup: BackupStore) -> None:
        self._backup = backup

    @property
    def identity(self) -> BackupIdentity:
        return self._backup.identity

    def lookup(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> dict[RecordId, list[float]]:
        if family is ContainerFamily.GRAPH and prop_name is not None:
            uuids = [graph_uuid(record.record_id) for record in records]
            records_held = self._backup.graph_records(container, prop_name, uuids)
            return _while_text_matches(
                (record, records_held.get(uuid)) for record, uuid in zip(records, uuids, strict=True)
            )
        if family in _QDRANT_FAMILIES and prop_name is None:
            points_held = self._backup.points_by_id(container, [record.record_id for record in records])
            return _while_text_matches((record, points_held.get(record.record_id)) for record in records)
        raise ValueError(
            f'a backup lookup names a vector property for a graph and none for a Qdrant collection; '
            f'got {family} {container!r} with property {prop_name!r}'
        )


def _while_text_matches(held: Iterable[tuple[RecordText, _BackedUp | None]]) -> dict[RecordId, list[float]]:
    """Each record's backed-up vector, kept only while the digest of its current text equals the recorded one."""
    return {
        record.record_id: list(backed_up.vector)
        for record, backed_up in held
        if backed_up is not None and backed_up.text_sha256 == text_sha256(record.text)
    }
