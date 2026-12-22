"""The only thing apply asks for vectors: a source that maps records to the vectors to write.

``CacheSource`` keys by derived text through ``CacheKey.of``, so any record with a cached text
gets that text's vector. ``BackupSource`` keys by record, for every family: a graph record by
(graph, vector property, uuid), a Qdrant point by (collection, typed point id). It answers with
the record's own backed-up vector while the digest of its current text still equals the
recorded one, so a record textless when backed up gets its vector back only while still textless.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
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
    """Apply plans with ``held``, which reads no vector, and fetches vectors with ``lookup`` one write chunk at a time."""

    @property
    def identity(self) -> SourceIdentity: ...

    def held(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> set[RecordId]:
        """The id of each record this source holds a vector for: exactly the keys ``lookup`` would return."""
        ...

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

    def held(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> set[RecordId]:
        keys = self._keys(family, records)
        missing = set(self._cache.missing(keys.values()))
        return {record_id for record_id, key in keys.items() if key not in missing}

    def lookup(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> dict[RecordId, list[float]]:
        keys = self._keys(family, records)
        found = self._cache.get_many(keys.values())
        return {record_id: found[key] for record_id, key in keys.items() if key in found}

    def _keys(self, family: ContainerFamily, records: Sequence[RecordText]) -> dict[RecordId, CacheKey]:
        return {
            record.record_id: CacheKey.of(self.identity.model, family, record.text)
            for record in records if record.text is not None
        }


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

    def held(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> set[RecordId]:
        prop = _graph_property(family, container, prop_name)
        recorded: Mapping[RecordId, str | None]
        if prop is None:
            recorded = self._backup.point_digests(container, [record.record_id for record in records])
        else:
            recorded = {
                uuid: digest for uuid, digest in self._backup.graph_digests(container, prop, _uuids(records)).items()
            }
        return {
            record.record_id
            for record in records
            if record.record_id in recorded and _text_unchanged(record, recorded[record.record_id])
        }

    def lookup(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> dict[RecordId, list[float]]:
        prop = _graph_property(family, container, prop_name)
        backed_up: Mapping[RecordId, _BackedUp]
        if prop is None:
            backed_up = self._backup.points_by_id(container, [record.record_id for record in records])
        else:
            backed_up = {
                uuid: record for uuid, record in self._backup.graph_records(container, prop, _uuids(records)).items()
            }
        return {
            record.record_id: list(held.vector)
            for record in records
            if (held := backed_up.get(record.record_id)) is not None and _text_unchanged(record, held.text_sha256)
        }


def _graph_property(family: ContainerFamily, container: str, prop_name: str | None) -> str | None:
    """The vector property a graph lookup names, or None for a Qdrant collection; any other address is a caller's bug."""
    if family is ContainerFamily.GRAPH and prop_name is not None:
        return prop_name
    if family in _QDRANT_FAMILIES and prop_name is None:
        return None
    raise ValueError(
        f'a backup lookup names a vector property for a graph and none for a Qdrant collection; '
        f'got {family} {container!r} with property {prop_name!r}'
    )


def _uuids(records: Sequence[RecordText]) -> list[str]:
    return [graph_uuid(record.record_id) for record in records]


def _text_unchanged(record: RecordText, recorded_digest: str | None) -> bool:
    """Whether the digest of the record's current text equals the one recorded when it was backed up."""
    return recorded_digest == text_sha256(record.text)
