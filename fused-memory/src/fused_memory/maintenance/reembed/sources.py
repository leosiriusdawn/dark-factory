"""The only thing apply asks for vectors: a source that maps records to the vectors to write.

``CacheSource`` keys by derived text through ``CacheKey.of``, so any record with a cached text
gets that text's vector. ``BackupSource`` keys by record: a graph record gets its own backed-up
vector while the digest of its current text still equals the recorded one.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed.backup_store import BackupIdentity, BackupStore
from fused_memory.maintenance.reembed.cache import (
    CacheIdentity,
    CacheKey,
    EmbeddingCache,
    text_sha256,
)
from fused_memory.maintenance.reembed.readers import RecordText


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
    ) -> dict[str, list[float]]:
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
    ) -> dict[str, list[float]]:
        keys = {
            record.record_id: CacheKey.of(self.identity.model, family, record.text)
            for record in records if record.text is not None
        }
        found = self._cache.get_many(keys.values())
        return {record_id: found[key] for record_id, key in keys.items() if key in found}


class BackupSource:
    """Graph records only: a backup source has the backup's identity, so apply meets it only when
    restoring, and a restore recreates every Qdrant collection verbatim from the backup."""

    def __init__(self, backup: BackupStore) -> None:
        self._backup = backup

    @property
    def identity(self) -> BackupIdentity:
        return self._backup.identity

    def lookup(
        self, family: ContainerFamily, container: str, prop_name: str | None, records: Sequence[RecordText],
    ) -> dict[str, list[float]]:
        if family is not ContainerFamily.GRAPH or prop_name is None:
            raise ValueError(
                f'a backup source serves graph records only; {family} {container!r} is restored verbatim from the backup'
            )
        held = self._backup.graph_records(container, prop_name, [record.record_id for record in records])
        return {
            record.record_id: list(backed_up.vector)
            for record in records
            if (backed_up := held.get(record.record_id)) is not None
            and backed_up.text_sha256 == text_sha256(record.text)
        }
