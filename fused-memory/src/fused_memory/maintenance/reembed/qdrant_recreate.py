"""Recreate a backed-up Qdrant collection at a target width, and fill it with every count and width checked.

A recreate drops every point and payload index, so the collection comes back from the backup's
own config and payload schema, only its vector size replaced.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from qdrant_client import AsyncQdrantClient
from qdrant_client.models import (
    CollectionConfig,
    HnswConfigDiff,
    OptimizersConfigDiff,
    PointStruct,
    StrictModeConfig,
    VectorParams,
    WalConfigDiff,
)

from fused_memory.embedder.width import ContainerFamily, require_vector_width
from fused_memory.maintenance.reembed.backup_store import BackupContainer, PointId
from fused_memory.maintenance.reembed.census import CollectionShapeUnsupported

DEFAULT_UPSERT_CHUNK = 256


@dataclass(frozen=True, slots=True)
class PointWrite:
    id: PointId
    vector: Sequence[float]
    payload: Mapping[str, Any]


class QdrantWriteShort(RuntimeError):
    def __init__(self, *, collection: str, expected: int, counted: int) -> None:
        self.collection = collection
        self.expected = expected
        self.counted = counted
        super().__init__(f'collection {collection!r} holds {counted} points after {expected} were upserted into it')


async def recreate_collection(qdrant: AsyncQdrantClient, container: BackupContainer, *, dims: int) -> None:
    """Drop the collection if present, then create it from the backup's config at *dims* and rebuild its payload indexes."""
    config = _collection_config(container)
    params = config.params
    vectors = params.vectors
    if not isinstance(vectors, VectorParams):
        raise CollectionShapeUnsupported(f'collection {container.name!r} has no single vector config: {vectors!r}')
    if await qdrant.collection_exists(container.name):
        await qdrant.delete_collection(container.name)
    await qdrant.create_collection(
        container.name,
        vectors_config=vectors.model_copy(update={'size': dims}),
        sparse_vectors_config=params.sparse_vectors,
        shard_number=params.shard_number,
        sharding_method=params.sharding_method,
        replication_factor=params.replication_factor,
        write_consistency_factor=params.write_consistency_factor,
        on_disk_payload=params.on_disk_payload,
        hnsw_config=HnswConfigDiff.model_validate(config.hnsw_config.model_dump()),
        optimizers_config=OptimizersConfigDiff.model_validate(config.optimizer_config.model_dump()),
        wal_config=None if config.wal_config is None else WalConfigDiff.model_validate(config.wal_config.model_dump()),
        quantization_config=config.quantization_config,
        strict_mode_config=(
            None if config.strict_mode_config is None
            else StrictModeConfig.model_validate(config.strict_mode_config.model_dump())
        ),
        metadata=config.metadata,
    )
    for field, index in container.payload_schema.items():
        await qdrant.create_payload_index(
            container.name, field, field_schema=index.params or index.data_type, wait=True,
        )


async def upsert_points(
    qdrant: AsyncQdrantClient,
    collection: str,
    points: Iterable[PointWrite],
    *,
    family: ContainerFamily,
    dims: int,
    chunk: int = DEFAULT_UPSERT_CHUNK,
) -> int:
    """Upsert *points* into the freshly recreated *collection*; its exact count must then equal how many were sent."""
    written = 0
    pending: list[PointWrite] = []
    for point in points:
        pending.append(point)
        if len(pending) == chunk:
            written += await _upsert(qdrant, collection, pending, family=family, dims=dims)
            pending = []
    if pending:
        written += await _upsert(qdrant, collection, pending, family=family, dims=dims)
    counted = (await qdrant.count(collection, exact=True)).count
    if counted != written:
        raise QdrantWriteShort(collection=collection, expected=written, counted=counted)
    return written


async def _upsert(
    qdrant: AsyncQdrantClient, collection: str, points: Sequence[PointWrite], *, family: ContainerFamily, dims: int,
) -> int:
    for point in points:
        require_vector_width(len(point.vector), expected=dims, family=family, container=collection)
    await qdrant.upsert(
        collection,
        points=[PointStruct(id=point.id, vector=list(point.vector), payload=dict(point.payload)) for point in points],
        wait=True,
    )
    return len(points)


def _collection_config(container: BackupContainer) -> CollectionConfig:
    if container.config is None:
        raise ValueError(f'{container.role} container {container.name!r} is not a Qdrant collection')
    return container.config
