"""Backup: copy every C0 in-scope and unrooted container's vectors into one complete restore point.

Qdrant collections are copied whole (ids, payloads, vectors, config and payload-index schema);
graphs per vector property (uuid to vector). Each record carries the digest of the text it was
embedded from, so a later restore can tell whether its vector still matches. ``verify_backup_covers``
checks a backup against a census of the same stores.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, TypeGuard

from qdrant_client import AsyncQdrantClient
from qdrant_client.models import ExtendedPointId, Record, VectorParams

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed.backup_store import (
    BackupContainer,
    BackupGraphRecord,
    BackupIdentity,
    BackupPoint,
    BackupRole,
    BackupStore,
    BackupWriter,
    PointId,
)
from fused_memory.maintenance.reembed.cache import text_sha256
from fused_memory.maintenance.reembed.census import Census, CensusRow, CollectionShapeUnsupported
from fused_memory.maintenance.reembed.context import EngineStores, read_scope
from fused_memory.maintenance.reembed.derivation import curator_text, mem0_payload_text
from fused_memory.maintenance.reembed.graph_vectors import (
    DEFAULT_PAGING,
    GRAPH_VECTOR_PROPERTIES,
    GraphPaging,
)
from fused_memory.maintenance.reembed.profiles import ResolvedRegistry
from fused_memory.maintenance.reembed.readers import read_curator_tasks, read_graph_records
from fused_memory.middleware.task_curator import TaskCurator

_SCROLL_PAGE = 512
_GRAPH_WRITE_CHUNK = 1000


class GapKind(StrEnum):
    ABSENT = 'absent'
    COUNT = 'count'
    WIDTH = 'width'


@dataclass(frozen=True, slots=True)
class CoverageGap:
    """One way a backup falls short: ``census`` and ``backup`` are each side's count (or width); None is absent."""

    kind: GapKind
    family: ContainerFamily
    container: str
    vector_property: str | None
    census: int | None
    backup: int | None

    def render_text(self) -> str:
        suffix = '' if self.vector_property is None else f'.{self.vector_property}'
        census = '-' if self.census is None else self.census
        backup = '-' if self.backup is None else self.backup
        return f'{self.kind} {self.family} {self.container}{suffix}: census {census}, backup {backup}'


class BackupShort(RuntimeError):
    def __init__(self, path: Path, gaps: Sequence[CoverageGap]) -> None:
        self.path = path
        self.gaps = tuple(gaps)
        super().__init__(f'backup {path} falls short: ' + '; '.join(gap.render_text() for gap in self.gaps))


@dataclass(frozen=True)
class BackupReportRow:
    family: ContainerFamily
    container: str
    vector_property: str | None
    records: int

    def render_text(self) -> str:
        suffix = '' if self.vector_property is None else f'.{self.vector_property}'
        return f'{self.family} {self.container}{suffix}: {self.records} records'


@dataclass(frozen=True)
class BackupReport:
    registry: ResolvedRegistry
    out: Path
    identity: BackupIdentity
    rows: tuple[BackupReportRow, ...]

    def render_text(self) -> str:
        return '\n'.join([
            self.registry.header(),
            *(row.render_text() for row in self.rows),
            f'backup {self.out}: model {self.identity.model!r} at dims {self.identity.dims}, complete',
        ])


TextHash = Callable[[Record], str | None]


async def run_backup(
    config: FusedMemoryConfig,
    registry: ResolvedRegistry,
    stores: EngineStores,
    *,
    out: Path,
    paging: GraphPaging = DEFAULT_PAGING,
) -> BackupReport:
    """Write the backup to ``<out>.partial`` and rename it onto *out* once every container is in; refuses an existing *out*."""
    identity = BackupIdentity(config.embedder.model, config.embedder.dimensions)
    rows: list[BackupReportRow] = []
    with BackupWriter.create(out, identity=identity, registry_status=registry.as_status()) as writer:
        scope = await read_scope(config, registry, stores)
        for name in scope.qdrant_mem0:
            rows.append(await _back_up_collection(writer, stores.qdrant, BackupRole.MEM0, name, _mem0_hash))
        for curator in scope.qdrant_curator:
            rows.append(await _back_up_collection(
                writer, stores.qdrant, BackupRole.CURATOR, curator.collection,
                _curator_hash(curator.project_id, await read_curator_tasks(curator.project_root)),
                project_id=curator.project_id, project_root=curator.project_root,
            ))
        for name in scope.unrooted_curator:
            rows.append(await _back_up_collection(writer, stores.qdrant, BackupRole.UNROOTED_CURATOR, name, _no_hash))
        for graph in scope.graphs:
            writer.add_container(BackupContainer(BackupRole.GRAPH, graph))
            for prop in GRAPH_VECTOR_PROPERTIES:
                records = await read_graph_records(stores.graph_access, graph, prop, paging=paging)
                for start in range(0, len(records), _GRAPH_WRITE_CHUNK):
                    writer.write_graph_records(graph, prop.name, [
                        BackupGraphRecord(record.record_id, record.vector, text_sha256(record.text))
                        for record in records[start:start + _GRAPH_WRITE_CHUNK]
                    ])
                rows.append(BackupReportRow(ContainerFamily.GRAPH, graph, prop.name, len(records)))
        writer.mark_complete()
    return BackupReport(registry, out, identity, tuple(rows))


async def _back_up_collection(
    writer: BackupWriter,
    qdrant: AsyncQdrantClient,
    role: BackupRole,
    name: str,
    text_hash: TextHash,
    *,
    project_id: str | None = None,
    project_root: str | None = None,
) -> BackupReportRow:
    """Copy the collection's config, schema and every point; a scroll total other than the exact count raises."""
    info = await qdrant.get_collection(name)
    if not isinstance(info.config.params.vectors, VectorParams):
        raise CollectionShapeUnsupported(f'collection {name!r} has no single vector config: {info.config.params.vectors!r}')
    writer.add_container(BackupContainer(role, name, project_id, project_root, info.config, info.payload_schema))
    expected = (await qdrant.count(name, exact=True)).count
    written = 0
    offset = None
    while True:
        points, offset = await qdrant.scroll(
            name, limit=_SCROLL_PAGE, offset=offset, with_payload=True, with_vectors=True,
        )
        writer.write_points(name, [
            BackupPoint(_stored_id(point.id), point.payload or {}, _dense_vector(name, point), text_hash(point))
            for point in points
        ])
        written += len(points)
        if offset is None:
            break
    if written != expected:
        raise BackupShort(writer.path, [
            CoverageGap(GapKind.COUNT, role.family, name, None, census=expected, backup=written),
        ])
    return BackupReportRow(role.family, name, None, written)


def _stored_id(point_id: ExtendedPointId) -> PointId:
    return point_id if isinstance(point_id, int | str) else str(point_id)


def _is_dense(vector: object) -> TypeGuard[list[float]]:
    return isinstance(vector, list) and all(isinstance(component, float) for component in vector)


def _dense_vector(collection: str, point: Record) -> list[float]:
    if not _is_dense(point.vector):
        raise CollectionShapeUnsupported(f'point {point.id!r} of collection {collection!r} has no single dense vector')
    return point.vector


def _mem0_hash(point: Record) -> str | None:
    return text_sha256(mem0_payload_text(point.payload))


def _no_hash(_point: Record) -> None:
    return None


def _curator_hash(project_id: str, tasks: Sequence[Mapping[str, Any]]) -> TextHash:
    """A corpus point's task text digest, joined on ``TaskCurator._point_id``; an id two tasks share with different texts has none."""
    hashes: dict[str, str | None] = {}
    for task in tasks:
        point_id = TaskCurator._point_id(project_id, str(task.get('id', '')))
        digest = text_sha256(curator_text(task))
        hashes[point_id] = digest if hashes.get(point_id, digest) == digest else None
    return lambda point: hashes.get(str(point.id))


def verify_backup_covers(backup: BackupStore, census: Census) -> None:
    """Every census row's container is in *backup* with the census count at the backup's width, and so is every unrooted curator.

    Raises one BackupShort listing every gap.
    """
    held = {(container.family, container.name) for container in backup.containers()}
    gaps = [gap for row in census.rows for gap in _row_gaps(backup, held, row)]
    gaps.extend(
        CoverageGap(GapKind.ABSENT, ContainerFamily.QDRANT_CURATOR, name, None, census=None, backup=None)
        for name in census.scope.unrooted_curator
        if (ContainerFamily.QDRANT_CURATOR, name) not in held
    )
    if gaps:
        raise BackupShort(backup.path, gaps)


def _row_gaps(backup: BackupStore, held: set[tuple[ContainerFamily, str]], row: CensusRow) -> list[CoverageGap]:
    prop = None if row.vector_property is None else row.vector_property.name
    if (row.family, row.container) not in held:
        return [CoverageGap(GapKind.ABSENT, row.family, row.container, prop, census=row.count, backup=None)]
    backed_up = backup.point_count(row.container) if prop is None else backup.graph_record_count(row.container, prop)
    gaps = [
        CoverageGap(GapKind.WIDTH, row.family, row.container, prop, census=width, backup=backup.identity.dims)
        for width, _count in row.widths
        if width != backup.identity.dims
    ]
    if backed_up != row.count:
        gaps.insert(0, CoverageGap(GapKind.COUNT, row.family, row.container, prop, census=row.count, backup=backed_up))
    return gaps
