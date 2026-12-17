"""Apply: rewrite every backed-up container's vectors at a target embedder, resolving every record before the first write.

One path serves a forward re-embed and a restore. The mode is a function of the backup's
identity and the target alone. Vectors come from a VectorSource; a record the source lacks is
embedded from its text through the target SPEC, validated only when the first such record turns
up, and a record with neither refuses the run. The backup is the record set of every Qdrant
write, since recreating a collection drops its points; graphs are rewritten in place from live reads.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol

from fused_memory.backends.graphiti_client import IncompleteEnumerationError
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed.backup_store import (
    BackupContainer,
    BackupIdentity,
    BackupPoint,
    BackupRole,
    BackupStore,
)
from fused_memory.maintenance.reembed.cache import pack_vector, unpack_vector
from fused_memory.maintenance.reembed.context import EngineStores, read_scope
from fused_memory.maintenance.reembed.derivation import curator_text, mem0_payload_text
from fused_memory.maintenance.reembed.graph_vectors import (
    DEFAULT_PAGING,
    GRAPH_VECTOR_PROPERTIES,
    GraphPaging,
    GraphVectorProperty,
)
from fused_memory.maintenance.reembed.graph_writes import VectorRow, write_graph_vectors
from fused_memory.maintenance.reembed.profiles import ResolvedRegistry
from fused_memory.maintenance.reembed.qdrant_recreate import (
    PointWrite,
    recreate_collection,
    upsert_points,
)
from fused_memory.maintenance.reembed.readers import (
    RecordId,
    RecordText,
    graph_uuid,
    read_curator_tasks,
    read_graph_texts,
)
from fused_memory.maintenance.reembed.sources import VectorSource
from fused_memory.maintenance.reembed.spec import EmbedderSpec, SpecClient
from fused_memory.middleware.curator_types import stored_task_files, stored_task_title
from fused_memory.middleware.task_curator import TaskCurator

_CHUNK = 512
_LISTED_REFUSALS = 20


class ApplyMode(StrEnum):
    RESTORE = 'restore'
    REEMBED = 're-embed'


def apply_mode(backup: BackupIdentity, target: EmbedderSpec) -> ApplyMode:
    """RESTORE when the target is the embedder the backup was taken with, RE-EMBED otherwise."""
    same = (backup.model, backup.dims) == (target.model, target.dims)
    return ApplyMode.RESTORE if same else ApplyMode.REEMBED


class SourceIdentityMismatch(RuntimeError):
    def __init__(self, *, source: tuple[str, int], target: tuple[str, int]) -> None:
        self.source = source
        self.target = target
        super().__init__(
            f'the vector source holds model {source[0]!r} at dims {source[1]}; '
            f'the target is model {target[0]!r} at dims {target[1]}'
        )


class BackupDoesNotCover(RuntimeError):
    def __init__(self, path: Path, missing: Sequence[tuple[ContainerFamily, str]]) -> None:
        self.path = path
        self.missing = tuple(missing)
        super().__init__(
            f'backup {path} does not hold these live containers, so applying would leave them at the old width: '
            + ', '.join(f'{family} {name}' for family, name in self.missing)
        )


@dataclass(frozen=True, slots=True)
class RoleDrift:
    """A live container the backup holds under another role: a re-embed would drop or rebuild it by the stale one."""

    container: str
    backed_up: BackupRole
    live: BackupRole

    def render_text(self) -> str:
        return f'{self.container} (backed up as {self.backed_up}, live as {self.live})'


class BackupRoleDrift(RuntimeError):
    def __init__(self, path: Path, drifts: Sequence[RoleDrift]) -> None:
        self.path = path
        self.drifts = tuple(drifts)
        super().__init__(
            f'backup {path} holds these live containers under another role, so a re-embed would drop or '
            'rebuild them by the role they had then: ' + ', '.join(drift.render_text() for drift in self.drifts)
        )


class CuratorTaskIdAmbiguous(RuntimeError):
    def __init__(self, collection: str, task_ids: Sequence[str]) -> None:
        self.collection = collection
        self.task_ids = tuple(task_ids)
        super().__init__(
            f'curator collection {collection!r}: task ids {", ".join(self.task_ids)} each name tasks of different '
            'texts under different tags, and share one corpus point'
        )


@dataclass(frozen=True, slots=True)
class RecordRef:
    family: ContainerFamily
    container: str
    vector_property: str | None
    record_id: RecordId

    def render_text(self) -> str:
        suffix = '' if self.vector_property is None else f'.{self.vector_property}'
        return f'{self.family} {self.container}{suffix} {self.record_id}'


class UnresolvableRecords(RuntimeError):
    """Records with no text to embed and no vector in the source."""

    def __init__(self, records: Sequence[RecordRef]) -> None:
        self.records = tuple(records)
        listed = '; '.join(record.render_text() for record in self.records[:_LISTED_REFUSALS])
        more = len(self.records) - _LISTED_REFUSALS
        super().__init__(
            f'{len(self.records)} records have no text to embed and no source vector: {listed}'
            + (f'; and {more} more' if more > 0 else '')
        )


@dataclass(frozen=True)
class ApplyReportRow:
    family: ContainerFamily
    container: str
    vector_property: str | None
    records: int
    dropped: bool = False

    def render_text(self) -> str:
        suffix = '' if self.vector_property is None else f'.{self.vector_property}'
        outcome = 'dropped' if self.dropped else f'{self.records} records written'
        return f'{self.family} {self.container}{suffix}: {outcome}'


@dataclass(frozen=True)
class ApplyReport:
    registry: ResolvedRegistry
    mode: ApplyMode
    target: EmbedderSpec
    rows: tuple[ApplyReportRow, ...]
    embedded: int

    @property
    def dropped(self) -> tuple[str, ...]:
        return tuple(row.container for row in self.rows if row.dropped)

    def render_text(self) -> str:
        return '\n'.join([
            self.registry.header(),
            f'apply ({self.mode}) at model {self.target.model!r}, dims {self.target.dims}',
            *(row.render_text() for row in self.rows),
            f'embedded {self.embedded} texts through the SPEC',
        ])


# --- Resolving every record to a vector ----------------------------------------------------------


@dataclass(frozen=True)
class _Records:
    """The records of one container (and graph property) that need a vector, with their texts."""

    family: ContainerFamily
    container: str
    vector_property: str | None
    records: tuple[RecordText, ...]

    def ref(self, record: RecordText) -> RecordRef:
        return RecordRef(self.family, self.container, self.vector_property, record.record_id)


class _Resolver:
    """Every record's vector: the source's, else its text's embedding through the SPEC, held packed."""

    def __init__(self, source: VectorSource, client: SpecClient) -> None:
        self._source = source
        self._client = client
        self._embedded: dict[str, bytes] = {}

    @property
    def embedded(self) -> int:
        return len(self._embedded)

    async def resolve(self, planned: Sequence[_Records]) -> None:
        """Refuse every record with no text and no source vector, then embed every text the source lacks.

        Asks the source only which records it holds; their vectors are fetched per write chunk by :meth:`vectors`.
        """
        unresolvable: list[RecordRef] = []
        texts: dict[str, None] = {}
        for records in planned:
            for start in range(0, len(records.records), _CHUNK):
                chunk = records.records[start:start + _CHUNK]
                held = self._source.held(records.family, records.container, records.vector_property, chunk)
                for record in chunk:
                    if record.record_id in held:
                        continue
                    if record.text is None:
                        unresolvable.append(records.ref(record))
                    else:
                        texts[record.text] = None
        if unresolvable:
            raise UnresolvableRecords(unresolvable)
        if texts:
            await self._embed(list(texts))

    async def _embed(self, texts: Sequence[str]) -> None:
        await self._client.validate()
        step = self._client.batch_size * self._client.concurrency
        for start in range(0, len(texts), step):
            batch = texts[start:start + step]
            vectors = await self._client.embed(batch)
            self._embedded.update(zip(batch, map(pack_vector, vectors), strict=True))

    def vectors(self, records: _Records, chunk: Sequence[RecordText]) -> list[list[float]]:
        held = self._source.lookup(records.family, records.container, records.vector_property, chunk)

        def vector(record: RecordText) -> list[float]:
            if record.record_id in held:
                return held[record.record_id]
            packed = None if record.text is None else self._embedded.get(record.text)
            if packed is None:
                raise UnresolvableRecords([records.ref(record)])
            return unpack_vector(packed)

        return [vector(record) for record in chunk]


# --- What apply writes, planned before any write --------------------------------------------------


@dataclass(frozen=True)
class _WriteContext:
    stores: EngineStores
    backup: BackupStore
    resolver: _Resolver
    dims: int


class _Unit(Protocol):
    @property
    def records(self) -> _Records | None: ...

    async def write(self, ctx: _WriteContext) -> ApplyReportRow: ...


def _mem0_records(chunk: Sequence[BackupPoint]) -> list[RecordText]:
    return [RecordText(point.id, mem0_payload_text(point.payload)) for point in chunk]


@dataclass(frozen=True)
class _Mem0Rewrite:
    """A mem0 collection recreated at the target width: the backup's ids and payloads, re-resolved vectors."""

    container: BackupContainer
    records: _Records

    @classmethod
    def plan(cls, container: BackupContainer, backup: BackupStore) -> _Mem0Rewrite:
        records = [
            record for chunk in backup.iter_points(container.name) for record in _mem0_records(chunk)
        ]
        return cls(container, _Records(container.family, container.name, None, tuple(records)))

    async def write(self, ctx: _WriteContext) -> ApplyReportRow:
        await recreate_collection(ctx.stores.qdrant, self.container, dims=ctx.dims)
        written = await upsert_points(
            ctx.stores.qdrant, self.container.name, self._points(ctx), family=self.container.family, dims=ctx.dims,
        )
        return ApplyReportRow(self.container.family, self.container.name, None, written)

    def _points(self, ctx: _WriteContext) -> Iterator[PointWrite]:
        for chunk in ctx.backup.iter_points(self.container.name, chunk_size=_CHUNK):
            vectors = ctx.resolver.vectors(self.records, _mem0_records(chunk))
            yield from (PointWrite(point.id, vector, point.payload) for point, vector in zip(chunk, vectors, strict=True))


@dataclass(frozen=True)
class _CuratorRebuild:
    """A rooted curator collection rebuilt from its task store: one corpus point per titled task."""

    container: BackupContainer
    tasks: tuple[tuple[str, Mapping[str, Any]], ...]
    records: _Records

    @classmethod
    async def plan(cls, container: BackupContainer) -> _CuratorRebuild:
        project_id, project_root = container.project
        tasks = _titled_tasks(container.name, project_id, await read_curator_tasks(project_root))
        records = tuple(RecordText(point_id, curator_text(task)) for point_id, task in tasks)
        return cls(container, tasks, _Records(container.family, container.name, None, records))

    async def write(self, ctx: _WriteContext) -> ApplyReportRow:
        await recreate_collection(ctx.stores.qdrant, self.container, dims=ctx.dims)
        written = await upsert_points(
            ctx.stores.qdrant, self.container.name, self._points(ctx), family=self.container.family, dims=ctx.dims,
        )
        return ApplyReportRow(self.container.family, self.container.name, None, written)

    def _points(self, ctx: _WriteContext) -> Iterator[PointWrite]:
        project_id, _root = self.container.project
        for start in range(0, len(self.tasks), _CHUNK):
            chunk = self.tasks[start:start + _CHUNK]
            vectors = ctx.resolver.vectors(self.records, self.records.records[start:start + _CHUNK])
            for (point_id, task), vector in zip(chunk, vectors, strict=True):
                point = TaskCurator._corpus_point(
                    project_id, str(task.get('id', '')),
                    title=stored_task_title(task),
                    description=str(task.get('description', '') or ''),
                    files=stored_task_files(task),
                    priority=task.get('priority'),
                    vector=vector,
                )
                yield PointWrite(point_id, vector, point.payload or {})


def _titled_tasks(
    collection: str, project_id: str, tasks: Sequence[Mapping[str, Any]],
) -> tuple[tuple[str, Mapping[str, Any]], ...]:
    """Each titled task by its corpus point id; refuses an id two tasks of different texts share."""
    by_point: dict[str, Mapping[str, Any]] = {}
    ambiguous: dict[str, None] = {}
    for task in tasks:
        text = curator_text(task)
        if text is None:
            continue
        task_id = str(task.get('id', ''))
        point_id = TaskCurator._point_id(project_id, task_id)
        seen = by_point.setdefault(point_id, task)
        if curator_text(seen) != text:
            ambiguous[task_id] = None
    if ambiguous:
        raise CuratorTaskIdAmbiguous(collection, sorted(ambiguous))
    return tuple(by_point.items())


@dataclass(frozen=True)
class _VerbatimRestore:
    """A Qdrant collection recreated exactly as backed up: its config, payload indexes, ids, payloads and vectors."""

    container: BackupContainer
    records: None = None

    async def write(self, ctx: _WriteContext) -> ApplyReportRow:
        await recreate_collection(ctx.stores.qdrant, self.container, dims=ctx.dims)
        points = (
            PointWrite(point.id, point.vector, point.payload)
            for chunk in ctx.backup.iter_points(self.container.name, chunk_size=_CHUNK)
            for point in chunk
        )
        written = await upsert_points(
            ctx.stores.qdrant, self.container.name, points, family=self.container.family, dims=ctx.dims,
        )
        return ApplyReportRow(self.container.family, self.container.name, None, written)


@dataclass(frozen=True)
class _Drop:
    """An unrooted curator collection: it has no task store to rebuild from, so a re-embed drops it."""

    container: BackupContainer
    records: None = None

    async def write(self, ctx: _WriteContext) -> ApplyReportRow:
        await ctx.stores.qdrant.delete_collection(self.container.name)
        return ApplyReportRow(self.container.family, self.container.name, None, 0, dropped=True)


@dataclass(frozen=True)
class _GraphRewrite:
    """One graph vector property rewritten in place, record by record."""

    prop: GraphVectorProperty
    records: _Records

    @classmethod
    async def plan(cls, stores: EngineStores, graph: str, prop: GraphVectorProperty, paging: GraphPaging) -> _GraphRewrite:
        texts = await read_graph_texts(stores.graph_access, graph, prop, paging=paging)
        if not texts.completeness.complete:
            raise IncompleteEnumerationError(
                f'reembed.apply(group_id={graph!r}): the read of {prop.name} texts was incomplete '
                f'(incomplete_kind={texts.completeness.incomplete_kind!r}), so apply would leave records at the old width'
            )
        return cls(prop, _Records(ContainerFamily.GRAPH, graph, prop.name, texts.records))

    async def write(self, ctx: _WriteContext) -> ApplyReportRow:
        graph = ctx.stores.graph_access.graph(self.records.container)
        written = 0
        for start in range(0, len(self.records.records), _CHUNK):
            chunk = self.records.records[start:start + _CHUNK]
            vectors = ctx.resolver.vectors(self.records, chunk)
            rows = [
                VectorRow(graph_uuid(record.record_id), vector) for record, vector in zip(chunk, vectors, strict=True)
            ]
            written += await write_graph_vectors(graph, self.prop, rows, width=ctx.dims)
        return ApplyReportRow(ContainerFamily.GRAPH, self.records.container, self.prop.name, written)


async def _plan(
    mode: ApplyMode,
    config: FusedMemoryConfig,
    registry: ResolvedRegistry,
    stores: EngineStores,
    backup: BackupStore,
    paging: GraphPaging,
) -> list[_Unit]:
    """The backup's containers as units of work. Only a re-embed reads the live scope: a restore never depends on it."""
    containers = backup.containers()
    if mode is ApplyMode.REEMBED:
        await _require_matches_live_scope(config, registry, stores, backup, containers)
    units: list[_Unit] = []
    for container in containers:
        if container.role is BackupRole.GRAPH:
            units.extend([
                await _GraphRewrite.plan(stores, container.name, prop, paging) for prop in GRAPH_VECTOR_PROPERTIES
            ])
        elif mode is ApplyMode.RESTORE:
            units.append(_VerbatimRestore(container))
        else:
            units.append(await _reembed_collection(container, backup))
    return units


async def _reembed_collection(container: BackupContainer, backup: BackupStore) -> _Unit:
    match container.role:
        case BackupRole.MEM0:
            return _Mem0Rewrite.plan(container, backup)
        case BackupRole.CURATOR:
            return await _CuratorRebuild.plan(container)
        case BackupRole.UNROOTED_CURATOR:
            return _Drop(container)
        case _:
            raise ValueError(f'{container.role} container {container.name!r} is not a Qdrant collection')


async def _require_matches_live_scope(
    config: FusedMemoryConfig,
    registry: ResolvedRegistry,
    stores: EngineStores,
    backup: BackupStore,
    containers: Sequence[BackupContainer],
) -> None:
    """Every live in-scope and unrooted container must be in the backup under its live role.

    One the backup lacks would stay at the old width. One held under another role would be dropped,
    or rebuilt from a stale project root.
    """
    scope = await read_scope(config, registry, stores)
    held = {(container.family, container.name): container.role for container in containers}
    live = [
        *((BackupRole.MEM0, name) for name in scope.qdrant_mem0),
        *((BackupRole.CURATOR, curator.collection) for curator in scope.qdrant_curator),
        *((BackupRole.UNROOTED_CURATOR, name) for name in scope.unrooted_curator),
        *((BackupRole.GRAPH, name) for name in scope.graphs),
    ]
    missing = [(role.family, name) for role, name in live if (role.family, name) not in held]
    if missing:
        raise BackupDoesNotCover(backup.path, missing)
    drifts = [
        RoleDrift(name, backed_up=held[role.family, name], live=role)
        for role, name in live
        if held[role.family, name] is not role
    ]
    if drifts:
        raise BackupRoleDrift(backup.path, drifts)


async def run_apply(
    config: FusedMemoryConfig,
    registry: ResolvedRegistry,
    stores: EngineStores,
    *,
    target: EmbedderSpec,
    backup: BackupStore,
    source: VectorSource,
    client: SpecClient,
    paging: GraphPaging = DEFAULT_PAGING,
) -> ApplyReport:
    """Plan every container, resolve every record's vector, and only then write; each refusal precedes every write."""
    backup.require_complete()
    source_identity = (source.identity.model, source.identity.dims)
    if source_identity != (target.model, target.dims):
        raise SourceIdentityMismatch(source=source_identity, target=(target.model, target.dims))
    mode = apply_mode(backup.identity, target)
    units = await _plan(mode, config, registry, stores, backup, paging)
    resolver = _Resolver(source, client)
    await resolver.resolve([unit.records for unit in units if unit.records is not None])
    ctx = _WriteContext(stores, backup, resolver, target.dims)
    rows = [await unit.write(ctx) for unit in units]
    return ApplyReport(registry, mode, target, tuple(rows), resolver.embedded)
