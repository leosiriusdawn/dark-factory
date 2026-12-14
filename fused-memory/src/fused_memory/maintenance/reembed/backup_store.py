"""The re-embed backup: one SQLite file holding every in-scope record's vector, keyed by record.

A :class:`BackupWriter` fills ``<out>.partial`` and renames it onto ``out`` only once it is
marked complete, so a file at ``out`` that opens through :meth:`BackupStore.open_existing` is
always a finished restore point. Vectors are little-endian float32 (``cache.pack_vector``).
JSON stays inside this module: callers see typed containers, points and graph records.
"""

from __future__ import annotations

import json
import os
import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from types import TracebackType
from typing import Any, Self

from pydantic import TypeAdapter
from qdrant_client.models import CollectionConfig, PayloadIndexInfo

from fused_memory.embedder.width import ContainerFamily, require_vector_width
from fused_memory.maintenance.reembed.cache import pack_vector, unpack_vector

FORMAT_VERSION = 1
DEFAULT_READ_CHUNK = 1000
_LOOKUP_CHUNK = 500
_PARTIAL_SUFFIX = '.partial'
_PAYLOAD_SCHEMA = TypeAdapter(dict[str, PayloadIndexInfo])

_SCHEMA = (
    'CREATE TABLE manifest ('
    ' singleton INTEGER PRIMARY KEY CHECK (singleton = 1), format_version INTEGER NOT NULL,'
    ' model TEXT NOT NULL, dims INTEGER NOT NULL, created_at TEXT NOT NULL,'
    ' registry_json TEXT NOT NULL, complete INTEGER NOT NULL)',
    'CREATE TABLE containers ('
    ' family TEXT NOT NULL, container TEXT NOT NULL, role TEXT NOT NULL,'
    ' project_id TEXT, project_root TEXT, config_json TEXT, payload_schema_json TEXT NOT NULL,'
    ' PRIMARY KEY (family, container))',
    'CREATE TABLE qdrant_points ('
    ' collection TEXT NOT NULL, point_id_json TEXT NOT NULL, payload_json TEXT NOT NULL,'
    ' vector BLOB NOT NULL, text_sha256 TEXT, PRIMARY KEY (collection, point_id_json)) WITHOUT ROWID',
    'CREATE TABLE graph_vectors ('
    ' graph TEXT NOT NULL, property TEXT NOT NULL, uuid TEXT NOT NULL,'
    ' vector BLOB NOT NULL, text_sha256 TEXT, PRIMARY KEY (graph, property, uuid)) WITHOUT ROWID',
)

PointId = int | str
"""A Qdrant point id as the engine keeps it: an int stays an int, a uuid is its canonical str."""


class BackupRole(StrEnum):
    MEM0 = 'mem0'
    CURATOR = 'curator'
    UNROOTED_CURATOR = 'unrooted_curator'
    GRAPH = 'graph'

    @property
    def family(self) -> ContainerFamily:
        return _ROLE_FAMILY[self]


_ROLE_FAMILY = {
    BackupRole.MEM0: ContainerFamily.QDRANT_MEM0,
    BackupRole.CURATOR: ContainerFamily.QDRANT_CURATOR,
    BackupRole.UNROOTED_CURATOR: ContainerFamily.QDRANT_CURATOR,
    BackupRole.GRAPH: ContainerFamily.GRAPH,
}


@dataclass(frozen=True, slots=True)
class BackupIdentity:
    """The embedder every vector in the backup was made with."""

    model: str
    dims: int


@dataclass(frozen=True)
class BackupContainer:
    """One backed-up collection or graph. A Qdrant role carries its collection config; a rooted curator its project."""

    role: BackupRole
    name: str
    project_id: str | None = None
    project_root: str | None = None
    config: CollectionConfig | None = None
    payload_schema: Mapping[str, PayloadIndexInfo] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if (self.role is BackupRole.GRAPH) != (self.config is None):
            raise ValueError(f'{self.role} container {self.name!r}: a Qdrant role needs a config, a graph has none')
        if self.role is BackupRole.CURATOR and (self.project_id is None or self.project_root is None):
            raise ValueError(f'rooted curator container {self.name!r} needs its project_id and project_root')

    @property
    def family(self) -> ContainerFamily:
        return self.role.family

    @property
    def project(self) -> tuple[str, str]:
        """A rooted curator's (project_id, project_root)."""
        if self.project_id is None or self.project_root is None:
            raise ValueError(f'{self.role} container {self.name!r} has no project and root')
        return self.project_id, self.project_root


@dataclass(frozen=True, slots=True)
class BackupPoint:
    id: PointId
    payload: Mapping[str, Any]
    vector: Sequence[float]
    text_sha256: str | None


@dataclass(frozen=True, slots=True)
class BackupGraphRecord:
    uuid: str
    vector: Sequence[float]
    text_sha256: str | None


class BackupExists(RuntimeError):
    def __init__(self, path: Path) -> None:
        self.path = path
        super().__init__(f'{path} already exists; a backup never overwrites a file')


class NotABackup(RuntimeError):
    def __init__(self, path: Path, reason: str) -> None:
        self.path = path
        super().__init__(f'{path} is not a re-embed backup: {reason}')


class BackupIncomplete(RuntimeError):
    def __init__(self, path: Path, reason: str) -> None:
        self.path = path
        super().__init__(f'{path} is not a complete re-embed backup: {reason}')


def partial_path_for(path: Path) -> Path:
    return path.with_name(path.name + _PARTIAL_SUFFIX)


class BackupWriter:
    """Writes one backup to its partial; closing it before :meth:`mark_complete` discards the partial."""

    def __init__(self, path: Path, conn: sqlite3.Connection, identity: BackupIdentity) -> None:
        self.path = path
        self.identity = identity
        self._partial = partial_path_for(path)
        self._conn = conn
        self._containers: dict[str, BackupContainer] = {}
        self._complete = False

    @classmethod
    def create(
        cls, path: Path, *, identity: BackupIdentity, registry_status: Mapping[str, Any],
    ) -> BackupWriter:
        partial = partial_path_for(path)
        if path.exists():
            raise BackupExists(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            partial.open('x').close()
        except FileExistsError as exc:
            raise BackupExists(partial) from exc
        conn = sqlite3.connect(partial, check_same_thread=False)
        try:
            with conn:
                for statement in _SCHEMA:
                    conn.execute(statement)
                conn.execute(
                    'INSERT INTO manifest VALUES (1, ?, ?, ?, ?, ?, 0)',
                    (FORMAT_VERSION, identity.model, identity.dims, datetime.now(UTC).isoformat(),
                     json.dumps(dict(registry_status))),
                )
        except BaseException:
            conn.close()
            partial.unlink(missing_ok=True)
            raise
        return cls(path, conn, identity)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        self._conn.close()
        if not self._complete:
            self._partial.unlink(missing_ok=True)

    def add_container(self, container: BackupContainer) -> None:
        with self._conn:
            self._conn.execute(
                'INSERT INTO containers VALUES (?, ?, ?, ?, ?, ?, ?)',
                (
                    container.family.value, container.name, container.role.value,
                    container.project_id, container.project_root,
                    None if container.config is None else container.config.model_dump_json(),
                    _PAYLOAD_SCHEMA.dump_json(dict(container.payload_schema)).decode(),
                ),
            )
        self._containers[container.name] = container

    def write_points(self, collection: str, points: Sequence[BackupPoint]) -> None:
        family = self._container(collection, graph=False).family
        for point in points:
            require_vector_width(len(point.vector), expected=self.identity.dims, family=family, container=collection)
        with self._conn:
            self._conn.executemany(
                'INSERT INTO qdrant_points VALUES (?, ?, ?, ?, ?)',
                [
                    (collection, json.dumps(point.id), json.dumps(dict(point.payload)),
                     pack_vector(point.vector), point.text_sha256)
                    for point in points
                ],
            )

    def write_graph_records(self, graph: str, prop: str, records: Sequence[BackupGraphRecord]) -> None:
        self._container(graph, graph=True)
        for record in records:
            require_vector_width(
                len(record.vector), expected=self.identity.dims, family=ContainerFamily.GRAPH, container=graph,
            )
        with self._conn:
            self._conn.executemany(
                'INSERT INTO graph_vectors VALUES (?, ?, ?, ?, ?)',
                [(graph, prop, record.uuid, pack_vector(record.vector), record.text_sha256) for record in records],
            )

    def mark_complete(self) -> None:
        """Set the complete marker, close, and rename the partial onto the backup path."""
        with self._conn:
            self._conn.execute('UPDATE manifest SET complete = 1 WHERE singleton = 1')
        self._conn.close()
        if self.path.exists():
            raise BackupExists(self.path)
        os.replace(self._partial, self.path)
        self._complete = True

    def _container(self, name: str, *, graph: bool) -> BackupContainer:
        container = self._containers.get(name)
        if container is None or (container.role is BackupRole.GRAPH) != graph:
            kind = 'graph' if graph else 'Qdrant collection'
            raise KeyError(f'{name!r} was not added to this backup as a {kind} container')
        return container


@dataclass(frozen=True, slots=True)
class _Manifest:
    identity: BackupIdentity
    created_at: str
    registry_status: dict[str, Any]
    complete: bool


class BackupStore:
    """A complete backup, read-only. Open with :meth:`open_existing`; use as a context manager."""

    def __init__(self, path: Path, conn: sqlite3.Connection, manifest: _Manifest) -> None:
        self.path = path
        self.identity = manifest.identity
        self.created_at = manifest.created_at
        self.registry_status = manifest.registry_status
        self._conn = conn

    @classmethod
    def open_existing(cls, path: Path) -> BackupStore:
        if path.name.endswith(_PARTIAL_SUFFIX):
            raise BackupIncomplete(path, 'it is an unfinished partial')
        if not path.is_file():
            raise NotABackup(path, 'no such file')
        conn = sqlite3.connect(f'{path.resolve().as_uri()}?mode=ro', uri=True, check_same_thread=False)
        try:
            manifest = _read_manifest(conn, path)
            if not manifest.complete:
                raise BackupIncomplete(path, 'it carries no complete marker')
        except BaseException:
            conn.close()
            raise
        return cls(path, conn, manifest)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        self._conn.close()

    def require_complete(self) -> None:
        """Re-read the complete marker: the file must still be a finished restore point when it is restored from."""
        if not _read_manifest(self._conn, self.path).complete:
            raise BackupIncomplete(self.path, 'its complete marker is gone')

    def containers(self) -> list[BackupContainer]:
        rows = self._conn.execute(
            'SELECT role, container, project_id, project_root, config_json, payload_schema_json '
            'FROM containers ORDER BY family, container',
        )
        return [
            BackupContainer(
                BackupRole(role), name, project_id, project_root,
                None if config_json is None else CollectionConfig.model_validate_json(config_json),
                _PAYLOAD_SCHEMA.validate_json(schema_json),
            )
            for role, name, project_id, project_root, config_json, schema_json in rows
        ]

    def point_count(self, collection: str) -> int:
        (count,) = self._conn.execute(
            'SELECT count(*) FROM qdrant_points WHERE collection = ?', (collection,),
        ).fetchone()
        return count

    def graph_record_count(self, graph: str, prop: str) -> int:
        (count,) = self._conn.execute(
            'SELECT count(*) FROM graph_vectors WHERE graph = ? AND property = ?', (graph, prop),
        ).fetchone()
        return count

    def iter_points(self, collection: str, *, chunk_size: int = DEFAULT_READ_CHUNK) -> Iterator[list[BackupPoint]]:
        cursor = self._conn.execute(
            'SELECT point_id_json, payload_json, vector, text_sha256 FROM qdrant_points '
            'WHERE collection = ? ORDER BY point_id_json',
            (collection,),
        )
        while rows := cursor.fetchmany(chunk_size):
            yield [_point_from_row(row) for row in rows]

    def points_by_id(self, collection: str, ids: Sequence[PointId]) -> dict[PointId, BackupPoint]:
        """The backed-up point of every id the backup holds in *collection*, keyed by its own typed id; others are absent.

        An id matches only a point id of the same type: the str ``'1'`` never finds the int ``1``.
        """
        rows = self._select_in(
            'SELECT point_id_json, payload_json, vector, text_sha256 FROM qdrant_points WHERE collection = ?',
            (collection,), key_column='point_id_json', keys=_point_id_keys(ids),
        )
        points = (_point_from_row(row) for row in rows)
        return {point.id: point for point in points}

    def point_digests(self, collection: str, ids: Sequence[PointId]) -> dict[PointId, str | None]:
        """The recorded text digest of every id the backup holds in *collection*, reading no vector or payload.

        A point backed up textless answers None; an id the backup does not hold, or holds only under
        another type, is absent.
        """
        rows = self._select_in(
            'SELECT point_id_json, text_sha256 FROM qdrant_points WHERE collection = ?',
            (collection,), key_column='point_id_json', keys=_point_id_keys(ids),
        )
        return {json.loads(point_id): text_sha256 for point_id, text_sha256 in rows}

    def graph_records(self, graph: str, prop: str, uuids: Sequence[str]) -> dict[str, BackupGraphRecord]:
        """The backed-up record of every uuid the backup holds for (*graph*, *prop*); others are absent."""
        rows = self._select_in(
            'SELECT uuid, vector, text_sha256 FROM graph_vectors WHERE graph = ? AND property = ?',
            (graph, prop), key_column='uuid', keys=uuids,
        )
        return {uuid: BackupGraphRecord(uuid, unpack_vector(vector), text_sha256) for uuid, vector, text_sha256 in rows}

    def graph_digests(self, graph: str, prop: str, uuids: Sequence[str]) -> dict[str, str | None]:
        """The recorded text digest of every uuid the backup holds for (*graph*, *prop*), reading no vector.

        A record backed up textless answers None; a uuid the backup does not hold is absent.
        """
        rows = self._select_in(
            'SELECT uuid, text_sha256 FROM graph_vectors WHERE graph = ? AND property = ?',
            (graph, prop), key_column='uuid', keys=uuids,
        )
        return {uuid: text_sha256 for uuid, text_sha256 in rows}

    def iter_graph_records(
        self, graph: str, prop: str, *, chunk_size: int = DEFAULT_READ_CHUNK,
    ) -> Iterator[list[BackupGraphRecord]]:
        cursor = self._conn.execute(
            'SELECT uuid, vector, text_sha256 FROM graph_vectors WHERE graph = ? AND property = ? ORDER BY uuid',
            (graph, prop),
        )
        while rows := cursor.fetchmany(chunk_size):
            yield [BackupGraphRecord(uuid, unpack_vector(vector), text_sha256) for uuid, vector, text_sha256 in rows]

    def _select_in(
        self, select: str, params: tuple[str, ...], *, key_column: str, keys: Sequence[str],
    ) -> Iterator[tuple[Any, ...]]:
        """The rows of *select* whose *key_column* is one of *keys*, read in chunks of at most ``_LOOKUP_CHUNK`` keys."""
        wanted = list(dict.fromkeys(keys))
        for start in range(0, len(wanted), _LOOKUP_CHUNK):
            chunk = wanted[start:start + _LOOKUP_CHUNK]
            yield from self._conn.execute(
                f"{select} AND {key_column} IN ({','.join('?' * len(chunk))})", (*params, *chunk),
            )


def _point_id_keys(ids: Sequence[PointId]) -> list[str]:
    """Each id as its stored key; the JSON keeps the type, so an int id never matches a str one."""
    return [json.dumps(point_id) for point_id in ids]


def _point_from_row(row: tuple[str, str, bytes, str | None]) -> BackupPoint:
    point_id, payload, vector, text_sha256 = row
    return BackupPoint(json.loads(point_id), json.loads(payload), unpack_vector(vector), text_sha256)


def _read_manifest(conn: sqlite3.Connection, path: Path) -> _Manifest:
    try:
        tables = {name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    except sqlite3.DatabaseError as exc:
        raise NotABackup(path, str(exc)) from exc
    if not {'manifest', 'containers', 'qdrant_points', 'graph_vectors'} <= tables:
        raise NotABackup(path, 'it lacks the manifest, containers, qdrant_points and graph_vectors tables')
    row = conn.execute(
        'SELECT format_version, model, dims, created_at, registry_json, complete FROM manifest WHERE singleton = 1',
    ).fetchone()
    if row is None:
        raise NotABackup(path, 'its manifest row is missing')
    format_version, model, dims, created_at, registry_json, complete = row
    if format_version != FORMAT_VERSION:
        raise NotABackup(path, f'its format version is {format_version}; this engine reads {FORMAT_VERSION}')
    return _Manifest(BackupIdentity(model, dims), created_at, json.loads(registry_json), bool(complete))
