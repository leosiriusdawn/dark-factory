"""The re-embed cache: one SQLite file per (model, dims) identity, keyed on derived text.

``prepare`` fills it and apply reads it, so a key is the same derivation on both sides:
:meth:`CacheKey.of` is its one definition. Vectors are little-endian float32, which is
what both stores hold (FalkorDB Vectorf32, Qdrant float32). The conventional location
is a profile's artifacts dir, by default ``profiles.py::DEFAULT_ARTIFACTS_DIR``.
"""

from __future__ import annotations

import hashlib
import sqlite3
import struct
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Self, overload

from fused_memory.embedder.width import ContainerFamily, require_vector_width

_LOOKUP_CHUNK = 500

_SCHEMA = (
    'CREATE TABLE identity ('
    ' singleton INTEGER PRIMARY KEY CHECK (singleton = 1),'
    ' model TEXT NOT NULL, dims INTEGER NOT NULL, created_at TEXT NOT NULL)',
    'CREATE TABLE vectors ('
    ' model TEXT NOT NULL, family TEXT NOT NULL, text_sha256 TEXT NOT NULL,'
    ' vector BLOB NOT NULL, PRIMARY KEY (model, family, text_sha256)) WITHOUT ROWID',
)


@dataclass(frozen=True, slots=True)
class CacheKey:
    model: str
    family: ContainerFamily
    text_sha256: str

    @classmethod
    def of(cls, model: str, family: ContainerFamily, derived_text: str) -> CacheKey:
        return cls(model, family, text_sha256(derived_text))


@dataclass(frozen=True, slots=True)
class CacheIdentity:
    model: str
    dims: int


class NotACache(RuntimeError):
    def __init__(self, path: Path, reason: str) -> None:
        self.path = path
        super().__init__(f'{path} is not a re-embed cache: {reason}')


class CacheIdentityMismatch(RuntimeError):
    def __init__(self, path: Path, *, stored: CacheIdentity, requested: CacheIdentity) -> None:
        self.path = path
        self.stored = stored
        self.requested = requested
        super().__init__(
            f'cache {path} holds model {stored.model!r} at dims {stored.dims}; '
            f'requested model {requested.model!r} at dims {requested.dims}'
        )


class CacheModelMismatch(ValueError):
    def __init__(self, *, cache_model: str, key_model: str) -> None:
        super().__init__(f'cache holds model {cache_model!r}; the key names model {key_model!r}')


class EmbeddingCache:
    """Open with :meth:`open` or :meth:`open_existing`; use as a context manager."""

    def __init__(self, path: Path, conn: sqlite3.Connection, identity: CacheIdentity) -> None:
        self.path = path
        self.identity = identity
        self._conn = conn

    @classmethod
    def open(cls, path: Path, *, model: str, dims: int) -> EmbeddingCache:
        requested = CacheIdentity(model, dims)
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = _connect(path)
        try:
            if not _tables(conn):
                with conn:
                    for statement in _SCHEMA:
                        conn.execute(statement)
                    conn.execute(
                        'INSERT INTO identity VALUES (1, ?, ?, ?)',
                        (model, dims, datetime.now(UTC).isoformat()),
                    )
            stored = _read_identity(conn, path)
            if stored != requested:
                raise CacheIdentityMismatch(path, stored=stored, requested=requested)
        except BaseException:
            conn.close()
            raise
        return cls(path, conn, stored)

    @classmethod
    def open_existing(cls, path: Path) -> EmbeddingCache:
        if not path.is_file():
            raise NotACache(path, 'no such file')
        conn = _connect(path)
        try:
            identity = _read_identity(conn, path)
        except BaseException:
            conn.close()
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

    def __len__(self) -> int:
        (count,) = self._conn.execute('SELECT count(*) FROM vectors').fetchone()
        return count

    def get(self, key: CacheKey) -> list[float] | None:
        self._require_model(key)
        row = self._conn.execute(
            'SELECT vector FROM vectors WHERE model = ? AND family = ? AND text_sha256 = ?',
            (key.model, key.family.value, key.text_sha256),
        ).fetchone()
        return None if row is None else unpack_vector(row[0])

    def missing(self, keys: Iterable[CacheKey]) -> list[CacheKey]:
        wanted = list(dict.fromkeys(keys))
        stored = {
            CacheKey(self.identity.model, family, digest)
            for family, digests in self._family_chunks(wanted)
            for (digest,) in self._select_in('text_sha256', family, digests)
        }
        return [key for key in wanted if key not in stored]

    def get_many(self, keys: Iterable[CacheKey]) -> dict[CacheKey, list[float]]:
        """The vector of every stored key; an unstored key is absent."""
        return {
            CacheKey(self.identity.model, family, digest): unpack_vector(blob)
            for family, digests in self._family_chunks(list(dict.fromkeys(keys)))
            for digest, blob in self._select_in('text_sha256, vector', family, digests)
        }

    def put_many(self, vectors: Mapping[CacheKey, Sequence[float]]) -> None:
        """Store every vector in one transaction, after checking every key and width."""
        for key, vector in vectors.items():
            self._require_model(key)
            require_vector_width(
                len(vector), expected=self.identity.dims, family=key.family, container=str(self.path),
            )
        with self._conn:
            self._conn.executemany(
                'INSERT OR REPLACE INTO vectors VALUES (?, ?, ?, ?)',
                [
                    (key.model, key.family.value, key.text_sha256, pack_vector(vector))
                    for key, vector in vectors.items()
                ],
            )

    def _family_chunks(self, wanted: Sequence[CacheKey]) -> Iterator[tuple[ContainerFamily, list[str]]]:
        for key in wanted:
            self._require_model(key)
        for family in {key.family for key in wanted}:
            digests = [key.text_sha256 for key in wanted if key.family is family]
            for start in range(0, len(digests), _LOOKUP_CHUNK):
                yield family, digests[start:start + _LOOKUP_CHUNK]

    def _select_in(self, columns: str, family: ContainerFamily, digests: Sequence[str]) -> sqlite3.Cursor:
        return self._conn.execute(
            f'SELECT {columns} FROM vectors WHERE model = ? AND family = ? '
            f"AND text_sha256 IN ({','.join('?' * len(digests))})",
            (self.identity.model, family.value, *digests),
        )

    def _require_model(self, key: CacheKey) -> None:
        if key.model != self.identity.model:
            raise CacheModelMismatch(cache_model=self.identity.model, key_model=key.model)


def _connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path, check_same_thread=False)
    try:
        conn.execute('PRAGMA journal_mode=WAL')
    except sqlite3.DatabaseError as exc:
        conn.close()
        raise NotACache(path, str(exc)) from exc
    return conn


def _tables(conn: sqlite3.Connection) -> set[str]:
    return {name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}


def _read_identity(conn: sqlite3.Connection, path: Path) -> CacheIdentity:
    if not {'identity', 'vectors'} <= _tables(conn):
        raise NotACache(path, 'it has no identity and vectors tables')
    row = conn.execute('SELECT model, dims FROM identity WHERE singleton = 1').fetchone()
    if row is None:
        raise NotACache(path, 'its identity row is missing')
    return CacheIdentity(model=row[0], dims=row[1])


@overload
def text_sha256(derived_text: str) -> str: ...
@overload
def text_sha256(derived_text: None) -> None: ...
def text_sha256(derived_text: str | None) -> str | None:
    """The one digest of a derived text, keying the cache and recording each backup record's text; None stays None."""
    return None if derived_text is None else hashlib.sha256(derived_text.encode('utf-8')).hexdigest()


def pack_vector(vector: Sequence[float]) -> bytes:
    """Little-endian float32, the one vector encoding of the cache and the backup."""
    return struct.pack(f'<{len(vector)}f', *vector)


def unpack_vector(blob: bytes) -> list[float]:
    return list(struct.unpack(f'<{len(blob) // 4}f', blob))
