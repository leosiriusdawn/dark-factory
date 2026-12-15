"""The definition graph's cache of per-file source models, outside every tree (PRD A7.5, open question 13).

One sqlite file in the main checkout's untracked data directory, shared by every worktree of it. A part is
one blob's `source_model` wire form, keyed by the rule version, the interpreter's major.minor and the blob
id. The cache is derived state: a missing file is a cold start, and a part that no longer decodes is dropped
and re-modelled. Synchronous by design: only the lane command's own process uses it (INV-8).
"""

from __future__ import annotations

import json
import sqlite3
import sys
import zlib
from collections.abc import Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol

from shared.project_layout import main_checkout_of, orchestrator_data_dir
from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

from orchestrator.verify_cache.source_model import RULE_VERSION, SourceModel, from_wire, to_wire

GRAPH_PARTS_DB_NAME = 'verify_cache_graph.db'
PART_RETENTION = timedelta(days=30)

_BATCH = 500

_SCHEMA = """
CREATE TABLE IF NOT EXISTS parts (
    rule_version INTEGER NOT NULL,
    interpreter TEXT NOT NULL,
    oid TEXT NOT NULL,
    model BLOB NOT NULL,
    last_used TEXT NOT NULL,
    PRIMARY KEY (rule_version, interpreter, oid)
);
CREATE INDEX IF NOT EXISTS parts_last_used ON parts (last_used);
"""


class PartStoreError(RuntimeError):
    """The part store could not be read or written; the message names its file."""


def graph_parts_db_path(main_checkout: Path) -> Path:
    return orchestrator_data_dir(main_checkout) / GRAPH_PARTS_DB_NAME


def parts_store_for(path: Path) -> PartStore:
    """The store of the main checkout enclosing *path*; CheckoutRootError when there is none."""
    return PartStore(graph_parts_db_path(main_checkout_of(path)))


def _current_interpreter() -> str:
    return f'{sys.version_info.major}.{sys.version_info.minor}'


class PartCache(Protocol):
    """What the graph build needs of a part cache: the cached models among some oids, saving new ones, and pruning."""

    def load(self, oids: Sequence[str], now: datetime) -> dict[str, SourceModel]: ...

    def save(self, models: Mapping[str, SourceModel], now: datetime) -> None: ...

    def prune(self, now: datetime) -> int: ...


@dataclass(frozen=True)
class PartStore:
    db_path: Path
    rule_version: int = RULE_VERSION
    interpreter: str = field(default_factory=_current_interpreter)
    busy_timeout_ms: int = 5000

    def load(self, oids: Sequence[str], now: datetime) -> dict[str, SourceModel]:
        """The stored models among *oids*, each stamped used at *now*; undecodable parts are deleted."""
        if not self.db_path.exists():
            return {}
        loaded: dict[str, SourceModel] = {}
        broken: list[str] = []
        with self._connection() as conn:
            for batch in _batches(sorted(set(oids))):
                rows = conn.execute(
                    f'SELECT oid, model FROM parts WHERE rule_version = ? AND interpreter = ? AND oid IN ({_marks(batch)})',
                    (self.rule_version, self.interpreter, *batch),
                ).fetchall()
                for oid, blob in rows:
                    decoded = _decoded(blob)
                    if decoded is None:
                        broken.append(oid)
                    else:
                        loaded[oid] = decoded
            self._each_batch(conn, 'DELETE FROM parts WHERE {generation} AND oid IN ({marks})', broken)
            self._each_batch(
                conn, 'UPDATE parts SET last_used = ? WHERE {generation} AND oid IN ({marks})', list(loaded), _stamp(now)
            )
        return loaded

    def save(self, models: Mapping[str, SourceModel], now: datetime) -> None:
        stamp = _stamp(now)
        with self._connection() as conn:
            conn.executemany(
                'INSERT OR REPLACE INTO parts (rule_version, interpreter, oid, model, last_used) VALUES (?, ?, ?, ?, ?)',
                [(self.rule_version, self.interpreter, oid, _encoded(part), stamp) for oid, part in models.items()],
            )

    def prune(self, now: datetime) -> int:
        """Delete every part of another generation, and this generation's parts unused for PART_RETENTION."""
        if not self.db_path.exists():
            return 0
        with self._connection() as conn:
            cursor = conn.execute(
                'DELETE FROM parts WHERE rule_version != ? OR interpreter != ? OR last_used < ?',
                (self.rule_version, self.interpreter, _stamp(now - PART_RETENTION)),
            )
            return cursor.rowcount

    def _each_batch(self, conn: sqlite3.Connection, template: str, oids: list[str], *leading: str) -> None:
        for batch in _batches(oids):
            sql = template.format(generation='rule_version = ? AND interpreter = ?', marks=_marks(batch))
            conn.execute(sql, (*leading, self.rule_version, self.interpreter, *batch))

    def _connection(self) -> AbstractContextManager[sqlite3.Connection]:
        return _transaction(self.db_path, self.busy_timeout_ms)


class MemoizedParts:
    """A part cache over *backing* that keeps every model it loaded or saved for its own life, so builds of many
    trees in one process ask the backing store only for oids it has not seen."""

    def __init__(self, backing: PartCache) -> None:
        self._backing = backing
        self._models: dict[str, SourceModel] = {}

    def load(self, oids: Sequence[str], now: datetime) -> dict[str, SourceModel]:
        wanted = sorted(set(oids))
        unseen = [oid for oid in wanted if oid not in self._models]
        if unseen:
            self._models.update(self._backing.load(unseen, now))
        return {oid: self._models[oid] for oid in wanted if oid in self._models}

    def save(self, models: Mapping[str, SourceModel], now: datetime) -> None:
        self._backing.save(models, now)
        self._models.update(models)

    def prune(self, now: datetime) -> int:
        return self._backing.prune(now)


@contextmanager
def _transaction(db_path: Path, busy_timeout_ms: int) -> Iterator[sqlite3.Connection]:
    """One connection and one committed transaction; any sqlite failure becomes PartStoreError naming the file."""
    try:
        conn = _open(db_path, busy_timeout_ms)
    except (sqlite3.Error, OSError, RuntimeError) as exc:
        raise PartStoreError(f'graph part store {db_path}: {exc}') from exc
    try:
        with conn:
            yield conn
    except sqlite3.Error as exc:
        raise PartStoreError(f'graph part store {db_path}: {exc}') from exc
    finally:
        conn.close()


def _open(db_path: Path, busy_timeout_ms: int) -> sqlite3.Connection:
    """A connection with the durability pragmas, in-memory temp files (a sandbox may forbid /var/tmp) and the schema."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    try:
        apply_full_durability_pragmas_sync(conn, busy_timeout_ms=busy_timeout_ms)
        conn.execute('PRAGMA temp_store = MEMORY')
        conn.executescript(_SCHEMA)
    except BaseException:
        conn.close()
        raise
    return conn


def _encoded(part: SourceModel) -> bytes:
    return zlib.compress(json.dumps(to_wire(part), separators=(',', ':'), sort_keys=True).encode())


def _decoded(blob: object) -> SourceModel | None:
    if not isinstance(blob, bytes):
        return None
    try:
        return from_wire(json.loads(zlib.decompress(blob)))
    except (zlib.error, ValueError, TypeError):
        return None


def _stamp(moment: datetime) -> str:
    if moment.tzinfo is None:
        raise ValueError(f'graph part store needs an aware time, got {moment!r}')
    return moment.astimezone(UTC).isoformat(timespec='microseconds')


def _batches(items: Sequence[str]) -> Iterator[Sequence[str]]:
    for start in range(0, len(items), _BATCH):
        yield items[start : start + _BATCH]


def _marks(batch: Sequence[str]) -> str:
    return ', '.join('?' * len(batch))
