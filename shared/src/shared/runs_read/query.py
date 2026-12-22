"""RunsQuery values and the executors that answer them (contract C5, D4, D4b).

A :class:`RunsQuery` is ``(sql, params, decode)`` plus optional column
requirements and a fallback variant. It holds no connection state, so one
query serves a sqlite3 script, the dashboard's pooled aiosqlite connection and
a caller running several queries on one snapshot.

The executors:

- :func:`read_runs_db` opens the store once per call through
  shared/src/shared/tasks_db_readonly.py::connect_ro and answers
  ``Read | Absent | Unreadable``. It never raises on ``sqlite3.Error``,
  ``OSError`` or a ``TaskDbUnreadable`` refusal.
- :func:`run_query` runs on a caller's connection and RAISES; the caller's
  opener owns the three-state mapping.
- :func:`read_runs_db_async` is the async form of :func:`read_runs_db`; with a
  caller's aiosqlite connection it runs there instead.
- :func:`run_query_async` is the async form of :func:`run_query`: on a
  caller's aiosqlite connection; raises.

A decode error propagates from all four (INV-11). The sync executors refuse
to run on a thread with a running event loop (INV-8), and the async ones
decode on a worker thread, so a large window's decode never stalls the
caller's loop.

Schema skew (D4b): before running, the executor probes ``pragma_table_info``
for each table the query's variants require, runs the first variant whose
requirements hold, and otherwise raises :class:`SchemaTooOld` (mapped to
``Unreadable(reason='schema older than <table>.<column>')``).

Stdlib-only at module level: aiosqlite is named only for type checking.
"""
from __future__ import annotations

import asyncio
import json
import re
import sqlite3
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Generic, TypeVar

from shared.tasks_db_readonly import (
    SqliteStore,
    TaskDbProblem,
    TaskDbUnreadable,
    connect_ro,
)

if TYPE_CHECKING:
    import aiosqlite

T = TypeVar("T")

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_PROBE_SQL = "SELECT name FROM pragma_table_info(?)"


@dataclass(frozen=True)
class Read(Generic[T]):
    """The query ran; *value* is its decoded answer."""

    value: T


@dataclass(frozen=True)
class Absent:
    """No file at *path*: no producer has written this store yet."""

    path: Path


@dataclass(frozen=True)
class Unreadable:
    """The store at *path* could not be read; *error_type* names the cause's class."""

    path: Path
    reason: str
    error_type: str


ReadResult = Read[T] | Absent | Unreadable


class SchemaTooOld(Exception):
    """The store lacks *table*.*column*, which every usable variant requires."""

    def __init__(self, table: str, column: str) -> None:
        self.table = table
        self.column = column
        super().__init__(f"schema older than {table}.{column}")


def require_aware(name: str, value: datetime | None) -> None:
    """Refuse a naive window bound, naming the parameter *name* and the value."""
    if value is not None and value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware, got naive {value!r}")


def producer_timestamp(value: datetime) -> str:
    """*value* in the producers' spelling: ``datetime.now(UTC).isoformat()``.

    runs.db timestamps are TEXT written by that call, so a window query
    compares them lexicographically; that is correct only when the bound is
    spelled the same way (UTC, ``+00:00``). Every windowed query builds its
    bounds here, so a change to the producers' spelling has one home.
    """
    return value.astimezone(UTC).isoformat()


def parse_producer_timestamp(text: str) -> datetime:
    """A runs.db timestamp *text* as an aware datetime: the dual of :func:`producer_timestamp`.

    The producers always write the offset, so a naive *text* is refused rather
    than guessed.
    """
    parsed = datetime.fromisoformat(text)
    if parsed.utcoffset() is None:
        raise ValueError(f"a runs.db timestamp must carry its offset (timestamp={text!r})")
    return parsed


def decode_first_timestamp(rows: Sequence[sqlite3.Row]) -> datetime | None:
    """The ``first_at`` column of an epoch query's one row, parsed; None when it is NULL.

    The epoch constructors select ``MIN(<timestamp>) AS first_at``.
    """
    first = rows[0]['first_at'] if rows else None
    return None if first is None else parse_producer_timestamp(first)


TASK_ID_IN_JSON_ARRAY = 'task_id IN (SELECT value FROM json_each(?))'
"""The WHERE fragment that keeps the task ids :func:`task_ids_param` binds to its ``?``."""


def task_ids_param(task_ids: Collection[str]) -> str:
    """*task_ids* as the one JSON-array parameter of :data:`TASK_ID_IN_JSON_ARRAY`.

    A bare str is refused: it is a collection of characters, not of ids.
    """
    if isinstance(task_ids, str):
        raise TypeError(
            f"task_ids must be a collection of task ids, got the str {task_ids!r}; "
            f"pass [{task_ids!r}] for one task"
        )
    return json.dumps([str(task_id) for task_id in task_ids])


def _no_requirements() -> Mapping[str, frozenset[str]]:
    return MappingProxyType({})


@dataclass(frozen=True)
class RunsQuery(Generic[T]):
    """One read of runs.db as a value.

    *decode* must be pure: it receives the fetched ``sqlite3.Row`` objects and
    returns the answer. *requires_columns* maps a table to the columns *sql*
    needs that an older store may lack; when one is missing the executor runs
    *fallback* instead, or reports the store as too old.
    """

    sql: str
    params: tuple[object, ...]
    decode: Callable[[Sequence[sqlite3.Row]], T]
    requires_columns: Mapping[str, frozenset[str]] = field(default_factory=_no_requirements)
    fallback: RunsQuery[T] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.params, tuple):
            raise TypeError(
                f"RunsQuery params must be a tuple, got {type(self.params).__name__}: "
                f"{self.params!r}"
            )
        frozen: dict[str, frozenset[str]] = {}
        for table, columns in self.requires_columns.items():
            if not isinstance(table, str) or not _IDENTIFIER.fullmatch(table):
                raise ValueError(
                    f"requires_columns table {table!r} is not an SQL identifier"
                )
            if isinstance(columns, str):
                raise TypeError(
                    f"requires_columns for table {table!r} must be a collection of "
                    f"column names, got the str {columns!r}"
                )
            column_set = frozenset(columns)
            if not column_set:
                raise ValueError(f"requires_columns names no column for table {table!r}")
            frozen[table] = column_set
        object.__setattr__(self, "requires_columns", MappingProxyType(frozen))


def _variants(query: RunsQuery[T]) -> list[RunsQuery[T]]:
    chain: list[RunsQuery[T]] = []
    variant: RunsQuery[T] | None = query
    while variant is not None:
        chain.append(variant)
        variant = variant.fallback
    return chain


def _required_tables(query: RunsQuery[T]) -> list[str]:
    return sorted({table for variant in _variants(query) for table in variant.requires_columns})


def _first_missing(
    variant: RunsQuery[T], probed: Mapping[str, frozenset[str]]
) -> tuple[str, str] | None:
    for table in sorted(variant.requires_columns):
        present = probed.get(table, frozenset())
        for column in sorted(variant.requires_columns[table]):
            if column not in present:
                return table, column
    return None


def _select_variant(
    query: RunsQuery[T], probed: Mapping[str, frozenset[str]]
) -> RunsQuery[T]:
    """The first variant whose requirements hold in *probed*; else SchemaTooOld.

    The refusal names the LAST variant's first missing (table, column) in
    sorted order.
    """
    missing: tuple[str, str] | None = None
    for variant in _variants(query):
        missing = _first_missing(variant, probed)
        if missing is None:
            return variant
    assert missing is not None
    raise SchemaTooOld(*missing)


def _refuse_on_the_event_loop(name: str) -> None:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise RuntimeError(
        f"{name} blocks on sqlite and was called on a thread running an event "
        "loop (INV-8); call it through asyncio.to_thread, or use "
        "read_runs_db_async"
    )


def _probe(conn: sqlite3.Connection, query: RunsQuery[T]) -> dict[str, frozenset[str]]:
    probed: dict[str, frozenset[str]] = {}
    for table in _required_tables(query):
        cursor = conn.cursor()
        try:
            cursor.row_factory = None
            probed[table] = frozenset(row[0] for row in cursor.execute(_PROBE_SQL, (table,)))
        finally:
            cursor.close()
    return probed


def _fetch(conn: sqlite3.Connection, query: RunsQuery[T]) -> tuple[RunsQuery[T], list[sqlite3.Row]]:
    variant = _select_variant(query, _probe(conn, query))
    cursor = conn.cursor()
    try:
        cursor.row_factory = sqlite3.Row
        rows = cursor.execute(variant.sql, variant.params).fetchall()
    finally:
        cursor.close()
    return variant, rows


def _unreadable(path: Path, exc: Exception) -> Unreadable:
    """The C5 three-state mapping of a failed read: one home for both executors."""
    return Unreadable(path, str(exc), type(exc).__name__)


def open_runs_db(path: str | Path) -> sqlite3.Connection:
    """Open a runs.db strictly read-only, or refuse with runs.db remedy prose."""
    return connect_ro(path, store=SqliteStore.RUNS)


def run_query(conn: sqlite3.Connection, query: RunsQuery[T]) -> T:
    """Run *query* on the caller's *conn* and return the decoded value.

    Raises :class:`SchemaTooOld` and ``sqlite3.Error``; the caller maps them.
    The connection's own ``row_factory`` is left as it was.
    """
    _refuse_on_the_event_loop("run_query")
    variant, rows = _fetch(conn, query)
    return variant.decode(rows)


def read_runs_db(path: str | Path, query: RunsQuery[T]) -> ReadResult[T]:
    """Open *path* once, run *query*, and answer Read, Absent or Unreadable."""
    _refuse_on_the_event_loop("read_runs_db")
    resolved = Path(path).resolve()
    try:
        conn = open_runs_db(resolved)
    except TaskDbUnreadable as exc:
        if exc.reason is TaskDbProblem.ABSENT:
            return Absent(exc.path)
        return _unreadable(exc.path, exc)
    except (sqlite3.Error, OSError) as exc:
        return _unreadable(resolved, exc)
    try:
        variant, rows = _fetch(conn, query)
    except (SchemaTooOld, sqlite3.Error, OSError) as exc:
        return _unreadable(resolved, exc)
    finally:
        conn.close()
    return Read(variant.decode(rows))


async def _fetch_async(
    conn: aiosqlite.Connection, query: RunsQuery[T]
) -> tuple[RunsQuery[T], list[sqlite3.Row]]:
    probed: dict[str, frozenset[str]] = {}
    for table in _required_tables(query):
        cursor = await conn.cursor()
        try:
            cursor.row_factory = None
            await cursor.execute(_PROBE_SQL, (table,))
            probed[table] = frozenset(row[0] for row in await cursor.fetchall())
        finally:
            await cursor.close()
    variant = _select_variant(query, probed)
    cursor = await conn.cursor()
    try:
        cursor.row_factory = sqlite3.Row
        await cursor.execute(variant.sql, variant.params)
        rows = list(await cursor.fetchall())
    finally:
        await cursor.close()
    return variant, rows


async def _decode_off_the_loop(variant: RunsQuery[T], rows: list[sqlite3.Row]) -> T:
    """*variant*'s decode of *rows*, on a worker thread: decode is pure (see RunsQuery)."""
    return await asyncio.to_thread(variant.decode, rows)


async def run_query_async(conn: aiosqlite.Connection, query: RunsQuery[T]) -> T:
    """Async :func:`run_query`: run *query* on the caller's aiosqlite *conn*.

    *conn* is opened on read_only_uri. Raises :class:`SchemaTooOld` and
    ``sqlite3.Error``; the caller maps them. The connection's own
    ``row_factory`` is left as it was. The rows are decoded on a worker thread.
    """
    variant, rows = await _fetch_async(conn, query)
    return await _decode_off_the_loop(variant, rows)


async def read_runs_db_async(
    conn: aiosqlite.Connection | None, query: RunsQuery[T], *, path: str | Path
) -> ReadResult[T]:
    """Async :func:`read_runs_db`.

    With *conn* None it runs :func:`read_runs_db` on a worker thread, so the
    refusal checks and their mapping have one home. With a caller's aiosqlite
    *conn* (opened on read_only_uri) it runs there, mapping failures the same
    way against *path*, and decodes the rows on a worker thread.
    """
    if conn is None:
        return await asyncio.to_thread(read_runs_db, path, query)
    resolved = Path(path).resolve()
    try:
        variant, rows = await _fetch_async(conn, query)
    except (SchemaTooOld, sqlite3.Error, OSError) as exc:
        return _unreadable(resolved, exc)
    return Read(await _decode_off_the_loop(variant, rows))
