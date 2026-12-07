"""Event-store reads that raise on any store failure instead of reading as "no rows".

EventStore's own reads are fire-safe: a locked, corrupt or schema-less runs.db
logs a warning and answers empty.  A gate that would fail OPEN on that empty
answer reads through here, so the failure reaches the gate's own fail-safe path.
"""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Collection, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from orchestrator.event_store import EventType

BUSY_TIMEOUT_SECS: float = 5.0


class EventReadError(Exception):
    """The events DB could not answer a strict read."""


def _read_only_uri(db_path: str | os.PathLike[str]) -> str:
    """A ``file:`` URI opening *db_path* read-only, so a wrong path is an error and never a new, empty store."""
    return f'{Path(db_path).resolve().as_uri()}?mode=ro'


def task_ids_with_event(db_path: str | os.PathLike[str], event_type: EventType) -> frozenset[str]:
    """Every task id that recorded *event_type* in any run; raises :class:`EventReadError` when the store cannot say."""
    try:
        with closing(sqlite3.connect(_read_only_uri(db_path), uri=True, timeout=BUSY_TIMEOUT_SECS)) as conn:
            rows = conn.execute(
                'SELECT DISTINCT task_id FROM events WHERE event_type = ? AND task_id IS NOT NULL',
                (event_type.value,),
            ).fetchall()
    except sqlite3.Error as exc:
        raise EventReadError(f'cannot read {event_type.value} rows from {db_path}: {exc}') from exc
    return frozenset(str(task_id) for (task_id,) in rows)


@dataclass(frozen=True)
class TaskEvent:
    """One events row as :func:`latest_task_event` reads it."""

    event_type: str
    timestamp: datetime
    phase: str | None
    role: str | None


class TaskEventReader:
    """Strict newest-event reads over one read-only runs.db connection, every read from one snapshot of the store."""

    def __init__(self, conn: sqlite3.Connection, db_path: str | os.PathLike[str]) -> None:
        self._conn = conn
        self._db_path = db_path

    def latest_task_event(
        self,
        run_id: str,
        task_id: str,
        *,
        only: EventType | None = None,
        exclude: Collection[EventType] = (),
    ) -> TaskEvent | None:
        """The newest row *task_id* wrote in *run_id*, or None when it wrote none; raises :class:`EventReadError` when the store cannot say.

        *only* keeps rows of that one type and *exclude* drops rows of those types.
        A row's timestamp without an offset reads as UTC, the zone EventStore writes in.
        """
        sql = 'SELECT event_type, timestamp, phase, role FROM events WHERE run_id = ? AND task_id = ?'
        params: list[str] = [run_id, task_id]
        if only is not None:
            sql += ' AND event_type = ?'
            params.append(only.value)
        excluded = [event_type.value for event_type in exclude]
        if excluded:
            sql += f' AND event_type NOT IN ({", ".join("?" * len(excluded))})'
            params.extend(excluded)
        sql += ' ORDER BY id DESC LIMIT 1'
        try:
            row = self._conn.execute(sql, params).fetchone()
        except sqlite3.Error as exc:
            raise EventReadError(
                f'cannot read the newest event of task {task_id!r} from {self._db_path}: {exc}'
            ) from exc
        if row is None:
            return None
        event_type, raw_timestamp, phase, role = row
        try:
            timestamp = datetime.fromisoformat(raw_timestamp)
        except (TypeError, ValueError) as exc:
            raise EventReadError(
                f'unparseable timestamp {raw_timestamp!r} on the newest event of task {task_id!r} in {self._db_path}'
            ) from exc
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=UTC)
        return TaskEvent(event_type=event_type, timestamp=timestamp, phase=phase, role=role)


@contextmanager
def task_event_reader(db_path: str | os.PathLike[str]) -> Iterator[TaskEventReader]:
    """A :class:`TaskEventReader` over *db_path*, closed on exit; raises :class:`EventReadError` when the store cannot be opened."""
    try:
        conn = sqlite3.connect(_read_only_uri(db_path), uri=True, timeout=BUSY_TIMEOUT_SECS, isolation_level=None)
    except sqlite3.Error as exc:
        raise EventReadError(f'cannot open {db_path}: {exc}') from exc
    with closing(conn):
        try:
            conn.execute('BEGIN')
        except sqlite3.Error as exc:
            raise EventReadError(f'cannot begin a read of {db_path}: {exc}') from exc
        yield TaskEventReader(conn, db_path)


def latest_task_event(
    db_path: str | os.PathLike[str],
    run_id: str,
    task_id: str,
    *,
    only: EventType | None = None,
    exclude: Collection[EventType] = (),
) -> TaskEvent | None:
    """:meth:`TaskEventReader.latest_task_event` over a connection of its own, for a caller with one read to make."""
    with task_event_reader(db_path) as reader:
        return reader.latest_task_event(run_id, task_id, only=only, exclude=exclude)
