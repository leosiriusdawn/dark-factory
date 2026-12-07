"""Event-store reads that raise on any store failure instead of reading as "no rows".

EventStore's own reads are fire-safe: a locked, corrupt or schema-less runs.db
logs a warning and answers empty.  A gate that would fail OPEN on that empty
answer reads through here, so the failure reaches the gate's own fail-safe path.
"""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Collection
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from orchestrator.event_store import EventType

BUSY_TIMEOUT_SECS: float = 5.0


class EventReadError(Exception):
    """The events DB could not answer a strict read."""


def task_ids_with_event(db_path: str | os.PathLike[str], event_type: EventType) -> frozenset[str]:
    """Every task id that recorded *event_type* in any run; raises :class:`EventReadError` when the store cannot say.

    Opened read-only through a ``file:`` URI, so a wrong path is an error and never a new, empty store.
    """
    uri = f'{Path(db_path).resolve().as_uri()}?mode=ro'
    try:
        with closing(sqlite3.connect(uri, uri=True, timeout=BUSY_TIMEOUT_SECS)) as conn:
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


def latest_task_event(
    db_path: str | os.PathLike[str],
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
    uri = f'{Path(db_path).resolve().as_uri()}?mode=ro'
    try:
        with closing(sqlite3.connect(uri, uri=True, timeout=BUSY_TIMEOUT_SECS)) as conn:
            row = conn.execute(sql, params).fetchone()
    except sqlite3.Error as exc:
        raise EventReadError(f'cannot read the newest event of task {task_id!r} from {db_path}: {exc}') from exc
    if row is None:
        return None
    event_type, raw_timestamp, phase, role = row
    try:
        timestamp = datetime.fromisoformat(raw_timestamp)
    except (TypeError, ValueError) as exc:
        raise EventReadError(
            f'unparseable timestamp {raw_timestamp!r} on the newest event of task {task_id!r} in {db_path}'
        ) from exc
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=UTC)
    return TaskEvent(event_type=event_type, timestamp=timestamp, phase=phase, role=role)
