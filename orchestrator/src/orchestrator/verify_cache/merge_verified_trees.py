"""The commits merge verifies ran on, read from runs.db strictly read-only (plans/verify-result-cache-prd-a7-per-test.md, leaf R2).

A merge_verify event's merge_sha is the commit its verify ran at; the report keys an observed pass's tests at
those commits. Nothing here writes to runs.db, and no read failure raises: it becomes a value the report prints.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from shared.sqlite_readonly import connect_readonly

from orchestrator.event_store import EventType

#: How far a stored timestamp's text may sort from its instant: an offset of at most a day either way.
_LOOSE_BOUND = timedelta(days=1)


@dataclass(frozen=True)
class MergeVerify:
    """One merge_verify event: its id, when it was written, its task, and the commit it verified (None when unsaid)."""

    event_id: int
    at: datetime
    task_id: str | None
    merge_sha: str | None


@dataclass(frozen=True)
class MergeVerifies:
    """The merge_verify events read, in event id order."""

    verifies: tuple[MergeVerify, ...]


@dataclass(frozen=True)
class NoEvents:
    """No producer has written runs.db at *path*: the file or its events table is absent."""

    path: Path


@dataclass(frozen=True)
class EventsUnreadable:
    """runs.db at *path* exists but could not be read as an event store."""

    path: Path
    error: str


MergeVerifyRead = MergeVerifies | NoEvents | EventsUnreadable


def read_merge_verifies(runs_db: Path, since: datetime) -> MergeVerifyRead:
    """Every merge_verify event in *runs_db* written at or after *since*, in event id order."""
    if not runs_db.is_file():
        return NoEvents(runs_db)
    try:
        connection = connect_readonly(runs_db)
        try:
            if not _has_events_table(connection):
                return NoEvents(runs_db)
            rows = connection.execute(
                'SELECT id, timestamp, task_id, data FROM events WHERE event_type = ? AND timestamp >= ? ORDER BY id',
                (EventType.merge_verify.value, (since - _LOOSE_BOUND).astimezone(UTC).isoformat()),
            ).fetchall()
        finally:
            connection.close()
    except (sqlite3.Error, OSError) as exc:
        return EventsUnreadable(runs_db, f'{type(exc).__name__}: {exc}')
    verifies: list[MergeVerify] = []
    for event_id, timestamp, task_id, data in rows:
        at = _instant(timestamp)
        if at is None:
            return EventsUnreadable(runs_db, f'event {event_id}: timestamp {timestamp!r} is not an ISO 8601 time')
        if at >= since:
            verifies.append(MergeVerify(event_id, at, None if task_id is None else str(task_id), _merge_sha(data)))
    return MergeVerifies(tuple(verifies))


def _has_events_table(connection: sqlite3.Connection) -> bool:
    found = connection.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'events'").fetchone()
    return found is not None


def _instant(timestamp: object) -> datetime | None:
    """*timestamp* as an aware time, a naive one read as UTC (the event store writes UTC); None when it is no time."""
    if not isinstance(timestamp, str):
        return None
    try:
        moment = datetime.fromisoformat(timestamp)
    except ValueError:
        return None
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


def _merge_sha(data: object) -> str | None:
    """The event data's merge_sha when it is a string; None for anything else, a tree that cannot be read."""
    if not isinstance(data, str):
        return None
    try:
        payload = json.loads(data)
    except ValueError:
        return None
    sha = payload.get('merge_sha') if isinstance(payload, dict) else None
    return sha if isinstance(sha, str) else None
