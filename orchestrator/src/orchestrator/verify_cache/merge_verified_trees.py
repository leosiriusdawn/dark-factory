"""The commits merge verifies ran on, read from runs.db strictly read-only (plans/verify-result-cache-prd-a7-per-test.md, leaf R2).

A merge_verify event's merge_sha is the commit its verify ran at; the report keys an observed pass's tests at
those commits. Its `schedule` block's per-file run-reason code is parsed here into a typed value, undecoded. Nothing here writes to runs.db, and no read failure raises: it becomes a value the report prints.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from shared.tasks_db_readonly import connect_readonly

from orchestrator.event_store import EventType
from orchestrator.merge_test_schedule.run_reason_code import RUN_REASONS_FIELD

#: How far a stored timestamp's text may sort from its instant: an offset of at most a day either way.
_LOOSE_BOUND = timedelta(days=1)


@dataclass(frozen=True)
class ScheduleRunReasons:
    """The `schedule` block's run-reason code and the digest of the enumeration it was written over, undecoded."""

    enumeration_digest: str
    code: str


@dataclass(frozen=True)
class NoScheduleBlock:
    """The event carries no run-reason code: no `schedule` block, or a block without the code."""


@dataclass(frozen=True)
class MalformedScheduleBlock:
    """The event's `schedule` block holds a run-reason code that is not as written; *reason* names the field."""

    reason: str


RunReasonsBlock = ScheduleRunReasons | NoScheduleBlock | MalformedScheduleBlock


@dataclass(frozen=True)
class MergeVerify:
    """One merge_verify event: its id, when it was written, its task, the commit it verified (None when unsaid),
    and its schedule block's run-reason code."""

    event_id: int
    at: datetime
    task_id: str | None
    merge_sha: str | None
    run_reasons: RunReasonsBlock = NoScheduleBlock()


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
            payload = _payload(data)
            verifies.append(MergeVerify(
                event_id, at, None if task_id is None else str(task_id), _merge_sha(payload), _run_reasons(payload)
            ))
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


def _payload(data: object) -> dict[str, object]:
    """The event data as a JSON object; empty for anything else, which says neither a commit nor a block."""
    if not isinstance(data, str):
        return {}
    try:
        payload = json.loads(data)
    except ValueError:
        return {}
    return payload if isinstance(payload, dict) else {}


def _merge_sha(payload: dict[str, object]) -> str | None:
    """The event's merge_sha when it is a string; None for anything else, a tree that cannot be read."""
    sha = payload.get('merge_sha')
    return sha if isinstance(sha, str) else None


def _run_reasons(payload: dict[str, object]) -> RunReasonsBlock:
    block = payload.get('schedule')
    if block is None:
        return NoScheduleBlock()
    if not isinstance(block, dict):
        return MalformedScheduleBlock(f'the schedule block is a {type(block).__name__}, not an object')
    if RUN_REASONS_FIELD not in block:
        return NoScheduleBlock()
    code, digest = block[RUN_REASONS_FIELD], block.get('enumeration_digest')
    if not isinstance(code, str):
        return MalformedScheduleBlock(f'{RUN_REASONS_FIELD} is a {type(code).__name__}, not a string')
    if not isinstance(digest, str):
        return MalformedScheduleBlock(f'enumeration_digest is a {type(digest).__name__}, not a string')
    return ScheduleRunReasons(digest, code)
