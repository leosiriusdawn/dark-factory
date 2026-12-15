"""Queries over runs.db's events table (contract C5).

:func:`events_of_types` is the first events query; later reader families add
theirs here. Stdlib-only, plus shared.run_events for the vocabulary.
"""
from __future__ import annotations

import json
import sqlite3
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from shared.run_events import EventType
from shared.runs_read.query import RunsQuery, producer_timestamp, require_aware

_EVENT_TYPE_VALUES = frozenset(member.value for member in EventType)


@dataclass(frozen=True)
class EventRow:
    """One events row, typed.

    *event_type* is the :class:`EventType` member, or the stored string when
    it names no current member (a retired type in an old row). *data* is the
    read-only parsed payload.
    """

    id: int
    timestamp: datetime
    run_id: str | None
    task_id: str | None
    event_type: EventType | str
    data: Mapping[str, object]


def _event_type(value: str) -> EventType | str:
    return EventType(value) if value in _EVENT_TYPE_VALUES else value


def _payload(row_id: int, raw: str | None) -> Mapping[str, object]:
    parsed = json.loads(raw) if raw else {}
    if not isinstance(parsed, dict):
        raise ValueError(
            f"events row {row_id}: data is a JSON {type(parsed).__name__}, "
            "but the producer writes only objects"
        )
    return MappingProxyType(parsed)


def _decode_events(rows: Sequence[sqlite3.Row]) -> list[EventRow]:
    return [
        EventRow(
            id=row["id"],
            timestamp=datetime.fromisoformat(row["timestamp"]),
            run_id=row["run_id"],
            task_id=row["task_id"],
            event_type=_event_type(row["event_type"]),
            data=_payload(row["id"], row["data"]),
        )
        for row in rows
    ]


def events_of_types(
    types: Collection[EventType],
    *,
    since: datetime | None = None,
    until: datetime | None = None,
    task_ids: Collection[str] | None = None,
    newest_first: bool = False,
    limit: int | None = None,
) -> RunsQuery[list[EventRow]]:
    """Events of the given *types*, ``since <= timestamp < until``, ordered by id.

    Bounds must be timezone-aware; *task_ids* restricts to those tasks;
    *newest_first* orders by id descending; *limit* caps the count.
    """
    chosen = list(types)
    if not chosen:
        raise ValueError("events_of_types needs at least one EventType")
    for member in chosen:
        if not isinstance(member, EventType):
            raise TypeError(f"events_of_types takes EventType members, got {member!r}")
    require_aware("since", since)
    require_aware("until", until)
    if isinstance(task_ids, str):
        raise TypeError(
            f"task_ids must be a collection of task ids, got the str {task_ids!r}; "
            f"pass [{task_ids!r}] for one task"
        )
    if limit is not None and limit < 1:
        raise ValueError(f"limit must be at least 1, got {limit!r}")

    clauses = [f"event_type IN ({', '.join('?' for _ in chosen)})"]
    params: list[object] = [member.value for member in chosen]
    if since is not None:
        clauses.append("timestamp >= ?")
        params.append(producer_timestamp(since))
    if until is not None:
        clauses.append("timestamp < ?")
        params.append(producer_timestamp(until))
    if task_ids is not None:
        ids = list(task_ids)
        clauses.append(f"task_id IN ({', '.join('?' for _ in ids)})")
        params.extend(ids)
    sql = (
        "SELECT id, timestamp, run_id, task_id, event_type, data FROM events"
        f" WHERE {' AND '.join(clauses)}"
        f" ORDER BY id{' DESC' if newest_first else ''}"
    )
    if limit is not None:
        sql += " LIMIT ?"
        params.append(limit)
    return RunsQuery(sql=sql, params=tuple(params), decode=_decode_events)
