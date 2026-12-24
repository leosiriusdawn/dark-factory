"""Queries over runs.db's events table (contract C5).

Two row constructors share one statement builder, ``_events_query``, which
holds the limit rule and builds its WHERE clause through the one clause
builder, ``_where_clause``, home of the window, type, task and cursor rules:

- :func:`events_of_types` reads rows of the given :class:`EventType` members;
- :func:`events_of_any_type` reads every row whatever its stored type,
  retired types included.

:func:`decode_event_row` is the one row decoder both use; a query module that
composes over :func:`events_of_types` (shared/src/shared/runs_read/merge_lane.py)
decodes its rows through it too.

One constructor returns rows and aggregates together:

- :func:`newest_events_per_type` is the newest rows of each type plus each
  type's window total, in one statement, over the same clause builder.

One constructor returns each task's newest row of one type:

- :func:`newest_event_rows_per_task`, newest first, over the same clause
  builder (shared/src/shared/runs_read/pin_history.py composes over it).

Three aggregate constructors answer the task-activity reads:

- :func:`latest_event_per_task` maps each task to its newest event of one type;
- :func:`tasks_with_event` is the set of tasks with an event of one type;
- :func:`first_event_at` is the earliest event of any type.

A row whose data is not a JSON object, or whose timestamp
``datetime.fromisoformat`` cannot parse, raises :class:`MalformedEventRow`
naming ``events row <id>`` (INV-2); a decode error propagates (C5 D4), and a
consumer can catch exactly that case, as with
shared/src/shared/runs_read/scheduler.py::MalformedSchedulerStateRow.

A row's timestamp without an offset decodes naive, so a consumer reading rows
judges it row by row (client-feed/src/client_feed/sources/events.py skips
such a row). An aggregate's timestamp, :func:`latest_event_per_task`'s MAX
or :func:`first_event_at`'s MIN, stands for rows no consumer sees, so it is
decoded by shared/src/shared/runs_read/query.py::parse_producer_timestamp,
which refuses a naive one: the rule every aggregate and task_results read uses.

Stdlib-only, plus shared.run_events for the vocabulary.
"""
from __future__ import annotations

import json
import sqlite3
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from shared.run_events import EventType
from shared.runs_read.query import (
    TASK_ID_IN_JSON_ARRAY,
    RunsQuery,
    decode_first_timestamp,
    parse_producer_timestamp,
    producer_timestamp,
    require_aware,
    task_ids_param,
)

_EVENT_TYPE_VALUES = frozenset(member.value for member in EventType)
_COLUMNS = "id, timestamp, run_id, task_id, event_type, phase, data, duration_ms"
_JOINED_COLUMNS = ", ".join(f"e.{column}" for column in _COLUMNS.split(", "))


class MalformedEventRow(ValueError):
    """An events row whose data or timestamp cannot be decoded; the message names the row."""


@dataclass(frozen=True)
class EventRow:
    """One events row, typed.

    *event_type* is the :class:`EventType` member, or the stored string when
    it names no current member (a retired type in an old row). *phase* is the
    stored phase column, None when NULL. *data* is the read-only parsed
    payload. *duration_ms* is the stored duration column, None when NULL.
    """

    id: int
    timestamp: datetime
    run_id: str | None
    task_id: str | None
    event_type: EventType | str
    phase: str | None
    data: Mapping[str, object]
    duration_ms: int | None = None


def _event_type(value: str) -> EventType | str:
    return EventType(value) if value in _EVENT_TYPE_VALUES else value


def _parse_timestamp(where: str, raw: str) -> datetime:
    """A row's timestamp: ISO-8601, naive when stored without an offset; *where* names the row."""
    try:
        return datetime.fromisoformat(raw)
    except (TypeError, ValueError) as exc:
        raise MalformedEventRow(f"{where}: timestamp {raw!r} is not ISO-8601") from exc


def _aggregate_timestamp(where: str, raw: str) -> datetime:
    """An aggregate's timestamp, through parse_producer_timestamp; *where* names the aggregate."""
    try:
        return parse_producer_timestamp(raw)
    except (TypeError, ValueError) as exc:
        raise MalformedEventRow(
            f"{where}: timestamp {raw!r} is not ISO-8601 carrying its offset"
        ) from exc


def _timestamp(row_id: int, raw: str) -> datetime:
    return _parse_timestamp(f"events row {row_id}", raw)


def _payload(row_id: int, raw: str | None) -> Mapping[str, object]:
    try:
        parsed = json.loads(raw) if raw else {}
    except ValueError as exc:
        raise MalformedEventRow(f"events row {row_id}: data is not JSON ({exc})") from exc
    if not isinstance(parsed, dict):
        raise MalformedEventRow(
            f"events row {row_id}: data is a JSON {type(parsed).__name__}, "
            "but the producer writes only objects"
        )
    return MappingProxyType(parsed)


def decode_event_row(row: sqlite3.Row) -> EventRow:
    """One fetched events row as an :class:`EventRow`.

    *row* carries the columns :func:`events_of_types` selects. Raises
    :class:`MalformedEventRow` naming ``events row <id>`` when its data is not
    a JSON object or its timestamp is not ISO-8601.
    """
    return EventRow(
        id=row["id"],
        timestamp=_timestamp(row["id"], row["timestamp"]),
        run_id=row["run_id"],
        task_id=row["task_id"],
        event_type=_event_type(row["event_type"]),
        phase=row["phase"],
        data=_payload(row["id"], row["data"]),
        duration_ms=row["duration_ms"],
    )


def _decode_events(rows: Sequence[sqlite3.Row]) -> list[EventRow]:
    return [decode_event_row(row) for row in rows]


def _require_member(constructor: str, member: object) -> EventType:
    if not isinstance(member, EventType):
        raise TypeError(f"{constructor} takes EventType members, got {member!r}")
    return member


def _where_clause(
    type_values: Sequence[str] | None,
    *,
    since: datetime | None,
    until: datetime | None,
    task_ids: Collection[str] | None = None,
    after_id: int | None = None,
) -> tuple[str, list[object]]:
    """The window, type, task and cursor rules as a WHERE clause ('' when none) and its params."""
    require_aware("since", since)
    require_aware("until", until)
    task_param = None if task_ids is None else task_ids_param(task_ids)
    clauses: list[str] = []
    params: list[object] = []
    if type_values is not None:
        clauses.append(f"event_type IN ({', '.join('?' for _ in type_values)})")
        params.extend(type_values)
    if since is not None:
        clauses.append("timestamp >= ?")
        params.append(producer_timestamp(since))
    if until is not None:
        clauses.append("timestamp < ?")
        params.append(producer_timestamp(until))
    if task_param is not None:
        clauses.append(TASK_ID_IN_JSON_ARRAY)
        params.append(task_param)
    if after_id is not None:
        clauses.append("id > ?")
        params.append(after_id)
    return (f" WHERE {' AND '.join(clauses)}" if clauses else ""), params


def _events_query(
    type_values: Sequence[str] | None,
    *,
    since: datetime | None,
    until: datetime | None,
    task_ids: Collection[str] | None,
    after_id: int | None,
    newest_first: bool,
    limit: int | None,
) -> RunsQuery[list[EventRow]]:
    """The row statement over :func:`_where_clause`: *type_values* None means every stored type."""
    if limit is not None and limit < 1:
        raise ValueError(f"limit must be at least 1, got {limit!r}")
    where, params = _where_clause(
        type_values, since=since, until=until, task_ids=task_ids, after_id=after_id,
    )
    sql = f"SELECT {_COLUMNS} FROM events{where}"
    sql += f" ORDER BY id{' DESC' if newest_first else ''}"
    if limit is not None:
        sql += " LIMIT ?"
        params.append(limit)
    return RunsQuery(sql=sql, params=tuple(params), decode=_decode_events)


def events_of_types(
    types: Collection[EventType],
    *,
    since: datetime | None = None,
    until: datetime | None = None,
    task_ids: Collection[str] | None = None,
    after_id: int | None = None,
    newest_first: bool = False,
    limit: int | None = None,
) -> RunsQuery[list[EventRow]]:
    """Events of the given *types*, ``since <= timestamp < until``, ordered by id.

    Bounds must be timezone-aware; *task_ids* restricts to those tasks;
    *after_id* keeps only rows with a higher id (a cursor); *newest_first*
    orders by id descending; *limit* caps the count.
    """
    chosen = _requested_types("events_of_types", types)
    return _events_query(
        [member.value for member in chosen],
        since=since, until=until, task_ids=task_ids, after_id=after_id,
        newest_first=newest_first, limit=limit,
    )


def events_of_any_type(
    *,
    since: datetime | None = None,
    until: datetime | None = None,
    task_ids: Collection[str] | None = None,
    after_id: int | None = None,
    newest_first: bool = False,
    limit: int | None = None,
) -> RunsQuery[list[EventRow]]:
    """Every event whatever its stored type, retired types included.

    The window, task, cursor, order and limit rules are
    :func:`events_of_types`'s.
    """
    return _events_query(
        None,
        since=since, until=until, task_ids=task_ids, after_id=after_id,
        newest_first=newest_first, limit=limit,
    )


@dataclass(frozen=True)
class NewestEvents:
    """The newest rows of each requested type, in id order, and each type's window total.

    *totals* maps every requested type to its count over the whole window, 0
    for a type with no row there, so ``rows`` of a type never outnumber its total.
    """

    rows: tuple[EventRow, ...]
    totals: Mapping[EventType, int]


def _requested_types(constructor: str, types: Collection[EventType]) -> list[EventType]:
    chosen = list(types)
    if not chosen:
        raise ValueError(f"{constructor} needs at least one EventType")
    for member in chosen:
        _require_member(constructor, member)
    return chosen


def newest_events_per_type(
    types: Collection[EventType],
    *,
    per_type: int,
    since: datetime | None = None,
    until: datetime | None = None,
) -> RunsQuery[NewestEvents]:
    """The newest *per_type* rows of each of *types*, ``since <= timestamp < until``.

    One statement, so the rows and the totals read one snapshot. The counting
    pass touches only ``(id, event_type)``; payloads are fetched for the
    listed rows alone. The window and type rules are :func:`events_of_types`'s.
    """
    chosen = _requested_types("newest_events_per_type", types)
    if per_type < 1:
        raise ValueError(f"per_type must be at least 1, got {per_type!r}")
    where, params = _where_clause(
        [member.value for member in chosen], since=since, until=until,
    )
    sql = (
        "WITH ranked AS ("
        "SELECT id, event_type, "
        "ROW_NUMBER() OVER (PARTITION BY event_type ORDER BY id DESC) AS rn, "
        "COUNT(*) OVER (PARTITION BY event_type) AS type_total "
        f"FROM events{where}) "
        f"SELECT {_JOINED_COLUMNS}, ranked.type_total AS type_total "
        "FROM ranked JOIN events AS e ON e.id = ranked.id "
        "WHERE ranked.rn <= ? ORDER BY e.id"
    )

    def decode(rows: Sequence[sqlite3.Row]) -> NewestEvents:
        totals = dict.fromkeys(chosen, 0)
        for row in rows:
            totals[EventType(row["event_type"])] = row["type_total"]
        return NewestEvents(
            rows=tuple(decode_event_row(row) for row in rows),
            totals=MappingProxyType(totals),
        )

    return RunsQuery(sql=sql, params=(*params, per_type), decode=decode)


def newest_event_rows_per_task(
    event_type: EventType,
    *,
    task_ids: Collection[str],
    since: datetime | None = None,
    limit: int,
) -> RunsQuery[list[EventRow]]:
    """The newest *event_type* row of each of *task_ids*, ``timestamp >= since``, newest first.

    A task's older rows never take a place under *limit*, however many there are.
    """
    member = _require_member("newest_event_rows_per_task", event_type)
    if limit < 1:
        raise ValueError(f"limit must be at least 1, got {limit!r}")
    where, params = _where_clause([member.value], since=since, until=None, task_ids=task_ids)
    sql = (
        "WITH ranked AS ("
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY task_id ORDER BY id DESC) AS rn "
        f"FROM events{where}) "
        f"SELECT {_JOINED_COLUMNS} FROM ranked JOIN events AS e ON e.id = ranked.id "
        "WHERE ranked.rn = 1 ORDER BY e.id DESC LIMIT ?"
    )
    return RunsQuery(sql=sql, params=(*params, limit), decode=_decode_events)


def _decode_latest(rows: Sequence[sqlite3.Row]) -> Mapping[str, datetime]:
    return MappingProxyType({
        row["task_id"]: _aggregate_timestamp(
            f"events latest row for task {row['task_id']}", row["latest_at"],
        )
        for row in rows
    })


def latest_event_per_task(
    event_type: EventType,
    *,
    since: datetime | None = None,
    outcome: str | None = None,
) -> RunsQuery[Mapping[str, datetime]]:
    """Each task's newest *event_type* timestamp, ``timestamp >= since``.

    Rows with no task are dropped. With *outcome*, only rows whose data's
    ``outcome`` equals it count; a row whose data is not valid JSON does not
    match and does not raise, so one bad payload cannot fail the read.
    """
    member = _require_member("latest_event_per_task", event_type)
    require_aware("since", since)
    clauses = ["event_type = ?", "task_id IS NOT NULL"]
    params: list[object] = [member.value]
    if since is not None:
        clauses.append("timestamp >= ?")
        params.append(producer_timestamp(since))
    if outcome is not None:
        clauses.append(
            "CASE WHEN json_valid(data) THEN json_extract(data, '$.outcome') END = ?"
        )
        params.append(outcome)
    return RunsQuery(
        sql=(
            "SELECT task_id, MAX(timestamp) AS latest_at FROM events "
            f"WHERE {' AND '.join(clauses)} GROUP BY task_id"
        ),
        params=tuple(params),
        decode=_decode_latest,
    )


def _decode_task_ids(rows: Sequence[sqlite3.Row]) -> frozenset[str]:
    return frozenset(row["task_id"] for row in rows)


def tasks_with_event(event_type: EventType) -> RunsQuery[frozenset[str]]:
    """The distinct ids of tasks with at least one *event_type* row."""
    member = _require_member("tasks_with_event", event_type)
    return RunsQuery(
        sql=(
            "SELECT DISTINCT task_id FROM events "
            "WHERE event_type = ? AND task_id IS NOT NULL"
        ),
        params=(member.value,),
        decode=_decode_task_ids,
    )


def first_event_at() -> RunsQuery[datetime | None]:
    """The earliest event's timestamp, of any stored type; None on an empty table."""
    return RunsQuery(
        sql="SELECT MIN(timestamp) AS first_at FROM events",
        params=(),
        decode=decode_first_timestamp,
    )
