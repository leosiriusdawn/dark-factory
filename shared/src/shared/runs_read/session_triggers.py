"""Queries over the triggers runs.db's invocation_end rows record (contract C5).

Four constructors answer "which sessions did this record cause", one per
reference shape a trigger carries:

- :func:`sessions_caused_by_event`: a runs.db events row id;
- :func:`sessions_caused_by_escalation`: an escalation id;
- :func:`sessions_caused_by_merge_request`: a merge request id;
- :func:`sessions_caused_by_review_cycle`: a task's review cycle.

They share one decoder into :class:`TriggeredSession` values.
:func:`task_spend_by_trigger` totals one task's sessions per trigger kind.

The trigger's shape and invariants are
shared/src/shared/session_trigger.py::SessionTrigger, and every trigger read
here is parsed through it, so a row breaking them raises
:class:`MalformedTriggerRow` naming the row (INV-11). What each kind and
reference means is in OPERATIONS.md §"What caused an agent session".

Stdlib-only, plus the shared vocabularies.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from types import MappingProxyType

from shared.run_events import EventType
from shared.runs_read.events import EventRow, decode_event_row
from shared.runs_read.query import RunsQuery
from shared.session_trigger import SessionTrigger, TriggerKind

_SELECT = (
    "SELECT id, timestamp, run_id, task_id, event_type, phase, data, duration_ms, "
    "role, cost_usd FROM events "
    f"WHERE event_type = '{EventType.invocation_end.value}'"
)
_ORDER = " ORDER BY id"
_TOKEN_KEYS = ("input_tokens", "output_tokens", "cache_read_tokens", "cache_create_tokens")


class MalformedTriggerRow(ValueError):
    """An invocation_end row whose trigger breaks SessionTrigger's invariants; the message names the row."""


@dataclass(frozen=True)
class SessionTokens:
    """A session's token counts, present only when its row reports all four."""

    input_tokens: int
    output_tokens: int
    cache_read_tokens: int
    cache_create_tokens: int


@dataclass(frozen=True)
class TriggeredSession:
    """One agent session's invocation_end row with the trigger it recorded.

    *event_id* is the invocation_end row's own id. *cost_usd* and
    *duration_ms* are the row's columns, None when NULL.
    """

    event_id: int
    task_id: str | None
    role: str | None
    timestamp: datetime
    trigger: SessionTrigger
    cost_usd: float | None
    duration_ms: int | None
    tokens: SessionTokens | None


@dataclass(frozen=True)
class SpendTotals:
    """What a set of sessions spent. Token sums cover only the sessions that report tokens."""

    sessions: int = 0
    cost_usd: float = 0.0
    duration_ms: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_create_tokens: int = 0
    sessions_without_tokens: int = 0

    def plus(self, cost_usd: float | None, duration_ms: int | None, tokens: SessionTokens | None) -> SpendTotals:
        """These totals with one more session added."""
        added = replace(
            self,
            sessions=self.sessions + 1,
            cost_usd=self.cost_usd + (cost_usd or 0.0),
            duration_ms=self.duration_ms + (duration_ms or 0),
        )
        if tokens is None:
            return replace(added, sessions_without_tokens=added.sessions_without_tokens + 1)
        return replace(
            added,
            input_tokens=added.input_tokens + tokens.input_tokens,
            output_tokens=added.output_tokens + tokens.output_tokens,
            cache_read_tokens=added.cache_read_tokens + tokens.cache_read_tokens,
            cache_create_tokens=added.cache_create_tokens + tokens.cache_create_tokens,
        )


@dataclass(frozen=True)
class TriggerSpend:
    """One task's spend per trigger kind.

    *by_kind* holds only the kinds that have sessions, in TriggerKind order.
    *not_recorded* totals the rows that carry no trigger: they predate task
    12339, and are neither first_attempt nor unclassified.
    """

    task_id: str
    by_kind: Mapping[TriggerKind, SpendTotals]
    not_recorded: SpendTotals


def _tokens(data: Mapping[str, object]) -> SessionTokens | None:
    counts = [data.get(key) for key in _TOKEN_KEYS]
    reported = [c for c in counts if isinstance(c, int) and not isinstance(c, bool)]
    return SessionTokens(*reported) if len(reported) == len(_TOKEN_KEYS) else None


def _trigger(event: EventRow) -> SessionTrigger | None:
    payload = event.data.get("trigger")
    if payload is None:
        return None
    if not isinstance(payload, Mapping):
        raise MalformedTriggerRow(
            f"events row {event.id}: trigger is a JSON {type(payload).__name__}, "
            "but the producer writes only objects"
        )
    try:
        return SessionTrigger.from_event_data(payload)
    except ValueError as exc:
        raise MalformedTriggerRow(f"events row {event.id}: {exc}") from exc


def _triggered_session(row: sqlite3.Row) -> TriggeredSession:
    event = decode_event_row(row)
    trigger = _trigger(event)
    if trigger is None:
        raise MalformedTriggerRow(f"events row {event.id}: matched a trigger query but carries none")
    return TriggeredSession(
        event_id=event.id,
        task_id=event.task_id,
        role=row["role"],
        timestamp=event.timestamp,
        trigger=trigger,
        cost_usd=row["cost_usd"],
        duration_ms=event.duration_ms,
        tokens=_tokens(event.data),
    )


def _decode_sessions(rows: Sequence[sqlite3.Row]) -> tuple[TriggeredSession, ...]:
    return tuple(_triggered_session(row) for row in rows)


def _sessions_query(where: str, params: tuple[object, ...]) -> RunsQuery[tuple[TriggeredSession, ...]]:
    return RunsQuery(f"{_SELECT} AND {where}{_ORDER}", params, _decode_sessions)


def _require_row_id(name: str, value: object) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{name} must be an int, got {value!r}")
    if value < 1:
        raise ValueError(f"{name} must be >= 1, got {value!r}")
    return value


def _require_id(name: str, value: object) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a str, got {value!r}")
    if not value:
        raise ValueError(f"{name} must be non-empty, got {value!r}")
    return value


def sessions_caused_by_event(event_id: int) -> RunsQuery[tuple[TriggeredSession, ...]]:
    """The sessions whose trigger references the events row *event_id*, oldest first."""
    return _sessions_query(
        "json_extract(data, '$.trigger.event_id') = ?",
        (_require_row_id("event_id", event_id),),
    )


def sessions_caused_by_escalation(escalation_id: str) -> RunsQuery[tuple[TriggeredSession, ...]]:
    """The sessions whose trigger names *escalation_id* among its escalation ids, oldest first."""
    return _sessions_query(
        "EXISTS (SELECT 1 FROM json_each(events.data, '$.trigger.escalation_ids') "
        "WHERE json_each.value = ?)",
        (_require_id("escalation_id", escalation_id),),
    )


def sessions_caused_by_merge_request(request_id: str) -> RunsQuery[tuple[TriggeredSession, ...]]:
    """The sessions whose trigger references the merge request *request_id*, oldest first."""
    return _sessions_query(
        "json_extract(data, '$.trigger.merge_request_id') = ?",
        (_require_id("request_id", request_id),),
    )


def sessions_caused_by_review_cycle(
    task_id: str, cycle: int
) -> RunsQuery[tuple[TriggeredSession, ...]]:
    """Task *task_id*'s sessions caused by the issues of its review cycle *cycle*, oldest first."""
    return _sessions_query(
        f"task_id = ? AND json_extract(data, '$.trigger.kind') = '{TriggerKind.REVIEW_ISSUES.value}' "
        "AND json_extract(data, '$.trigger.review_cycle') = ?",
        (_require_id("task_id", task_id), _require_row_id("cycle", cycle)),
    )


def _spend_decoder(task_id: str) -> Callable[[Sequence[sqlite3.Row]], TriggerSpend]:
    def decode(rows: Sequence[sqlite3.Row]) -> TriggerSpend:
        by_kind: dict[TriggerKind, SpendTotals] = {}
        not_recorded = SpendTotals()
        for row in rows:
            event = decode_event_row(row)
            trigger = _trigger(event)
            cost, duration, tokens = row["cost_usd"], event.duration_ms, _tokens(event.data)
            if trigger is None:
                not_recorded = not_recorded.plus(cost, duration, tokens)
                continue
            kind = trigger.cause.kind
            by_kind[kind] = by_kind.get(kind, SpendTotals()).plus(cost, duration, tokens)
        ordered = {kind: by_kind[kind] for kind in TriggerKind if kind in by_kind}
        return TriggerSpend(task_id, MappingProxyType(ordered), not_recorded)

    return decode


def task_spend_by_trigger(task_id: str) -> RunsQuery[TriggerSpend]:
    """Task *task_id*'s session spend per trigger kind, plus the rows that recorded none."""
    _require_id("task_id", task_id)
    return RunsQuery(f"{_SELECT} AND task_id = ?{_ORDER}", (task_id,), _spend_decoder(task_id))
