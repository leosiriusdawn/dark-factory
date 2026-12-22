"""Queries over runs.db's merge-lane events (contract C5, S22 theta).

Every constructor here composes over
shared/src/shared/runs_read/events.py::events_of_types: it takes that query's
SQL and params and decodes the rows through
shared/src/shared/runs_read/events.py::decode_event_row. So the event-type IN
list, the half-open ``since <= timestamp < until`` window, timestamp parsing
and payload decoding have events.py as their one home, and this module holds
no SQL text of its own.

- :func:`merge_attempts_in_window` reads ``merge_attempt`` rows as
  :class:`MergeAttemptRow`;
- :func:`train_lifecycle_events` reads the :data:`TRAIN_LIFECYCLE` rows,
  newest first;
- :func:`train_throughput_counts` counts ``train_merged`` and
  ``merge_attempt`` rows in one statement;
- :func:`chain_telemetry_in_window` summarises ``merge_verify`` and
  ``merge_finalized`` payloads through
  shared/src/shared/chain_telemetry.py::summarize_chain_telemetry.

The malformed-row rule, stated once: a row the producer could not have
written is named, never skipped. A payload that is not a JSON object, a
``merge_attempt`` with no outcome string or whose timestamp carries no
offset, and a ``train_merged`` whose ``member_task_ids`` is present but not
a list each raise
:class:`~shared.runs_read.events.MalformedEventRow` naming ``events row <id>``.
A skipped row would be silent; a named one is loud (INV-4).

Stdlib-only, plus shared.run_events, shared.merge_outcomes and
shared.chain_telemetry.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TypeVar

from shared.chain_telemetry import ChainTelemetry, summarize_chain_telemetry
from shared.merge_outcomes import OutcomeKind
from shared.run_events import EventType
from shared.runs_read.events import (
    EventRow,
    MalformedEventRow,
    decode_event_row,
    events_of_types,
)
from shared.runs_read.query import RunsQuery

__all__ = [
    'TRAIN_LIFECYCLE',
    'MergeAttemptRow',
    'TrainThroughputCounts',
    'chain_telemetry_in_window',
    'merge_attempts_in_window',
    'train_lifecycle_events',
    'train_throughput_counts',
]

T = TypeVar("T")

TRAIN_LIFECYCLE: tuple[EventType, ...] = (
    EventType.train_started,
    EventType.train_member_deferred,
    EventType.train_merged,
    EventType.train_derailed,
)
"""The atomic train lifecycle's event types, in lifecycle order."""

_OUTCOME_VALUES = frozenset(member.value for member in OutcomeKind)


@dataclass(frozen=True)
class MergeAttemptRow:
    """One ``merge_attempt`` row, typed.

    *outcome* is the :class:`OutcomeKind` member when the stored string names
    one, else the stored string (a retired code such as ``'superseded'``).
    *train_id* is None for a solo attempt. *duration_ms* is the events
    column, None when NULL.
    """

    id: int
    timestamp: datetime
    run_id: str | None
    task_id: str | None
    outcome: OutcomeKind | str
    train_id: str | None
    duration_ms: int | None


@dataclass(frozen=True)
class TrainThroughputCounts:
    """One window's train and solo landing counts.

    *trains_landed* counts ``train_merged`` rows and
    *tasks_landed_via_trains* sums their ``member_task_ids`` lengths (an
    absent key counts 0). *solo_done* counts done attempts with no train;
    the cas_retry attempts split by whether they carry a train.
    """

    trains_landed: int
    tasks_landed_via_trains: int
    solo_done: int
    train_cas_retries: int
    solo_cas_retries: int


def _over_events(
    types: Collection[EventType],
    decode: Callable[[list[EventRow]], T],
    *,
    since: datetime,
    until: datetime | None,
    newest_first: bool = False,
    limit: int | None = None,
) -> RunsQuery[T]:
    """events_of_types' statement for *types*, decoded row by row then by *decode*."""
    base = events_of_types(
        types, since=since, until=until, newest_first=newest_first, limit=limit,
    )

    def decode_rows(rows: Sequence[sqlite3.Row]) -> T:
        return decode([decode_event_row(row) for row in rows])

    return RunsQuery(base.sql, base.params, decode=decode_rows)


def _merge_attempt(event: EventRow) -> MergeAttemptRow:
    if event.timestamp.utcoffset() is None:
        raise MalformedEventRow(
            f"events row {event.id}: merge_attempt timestamp "
            f"{event.timestamp.isoformat()!r} carries no offset, but the producer "
            "always writes one"
        )
    outcome = event.data.get('outcome')
    if not isinstance(outcome, str):
        raise MalformedEventRow(
            f"events row {event.id}: merge_attempt data has no outcome string "
            f"(outcome={outcome!r}), but the producer always records one"
        )
    train_id = event.data.get('train_id')
    return MergeAttemptRow(
        id=event.id,
        timestamp=event.timestamp,
        run_id=event.run_id,
        task_id=event.task_id,
        outcome=OutcomeKind(outcome) if outcome in _OUTCOME_VALUES else outcome,
        train_id=None if train_id is None else str(train_id),
        duration_ms=event.duration_ms,
    )


def _merge_attempts(events: list[EventRow]) -> list[MergeAttemptRow]:
    return [_merge_attempt(event) for event in events]


def merge_attempts_in_window(
    *, since: datetime, until: datetime | None = None,
) -> RunsQuery[list[MergeAttemptRow]]:
    """``merge_attempt`` rows with ``since <= timestamp < until``, ordered by id."""
    return _over_events(
        [EventType.merge_attempt], _merge_attempts, since=since, until=until,
    )


def _as_list(events: list[EventRow]) -> list[EventRow]:
    return events


def train_lifecycle_events(
    *, since: datetime, until: datetime | None = None, limit: int | None = None,
) -> RunsQuery[list[EventRow]]:
    """The :data:`TRAIN_LIFECYCLE` rows of the window, newest first, at most *limit*."""
    return _over_events(
        TRAIN_LIFECYCLE, _as_list, since=since, until=until, newest_first=True, limit=limit,
    )


def _member_count(event: EventRow) -> int:
    if 'member_task_ids' not in event.data:
        return 0
    members = event.data['member_task_ids']
    if not isinstance(members, list):
        raise MalformedEventRow(
            f"events row {event.id}: train_merged member_task_ids is a "
            f"{type(members).__name__}, but the producer writes only lists"
        )
    return len(members)


def _throughput_counts(events: list[EventRow]) -> TrainThroughputCounts:
    trains_landed = tasks_landed = solo_done = train_retries = solo_retries = 0
    for event in events:
        if event.event_type is EventType.train_merged:
            trains_landed += 1
            tasks_landed += _member_count(event)
            continue
        attempt = _merge_attempt(event)
        if attempt.outcome is OutcomeKind.done and attempt.train_id is None:
            solo_done += 1
        elif attempt.outcome is OutcomeKind.cas_retry:
            if attempt.train_id is None:
                solo_retries += 1
            else:
                train_retries += 1
    return TrainThroughputCounts(
        trains_landed=trains_landed,
        tasks_landed_via_trains=tasks_landed,
        solo_done=solo_done,
        train_cas_retries=train_retries,
        solo_cas_retries=solo_retries,
    )


def train_throughput_counts(
    *, since: datetime, until: datetime | None = None,
) -> RunsQuery[TrainThroughputCounts]:
    """:class:`TrainThroughputCounts` over the window's ``train_merged`` and ``merge_attempt`` rows."""
    return _over_events(
        [EventType.train_merged, EventType.merge_attempt], _throughput_counts,
        since=since, until=until,
    )


def _chain_telemetry(events: list[EventRow]) -> ChainTelemetry:
    payloads: dict[EventType | str, list[Mapping[str, object]]] = {
        EventType.merge_verify: [], EventType.merge_finalized: [],
    }
    for event in events:
        payloads[event.event_type].append(event.data)
    return summarize_chain_telemetry(
        payloads[EventType.merge_verify], payloads[EventType.merge_finalized],
    )


def chain_telemetry_in_window(
    *, since: datetime, until: datetime | None = None,
) -> RunsQuery[ChainTelemetry]:
    """The window's deep-chain telemetry: its ``merge_verify`` and ``merge_finalized``
    payloads, in id order, summarised by summarize_chain_telemetry.

    Both types are read over the one window, so the items-landed numerator and
    the deep-verify denominator cover the same span.
    """
    return _over_events(
        [EventType.merge_verify, EventType.merge_finalized], _chain_telemetry,
        since=since, until=until,
    )
