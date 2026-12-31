"""Queries over runs.db's merge-lane events (contract C5, S22 theta).

Every constructor here composes over a constructor of
shared/src/shared/runs_read/events.py: most over ``events_of_types``, taking
that query's SQL and params and decoding the rows through
shared/src/shared/runs_read/events.py::decode_event_row, and the activity
read over ``newest_events_per_type``, decoding through its ``NewestEvents``.
So the event-type IN list, the half-open ``since <= timestamp < until``
window, timestamp parsing and payload decoding have events.py as their one
home, and this module holds no SQL text of its own.

- :func:`merge_attempts_in_window` reads ``merge_attempt`` rows as
  :class:`MergeAttemptRow`;
- :func:`train_lifecycle_events` reads the :data:`TRAIN_LIFECYCLE` rows,
  newest first;
- :func:`train_throughput_counts` counts ``train_merged`` and
  ``merge_attempt`` rows in one statement;
- :func:`chain_telemetry_in_window` summarises ``merge_verify``,
  ``merge_finalized``, ``merge_observation`` and ``merge_attempt`` payloads
  through shared/src/shared/chain_telemetry.py::summarize_chain_telemetry;
- :func:`merge_verify_activity_in_window` reads the newest rows of each of
  :data:`MERGE_VERIFY_ACTIVITY` with their window totals, composing over
  shared/src/shared/runs_read/events.py::newest_events_per_type, as
  :class:`MergeVerifyActivity`.

The malformed-row rule, stated once: a row the producer could not have
written is named, never skipped. A payload that is not a JSON object, a
``merge_attempt`` with no outcome string or whose timestamp carries no
offset, a ``train_merged`` that
shared/src/shared/train_merged.py::TrainMerged.from_event_data refuses, a
merge-verify activity row whose timestamp carries no offset or
whose optional key holds a type its producer never writes, and a
``merge_verify_cancelled`` with no cause string each raise
:class:`~shared.runs_read.events.MalformedEventRow` naming ``events row <id>``.
A skipped row would be silent; a named one is loud (INV-4).

Stdlib-only, plus shared.run_events, shared.merge_outcomes,
shared.chain_telemetry and shared.train_merged.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TypeVar

from shared.chain_telemetry import (
    ChainTelemetry,
    is_deep_chain,
    summarize_chain_telemetry,
    usable_chain_items,
)
from shared.merge_outcomes import OutcomeKind
from shared.run_events import EventType
from shared.runs_read.events import (
    EventRow,
    MalformedEventRow,
    NewestEvents,
    decode_event_row,
    events_of_types,
    newest_events_per_type,
)
from shared.runs_read.query import RunsQuery
from shared.train_merged import TrainLandingKind, TrainMerged

__all__ = [
    'MERGE_VERIFY_ACTIVITY',
    'TRAIN_LIFECYCLE',
    'MergeAttemptRow',
    'MergeVerifyActivity',
    'MergeVerifyRow',
    'TrainThroughputCounts',
    'VerdictVoidRow',
    'VerifyCancelRow',
    'chain_telemetry_in_window',
    'merge_attempts_in_window',
    'merge_verify_activity_in_window',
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

    *trains_landed* counts union ``train_merged`` rows and
    *tasks_landed_via_trains* sums their members. An attributed solo passer
    is a landing, not a train, so no count here includes it. *solo_done* counts done attempts with no train;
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


def _require_offset(event: EventRow) -> None:
    if event.timestamp.utcoffset() is None:
        raise MalformedEventRow(
            f"events row {event.id}: {event.event_type} timestamp "
            f"{event.timestamp.isoformat()!r} carries no offset, but the producer "
            "always writes one"
        )


def _require_merge_attempt_shape(event: EventRow) -> str:
    """The outcome string of a ``merge_attempt`` row its producer could have written.

    Raises :class:`~shared.runs_read.events.MalformedEventRow` for any other row.
    """
    _require_offset(event)
    outcome = event.data.get('outcome')
    if not isinstance(outcome, str):
        raise MalformedEventRow(
            f"events row {event.id}: merge_attempt data has no outcome string "
            f"(outcome={outcome!r}), but the producer always records one"
        )
    return outcome


def _merge_attempt(event: EventRow) -> MergeAttemptRow:
    outcome = _require_merge_attempt_shape(event)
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


def _train_merged(event: EventRow) -> TrainMerged:
    try:
        return TrainMerged.from_event_data(event.data, task_id=event.task_id)
    except ValueError as exc:
        raise MalformedEventRow(f"events row {event.id}: train_merged {exc}") from exc


def _throughput_counts(events: list[EventRow]) -> TrainThroughputCounts:
    trains_landed = tasks_landed = solo_done = train_retries = solo_retries = 0
    for event in events:
        if event.event_type is EventType.train_merged:
            landing = _train_merged(event)
            if landing.kind is TrainLandingKind.UNION:
                trains_landed += 1
                tasks_landed += len(landing.member_task_ids)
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


_CHAIN_TELEMETRY_TYPES: tuple[EventType, ...] = (
    EventType.merge_verify,
    EventType.merge_finalized,
    EventType.merge_observation,
    EventType.merge_attempt,
)


def _chain_telemetry(events: list[EventRow]) -> ChainTelemetry:
    payloads: dict[EventType | str, list[Mapping[str, object]]] = {
        event_type: [] for event_type in _CHAIN_TELEMETRY_TYPES
    }
    for event in events:
        if event.event_type is EventType.merge_attempt:
            _require_merge_attempt_shape(event)
        payloads[event.event_type].append(event.data)
    return summarize_chain_telemetry(
        payloads[EventType.merge_verify], payloads[EventType.merge_finalized],
        merge_observation_data=payloads[EventType.merge_observation],
        merge_attempt_data=payloads[EventType.merge_attempt],
    )


def chain_telemetry_in_window(
    *, since: datetime, until: datetime | None = None,
) -> RunsQuery[ChainTelemetry]:
    """The window's deep-chain telemetry: its ``merge_verify``, ``merge_finalized``,
    ``merge_observation`` and ``merge_attempt`` payloads, in id order, summarised
    by summarize_chain_telemetry.

    All four types are read over the one window, so every numerator and its
    denominator cover the same span. Each ``merge_attempt`` row's shape is
    checked first, so one the producer could not have written is named.
    """
    return _over_events(_CHAIN_TELEMETRY_TYPES, _chain_telemetry, since=since, until=until)


MERGE_VERIFY_ACTIVITY: tuple[EventType, ...] = (
    EventType.merge_verify,
    EventType.merge_verify_cancelled,
    EventType.verdict_voided,
)
"""The event types a merge verify's life records: its result, a cancel, a voided verdict."""


@dataclass(frozen=True)
class MergeVerifyRow:
    """One ``merge_verify`` row, typed; a key the row does not carry reads None.

    Rows written before the dispatch facts were recorded (task 8523) carry no
    *runner_reason* or *base_relation*, and rows before task 9908 no
    *chain_task_ids*, which keeps the stored order: the dispatching task, then
    its chain links. *chain_items* passes the chain-telemetry trust guard.
    """

    id: int
    timestamp: datetime
    task_id: str | None
    runner: str | None
    passed: bool | None
    duration_ms: int | None
    runner_reason: str | None
    base_relation: str | None
    chain_items: int | None
    chain_task_ids: tuple[str, ...] | None
    chain_id: str | None

    @property
    def deep(self) -> bool:
        """True when the verify exercised a deep chain, by the Deep chains card's rule."""
        return is_deep_chain(self.chain_items)


@dataclass(frozen=True)
class VerifyCancelRow:
    """One ``merge_verify_cancelled`` row: why the lane cancelled a running verify, and how far it got."""

    id: int
    timestamp: datetime
    task_id: str | None
    cause: str
    elapsed_ms: int | None
    fraction: float | None
    host: str | None


@dataclass(frozen=True)
class VerdictVoidRow:
    """One ``verdict_voided`` row: a verdict built on a dead base, and the site that killed it."""

    id: int
    timestamp: datetime
    task_id: str | None
    item_commit: str | None
    killer_site: str | None
    verify_elapsed_ms: int | None
    chain_id: str | None


@dataclass(frozen=True)
class MergeVerifyActivity:
    """The newest rows of each :data:`MERGE_VERIFY_ACTIVITY` type, newest first, with window totals.

    ``MergeVerifyActivity()`` is the no-data value.
    """

    verifies: tuple[MergeVerifyRow, ...] = ()
    verify_total: int = 0
    cancels: tuple[VerifyCancelRow, ...] = ()
    cancel_total: int = 0
    voids: tuple[VerdictVoidRow, ...] = ()
    void_total: int = 0


def _optional(
    event: EventRow,
    data: Mapping[str, object],
    key: str,
    accepts: Callable[[object], bool],
    written: str,
) -> object:
    """*data*[*key*], None when absent or null; a value of a type its producer never writes is named."""
    value = data.get(key)
    if value is None or accepts(value):
        return value
    raise MalformedEventRow(
        f"events row {event.id}: {event.event_type} {key} is a {type(value).__name__}, "
        f"but the producer writes only {written}"
    )


def _is_str(value: object) -> bool:
    return isinstance(value, str)


def _is_ms(value: object) -> bool:
    return type(value) is int


def _is_number(value: object) -> bool:
    return type(value) in (int, float)


def _is_str_list(value: object) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def _optional_str(event: EventRow, key: str) -> str | None:
    value = _optional(event, event.data, key, _is_str, "strings")
    return value if isinstance(value, str) else None


def _optional_ms(event: EventRow, key: str) -> int | None:
    value = _optional(event, event.data, key, _is_ms, "integer milliseconds")
    return value if isinstance(value, int) else None


def _optional_passed(event: EventRow) -> bool | None:
    value = _optional(event, event.data, 'passed', lambda v: type(v) is bool, "booleans")
    return value if isinstance(value, bool) else None


def _optional_fraction(event: EventRow) -> float | None:
    value = _optional(event, event.data, 'fraction', _is_number, "numbers")
    return float(value) if isinstance(value, (int, float)) else None


def _optional_task_ids(event: EventRow) -> tuple[str, ...] | None:
    value = _optional(event, event.data, 'chain_task_ids', _is_str_list, "lists of strings")
    return tuple(str(item) for item in value) if isinstance(value, list) else None


def _killer_site(event: EventRow) -> str | None:
    killer = _optional(
        event, event.data, 'killer', lambda v: isinstance(v, Mapping), "objects or null",
    )
    if not isinstance(killer, Mapping):
        return None
    site = _optional(event, killer, 'site', _is_str, "strings")
    return site if isinstance(site, str) else None


def _merge_verify(event: EventRow) -> MergeVerifyRow:
    _require_offset(event)
    return MergeVerifyRow(
        id=event.id,
        timestamp=event.timestamp,
        task_id=event.task_id,
        runner=_optional_str(event, 'runner'),
        passed=_optional_passed(event),
        duration_ms=_optional_ms(event, 'duration_ms'),
        runner_reason=_optional_str(event, 'runner_reason'),
        base_relation=_optional_str(event, 'base_relation'),
        chain_items=usable_chain_items(event.data),
        chain_task_ids=_optional_task_ids(event),
        chain_id=_optional_str(event, 'chain_id'),
    )


def _verify_cancel(event: EventRow) -> VerifyCancelRow:
    _require_offset(event)
    cause = event.data.get('cause')
    if not isinstance(cause, str):
        raise MalformedEventRow(
            f"events row {event.id}: merge_verify_cancelled data has no cause string "
            f"(cause={cause!r}), but the producer always records one"
        )
    return VerifyCancelRow(
        id=event.id,
        timestamp=event.timestamp,
        task_id=event.task_id,
        cause=cause,
        elapsed_ms=_optional_ms(event, 'elapsed_ms'),
        fraction=_optional_fraction(event),
        host=_optional_str(event, 'host'),
    )


def _verdict_void(event: EventRow) -> VerdictVoidRow:
    _require_offset(event)
    return VerdictVoidRow(
        id=event.id,
        timestamp=event.timestamp,
        task_id=event.task_id,
        item_commit=_optional_str(event, 'item_commit'),
        killer_site=_killer_site(event),
        verify_elapsed_ms=_optional_ms(event, 'verify_elapsed_ms'),
        chain_id=_optional_str(event, 'chain_id'),
    )


def _newest_first(events: Sequence[EventRow], event_type: EventType) -> list[EventRow]:
    return [event for event in reversed(events) if event.event_type is event_type]


def _activity(newest: NewestEvents) -> MergeVerifyActivity:
    return MergeVerifyActivity(
        verifies=tuple(
            _merge_verify(e) for e in _newest_first(newest.rows, EventType.merge_verify)
        ),
        verify_total=newest.totals[EventType.merge_verify],
        cancels=tuple(
            _verify_cancel(e)
            for e in _newest_first(newest.rows, EventType.merge_verify_cancelled)
        ),
        cancel_total=newest.totals[EventType.merge_verify_cancelled],
        voids=tuple(
            _verdict_void(e) for e in _newest_first(newest.rows, EventType.verdict_voided)
        ),
        void_total=newest.totals[EventType.verdict_voided],
    )


def merge_verify_activity_in_window(
    *, since: datetime, until: datetime | None = None, per_type: int,
) -> RunsQuery[MergeVerifyActivity]:
    """The newest *per_type* rows of each :data:`MERGE_VERIFY_ACTIVITY` type in
    ``since <= timestamp < until``, newest first, with each type's window total."""
    base = newest_events_per_type(
        MERGE_VERIFY_ACTIVITY, per_type=per_type, since=since, until=until,
    )

    def decode(rows: Sequence[sqlite3.Row]) -> MergeVerifyActivity:
        return _activity(base.decode(rows))

    return RunsQuery(base.sql, base.params, decode=decode)
