"""Queries over the pin journal's projection in runs.db's events table.

orchestrator/src/orchestrator/pin_journal.py::PinJournalProjector writes these
rows; their payloads are decoded by shared/src/shared/pin_vocab.py, which reads
legacy rows and unrecognised sources as 'unknown'.  Consumers: the dashboard's
pin-queue read and pinned throughput (plans/dashboard-tasks-pin-queue-overhaul-prd.md
γ), and PRD 1's flow-telemetry rate series (η).

- :func:`pin_transitions_in_window`: pin, unpin, reorder and owner-change rows;
- :func:`pin_dispatch_cohorts_in_window`: the pin each task held at dispatch;
- :func:`latest_pin_blocked_by_task`: each requested task's newest pin_blocked;
- :func:`pin_coverage_checkpoint`: the newest membership checkpoint at or before an instant.

A transition's timestamp is the instant its write took the store's write lock,
so it follows seq order; still, a membership reconstructed from a checkpoint
must apply the transitions with ``seq > checkpoint.synced_seq`` in seq order,
not select or order them by timestamp.

Windows are ``since <= timestamp < until``; bounds must be timezone-aware.  A
row whose data is not a JSON object, or whose payload lacks a required key or
carries an unrecognised kind, raises
shared/src/shared/runs_read/events.py::MalformedEventRow naming the row, its
event type and the offending key or value.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import TypeVar

from shared.pin_vocab import (
    DispatchCohort,
    PinCheckpoint,
    PinTransitionReading,
    SourceReading,
    decode_checkpoint_event,
    decode_cohort_event,
    decode_transition_event,
)
from shared.run_events import EventType
from shared.runs_read.events import (
    EventRow,
    MalformedEventRow,
    events_of_types,
    newest_event_rows_per_task,
)
from shared.runs_read.query import RunsQuery

__all__ = [
    "PinBlockedRow",
    "PinBlocker",
    "PinCheckpointRow",
    "PinDispatchCohortRow",
    "PinTransitionRow",
    "latest_pin_blocked_by_task",
    "pin_coverage_checkpoint",
    "pin_dispatch_cohorts_in_window",
    "pin_transitions_in_window",
]

T = TypeVar("T")

_TRANSITION_TYPES = (
    EventType.task_pinned,
    EventType.task_unpinned,
    EventType.pin_queue_reordered,
    EventType.pin_owner_changed,
)


def _mutation_id(row: EventRow) -> str | None:
    value = row.data.get("mutation_id")
    return value if isinstance(value, str) else None


@dataclass(frozen=True)
class PinTransitionRow:
    """One projected pin transition; ``mutation_id`` is None on a legacy row."""

    event_id: int
    timestamp: datetime
    task_id: str | None
    mutation_id: str | None
    transition: PinTransitionReading

    @property
    def seq(self) -> int | None:
        return self.transition.seq

    @property
    def source(self) -> SourceReading | None:
        return self.transition.source


@dataclass(frozen=True)
class PinDispatchCohortRow:
    """One projected dispatch cohort."""

    event_id: int
    mutation_id: str | None
    cohort: DispatchCohort


@dataclass(frozen=True)
class PinBlocker:
    """A module lock that kept a pinned task from starting, and who held it."""

    module: str
    owner: str
    kind: str


@dataclass(frozen=True)
class PinBlockedRow:
    """A pin_blocked row: the pinned task, its order, whether it was the head, and its blockers."""

    event_id: int
    timestamp: datetime
    task_id: str
    pin_order: int | None
    head: bool
    blockers: tuple[PinBlocker, ...]


@dataclass(frozen=True)
class PinCheckpointRow:
    """A projected membership checkpoint."""

    event_id: int
    checkpoint: PinCheckpoint


def _decoded(row: EventRow, decode: Callable[[], T]) -> T:
    """*decode*'s result, with a payload it cannot read re-raised as MalformedEventRow naming *row*."""
    try:
        return decode()
    except KeyError as exc:
        raise MalformedEventRow(
            f"events row {row.id} ({row.event_type}): payload has no {exc.args[0]!r}",
        ) from exc
    except (ValueError, TypeError) as exc:
        raise MalformedEventRow(f"events row {row.id} ({row.event_type}): {exc}") from exc


def _transition(row: EventRow) -> PinTransitionRow:
    return PinTransitionRow(
        event_id=row.id,
        timestamp=row.timestamp,
        task_id=row.task_id,
        mutation_id=_mutation_id(row),
        transition=_decoded(row, lambda: decode_transition_event(str(row.event_type), row.data)),
    )


def _cohort(row: EventRow) -> PinDispatchCohortRow:
    return PinDispatchCohortRow(
        event_id=row.id,
        mutation_id=_mutation_id(row),
        cohort=_decoded(row, lambda: decode_cohort_event(row.data, task_id=str(row.task_id))),
    )


def _blocker(raw: object) -> PinBlocker:
    entry = raw if isinstance(raw, Mapping) else {}
    return PinBlocker(
        module=str(entry.get("module")), owner=str(entry.get("owner")), kind=str(entry.get("kind")),
    )


def _blocked(row: EventRow) -> PinBlockedRow:
    pin_order = row.data.get("pin_order")
    blockers = row.data.get("blockers")
    return PinBlockedRow(
        event_id=row.id,
        timestamp=row.timestamp,
        task_id=str(row.task_id),
        pin_order=pin_order if isinstance(pin_order, int) else None,
        head=bool(row.data.get("head")),
        blockers=tuple(_blocker(b) for b in blockers) if isinstance(blockers, list) else (),
    )


def pin_transitions_in_window(
    *, since: datetime, until: datetime, limit: int,
) -> RunsQuery[list[PinTransitionRow]]:
    """Projected pin transitions in the window, in id order, at most *limit*."""
    base = events_of_types(_TRANSITION_TYPES, since=since, until=until, limit=limit)

    def decode(rows: Sequence[sqlite3.Row]) -> list[PinTransitionRow]:
        return [_transition(row) for row in base.decode(rows)]

    return RunsQuery(base.sql, base.params, decode=decode)


def pin_dispatch_cohorts_in_window(
    *, since: datetime, until: datetime, limit: int,
) -> RunsQuery[list[PinDispatchCohortRow]]:
    """Projected dispatch cohorts in the window, in id order, at most *limit*."""
    base = events_of_types([EventType.pin_dispatch_cohort], since=since, until=until, limit=limit)

    def decode(rows: Sequence[sqlite3.Row]) -> list[PinDispatchCohortRow]:
        return [_cohort(row) for row in base.decode(rows)]

    return RunsQuery(base.sql, base.params, decode=decode)


def latest_pin_blocked_by_task(
    task_ids: Collection[str], *, since: datetime, limit: int,
) -> RunsQuery[Mapping[str, PinBlockedRow]]:
    """Each of *task_ids*' newest pin_blocked row since *since*, at most *limit* tasks."""
    base = newest_event_rows_per_task(
        EventType.pin_blocked, task_ids=task_ids, since=since, limit=limit,
    )

    def decode(rows: Sequence[sqlite3.Row]) -> Mapping[str, PinBlockedRow]:
        return MappingProxyType({
            blocked.task_id: blocked for blocked in map(_blocked, base.decode(rows))
        })

    return RunsQuery(base.sql, base.params, decode=decode)


def pin_coverage_checkpoint(*, as_of: datetime) -> RunsQuery[PinCheckpointRow | None]:
    """The newest pin_journal_checkpoint whose timestamp is at or before *as_of*, or None."""
    base = events_of_types(
        [EventType.pin_journal_checkpoint],
        until=as_of + _RESOLUTION, newest_first=True, limit=1,
    )

    def decode(rows: Sequence[sqlite3.Row]) -> PinCheckpointRow | None:
        found = base.decode(rows)
        if not found:
            return None
        row = found[0]
        return PinCheckpointRow(
            event_id=row.id, checkpoint=_decoded(row, lambda: decode_checkpoint_event(row.data)),
        )

    return RunsQuery(base.sql, base.params, decode=decode)


_RESOLUTION = timedelta(microseconds=1)
"""A stored timestamp's resolution: ``timestamp < as_of + _RESOLUTION`` is ``timestamp <= as_of``."""
