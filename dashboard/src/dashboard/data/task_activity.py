"""A project's task activity, read from its orchestrator run ledger.

ACCESS (PRD ``plans/dashboard-prd-lanes-prd.md`` §4.6). It reads the project's
``runs.db`` through the dashboard's read-only aiosqlite connection, so the
queries run off the event loop. The queries are the shared read model's
(:func:`activity_reads` names them):
shared/src/shared/runs_read/events.py::latest_event_per_task,
shared/src/shared/runs_read/events.py::tasks_with_event,
shared/src/shared/runs_read/events.py::first_event_at and
shared/src/shared/runs_read/task_results.py::latest_done_result_per_task,
whose fallback answers None for a store without a usable task_results table.

No clock read: the moving window's cutoff and the Datum's ``as_of`` are the
caller's *now*.
"""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Mapping
from datetime import datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import NamedTuple

import aiosqlite
from shared.project_layout import runs_db
from shared.run_events import EventType
from shared.runs_read.events import first_event_at, latest_event_per_task, tasks_with_event
from shared.runs_read.query import RunsQuery, SchemaTooOld, run_query_async
from shared.runs_read.task_results import DONE_OUTCOME, latest_done_result_per_task

from dashboard.data.datum import Datum, DatumState, unknown_datum
from dashboard.data.prd_view import MOVING_WINDOW_DAYS, TaskActivity
from dashboard.data.served_read import ServedRead
from dashboard.data.task_ids import parse_task_id
from dashboard.data.ttl_cache import TASK_ACTIVITY_POLICY, caches

# A project's activity is served without reading its runs.db again while it
# is younger than the TTL of ``ttl_cache.py::TASK_ACTIVITY_POLICY``.

ACTIVITY_FRESHNESS_BOUND_SECONDS = int(3 * TASK_ACTIVITY_POLICY.resolve_ttl())
"""The activity Datum's freshness bound, three TTLs."""

ACTIVITY_REQUEST_WAIT_SECONDS = 4.0
"""Longest a ``/prds`` request waits on an in-flight activity read before it is
served the last good activity (or unknown); the read still lands for the next poll."""

class ActivityReads(NamedTuple):
    """The read-model queries one activity read runs, by what each answers."""

    started: RunsQuery[Mapping[str, datetime]]
    completed_events: RunsQuery[Mapping[str, datetime]]
    ever_started: RunsQuery[frozenset[str]]
    first_event: RunsQuery[datetime | None]
    completed_results: RunsQuery[Mapping[str, datetime] | None]


def activity_reads(now: datetime) -> ActivityReads:
    """The queries of an activity read at *now*: its moving window ends there."""
    return ActivityReads(
        started=latest_event_per_task(
            EventType.task_started, since=now - timedelta(days=MOVING_WINDOW_DAYS),
        ),
        completed_events=latest_event_per_task(EventType.task_completed, outcome=DONE_OUTCOME),
        ever_started=tasks_with_event(EventType.task_started),
        first_event=first_event_at(),
        completed_results=latest_done_result_per_task(),
    )


async def acquire_activity(
    conn: aiosqlite.Connection | None,
    project_root: str | os.PathLike[str],
    *,
    now: datetime,
    wait_seconds: float | None = None,
    absent_reason: str | None = None,
) -> Datum[TaskActivity]:
    """*project_root*'s task activity as it reads at *now*; *conn* is its runs.db, if any.

    No runs.db is unknown: it reads the same as an unmounted volume. A
    runs.db without a ``task_results`` table carrying ``completed_at`` is a
    lower bound, its completions read from ``task_completed`` events alone. *absent_reason* says why *conn* is
    None when the caller knows better than a missing file. A store that
    cannot be read, or holds a row the read model refuses to decode, is
    unknown naming the runs.db and the failure.
    """
    store = runs_db(project_root)

    async def read() -> Datum[TaskActivity]:
        if conn is None:
            return unknown_datum(
                absent_reason or f'no runs.db at {store}', ACTIVITY_FRESHNESS_BOUND_SECONDS,
            )
        try:
            return await _measure(conn, store, now)
        # ValueError: a row the producer could not have written, named by the
        # read model's decode (MalformedEventRow among them), not a bug here.
        except (SchemaTooOld, sqlite3.Error, ValueError) as exc:
            return unknown_datum(
                f'runs.db at {store} could not be read: {type(exc).__name__}: {exc}',
                ACTIVITY_FRESHNESS_BOUND_SECONDS,
            )

    served: ServedRead[str, TaskActivity] = caches().task_activity
    return await served.serve(
        str(project_root), read, now=now,
        freshness_bound_seconds=ACTIVITY_FRESHNESS_BOUND_SECONDS, wait_seconds=wait_seconds,
    )


def clear_activity_state() -> None:
    """Forget every project's activity (test/admin hook)."""
    caches().task_activity.clear()


async def _measure(conn: aiosqlite.Connection, store: Path, now: datetime) -> Datum[TaskActivity]:
    reads = activity_reads(now)
    started = _by_task_id(await run_query_async(conn, reads.started))
    completed = _by_task_id(await run_query_async(conn, reads.completed_events))
    results = await run_query_async(conn, reads.completed_results)
    for task_id, at in _by_task_id(results or {}).items():
        if task_id not in completed or at > completed[task_id]:
            completed[task_id] = at
    activity = TaskActivity(
        started=MappingProxyType(started),
        completed=MappingProxyType(completed),
        ever_started=frozenset(
            task_id for raw_id in await run_query_async(conn, reads.ever_started)
            if (task_id := parse_task_id(raw_id)) is not None
        ),
        first_event_at=await run_query_async(conn, reads.first_event),
    )
    if results is not None:
        return Datum(activity, now, DatumState.FRESH, None, ACTIVITY_FRESHNESS_BOUND_SECONDS)
    return Datum(
        activity, now, DatumState.LOWER_BOUND,
        f'runs.db at {store} has no task_results table with a completed_at column, so '
        'completions are read from task_completed events alone',
        ACTIVITY_FRESHNESS_BOUND_SECONDS,
    )


def _by_task_id(latest: Mapping[str, datetime]) -> dict[int, datetime]:
    """*latest* keyed by numeric task id, skipping unnumbered tasks."""
    return {
        task_id: at for raw_id, at in latest.items()
        if (task_id := parse_task_id(raw_id)) is not None
    }
