"""Async queries for merge queue operational metrics.

Reads a project's orchestrator runs.db (the events table the MergeWorker
writes through EventStore) through the shared read model's merge-lane
constructors, shared/src/shared/runs_read/merge_lane.py, so the window, the
event types, timestamp parsing and the malformed-row rule have that module as
their one home and this one holds no SQL. A row the producer could not have
written fails its leg, naming the row, rather than being skipped or counted
under a label of its own.

Note on queue_depth_timeseries approximation
--------------------------------------------
The events table only records completions: ``EventStore.emit()`` is called
synchronously *after* an attempt finishes.  We therefore approximate
"queue depth" as the count of merge attempts per bucket, its width
chosen from ``BUCKET_LADDER`` by the window length (throughput proxy), *not*
true in-flight queue depth.  The MergeWorker's in-flight queue state is
in-memory and not persisted to the events table.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import math
import sqlite3
from bisect import bisect_right
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, TypedDict, TypeVar

import aiosqlite
import httpx
from shared.chain_telemetry import ChainTelemetry
from shared.quality_series.landings import UnrecognisedTrainEvent, recorded_landing_instants
from shared.run_events import EventType
from shared.runs_read.events import EventRow
from shared.runs_read.merge_lane import (
    MergeAttemptRow,
    MergeVerifyActivity,
    TrainThroughputCounts,
    chain_telemetry_in_window,
    merge_attempts_in_window,
    merge_verify_activity_in_window,
    train_lifecycle_events,
    train_throughput_counts,
)
from shared.runs_read.query import (
    Absent,
    Read,
    RunsQuery,
    Unreadable,
    open_runs_db,
    read_runs_db_async,
    run_query_async,
)
from shared.tasks_db_readonly import TaskDbUnreadable

from dashboard.data.chart_utils import ChartData
from dashboard.data.datum import Datum, DatumState, map_datum, unknown_datum
from dashboard.data.escalation_probe import probe_escalation_urls
from dashboard.data.mcp_fanout import FanoutFailureKind, PreformattedFanoutError, describe_exc
from dashboard.data.merge_chains import ReplyUnreadable, VerifyingNow, project_verifying_now
from dashboard.data.stats_utils import percentile
from dashboard.data.task_lookup import FETCHED_ROW_FRESHNESS_BOUND_SECONDS, TaskRef
from dashboard.data.utils import parse_utc, resolve_now, safe_gather_result

logger = logging.getLogger(__name__)


def _ts_sort_key(entry: dict) -> datetime:
    """Return a UTC-aware datetime sort key for a merge entry dict.

    Parses ``entry['timestamp']`` via :func:`parse_utc`.  Returns
    ``datetime.min`` (UTC-aware) on missing, None, or unparseable values so
    that malformed entries sort to the end of a descending sort.
    """
    try:
        return parse_utc(entry.get('timestamp')).astimezone(UTC)
    except (TypeError, ValueError):
        return datetime.min.replace(tzinfo=UTC)

# How many of a window's merge attempts the Recent-merges table shows
# (PRD open question 5). Measured 19 / 228 / 982 / 4901 events at
# 24h / 7d / 30d / all, so the cap never bites at the default 24h and bites
# from 7d — which is when "showing N of M" carries information.
RECENT_MERGES_CAP = 200

LIVE_QUEUE_FRESHNESS_BOUND_SECONDS = 30
"""How long a live queue reading stays fresh.

Equal to ``task_snapshot.FRESHNESS_BOUND_SECONDS`` and for the same reason:
it must outlast the route's own worst-case fan-out — the probes, then the
task lookup's deadline — so the routine slow path does not serve its own
probe stale. Ageing in the browser is the client's age badge's job.
"""

RUNS_DB_READ_FRESHNESS_BOUND_SECONDS = LIVE_QUEUE_FRESHNESS_BOUND_SECONDS
"""How long a runs.db window read stays fresh.

A window read is stamped at the route's ``render_at``, the same instant the
live probe is stamped, so it must outlast the same fan-out — hence the same
number, held once.
"""

TRAIN_EVENTS_CAP = 50
"""How many of a window's train lifecycle events the Train events table shows."""

RECENT_VERIFY_ROWS_CAP = 20
"""How many rows of EACH verify-activity type the Recent verifies list shows.

Per type: merge verifies, cancelled verifies and voided verdicts each get
this many. What bounds it is the ``/merge-queue?window=all`` payload budget
(dashboard/src/dashboard/payload_budgets.json), which every listed row counts
against.
"""


def _no_runs_db() -> Datum[Any]:
    """The reading of every runs.db leg for a project with no runs.db open."""
    return unknown_datum('no runs.db is open for this project', RUNS_DB_READ_FRESHNESS_BOUND_SECONDS)


@dataclass(frozen=True, slots=True)
class ProjectRunsDb:
    """One project's runs.db: the pool's connection to it, None when unopened, and the file it is.

    The connection and the path name one file, so the connection legs and
    the landing read cannot read two different runs.dbs, and an unreadable
    store's reason names the file that failed.
    """

    label: str
    db: aiosqlite.Connection | None
    path: Path


_Value = TypeVar('_Value')


async def _read_leg(
    store: ProjectRunsDb, query: RunsQuery[_Value], what: str, now: datetime,
) -> Datum[_Value]:
    """*query* answered on *store*'s pooled connection as one leg's Datum, FRESH at *now*.

    With no connection open the leg is unknown saying so; an unreadable store
    is unknown naming *what* was read and the failure. A malformed row
    propagates (shared/src/shared/runs_read/query.py: a decode error is
    loud), and the per-project build serves that leg unknown naming the row.
    """
    bound = RUNS_DB_READ_FRESHNESS_BOUND_SECONDS
    if store.db is None:
        return _no_runs_db()
    match await read_runs_db_async(store.db, query, path=store.path):
        case Read(value=value):
            return Datum(value, now, DatumState.FRESH, None, bound)
        case Unreadable(path=path, reason=reason, error_type=error_type):
            return unknown_datum(
                f'the {what} could not be read from runs.db at {path}: {error_type}: {reason}', bound,
            )
        case Absent(path=path):
            return unknown_datum(f'no runs.db file exists at {path}', bound)

# ---------------------------------------------------------------------------
# Adaptive bucket ladder: (max_hours | None, bucket_minutes)
# None as max_hours means "catch-all / no upper bound".
# ---------------------------------------------------------------------------
BUCKET_LADDER: tuple[tuple[int | None, int], ...] = (
    (24, 15),      # ≤ 24 h  → 15-min buckets  (≤  97 pts)
    (168, 60),     # ≤  7 d  → 60-min buckets  (≤ 169 pts)
    (720, 360),    # ≤ 30 d  →  6-h  buckets   (≤ 121 pts)
    (None, 1440),  # > 30 d  →  1-d  buckets   (≤ 3 651 pts, covers all=87 600 h)
)

TRAILING_WINDOW_LADDER: tuple[tuple[int | None, int], ...] = (
    (24, 6 * 60),          # ≤ 24 h → each point counts the trailing 6 h
    (14 * 24, 24 * 60),    # ≤ 14 d → each point counts the trailing day
    (None, 7 * 24 * 60),   # > 14 d → each point counts the trailing week
)
"""(max_window_hours | None, trailing_minutes): how far back each landing-rate point counts.

Every window ``dashboard/src/dashboard/api/window.py::WINDOW_DAYS`` offers is longer than
its tier's trailing window, so the newest point is not the window mean. The ladder alone does
not hold this (a window of 6 h or less would count its whole span);
``dashboard/tests/test_merge_queue_data.py::TestTrailingLandingRates::test_every_offered_window_is_longer_than_its_trailing_window``
enforces it for each offered window.
"""


def _bucket_minutes_for_window(hours: int) -> int:
    """Return the adaptive bucket width in minutes for the given window length.

    Iterates ``BUCKET_LADDER`` and returns the bucket width for the first tier
    whose ``max_hours`` bound is not exceeded.  The ladder's final entry has
    ``max_hours=None`` (catch-all), so this function always returns a value.

    Ladder (from ``BUCKET_LADDER``):
      <=  24 h → 15 min  (≤ 97 buckets)
      <= 168 h → 60 min  (≤ 169 buckets)
      <= 720 h → 360 min (≤ 121 buckets)
      >  720 h → 1440 min (≤ 3 651 buckets, covers window=all / 87 600 h)
    """
    return _ladder_minutes(BUCKET_LADDER, hours)


def _trailing_minutes_for_window(hours: int) -> int:
    """The trailing window, in minutes, each landing-rate point of an *hours* window counts over."""
    return _ladder_minutes(TRAILING_WINDOW_LADDER, hours)


def _ladder_minutes(ladder: tuple[tuple[int | None, int], ...], hours: int) -> int:
    """The minutes of *ladder*'s first tier whose max_hours bound *hours* does not exceed."""
    for max_hours, minutes in ladder:
        if max_hours is None or hours <= max_hours:
            return minutes
    raise ValueError(f'a window ladder ends in a catch-all tier (ladder={ladder!r}, hours={hours!r})')


def _align_bucket(t: datetime, bucket_min: int) -> datetime:
    """Floor *t* to the nearest bucket boundary using epoch-based arithmetic.

    Uses 1970-01-01 00:00 UTC as the epoch, which naturally aligns on hour
    and day boundaries for all four supported bucket widths (15/60/360/1440).

    Uses ``math.floor`` (not ``int``) so that pre-epoch timestamps (negative
    total_seconds) are floored correctly rather than truncated toward zero.
    In practice merge events are always post-epoch, but the implementation is
    correct for all inputs.

    Args:
        t: A timezone-aware datetime (UTC assumed if no tzinfo).
        bucket_min: Bucket width in minutes (15, 60, 360, or 1440).

    Returns:
        A UTC-aware datetime at the start of the bucket containing *t*.
    """
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    if t.tzinfo is None:
        t = t.replace(tzinfo=UTC)
    bucket_sec = bucket_min * 60
    total_sec = math.floor((t - epoch).total_seconds())
    aligned_sec = (total_sec // bucket_sec) * bucket_sec
    return epoch + timedelta(seconds=aligned_sec)



# ---------------------------------------------------------------------------
# 0. The merge-attempt window: one read behind depth, outcomes and recent
# ---------------------------------------------------------------------------

def _depth_buckets(hours: int, now: datetime) -> tuple[int, datetime, datetime]:
    """The depth series' bucket width in minutes, its first bucket's start and its last's."""
    bucket_min = _bucket_minutes_for_window(hours)
    return (
        bucket_min,
        _align_bucket(now - timedelta(hours=hours), bucket_min),
        _align_bucket(now, bucket_min),
    )


async def merge_attempt_window(
    store: ProjectRunsDb,
    *,
    hours: int = 24,
    now: datetime | None = None,
) -> Datum[list[MergeAttemptRow]]:
    """Every merge attempt from the depth series' first bucket start on, in id order, read ONCE.

    The first bucket starts at or before ``now - hours``, so this one read
    serves every merge-attempt leg: :func:`depth_of` projects the depth
    series, and :func:`attempts_of` and :func:`recent_of` the outcome chart,
    the latency and the recent table over the rows from ``now - hours`` on.
    No two of them can see different windows, and the dashboard decodes the
    window once per project rather than once per leg.

    FRESH at *now* when read. With no runs.db, or when the read fails, the
    Datum is UNKNOWN with a reason saying which, and so is every projection.
    """
    effective_now = resolve_now(now)
    _, first_bucket, _ = _depth_buckets(hours, effective_now)
    return await _read_leg(
        store, merge_attempts_in_window(since=first_bucket), 'merge attempts', effective_now,
    )


def _in_window(rows: list[MergeAttemptRow], *, hours: int, now: datetime) -> list[MergeAttemptRow]:
    """*rows* stamped at or after ``now - hours``: the attempts the outcome chart and recent table count."""
    since = now - timedelta(hours=hours)
    return [row for row in rows if row.timestamp >= since]


# ---------------------------------------------------------------------------
# 1. Queue depth timeseries (adaptive BUCKET_LADDER bins)
# ---------------------------------------------------------------------------

def depth_of(
    window: Datum[list[MergeAttemptRow]], *, hours: int, now: datetime,
) -> Datum[ChartData]:
    """The depth series of :func:`merge_attempt_window`'s *window*, read for *hours* at *now*.

    See :func:`queue_depth_timeseries` for the series; an unknown window is an
    unknown series.
    """
    bucket_min, cutoff_aligned, now_aligned = _depth_buckets(hours, now)
    num_buckets = (now_aligned - cutoff_aligned) // timedelta(minutes=bucket_min) + 1
    labels = [
        (cutoff_aligned + timedelta(minutes=bucket_min * i)).isoformat()
        for i in range(num_buckets)
    ]

    def series(rows: list[MergeAttemptRow]) -> ChartData:
        counts: dict[str, int] = dict.fromkeys(labels, 0)
        for row in rows:
            bucket = _align_bucket(row.timestamp, bucket_min).isoformat()
            # The window is matched on the stored text, so a row whose offset is
            # not UTC can pass it from outside the series; it is not counted.
            if row.timestamp <= now and bucket in counts:
                counts[bucket] += 1
        values: list[int | float] = [counts[label] for label in labels]
        return {'labels': labels, 'values': values}

    return map_datum(window, series)


async def queue_depth_timeseries(
    store: ProjectRunsDb,
    *,
    hours: int = 24,
    now: datetime | None = None,
) -> Datum[ChartData]:
    """Approximate merge queue throughput as adaptive-width bucket counts.

    The series carries ISO bucket-start labels and integer counts; its labels
    are spaced at the window's ``BUCKET_LADDER`` width.
    Bucket width is chosen adaptively via ``_bucket_minutes_for_window`` so
    the point count stays manageable for all window sizes:

    * ``hours ≤ 24``  → 15-min buckets  (≤ 97 points)
    * ``hours ≤ 168`` → 60-min buckets  (≤ 169 points)
    * ``hours ≤ 720`` → 360-min buckets (≤ 121 points)
    * ``hours > 720`` → 1440-min buckets (≤ 3 651 points, covers window=all)

    Buckets span ``[_align_bucket(now - hours, bm), _align_bucket(now, bm)]``
    inclusive.  The current bucket is always included. The attempts counted
    are those from the first bucket's start through *now* inclusive: a row
    stamped after *now* is outside the window even inside the last bucket.

    Args:
        store: The project's runs.db; its connection None when none is open.
        hours: Look-back window in hours (default 24).
        now: Reference timestamp for bucket alignment.  When None (the default),
            ``datetime.now(UTC)`` is used.  Pass an explicit value in tests to
            get deterministic bucket counts and eliminate boundary flakiness.

    Returns:
        One ``Datum[ChartData]``, FRESH at *now* when the window was read —
        a readable empty window is a series of measured zeros. With no
        runs.db, or when the read fails, the Datum is UNKNOWN with a reason
        saying which: an unread series counted nothing.
    """
    effective_now = resolve_now(now)
    window = await merge_attempt_window(store, hours=hours, now=effective_now)
    return depth_of(window, hours=hours, now=effective_now)

# ---------------------------------------------------------------------------
# 1b. Landing rate — landings/day over the trailing window ending at each point
# ---------------------------------------------------------------------------

class LandingRateSeries(ChartData):
    """Landings per day at each instant, each counted over the trailing window that ends there."""

    trailing_minutes: int
    window_mean_per_day: float


def trailing_landing_rates(
    landed: Iterable[datetime], *, now: datetime, hours: int,
) -> LandingRateSeries:
    """The landing rate at each bucket-width step from ``now - hours`` to ``now``.

    *landed*, in any order, reaches one trailing window before the first
    point, so every point counts a whole window: landings in
    ``(t - trailing, t]``, scaled to landings per day.

    ``window_mean_per_day`` is the landings in ``(now - hours, now]`` per day
    of the window. No reading of the points recovers it, because each point
    counts only its own trailing window.
    """
    landed = sorted(landed)
    step = _bucket_minutes_for_window(hours)
    trailing = _trailing_minutes_for_window(hours)
    count = hours * 60 // step + 1
    points = [now - timedelta(minutes=(count - 1 - k) * step) for k in range(count)]
    values: list[int | float] = [
        round(
            (bisect_right(landed, t) - bisect_right(landed, t - timedelta(minutes=trailing)))
            * 1440 / trailing,
            2,
        )
        for t in points
    ]
    in_window = bisect_right(landed, now) - bisect_right(landed, now - timedelta(hours=hours))
    return {
        'labels': [t.isoformat() for t in points],
        'values': values,
        'trailing_minutes': trailing,
        'window_mean_per_day': in_window * 24 / hours,
    }


def _landing_instants(path: Path, *, after: datetime, until: datetime) -> tuple[datetime, ...]:
    """When each landing *path*'s runs.db records in (after, until] landed, oldest first."""
    conn = open_runs_db(path)
    try:
        return recorded_landing_instants(conn, after=after, until=until)
    finally:
        conn.close()


async def landing_rate(
    runs_db_path: Path | None, *, hours: int, now: datetime | None = None,
) -> Datum[LandingRateSeries]:
    """The landing rate the runs.db at *runs_db_path* records over the *hours* window, FRESH at *now* when read.

    A readable runs.db with no landings is a series of measured zeros. With no
    runs.db open, or when the read fails, the Datum is UNKNOWN with a reason.
    """
    bound = RUNS_DB_READ_FRESHNESS_BOUND_SECONDS
    if runs_db_path is None:
        return _no_runs_db()
    effective_now = resolve_now(now)
    trailing = _trailing_minutes_for_window(hours)
    try:
        instants = await asyncio.to_thread(
            _landing_instants, runs_db_path,
            after=effective_now - timedelta(hours=hours, minutes=trailing), until=effective_now,
        )
    except (TaskDbUnreadable, sqlite3.Error, UnrecognisedTrainEvent, ValueError) as exc:
        return unknown_datum(f'the landings could not be read from runs.db: {describe_exc(exc)}', bound)
    series = trailing_landing_rates(instants, now=effective_now, hours=hours)
    return Datum(series, effective_now, DatumState.FRESH, None, bound)



# ---------------------------------------------------------------------------
# 2. Merge attempts — one window read behind the outcome chart and the latency
# ---------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class MergeAttempts:
    """Every merge_attempt of one window, read once.

    The outcome chart and the latency block are two projections of this one
    row set, so the chart's total always equals ``with_duration +
    without_duration`` — a headline can never count a subset of what the
    donut beside it counts (PRD dashboard-one-datum-one-path, sketch #9).
    It is served as ONE Datum for the same reason: the donut and the latency
    can never disagree on whether the window was read.

    Attributes:
        outcomes: Every attempt counted by its recorded outcome string; a
            retired code no OutcomeKind member names counts under its own
            string.
        durations: The attempts' positive ``duration_ms`` values, sorted
            ascending. Attempts with a NULL or zero duration are counted in
            :attr:`outcomes` and absent here.
    """

    outcomes: Mapping[str, int] = field(default_factory=dict)
    durations: tuple[float, ...] = ()

    def outcome_chart(self) -> ChartData:
        """Outcomes by count descending, ties alphabetical, zero counts omitted."""
        ordered = sorted(
            ((label, count) for label, count in self.outcomes.items() if count),
            key=lambda item: (-item[1], item[0]),
        )
        return {
            'labels': [label for label, _ in ordered],
            'values': [count for _, count in ordered],
        }

    def latency(self) -> dict:
        """Centiles and mean over the timed attempts, and the timed/untimed split.

        An untimed window has no centiles: they are None, never a 0 computed
        over zero samples.
        """
        with_duration = len(self.durations)
        without_duration = sum(self.outcomes.values()) - with_duration
        if not self.durations:
            return {
                'p50': None, 'p95': None, 'p99': None, 'mean_ms': None,
                'with_duration': 0, 'without_duration': without_duration,
            }
        return {
            'p50': round(percentile(self.durations, 50)),
            'p95': round(percentile(self.durations, 95)),
            'p99': round(percentile(self.durations, 99)),
            'mean_ms': sum(self.durations) / with_duration,
            'with_duration': with_duration,
            'without_duration': without_duration,
        }


def _attempts_record(rows: list[MergeAttemptRow]) -> MergeAttempts:
    durations = sorted(
        float(row.duration_ms) for row in rows
        if row.duration_ms is not None and row.duration_ms > 0
    )
    outcomes = Counter(str(row.outcome) for row in rows)
    return MergeAttempts(outcomes=dict(outcomes), durations=tuple(durations))


def attempts_of(
    window: Datum[list[MergeAttemptRow]], *, hours: int, now: datetime,
) -> Datum[MergeAttempts]:
    """The :class:`MergeAttempts` of *window*'s attempts from ``now - hours`` on; unknown stays unknown."""
    return map_datum(window, lambda rows: _attempts_record(_in_window(rows, hours=hours, now=now)))


async def merge_attempts(
    store: ProjectRunsDb,
    *,
    hours: int = 24,
    now: datetime | None = None,
) -> Datum[MergeAttempts]:
    """Every merge attempt in the window, from :func:`merge_attempt_window`'s one read.

    Args:
        store: The project's runs.db; its connection None when none is open.
        hours: Look-back window in hours (default 24).
        now: Reference timestamp for the cutoff. When None, ``datetime.now(UTC)``
            is used. Pass an explicit value to share a timestamp with sibling calls.

    Returns:
        One ``Datum[MergeAttempts]``, FRESH at *now* when the window was read —
        a readable empty window is an empty record. With no runs.db, or when
        the read fails, the Datum is UNKNOWN with a reason saying which.
    """
    effective_now = resolve_now(now)
    window = await merge_attempt_window(store, hours=hours, now=effective_now)
    return attempts_of(window, hours=hours, now=effective_now)


# ---------------------------------------------------------------------------
# 4. Recent merges
# ---------------------------------------------------------------------------

class RecentMerges(TypedDict):
    """The newest merge attempts of a window, and how many the window holds."""

    rows: list[dict]
    total: Datum[int]


def _recent_row(row: MergeAttemptRow) -> dict:
    return {
        'task_id': row.task_id,
        'run_id': row.run_id,
        'outcome': str(row.outcome),
        'duration_ms': row.duration_ms,
        'timestamp': row.timestamp.isoformat(),
    }


def recent_of(
    window: Datum[list[MergeAttemptRow]], *, limit: int, hours: int, now: datetime,
) -> RecentMerges:
    """The newest ``limit`` of *window*'s attempts from ``now - hours`` on, plus how many there are.

    See :func:`recent_merges` for the shape. Raises ValueError for a
    ``limit`` below 1.
    """
    if limit < 1:
        raise ValueError(f'recent_merges limit must be at least 1, got {limit}')
    in_window = map_datum(window, lambda rows: _in_window(rows, hours=hours, now=now))
    newest = list(reversed(in_window.value or []))[:limit]
    return {'rows': [_recent_row(row) for row in newest], 'total': map_datum(in_window, len)}


async def recent_merges(
    store: ProjectRunsDb,
    *,
    limit: int,
    hours: int,
    now: datetime | None = None,
) -> RecentMerges:
    """The newest ``limit`` merge attempts of the window, plus the window's total.

    The rows and ``total`` come from :func:`merge_attempt_window`'s one
    read, so ``total`` counts every attempt in the window and ``len(rows) <=
    total`` holds by construction — no second query can see a different
    window. Newest is by id: the producer appends, so a later attempt has a
    higher id.

    Args:
        store: The project's runs.db; its connection None when none is open
            (no rows, and an unknown total).
        limit: Maximum number of rows to return. Must be at least 1: a
            smaller limit would show no row of a window it counts.
        hours: Look-back window in hours. Only attempts with
            ``timestamp >= now - hours`` are included.
        now: Reference timestamp for the cutoff window (default:
            ``datetime.now(UTC)``).

    Returns ``{'rows': [...], 'total': Datum[int]}``, each row a
    ``{'task_id', 'run_id', 'outcome', 'duration_ms', 'timestamp'}`` dict,
    newest first, its outcome the recorded string and its timestamp ISO
    text. ``total`` is FRESH at *now* when the window was read — a readable
    empty window is a measured zero — and UNKNOWN, beside no rows, when
    there is no runs.db or the read fails.

    Raises:
        ValueError: ``limit`` is less than 1.
    """
    if limit < 1:
        raise ValueError(f'recent_merges limit must be at least 1, got {limit}')
    effective_now = resolve_now(now)
    window = await merge_attempt_window(store, hours=hours, now=effective_now)
    return recent_of(window, limit=limit, hours=hours, now=effective_now)


# ---------------------------------------------------------------------------
# 4b. Train lifecycle events — the Train events table
# ---------------------------------------------------------------------------

class TrainEventBadge(StrEnum):
    """The badge class a Train events row is drawn with (``badge <value>`` in tabs.jsx)."""

    ok = 'ok'
    bad = 'bad'
    warn = 'warn'
    info = 'info'


TRAIN_EVENT_BADGE: Mapping[EventType, TrainEventBadge] = MappingProxyType({
    EventType.train_started: TrainEventBadge.info,
    EventType.train_member_deferred: TrainEventBadge.warn,
    EventType.train_merged: TrainEventBadge.ok,
    EventType.train_derailed: TrainEventBadge.bad,
})
"""The badge of each train lifecycle event type; a test holds it total over
shared/src/shared/runs_read/merge_lane.py::TRAIN_LIFECYCLE."""

_NO_DETAIL = '—'


def train_event_detail(event_type: EventType | str, data: Mapping[str, object]) -> str:
    """The Train events table's detail text for one event of *event_type* carrying *data*.

    A deferral names its reason and a derailment its reason (a dash when
    unrecorded); any other event names its members when it lists any.
    """
    if event_type == EventType.train_member_deferred:
        return f"deferred: {data.get('deferred_reason') or _NO_DETAIL}"
    if event_type == EventType.train_derailed:
        return f"reason: {data.get('derail_reason') or _NO_DETAIL}"
    members = data.get('member_task_ids')
    if isinstance(members, list) and members:
        return f"members: {', '.join(str(member) for member in members)}"
    return _NO_DETAIL


def _train_event_row(event: EventRow) -> dict:
    kind = event.event_type
    badge = TRAIN_EVENT_BADGE.get(kind, TrainEventBadge.info) if isinstance(kind, EventType) else TrainEventBadge.info
    return {
        'task_id': event.task_id,
        'run_id': event.run_id,
        'event_type': str(kind),
        'timestamp': event.timestamp.isoformat(),
        'data': dict(event.data),
        'badge': badge.value,
        'detail': train_event_detail(kind, event.data),
    }


async def recent_train_events(
    store: ProjectRunsDb,
    *,
    limit: int = TRAIN_EVENTS_CAP,
    hours: int = 168,
    now: datetime | None = None,
) -> list[dict]:
    """The window's most recent train lifecycle events, newest first.

    Args:
        store: The project's runs.db; its connection None when none is open
            (returns []).
        limit: Maximum number of rows to return.
        hours: Look-back window in hours (default 168 = 7 days).
        now: Reference timestamp for the cutoff window (default:
            ``datetime.now(UTC)``).

    Returns a list of ``{'task_id', 'run_id', 'event_type', 'timestamp',
    'data', 'badge', 'detail'}`` dicts: the timestamp ISO text, ``data`` a
    dict, ``badge`` a :class:`TrainEventBadge` value and ``detail``
    :func:`train_event_detail`'s text, so the client spells no event type.

    Raises:
        sqlite3.Error, SchemaTooOld: the store could not be read; the
            per-project build serves the table empty.
    """
    if store.db is None:
        return []
    effective_now = resolve_now(now)
    events = await run_query_async(
        store.db,
        train_lifecycle_events(since=effective_now - timedelta(hours=hours), limit=limit),
    )
    return [_train_event_row(event) for event in events]


# ---------------------------------------------------------------------------
# 5. Train throughput stats
# ---------------------------------------------------------------------------

class TrainThroughput(TypedDict):
    """One window's train amortisation; :func:`train_throughput_stats` defines each key."""

    trains_landed: int
    tasks_landed_via_trains: int
    train_verifies_per_landed_task: float
    baseline_solo_landed: int
    baseline_verifies_per_landed_task: float
    verifies_per_landed_task_delta: float
    train_cas_retry_rate: float
    baseline_cas_retry_rate: float
    cas_retry_rate_delta: float
    improved: bool


def _train_throughput(counts: TrainThroughputCounts) -> TrainThroughput:
    trains_landed = counts.trains_landed
    tasks_landed_via_trains = counts.tasks_landed_via_trains
    train_verifies_per_landed_task = (
        trains_landed / tasks_landed_via_trains if tasks_landed_via_trains > 0 else 0.0
    )
    baseline_solo_landed = counts.solo_done
    baseline_verifies_per_landed_task = 1.0 if baseline_solo_landed > 0 else 0.0
    verifies_per_landed_task_delta = baseline_verifies_per_landed_task - train_verifies_per_landed_task
    train_cas_retry_rate = (
        counts.train_cas_retries / tasks_landed_via_trains if tasks_landed_via_trains > 0 else 0.0
    )
    baseline_cas_retry_rate = (
        counts.solo_cas_retries / baseline_solo_landed if baseline_solo_landed > 0 else 0.0
    )
    # Only report improved=True when there is a real baseline to compare against.
    # A window with trains but no solo merges has no baseline and should not
    # report improved=False as a false regression signal.
    improved = baseline_solo_landed > 0 and trains_landed > 0 and verifies_per_landed_task_delta > 0
    return {
        'trains_landed': trains_landed,
        'tasks_landed_via_trains': tasks_landed_via_trains,
        'train_verifies_per_landed_task': train_verifies_per_landed_task,
        'baseline_solo_landed': baseline_solo_landed,
        'baseline_verifies_per_landed_task': baseline_verifies_per_landed_task,
        'verifies_per_landed_task_delta': verifies_per_landed_task_delta,
        'train_cas_retry_rate': train_cas_retry_rate,
        'baseline_cas_retry_rate': baseline_cas_retry_rate,
        'cas_retry_rate_delta': baseline_cas_retry_rate - train_cas_retry_rate,
        'improved': improved,
    }


async def train_throughput_stats(
    store: ProjectRunsDb,
    *,
    hours: int = 24,
    now: datetime | None = None,
) -> Datum[TrainThroughput]:
    """Throughput amortisation metrics over the window's train landings and merge attempts.

    The counts are shared/src/shared/runs_read/merge_lane.py::TrainThroughputCounts:
    - trains_landed: union trains; an attributed solo passer is a landing in
      :func:`landing_rate`, not a train here
    - tasks_landed_via_trains: Σ members over the union trains
    - train_verifies_per_landed_task: trains_landed / tasks_landed_via_trains
      (one union verify per landed train; 0.0 when no trains)
    - baseline_solo_landed: done merge attempts that carry no train
    - baseline_verifies_per_landed_task: 1.0 when any solo landed, else 0.0
    - verifies_per_landed_task_delta: baseline − train (positive = amortisation win)
    - train_cas_retry_rate: train cas_retry attempts / tasks_landed_via_trains
    - baseline_cas_retry_rate: solo cas_retry attempts / baseline_solo_landed
    - cas_retry_rate_delta: baseline − train
    - improved: True when verifies_per_landed_task_delta > 0 over a real baseline

    Args:
        store: The project's runs.db; its connection None when none is open.
        hours: Look-back window in hours (default 24).
        now: Reference timestamp. When None, uses datetime.now(UTC).

    Returns:
        One ``Datum[TrainThroughput]``, FRESH at *now* when the window was read
        — a readable empty window is measured zeros. With no runs.db, or when
        the read fails, the Datum is UNKNOWN with a reason saying which.
    """
    effective_now = resolve_now(now)
    read = await _read_leg(
        store, train_throughput_counts(since=effective_now - timedelta(hours=hours)),
        'train throughput', effective_now,
    )
    return map_datum(read, _train_throughput)


# ---------------------------------------------------------------------------
# 6. Deep-chain telemetry, summarised by shared/src/shared/chain_telemetry.py
# ---------------------------------------------------------------------------

async def chains_in_window(
    store: ProjectRunsDb,
    *,
    hours: int = 24,
    now: datetime | None = None,
) -> Datum[ChainTelemetry]:
    """Summarise the window's deep merge-ahead chains with ONE query.

    The read is shared/src/shared/runs_read/merge_lane.py::chain_telemetry_in_window,
    the windowed reader the orchestrator digest shares: both payload types
    over the one cutoff, so the items-landed numerator and the deep-verify
    denominator cover the same span, and every rule (the deep threshold,
    both rates, the legacy label) is
    shared/src/shared/chain_telemetry.py::summarize_chain_telemetry's.

    Args:
        store: The project's runs.db; its connection None when none is open.
        hours: Look-back window in hours (default 24).
        now: Reference timestamp for the cutoff. When None, ``datetime.now(UTC)``
            is used. Pass an explicit value to share a timestamp with sibling calls.

    Returns:
        One ``Datum[ChainTelemetry]``, FRESH at *now* when the window was read.
        A window with no deep verifies is a measured record with null rates.
        With no runs.db, or when the read fails, the Datum is UNKNOWN with a
        reason saying which.
    """
    effective_now = resolve_now(now)
    return await _read_leg(
        store, chain_telemetry_in_window(since=effective_now - timedelta(hours=hours)),
        'deep-chain telemetry', effective_now,
    )


# ---------------------------------------------------------------------------
# 6b. Recent verifies — the Recent verifies list
# ---------------------------------------------------------------------------

async def recent_verifies(
    store: ProjectRunsDb,
    *,
    hours: int = 24,
    now: datetime | None = None,
) -> Datum[MergeVerifyActivity]:
    """The window's newest merge verifies, cancelled verifies and voided verdicts, with totals.

    ONE bounded statement,
    shared/src/shared/runs_read/merge_lane.py::merge_verify_activity_in_window:
    at most :data:`RECENT_VERIFY_ROWS_CAP` rows of each type, newest first,
    and each type's exact window total, on one snapshot. FRESH at *now*;
    unknown with no runs.db or an unreadable store.
    """
    effective_now = resolve_now(now)
    return await _read_leg(
        store,
        merge_verify_activity_in_window(
            since=effective_now - timedelta(hours=hours), per_type=RECENT_VERIFY_ROWS_CAP,
        ),
        'merge verifies', effective_now,
    )


# ---------------------------------------------------------------------------
# 7. Per-project helpers
# ---------------------------------------------------------------------------


def merge_task_refs(project_root: str, rows: Iterable[Mapping[str, Any]]) -> set[TaskRef]:
    """The task each of *rows* names, for the ids that parse as one."""
    refs: set[TaskRef] = set()
    for row in rows:
        task_id = _task_id_of(row)
        if task_id is not None:
            refs.add(TaskRef(project_root, task_id))
    return refs


def _task_id_of(row: Mapping[str, Any]) -> int | None:
    raw = row.get('task_id')
    if raw is None:
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def enrich_merges_with_titles(
    rows: Sequence[Mapping[str, Any]],
    project_root: str,
    lookup: Mapping[TaskRef, Datum[dict]],
) -> list[dict]:
    """Copies of *rows*, each with its task's ``title`` as a ``Datum[str]``.

    The title carries its lookup's provenance unchanged: ``as_of``, state,
    reason and bound are the row datum's own. A row naming no task, or a task
    the lookup did not answer, gets an ``unknown`` title that says which.
    """
    titled: list[dict] = []
    for row in rows:
        task_id = _task_id_of(row)
        if task_id is None:
            title = _unknown_title(f'this merge row names no task id ({row.get("task_id")!r})')
        elif (found := lookup.get(TaskRef(project_root, task_id))) is None:
            title = _unknown_title(f'task {task_id} was not looked up')
        else:
            title = map_datum(found, lambda task: str(task.get('title') or ''))
        titled.append({**row, 'title': title})
    return titled


def _unknown_title(reason: str) -> Datum[str]:
    return unknown_datum(reason, FETCHED_ROW_FRESHNESS_BOUND_SECONDS)


_Leg = TypeVar('_Leg')


def _unread_leg(pid: str, what: str) -> Callable[[str], Datum[Any]]:
    """The reading of *pid*'s *what* leg once it raised, built from the failure's cause."""
    return lambda cause: unknown_datum(
        f'{pid} {what} could not be read: {cause}', RUNS_DB_READ_FRESHNESS_BOUND_SECONDS,
    )


def _leg_or_unread(result: _Leg | BaseException, unread: Callable[[str], _Leg], label: str) -> _Leg:
    """*result*, or — when its leg raised — ``unread(cause)``, the leg's unread reading.

    The fallback is built only for a failed leg, from the cause as
    :func:`describe_exc` renders it. :func:`safe_gather_result` still logs the
    failure and re-raises a cancellation.
    """
    if isinstance(result, BaseException):
        return safe_gather_result(result, unread(describe_exc(result)), label)
    return result


def _projected(project: Callable[[], _Leg], unread: Callable[[str], _Leg], label: str) -> _Leg:
    """``project()``, or — when it raises — its leg's unread reading, as :func:`_leg_or_unread` serves."""
    try:
        return project()
    except Exception as exc:
        return _leg_or_unread(exc, unread, label)


def _unread_project(unread: Datum[Any], *, runs_db_present: bool) -> dict:
    """A project's per-project entry with every runs.db leg read as *unread*."""
    return {
        'depth_timeseries': unread,
        'attempts': unread,
        'recent': [],
        'recent_total': unread,
        'train_events': [],
        'train_throughput': unread,
        'landing_rate': unread,
        'chains': unread,
        'verifies': unread,
        'runs_db_present': runs_db_present,
    }


async def build_per_project_merge_queue(
    project_dbs: Sequence[ProjectRunsDb],
    *,
    hours: int,
    now: datetime,
    runs_db_absent: Collection[str] = frozenset(),
) -> dict[str, dict]:
    """Build per-project merge queue stats by querying each project's DB independently.

    For each project's runs.db, gathers the per-DB stats concurrently. All
    per-project gathers also run concurrently across projects via a single
    top-level :func:`asyncio.gather`.

    ``recent`` is the newest :data:`RECENT_MERGES_CAP` merge attempts in
    the same ``hours`` window every other leg uses, and ``recent_total`` is
    how many that window holds (see :func:`recent_merges`).

    ``depth_timeseries``, ``attempts`` and ``recent`` with ``recent_total``
    are projections of ONE :func:`merge_attempt_window` read per project.

    ``depth_timeseries``, ``attempts``, ``recent_total``, ``train_throughput``,
    ``landing_rate``, ``chains`` and ``verifies`` are Datums: a ``db=None`` project, an
    unreadable store, a leg that raises (a malformed row among them, named in
    the reason), or a project whose whole build fails serves them UNKNOWN
    with a reason rather than zeros that read as measured. A raising
    merge-attempt read is a hole in all three of its projections; a raising
    projection, in its own field only. A train-events leg that raises serves
    no rows. ``landing_rate`` reads the file at the project's ``path``, not
    through the connection.

    Args:
        project_dbs: Each project's runs.db, labelled ``str(root)``.
        hours: Look-back window in hours (forwarded to each per-DB function).
        now: Shared reference timestamp captured once per request.
        runs_db_absent: The ``str(root)`` labels with no runs.db file, from
            ``dashboard/project_dbs.py::roots_without_file``. Honoured only
            for a ``db=None`` project; a label it omits is never assumed absent.

    Returns:
        Dict ``{pid: {depth_timeseries, attempts, recent, recent_total, train_events, train_throughput, landing_rate, chains, verifies, runs_db_present}}``,
        where ``depth_timeseries`` is a ``Datum[ChartData]``, ``attempts`` a
        ``Datum[MergeAttempts]``
        (the shaper projects its outcome chart and latency), ``recent_total``
        a ``Datum[int]``,
        ``train_throughput`` a ``Datum[TrainThroughput]``, ``landing_rate``
        a ``Datum[LandingRateSeries]``, ``chains`` a
        ``Datum[ChainTelemetry]`` and ``verifies`` a
        ``Datum[MergeVerifyActivity]`` (see :func:`recent_verifies`). ``runs_db_present``
        is False only for a project with no runs.db file, which keeps that
        project out of the client's runs.db totals.
    """
    bound = RUNS_DB_READ_FRESHNESS_BOUND_SECONDS

    async def _one_project(project: ProjectRunsDb) -> tuple[str, dict]:
        pid, db = project.label, project.db
        if db is None and pid in runs_db_absent:
            absent = unknown_datum('no runs.db file exists for this project', bound)
            return pid, _unread_project(absent, runs_db_present=False)
        try:
            connection_legs, rate_r = await asyncio.gather(
                asyncio.gather(
                    merge_attempt_window(project, hours=hours, now=now),
                    recent_train_events(project, hours=hours, now=now),
                    train_throughput_stats(project, hours=hours, now=now),
                    chains_in_window(project, hours=hours, now=now),
                    recent_verifies(project, hours=hours, now=now),
                    return_exceptions=True,
                ),
                landing_rate(None if db is None else project.path, hours=hours, now=now),
                return_exceptions=True,
            )
            if isinstance(connection_legs, BaseException):
                raise connection_legs
            window_r, train_r, throughput_r, chains_r, verifies_r = connection_legs
            window = _leg_or_unread(
                window_r, _unread_leg(pid, 'merge attempts'), f'{pid}/merge_attempts',
            )
            depth = _projected(
                lambda: depth_of(window, hours=hours, now=now),
                _unread_leg(pid, 'merge depth'), f'{pid}/depth',
            )
            attempts = _projected(
                lambda: attempts_of(window, hours=hours, now=now),
                _unread_leg(pid, 'merge attempts'), f'{pid}/attempts',
            )
            unread_total = _unread_leg(pid, 'recent merges')
            recent = _projected(
                lambda: recent_of(window, limit=RECENT_MERGES_CAP, hours=hours, now=now),
                lambda cause: {'rows': [], 'total': unread_total(cause)},
                f'{pid}/recent',
            )
            train_events_list = safe_gather_result(train_r, [], f'{pid}/train_events')
            train_throughput = _leg_or_unread(
                throughput_r, _unread_leg(pid, 'train throughput'), f'{pid}/train_throughput',
            )
            rate = _leg_or_unread(rate_r, _unread_leg(pid, 'landing rate'), f'{pid}/landing_rate')
            chains = _leg_or_unread(chains_r, _unread_leg(pid, 'deep-chain telemetry'), f'{pid}/chains')
            verifies = _leg_or_unread(
                verifies_r, _unread_leg(pid, 'merge verifies'), f'{pid}/verifies',
            )
            return pid, {
                'depth_timeseries': depth,
                'attempts': attempts,
                'recent': recent['rows'],
                'recent_total': recent['total'],
                'train_events': train_events_list,
                'train_throughput': train_throughput,
                'landing_rate': rate,
                'chains': chains,
                'verifies': verifies,
                'runs_db_present': True,
            }
        except Exception as exc:
            logger.warning(
                'build_per_project_merge_queue %s: unexpected error (returning defaults): %s',
                pid,
                exc,
            )
            unread = unknown_datum(
                f'the merge history of {pid} could not be read: {describe_exc(exc)}', bound,
            )
            return pid, _unread_project(unread, runs_db_present=True)

    results = await asyncio.gather(*[_one_project(project) for project in project_dbs])
    return dict(results)


# ---------------------------------------------------------------------------
# 9. Live merge-queue fan-out (task-1606)
# ---------------------------------------------------------------------------

_LIVE_DEFAULT_PER_CALL_TIMEOUT = 2.0


def _verifying_now_unknown(why: str) -> Datum[VerifyingNow]:
    return unknown_datum(
        f'the live get_merge_queue probe failed: {why}', LIVE_QUEUE_FRESHNESS_BOUND_SECONDS,
    )


def _verifying_now_of(result: Mapping[str, object], now: datetime) -> Datum[VerifyingNow]:
    """The "Verifying now" reading of one reachable reply, stamped at *now*.

    The projection is ``dashboard/src/dashboard/data/merge_chains.py::project_verifying_now``;
    a reply it cannot read is ``unknown`` with its reason, which names the key.
    """
    try:
        reading = project_verifying_now(result)
    except ReplyUnreadable as exc:
        return unknown_datum(exc.reason, LIVE_QUEUE_FRESHNESS_BOUND_SECONDS)
    return Datum(reading, now, DatumState.FRESH, None, LIVE_QUEUE_FRESHNESS_BOUND_SECONDS)


def project_live_queue(reply: object, *, now: datetime) -> dict:
    """The live queue one ``get_merge_queue`` reply carries, stamped at *now*.

    Returns ``{entries, reachable: True, metrics, verifying_now}``; an
    authoritative empty queue has ``entries == []``. ``verifying_now`` is the
    same reply's "Verifying now" Datum (PRD ``plans/merge-chain-visibility-prd.md``
    D20). Raises ``ValueError`` for a reply it cannot read: a non-object, an
    ``error`` (the orchestrator's text, verbatim) or a non-object entry.
    """
    if not isinstance(reply, dict):
        raise ValueError(f'get_merge_queue replied with a {type(reply).__name__}, not an object')
    if 'error' in reply:
        raise PreformattedFanoutError(str(reply['error']))
    raw_entries = reply.get('entries') or []
    for index, entry in enumerate(raw_entries):
        if not isinstance(entry, dict):
            raise ValueError(
                f'get_merge_queue entry {index} is a {type(entry).__name__}, not an object',
            )
    return {
        'entries': [_normalize_entry(e) for e in raw_entries],
        'reachable': True,
        # ι=1894: carry through the live metrics emitted by SpeculativeMergeWorker
        'metrics': reply.get('metrics'),
        'verifying_now': _verifying_now_of(reply, now),
    }


def _unreachable(failure: FanoutFailureKind, error: str) -> dict:
    return {
        'entries': [],
        'reachable': False,
        'error': error,
        'failure': failure.value,
        'metrics': None,
        'verifying_now': _verifying_now_unknown(error),
    }


async def fetch_live_merge_queues(
    client: httpx.AsyncClient,
    escalation_urls: dict[str, str],
    *,
    per_call_timeout: float = _LIVE_DEFAULT_PER_CALL_TIMEOUT,
    now: datetime | None = None,
) -> dict[str, dict]:
    """Ask every escalation URL for get_merge_queue concurrently.

    Returns ``{project_label: {entries, reachable, metrics, verifying_now}}``,
    keyed as ``config.escalation_urls`` (project label —
    ``dashboard/project_labels.py::ProjectLabels``). A label that could not be
    read is ``{entries: [], reachable: False, error, failure, metrics: None,
    verifying_now: unknown}``. Every reading is stamped at *now*, resolved once
    here so the whole fan-out shares the caller's instant.
    """
    probed_at = resolve_now(now)
    readings = await probe_escalation_urls(
        client, escalation_urls, 'get_merge_queue', {},
        functools.partial(project_live_queue, now=probed_at),
        per_call_timeout=per_call_timeout,
    )
    return {label: reading.value_or(_unreachable) for label, reading in readings.items()}


@dataclass(frozen=True, slots=True)
class ActiveQueue:
    """One project's "In queue now": the count as a Datum, and the live entries.

    ``entries`` is what the probe returned and nothing else — empty whenever
    the count is not a live reading. ``probe_configured`` is false for a
    project no live ``get_merge_queue`` probe exists for: it has no queue the
    dashboard can read, so it is outside every multi-project in-queue total
    rather than a permanent hole in one.
    """

    in_queue: Datum[int]
    entries: list[dict]
    probe_configured: bool


def _no_probe_reason(label: str) -> str:
    """Why *label* has no live reading: no probe is configured for it.

    The one wording :func:`resolve_active` and :func:`resolve_verifying_now`
    both serve, since both read the same absent probe.
    """
    return f'no live get_merge_queue probe is configured for {label}'


def resolve_active(
    label: str,
    live_map: Mapping[str, Mapping[str, Any]],
    history: Mapping[str, Sequence[Any]],
    *,
    now: datetime,
) -> ActiveQueue:
    """*label*'s queue: the live probe, else its own history's last sample.

    *live_map* holds one answer per configured probe
    (:func:`fetch_live_merge_queues`). A reachable probe is a ``fresh`` count
    at *now*, the probe instant. A failed probe serves the last
    ``merge_snapshots`` sample in *history* (``get_merge_active_series``,
    which records this same probe) ``stale`` at the sample's own instant, with
    the probe's error verbatim as the reason. With no parseable sample the
    count is ``unknown``. A label with no probe configured is ``unknown`` and
    reads no history: the sampler records only probes, so it has none.
    """
    live = live_map.get(label)
    if live is None:
        return ActiveQueue(
            unknown_datum(_no_probe_reason(label), LIVE_QUEUE_FRESHNESS_BOUND_SECONDS),
            [],
            probe_configured=False,
        )
    if live.get('reachable'):
        entries = list(live.get('entries') or [])
        return ActiveQueue(
            Datum(len(entries), now, DatumState.FRESH, None, LIVE_QUEUE_FRESHNESS_BOUND_SECONDS),
            entries,
            probe_configured=True,
        )
    why = f'the live get_merge_queue probe for {label} failed: {live.get("error")}'
    return ActiveQueue(_last_sample(history, why), [], probe_configured=True)


def resolve_verifying_now(
    label: str, live_map: Mapping[str, Mapping[str, Any]],
) -> Datum[VerifyingNow]:
    """*label*'s "Verifying now" Datum: its probe's, or ``unknown`` with no probe.

    *live_map* is :func:`fetch_live_merge_queues`' answer, whose every result
    carries ``verifying_now``. No history backs it: no chain history is
    persisted (PRD ``plans/merge-chain-visibility-prd.md`` D20), so a failed
    probe stays ``unknown`` rather than serving a last sample.
    """
    live = live_map.get(label)
    if live is None:
        return unknown_datum(_no_probe_reason(label), LIVE_QUEUE_FRESHNESS_BOUND_SECONDS)
    return live['verifying_now']


def _last_sample(history: Mapping[str, Sequence[Any]], why: str) -> Datum[int]:
    labels, values = history.get('labels') or (), history.get('values') or ()
    if not labels or not values:
        return unknown_datum(
            f'{why}; no sample in the history window', LIVE_QUEUE_FRESHNESS_BOUND_SECONDS,
        )
    try:
        sampled_at = parse_utc(labels[-1])
    except (TypeError, ValueError):
        return unknown_datum(
            f'{why}; the last sample has no readable instant ({labels[-1]!r})',
            LIVE_QUEUE_FRESHNESS_BOUND_SECONDS,
        )
    return Datum(
        int(values[-1]), sampled_at, DatumState.STALE,
        f'{why}; last sampled count shown', LIVE_QUEUE_FRESHNESS_BOUND_SECONDS,
    )


def _normalize_entry(raw: dict) -> dict:
    """Project a raw get_merge_queue snapshot entry to the display shape.

    Returns a dict with exactly six keys:
      task_id, branch, state, age_secs, position, waiter_alive.

    All fields are mandatory in the display contract; optional snapshot fields
    (worktree, pre_rebased, enqueued_at) are dropped.  Safe defaults prevent
    KeyError on partially-populated entries:
      - position  defaults to 0   (unknown position)
      - waiter_alive defaults to True  (assume waiter alive when unknown)
      - age_secs  is None when the snapshot omits it: an absent age is not
        "queued just now"
    """
    waiter_alive = raw.get('waiter_alive')
    position = raw.get('position')
    age_secs = raw.get('age_secs')
    return {
        'task_id': raw.get('task_id'),
        'branch': raw.get('branch'),
        'state': raw.get('state'),
        'age_secs': float(age_secs) if age_secs is not None else None,
        'position': int(position) if position is not None else 0,
        'waiter_alive': bool(waiter_alive) if waiter_alive is not None else True,
    }

