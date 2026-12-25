"""The provider-health strip's series: ``api_error`` account events in 10-minute buckets.

Source: ``shared/src/shared/api_health.py::ApiHealthGate`` writes one
``api_error`` row (``shared.cost_store.API_ERROR_EVENT_TYPE``) per provider 5xx
it is told about, carrying the gate's post-report state and window stats.  The
rows are written only on a 5xx, so no rows means no 5xx recorded, never that
the provider is healthy, and a source that could not be read is ``None``,
never an empty series.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import aiosqlite
from shared.api_health import Open, Probing
from shared.cost_store import API_ERROR_EVENT_TYPE

from dashboard.data.db import with_db

__all__ = ['read_api_error_series']

logger = logging.getLogger(__name__)

_DEGRADED_STATES = frozenset({Open.__name__, Probing.__name__})


@dataclass(frozen=True)
class _ApiErrorRow:
    at: datetime
    failure_rate: float | None
    degraded: bool


def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _parse_row(row: aiosqlite.Row) -> _ApiErrorRow | None:
    """One row's instant, recorded rate and degraded flag; None when its timestamp is unreadable."""
    try:
        at = _as_utc(datetime.fromisoformat(row['created_at']))
    except (TypeError, ValueError):
        return None
    try:
        details = json.loads(row['details'])
    except (TypeError, ValueError):
        details = None
    if not isinstance(details, dict):
        return _ApiErrorRow(at=at, failure_rate=None, degraded=False)
    rate = details.get('failure_rate')
    return _ApiErrorRow(
        at=at,
        failure_rate=float(rate) if isinstance(rate, int | float) and not isinstance(rate, bool) else None,
        degraded=details.get('state_after') in _DEGRADED_STATES,
    )


def _series(
    rows: Sequence[_ApiErrorRow], *, start: datetime, hours: int, bucket_secs: int,
) -> dict[str, Any]:
    """Bucket *rows* into half-open ``[left, right)`` buckets from *start*; the last one ends at now."""
    count = hours * 3600 // bucket_secs
    failures = [0] * count
    peak_rate: list[float | None] = [None] * count
    degraded = [False] * count
    for row in rows:
        index = int((row.at - start).total_seconds() // bucket_secs)
        if not 0 <= index < count:
            continue
        failures[index] += 1
        if row.failure_rate is not None:
            peak = peak_rate[index]
            peak_rate[index] = row.failure_rate if peak is None else max(peak, row.failure_rate)
        degraded[index] = degraded[index] or row.degraded
    return {
        'bucket_secs': bucket_secs,
        'hours': hours,
        'failures': failures,
        'peak_rate': peak_rate,
        'degraded': degraded,
    }


async def read_api_error_series(
    dbs: Sequence[aiosqlite.Connection | None],
    *,
    now: datetime,
    hours: int = 24,
    bucket_secs: int = 600,
) -> dict[str, Any] | None:
    """The last *hours* of ``api_error`` rows across *dbs*, merged, in *bucket_secs* buckets ending at *now*.

    Per bucket: ``failures`` (its row count), ``peak_rate`` (the highest
    recorded gate failure rate, None without a row) and ``degraded`` (whether a
    row recorded the gate Open or Probing).  A None connection, or one whose
    query fails, is unread; None when no DB was read.  A row whose
    ``created_at`` does not parse is left out, with a WARNING counting them.
    """
    start = _as_utc(now) - timedelta(hours=hours)

    async def _read_one(db: aiosqlite.Connection) -> list[_ApiErrorRow] | None:
        rows = await db.execute_fetchall(
            'SELECT created_at, details FROM account_events '
            ' WHERE event_type = ? AND created_at >= ?',
            (API_ERROR_EVENT_TYPE, start.isoformat()),
        )
        parsed = [_parse_row(row) for row in rows]
        kept = [row for row in parsed if row is not None]
        if len(kept) < len(parsed):
            logger.warning(
                'provider-health: %d api_error rows left out, their created_at is not an ISO timestamp',
                len(parsed) - len(kept),
            )
        return kept

    results = await asyncio.gather(*(with_db(db, _read_one, None) for db in dbs))
    readable = [rows for rows in results if rows is not None]
    if not readable:
        return None
    merged = [row for rows in readable for row in rows]
    return _series(merged, start=start, hours=hours, bucket_secs=bucket_secs)
