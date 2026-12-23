#!/usr/bin/env python3
"""Print a project's merge-pool promotion period: the p95 merge-queue wait to first pick, rounded up to the hour.

The value is ``merge_pool.promote_after_secs``
(plans/priority-at-later-gates-prd.md D9). A request's wait runs from the
timestamp of its first ``merge_queued`` row to that of its first
``merge_dequeued`` row with the same ``data.request_id`` at or after it, the
clock the pool's promotion is compared against. Requests count when their first
merge_queued is in [start, end), where start = end - days; picks are read up to
end + 3 days, the replay bound of
plans/priority-at-later-gates-prd.evidence/measure.md item 2(a). A request a
deep chain took has no merge_dequeued of its own, so it is counted as never
picked rather than as a wait. The p95 is linear interpolation, rounded up to
the whole hour. The runs.db is opened read-only.

  merge_pool_promotion_period.py --db data/orchestrator/runs.db [--days 14] [--end ISO]
"""
from __future__ import annotations

import json
import sqlite3
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from _promotion_period import (
    Window,
    p95,
    parse_instant,
    promotion_period,
    run_cli,
)

# Copied from orchestrator/src/orchestrator/event_store.py::EventType, not imported: scripts/tests run under `uv run --project shared`.
QUEUED_EVENT_TYPE = 'merge_queued'
DEQUEUED_EVENT_TYPE = 'merge_dequeued'
PICK_GRACE = timedelta(days=3)
CONFIG_KEY = 'merge_pool.promote_after_secs'


@dataclass(frozen=True)
class Sample:
    waits: tuple[float, ...]
    never_picked: int
    unkeyed: int


@dataclass(frozen=True)
class _Row:
    instant: datetime
    request_id: str | None


@dataclass(frozen=True)
class _MergeRows:
    queued: tuple[_Row, ...]
    dequeued: tuple[_Row, ...]


def _rows_of_type(conn: sqlite3.Connection, event_type: str) -> tuple[_Row, ...]:
    cursor = conn.execute('SELECT timestamp, data FROM events WHERE event_type = ?', (event_type,))
    rows = []
    for timestamp, data in cursor:
        payload: dict[str, Any] = json.loads(data) if data else {}
        rows.append(_Row(instant=parse_instant(timestamp), request_id=payload.get('request_id')))
    return tuple(rows)


def _merge_rows(db_path: Path) -> _MergeRows:
    conn = sqlite3.connect(f'{db_path.resolve().as_uri()}?mode=ro', uri=True)
    try:
        return _MergeRows(
            queued=_rows_of_type(conn, QUEUED_EVENT_TYPE),
            dequeued=_rows_of_type(conn, DEQUEUED_EVENT_TYPE),
        )
    finally:
        conn.close()


def _first_queued(rows: tuple[_Row, ...], window: Window) -> tuple[dict[str, datetime], int]:
    first: dict[str, datetime] = {}
    unkeyed = 0
    for row in rows:
        if row.request_id is None:
            if window.holds(row.instant):
                unkeyed += 1
            continue
        if row.request_id not in first or row.instant < first[row.request_id]:
            first[row.request_id] = row.instant
    return first, unkeyed


def _first_dequeued(rows: tuple[_Row, ...], queued: dict[str, datetime], window: Window) -> dict[str, datetime]:
    first: dict[str, datetime] = {}
    for row in rows:
        if row.request_id not in queued:
            continue
        if row.instant < queued[row.request_id] or not window.holds(row.instant, grace=PICK_GRACE):
            continue
        if row.request_id not in first or row.instant < first[row.request_id]:
            first[row.request_id] = row.instant
    return first


def load_pick_waits(db_path: Path, window: Window) -> Sample:
    rows = _merge_rows(db_path)
    queued, unkeyed = _first_queued(rows.queued, window)
    dequeued = _first_dequeued(rows.dequeued, queued, window)
    in_window = sorted((instant, rid) for rid, instant in queued.items() if window.holds(instant))
    waits = tuple((dequeued[rid] - instant).total_seconds() for instant, rid in in_window if rid in dequeued)
    return Sample(waits=waits, never_picked=len(in_window) - len(waits), unkeyed=unkeyed)


def _report(db_path: Path, window: Window) -> int:
    sample = load_pick_waits(db_path, window)
    span = f'[{window.start.isoformat()}, {window.end.isoformat()})'
    if not sample.waits:
        print(f'{db_path}: no merge requests first queued in {span} were picked; no period to print')
        return 1
    raw = p95(sample.waits)
    print(f'{db_path}: merge requests first queued in {span}')
    print(
        f'n={len(sample.waits)} (excluded: {sample.never_picked} never dequeued under their own request_id, '
        f'{sample.unkeyed} merge_queued rows with no request_id)',
    )
    print(f'p95 wait to first pick (linear interpolation): {raw:.1f} s')
    print(f'{CONFIG_KEY}: {promotion_period(raw)}')
    return 0


def main(argv: list[str] | None = None) -> int:
    return run_cli(argv, description=__doc__, report=_report)


if __name__ == '__main__':
    sys.exit(main())
