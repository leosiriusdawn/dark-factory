"""What the promotion-period gate scripts share (plans/priority-at-later-gates-prd.md D9).

The arithmetic: a half-open window, a linear p95, rounded up to the hour. The
CLI: ISO-8601 instant parsing and ``run_cli``, which owns every script's
``--db``/``--days``/``--end`` contract and its read-only-store error handling.
"""
from __future__ import annotations

import argparse
import math
import sqlite3
import statistics
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import _checkout as _checkout
from shared.tasks_db_readonly import TaskDbUnreadable

SECS_PER_HOUR = 3600
DEFAULT_DAYS = 14.0


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime

    def holds(self, instant: datetime, *, grace: timedelta = timedelta(0)) -> bool:
        return self.start <= instant < self.end + grace


def window_ending(end: datetime, *, days: float) -> Window:
    return Window(start=end - timedelta(days=days), end=end)


def parse_instant(iso: str) -> datetime:
    parsed = datetime.fromisoformat(iso)
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def p95(values: Sequence[float]) -> float:
    """The linear-interpolation 95th percentile (numpy's 'linear'); one value is its own p95."""
    if len(values) == 1:
        return values[0]
    return statistics.quantiles(values, n=100, method='inclusive')[94]


def promotion_period(p95_secs: float) -> int:
    return math.ceil(p95_secs / SECS_PER_HOUR) * SECS_PER_HOUR


def end_instant(value: str) -> datetime:
    try:
        return parse_instant(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f'expected an ISO-8601 instant, got {value!r}') from exc


def positive_days(value: str) -> float:
    days = float(value)
    if not days > 0:
        raise argparse.ArgumentTypeError(f'expected a positive number of days, got {value!r}')
    return days


def run_cli(argv: list[str] | None, *, description: str | None, report: Callable[[Path, Window], int]) -> int:
    parser = argparse.ArgumentParser(description=description, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--db', type=Path, required=True, metavar='PATH')
    parser.add_argument('--days', type=positive_days, default=DEFAULT_DAYS)
    parser.add_argument('--end', type=end_instant, default=None, metavar='ISO')
    args = parser.parse_args(argv)
    end = args.end if args.end is not None else datetime.now(UTC)
    try:
        return report(args.db, window_ending(end, days=args.days))
    except (TaskDbUnreadable, sqlite3.Error) as exc:
        print(f'{args.db}: {exc}', file=sys.stderr)
        return 1
