"""The promotion-period arithmetic the gate scripts share: a half-open window, a linear p95, rounded up to the hour (plans/priority-at-later-gates-prd.md D9)."""
from __future__ import annotations

import argparse
import math
import statistics
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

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


def at(iso: str) -> datetime:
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
        return at(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f'expected an ISO-8601 instant, got {value!r}') from exc


def positive_days(value: str) -> float:
    days = float(value)
    if not days > 0:
        raise argparse.ArgumentTypeError(f'expected a positive number of days, got {value!r}')
    return days
