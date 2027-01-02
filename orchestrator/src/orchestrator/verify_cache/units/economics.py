"""Whether a class of the test-unit cache saves more than it costs
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.5 "A class must pay for itself").

What a class costs is the tracer's own CPU, and what it saves is the recorded CPU of the units that
replayed, or in log would have, both as the session reports give them. week judges the last
WINDOW_DAYS days. A day on which a toolchain or host change made more than half the class's
recordings miss is left out, and with fewer than DAYS_WANTED others the week is not judged, which
is neither "pays" nor "does not pay". A day no verify reported a unit of the class on is no day.

Everything here is a pure function; economics_rows.py keeps the days, and state.py is what a verdict
does to the class.
"""
from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta
from enum import StrEnum
from typing import Final

#: How many days a class is judged over, today the last of them, and how many of them must be left.
WINDOW_DAYS: Final = 7
DAYS_WANTED: Final = 4
#: A day is left out when a change made more than this share of the class's recordings miss.
CHANGED_SHARE: Final = 0.5


@dataclass(frozen=True)
class ClassDay:
    """What the verifies of one UTC day cost and saved a class, in seconds of CPU; how many of its units
    had a recording that missed for a toolchain or host change; and how many had a recording."""

    day: date
    cost_cpu_seconds: float
    saved_cpu_seconds: float
    changed_units: int
    recorded_units: int

    @property
    def left_out(self) -> bool:
        return self.changed_units > CHANGED_SHARE * self.recorded_units


class Verdict(StrEnum):
    PAYS = 'pays'
    DOES_NOT_PAY = 'does_not_pay'
    NOT_ENOUGH_DAYS = 'not_enough_days'


@dataclass(frozen=True)
class Week:
    """A class's days in one window, in order."""

    days: tuple[ClassDay, ...]

    @property
    def left_out(self) -> tuple[ClassDay, ...]:
        return tuple(day for day in self.days if day.left_out)

    @property
    def judged(self) -> tuple[ClassDay, ...]:
        """The days the figures and the verdict are over."""
        return tuple(day for day in self.days if not day.left_out)

    @property
    def cost_cpu_seconds(self) -> float:
        return math.fsum(day.cost_cpu_seconds for day in self.judged)

    @property
    def saved_cpu_seconds(self) -> float:
        return math.fsum(day.saved_cpu_seconds for day in self.judged)

    @property
    def verdict(self) -> Verdict:
        if len(self.judged) < DAYS_WANTED:
            return Verdict.NOT_ENOUGH_DAYS
        return Verdict.PAYS if self.cost_cpu_seconds < self.saved_cpu_seconds else Verdict.DOES_NOT_PAY

    @property
    def detail(self) -> str:
        """The figures the verdict rests on, in a line; none where nothing was counted (INV-13)."""
        if not self.days:
            return f'no verify of the last {WINDOW_DAYS} days reported a unit of it, {DAYS_WANTED} such days wanted'
        figures = (
            f'cost {self.cost_cpu_seconds:.1f} s and saving {self.saved_cpu_seconds:.1f} s of CPU on '
            f'{len(self.judged)} of the last {WINDOW_DAYS} days, {DAYS_WANTED} wanted'
        )
        if not self.left_out:
            return figures
        left_out = ', '.join(day.day.isoformat() for day in self.left_out)
        return f'{figures}; left out for a toolchain or host change: {left_out}'


def first_day(today: date) -> date:
    """The first day of the window that ends *today*."""
    return today - timedelta(days=WINDOW_DAYS - 1)


def week(days: Iterable[ClassDay], today: date) -> Week:
    """Those of *days* that lie in the window that ends *today*."""
    in_window = (day for day in days if first_day(today) <= day.day <= today)
    return Week(tuple(sorted(in_window, key=lambda day: day.day)))
