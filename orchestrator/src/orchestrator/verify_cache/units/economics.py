"""Whether a class of the test-unit cache saves more than it costs
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.5 "A class must pay for itself").

What a class costs is the tracer's own CPU, and what it saves is the recorded CPU of the units that
replayed, or in log would have, both as the session reports give them. week judges the last
WINDOW_DAYS days. A day on which a toolchain or host change made more than half the class's
recordings miss is left out, and with fewer than DAYS_WANTED others the week is not judged, which
is neither "pays" nor "does not pay". A day no verify reported a unit of the class on is no day. A run
whose tracer's CPU is not known, as of a tracer that was killed, adds nothing to the cost and is counted.

changed_misses tells such a change from a change of the code, which is the class's ordinary cost, by
what first kept a unit's recording from holding: something outside the checkout, or a processor
count, affinity or limit of its process; or its program, when that was built with tools none of its
earlier builds was. A variable that differs is neither, and nor is a place tests write for each other.

Everything here is a pure function; economics_rows.py keeps the days, and state.py is what a verdict
does to the class.
"""
from __future__ import annotations

import functools
import hashlib
import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from enum import StrEnum
from typing import Final

from orchestrator.verify_cache.units import shared_paths
from orchestrator.verify_cache.units.documents import (
    CommandPart,
    DecisionReason,
    NotRecordedReason,
    SessionReport,
    TestUnitClass,
    TestUnitReport,
    rust_unit_program,
)
from orchestrator.verify_cache.units.fields import canonical_json
from orchestrator.verify_cache.units.parts import ObservationKind
from orchestrator.verify_cache.units.verify_record import TestUnitsRecord

#: How many days a class is judged over, today the last of them, and how many of them must be left.
WINDOW_DAYS: Final = 7
DAYS_WANTED: Final = 4
#: A day is left out when a change made more than this share of the class's recordings miss.
CHANGED_SHARE: Final = 0.5

#: The parts of a command that the host decides.
_OF_THE_HOST: Final = frozenset({CommandPart.PROCESSORS, CommandPart.AFFINITY, CommandPart.LIMITS})
#: The facts of a build that say what one cargo command selected (A8.4 Features). Every other fact, a
#: compiler, its flags or a library, is of the tools it was built with.
_OF_THE_SELECTION: Final = frozenset({'packages', 'features'})

#: The reasons of a unit that ran in a session that traces nothing of its class, on purpose.
_NOT_TO_TRACE: Final = frozenset({
    DecisionReason.CLASS_OFF, DecisionReason.RETRY, DecisionReason.LATER_ATTEMPT, DecisionReason.CANARY_FAILED,
})

#: The facts of each build of a program made before the verify in question that a recording may be of.
BuiltBefore = Callable[[str], Iterable[Mapping[str, str]]]


# --- a week --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class ClassDay:
    """What the verifies of one UTC day cost and saved a class, in seconds of CPU; of how many runs the
    cost is not known; how many of its units had a recording that missed for a toolchain or host change; and
    how many had a recording."""

    day: date
    cost_cpu_seconds: float
    saved_cpu_seconds: float
    tracer_cpu_unknown: int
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
    def tracer_cpu_unknown(self) -> int:
        """Of how many runs the cost is not known, and so not in it."""
        return sum(day.tracer_cpu_unknown for day in self.judged)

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
        if self.tracer_cpu_unknown:
            figures += f'; tracer CPU unknown for {self.tracer_cpu_unknown} of its runs, which the cost is without'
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


# --- what one verify adds to a day ---------------------------------------------------------------


@dataclass(frozen=True)
class Spent:
    """What one verify cost and saved a class, in seconds of CPU, and of how many runs the cost is not known."""

    cost_cpu_seconds: float
    saved_cpu_seconds: float
    tracer_cpu_unknown: int


def spent(verify: TestUnitsRecord, unit_class: TestUnitClass) -> Spent | None:
    """What *verify* spent on *unit_class*; None when no report of it names a unit of the class. Of a class
    it left unobserved no run was to be traced, so none has a cost that is not known."""
    units = [unit for report in verify.reports for unit in report.units if unit.unit_class is unit_class]
    if not units:
        return None
    return Spent(
        math.fsum(unit.tracer_cpu_seconds for unit in units if unit.tracer_cpu_seconds is not None),
        math.fsum(unit.saved_cpu_seconds for unit in units),
        0 if unit_class in verify.unobserved else sum(_tracer_cpu_unknown(report, unit_class) for report in verify.reports),
    )


def _tracer_cpu_unknown(report: SessionReport, unit_class: TestUnitClass) -> int:
    """How many units of *unit_class* ran with no tracer CPU known though they were to be traced; at least
    so many, since of the units the policy never traces a report gives only the number, over all classes."""
    unknown = sum(
        1 for unit in report.units
        if unit.unit_class is unit_class and unit.ran and unit.tracer_cpu_seconds is None
        and unit.reason not in _NOT_TO_TRACE
    )
    return max(unknown - report.not_recorded.get(NotRecordedReason.NEVER_TRACE, 0), 0)


def began(verify: TestUnitsRecord, admitted_at: datetime) -> datetime:
    """When the first session of *verify*, admitted at *admitted_at*, was handed over. All its sessions have
    the recordings there were shortly before: what was admitted after this none of them could hold."""
    return min((session.started_at for session in verify.sessions if session.started_at is not None), default=admitted_at)


@dataclass(frozen=True)
class ChangedMiss:
    """A unit whose recording missed on *host* for *cause*: the path, the part of the command or the tools
    that a toolchain or host change changed. Two misses are for one change only when their causes are equal."""

    test_unit: str
    host: str
    cause: str


def changed_misses(
    verify: TestUnitsRecord, unit_class: TestUnitClass, built_before: BuiltBefore,
) -> tuple[ChangedMiss, ...]:
    """The units of *unit_class* in *verify* whose recordings missed for a toolchain or host change, as far
    as its reports and the builds *built_before* it show."""
    found = []
    for report in verify.reports:
        new_tools = _new_tools(report, built_before)
        for unit in report.units:
            cause = _changed(unit, new_tools) if unit.unit_class is unit_class else None
            if cause is not None:
                found.append(ChangedMiss(unit.test_unit, report.host, cause))
    return tuple(found)


def _changed(unit: TestUnitReport, new_tools: Callable[[str], str | None]) -> str | None:
    """What of the toolchain or the host kept *unit*'s recording from holding; None when nothing of them
    did, or nothing shows it."""
    missed = unit.unheld
    if missed is None:
        return next((part.value for part in unit.differing if part in _OF_THE_HOST), None)
    if missed.kind is ObservationKind.PROGRAM:
        return new_tools(rust_unit_program(unit.test_unit)) if unit.unit_class is TestUnitClass.RUST else None
    of_the_host = missed.path.startswith('/') and not shared_paths.beneath_tmp(missed.path)
    return missed.path if of_the_host else None


def _new_tools(report: SessionReport, built_before: BuiltBefore) -> Callable[[str], str | None]:
    """For a program, a name of the tools *report* says it was built with, when it was built before and
    not with these; else None."""
    now = {build.program: _tools(build.facts) for build in report.builds}

    @functools.cache
    def named(program: str) -> str | None:
        if program not in now:
            return None
        before = [_tools(facts) for facts in built_before(program)]
        if not before or now[program] in before:
            return None
        return hashlib.sha256(canonical_json(now[program]).encode()).hexdigest()

    return named


def _tools(facts: Mapping[str, str]) -> Mapping[str, str]:
    return {name: value for name, value in facts.items() if name not in _OF_THE_SELECTION}
