"""What the loop of the test-unit cache keeps of each class and of each host
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.6). state_rows.py keeps them in the registry."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from enum import StrEnum
from typing import Final

from orchestrator.verify_cache.instants import require_aware
from orchestrator.verify_cache.units.documents import ClassState, TestUnitClass

#: How many tasks a class files a day, its summaries apart (A8.6 Storms).
TASKS_A_DAY: Final = 10
#: For how long a class record keeps the number of tasks a day filed: the storm rule looks back a week.
FILINGS_KEPT: Final = timedelta(days=7)


class InhibitionReason(StrEnum):
    """Why a class may not turn on: it does not pay for itself (A8.5), or a storm (A8.6)."""

    ECONOMICS = 'economics'
    STORM = 'storm'


@dataclass(frozen=True)
class Inhibition:
    reason: InhibitionReason
    since: datetime


@dataclass(frozen=True)
class FilingDay:
    """How many tasks the loop filed for a class on *day*, for the daily cap (A8.6 Storms)."""

    day: date
    filed: int


@dataclass(frozen=True)
class ClassRecord:
    """The loop's record of one class (A8.6): its state and since when, the clean period's start and
    what it has counted since (merge verifies, held recordings checked by a real run), the times of
    missed inputs and wrong builds and of returns to log, the tasks filed per day, and an inhibition."""

    unit_class: TestUnitClass
    state: ClassState
    state_since: datetime
    period_start: datetime
    merge_verifies: int
    checks: int
    missed_inputs: tuple[datetime, ...]
    returns_to_log: tuple[datetime, ...]
    filings: tuple[FilingDay, ...]
    inhibition: Inhibition | None

    def __post_init__(self) -> None:
        for name in ('state_since', 'period_start'):
            require_aware(f'class_record.{name}', getattr(self, name))
        for name in ('missed_inputs', 'returns_to_log'):
            for instant in getattr(self, name):
                require_aware(f'class_record.{name}', instant)
        if self.inhibition is not None:
            require_aware('class_record.inhibition.since', self.inhibition.since)
        for name in ('merge_verifies', 'checks'):
            if getattr(self, name) < 0:
                raise ValueError(f'class_record.{name} must be >= 0, got {getattr(self, name)}')
        days = [filing.day for filing in self.filings]
        if any(filing.filed < 0 for filing in self.filings) or len(set(days)) != len(days):
            raise ValueError(f'class_record.filings must name each day once with a count >= 0, got {self.filings}')

    @classmethod
    def started(cls, unit_class: TestUnitClass, now: datetime) -> ClassRecord:
        """The record of a class the loop had none of: in log, where every class starts, its clean period from *now*."""
        return cls(
            unit_class, ClassState.LOG, state_since=now, period_start=now, merge_verifies=0, checks=0,
            missed_inputs=(), returns_to_log=(), filings=(), inhibition=None,
        )


@dataclass(frozen=True)
class HostRecord:
    """The loop's record of one host: when its canary last passed, since when it fails, and how
    many verifies in a row could not use the cache (R1)."""

    host: str
    canary_passed_at: datetime | None
    canary_failing_since: datetime | None
    unusable_streak: int

    def __post_init__(self) -> None:
        if not self.host:
            raise ValueError('host_record.host is empty')
        for name in ('canary_passed_at', 'canary_failing_since'):
            require_aware(f'host_record.{name}', getattr(self, name))
        if self.unusable_streak < 0:
            raise ValueError(f'host_record.unusable_streak must be >= 0, got {self.unusable_streak}')
