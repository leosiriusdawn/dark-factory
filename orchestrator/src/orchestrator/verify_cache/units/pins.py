"""Pins: what a divergence holds back, and when it lets go (plans/verify-result-cache-prd-a8-recorded-runs.md
A8.6).

A pinned unit, or for a wrong build a pinned program, always builds and runs, and is recorded and
compared, but never replays. pinned_by gives the pin a divergence leaves on its subject,
needs_new_filing says whether its task's fix did not hold, and lifts whether it may be removed. All are
pure: store.py applies them inside its transactions, persists the types here, and keeps each pin's
history as recordings are admitted and hold.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Final

from orchestrator.verify_cache.instants import require_aware
from orchestrator.verify_cache.recording import RECORDING_MAX_AGE
from orchestrator.verify_cache.units.documents import (
    Divergence,
    DivergenceKind,
    TestUnitClass,
    require_program_name,
    require_test_unit,
)

#: How long a pinned subject's recordings must have held, since its task closed, for the pin to lift.
HELD_FOR: Final = timedelta(days=1)
#: How long a pinned subject must have had no recording at all, since its task closed, for the pin to
#: lift: its test was removed or renamed, or can no longer be recorded.
UNRECORDED_FOR: Final = timedelta(days=7)


class PinSubject(StrEnum):
    """What a pin holds back: a unit, or for a wrong build the program (A8.6 step 2)."""

    TEST_UNIT = 'test_unit'
    PROGRAM = 'program'


def subject_kind_of(divergence: DivergenceKind) -> PinSubject:
    """What a divergence of this kind pins."""
    return PinSubject.PROGRAM if divergence is DivergenceKind.WRONG_BUILD else PinSubject.TEST_UNIT


@dataclass(frozen=True)
class TaskRef:
    """A task in the store of the project named by *project* (a project id)."""

    project: str
    task_id: int

    def __post_init__(self) -> None:
        if not self.project or self.task_id < 1:
            raise ValueError(f'a task ref names a project and a task id >= 1, got {self}')


@dataclass(frozen=True)
class PinHistory:
    """What happened to a pin's subject, as far as lifting the pin depends on it: its last
    divergence, and since then the first and the last time a run checked its recording and it held,
    and the last admission of a recording of it. None for what has not happened."""

    diverged_at: datetime | None = None
    held_since: datetime | None = None
    held_at: datetime | None = None
    recorded_at: datetime | None = None

    def __post_init__(self) -> None:
        for name in ('diverged_at', 'held_since', 'held_at', 'recorded_at'):
            require_aware(f'pin.history.{name}', getattr(self, name))


@dataclass(frozen=True)
class Pin:
    """A subject that always builds and runs and never replays, with its task (None until its filing
    succeeds), its date and its history, never the task's status (A8.6)."""

    subject_kind: PinSubject
    subject: str
    unit_class: TestUnitClass
    divergence: DivergenceKind
    task: TaskRef | None
    pinned_at: datetime
    history: PinHistory = PinHistory()

    def __post_init__(self) -> None:
        wanted = subject_kind_of(self.divergence)
        if self.subject_kind is not wanted:
            raise ValueError(f'pin {self.subject!r}: a {self.divergence} divergence pins a {wanted}, '
                             f'not a {self.subject_kind}')
        if wanted is PinSubject.PROGRAM:
            require_program_name(self.subject, 'pin.subject')
        else:
            require_test_unit(self.unit_class, self.subject, 'pin.subject')
        require_aware('pin.pinned_at', self.pinned_at)

    @property
    def last_divergence(self) -> datetime:
        return self.history.diverged_at or self.pinned_at

    def age(self, now: datetime) -> timedelta:
        return now - self.pinned_at


def pinned_by(divergence: Divergence, earlier: Pin | None, now: datetime) -> Pin:
    """The pin *divergence* leaves at *now* on its subject, whose pin until now is *earlier*. A
    divergence of the pin's own kind keeps the task and the date, also when that task has closed, since
    only needs_new_filing is given the closing time. One of another kind replaces them. Either starts the
    history again."""
    history = PinHistory(diverged_at=now)
    if earlier is not None and earlier.divergence is divergence.kind:
        return replace(earlier, history=history)
    return Pin(
        subject_kind_of(divergence.kind), divergence.subject, divergence.unit_class, divergence.kind, None, now, history,
    )


def needs_new_filing(pin: Pin, closed_at: datetime | None) -> bool:
    """Whether *pin* diverged after its task closed at *closed_at* (None: it is open): its fix did not
    hold, so the divergence is not that task's (A8.6)."""
    return closed_at is not None and pin.last_divergence > closed_at


def lifts(pin: Pin, closed_at: datetime | None, *, has_recording: bool, now: datetime) -> bool:
    """Whether *pin*, whose task closed at *closed_at* (None: it is open), lifts at *now*: since the
    closing, checks of its subject's recordings held at least HELD_FOR apart with no divergence, or
    the subject, which *has_recording* says has none now, has had none for UNRECORDED_FOR."""
    if closed_at is None:
        return False
    return _held_for_a_day(pin, closed_at) or (not has_recording and now >= _unrecorded_since(pin, closed_at) + UNRECORDED_FOR)


def _held_for_a_day(pin: Pin, closed_at: datetime) -> bool:
    since, last = pin.history.held_since, pin.history.held_at
    return since is not None and last is not None and last - max(closed_at, since) >= HELD_FOR


def _unrecorded_since(pin: Pin, closed_at: datetime) -> datetime:
    """From when *pin*'s subject, which has no recording now, counts as having had none: its last
    divergence evicted them, and one admitted since then lived RECORDING_MAX_AGE."""
    recorded_at = pin.history.recorded_at
    expired_at = pin.last_divergence if recorded_at is None else recorded_at + RECORDING_MAX_AGE
    return max(closed_at, pin.last_divergence, expired_at)
