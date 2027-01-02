"""When a class of the test-unit cache is in log and when it is on
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.6), and which hosts' sessions count: the
loop's rules, and nothing else says them.

A class in log turns on exactly when every one of conditions() is met. A class that is on returns to
log after RETURN_MISSES missed inputs or wrong builds within RETURN_WITHIN since it turned on, or as
soon as it is inhibited. Two things inhibit it: a storm, when too many of its units are held back by pins or
the day's cap of tasks was reached too often, and a week in which it saved no more than it cost (economics.py).
moved() settles both inhibitions before the switch. Everything here is a pure function of the loop's rows
and an instant; store.py applies it in its transactions, and state_rows.py keeps the rows. A change
comes with the notices that tell it, which the same transaction writes.
"""

from __future__ import annotations

import dataclasses
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Final

from orchestrator.verify_cache.instants import require_aware
from orchestrator.verify_cache.units.documents import (
    ClassState,
    DivergenceKind,
    TestUnitClass,
    TestUnitDecision,
    rust_unit_program,
)
from orchestrator.verify_cache.units.economics import WINDOW_DAYS, ClassDay, Verdict, week
from orchestrator.verify_cache.units.pins import Pin, PinSubject
from orchestrator.verify_cache.units.verify_record import LegSession, TestUnitsRecord

#: How many tasks a class files a day, its summaries apart (A8.6 Storms).
TASKS_A_DAY: Final = 10
#: For how long a class record keeps the number of tasks a day filed: the storm rule looks back a week.
FILINGS_KEPT: Final = timedelta(days=7)

#: How long a class's clean period must be for it to turn on.
CLEAN_PERIOD: Final = timedelta(hours=24)
#: How many merge verifies, and how many held recordings checked by a real run, the period must hold.
MERGE_VERIFIES_WANTED: Final = 10
CHECKS_WANTED: Final[Mapping[TestUnitClass, int]] = MappingProxyType({TestUnitClass.RUST: 1000, TestUnitClass.INFRA: 100})
#: The class whose checks are counted unit by unit, and how many each unit that can be recorded needs.
CHECKED_BY_UNIT: Final = TestUnitClass.GUI
CHECKS_PER_UNIT_WANTED: Final = 10
#: Which hosts must have passed their canary: those that verified this recently, this recently.
CANARY_WITHIN: Final = timedelta(hours=24)
#: How many missed inputs and wrong builds, this close together, return a class to log.
RETURN_MISSES: Final = 2
RETURN_WITHIN: Final = timedelta(days=7)
#: The divergences that start a class's clean period again and count towards a return to log.
RESTARTS_THE_PERIOD: Final = frozenset({DivergenceKind.MISSED_INPUT, DivergenceKind.WRONG_BUILD})
#: How many returns to log, this close together, somebody should look at.
RETURNS_OFTEN: Final = 3
RETURNS_OFTEN_WITHIN: Final = timedelta(days=30)
#: A storm: this many pinned units, and more than this share of the class's, or the day's cap reached
#: on this many days of the last STORM_WINDOW_DAYS.
STORM_UNITS: Final = 3
STORM_SHARE: Final = 0.01
STORM_CAPPED_DAYS: Final = 2
STORM_WINDOW_DAYS: Final = 7
#: How often a host's canary is due while it passes, and how long it fails before somebody is told.
CANARY_EVERY: Final = timedelta(hours=24)
CANARY_FAILS_FOR: Final = timedelta(hours=24)
#: How many verifies in a row that could not use the cache somebody is told of (R1).
UNUSABLE_IN_A_ROW: Final = 3
#: How many names one line of a detail or a notice lists.
_LISTED: Final = 5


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


def day_of(at: datetime) -> date:
    """The day *at* counts for: a class's tasks, and its summary, are of a UTC day."""
    return at.astimezone(UTC).date()


@dataclass(frozen=True)
class ClassRecord:
    """The loop's record of one class (A8.6): its state and since when, the clean period's start and
    what it has counted since (merge verifies, held recordings checked by a real run, and for
    CHECKED_BY_UNIT those of each unit), the times of missed inputs and wrong builds and of returns
    to log, the tasks filed per day, and its inhibitions, at most one for each reason."""

    unit_class: TestUnitClass
    state: ClassState
    state_since: datetime
    period_start: datetime
    merge_verifies: int
    checks: int
    unit_checks: Mapping[str, int]
    missed_inputs: tuple[datetime, ...]
    returns_to_log: tuple[datetime, ...]
    filings: tuple[FilingDay, ...]
    inhibitions: tuple[Inhibition, ...]

    def __post_init__(self) -> None:
        for name in ('state_since', 'period_start'):
            require_aware(f'class_record.{name}', getattr(self, name))
        for name in ('missed_inputs', 'returns_to_log'):
            for instant in getattr(self, name):
                require_aware(f'class_record.{name}', instant)
        for inhibition in self.inhibitions:
            require_aware('class_record.inhibition.since', inhibition.since)
        if len({inhibition.reason for inhibition in self.inhibitions}) != len(self.inhibitions):
            raise ValueError(f'class_record.inhibitions must name each reason once, got {self.inhibitions}')
        for name in ('merge_verifies', 'checks'):
            if getattr(self, name) < 0:
                raise ValueError(f'class_record.{name} must be >= 0, got {getattr(self, name)}')
        if any(count < 0 for count in self.unit_checks.values()):
            raise ValueError(f'class_record.unit_checks must be >= 0, got {dict(self.unit_checks)}')
        days = [filing.day for filing in self.filings]
        if any(filing.filed < 0 for filing in self.filings) or len(set(days)) != len(days):
            raise ValueError(f'class_record.filings must name each day once with a count >= 0, got {self.filings}')

    @classmethod
    def started(cls, unit_class: TestUnitClass, now: datetime) -> ClassRecord:
        """The record of a class the loop had none of: in log, where every class starts, its clean period from *now*."""
        return cls(
            unit_class, ClassState.LOG, state_since=now, period_start=now, merge_verifies=0, checks=0, unit_checks={},
            missed_inputs=(), returns_to_log=(), filings=(), inhibitions=(),
        )

    def period_started_again(self, now: datetime) -> ClassRecord:
        """This record with its clean period beginning *now* and nothing counted in it."""
        return dataclasses.replace(self, period_start=now, merge_verifies=0, checks=0, unit_checks={})


@dataclass(frozen=True)
class HostRecord:
    """The loop's record of one host: when its canary last passed, since when it fails, when it last
    failed and when the first pass since was admitted, how many verifies in a row could not use the
    cache (R1), and when it last ran a verify that asked something of the cache, and a merge verify
    that did."""

    host: str
    canary_passed_at: datetime | None = None
    canary_failing_since: datetime | None = None
    unusable_streak: int = 0
    canary_failed_at: datetime | None = None
    canary_recovered_at: datetime | None = None
    verified_at: datetime | None = None
    merge_verified_at: datetime | None = None

    def __post_init__(self) -> None:
        if not self.host:
            raise ValueError('host_record.host is empty')
        for name in (
            'canary_passed_at', 'canary_failing_since', 'canary_failed_at', 'canary_recovered_at', 'verified_at',
            'merge_verified_at',
        ):
            require_aware(f'host_record.{name}', getattr(self, name))
        if self.unusable_streak < 0:
            raise ValueError(f'host_record.unusable_streak must be >= 0, got {self.unusable_streak}')


@dataclass(frozen=True)
class ClassFacts:
    """What a class is judged by beside its own record: its pins, every host's record, the units of it
    that have a live recording, and what it cost and saved on each day."""

    pins: tuple[Pin, ...]
    hosts: tuple[HostRecord, ...]
    recorded_units: frozenset[str]
    days: tuple[ClassDay, ...]


class SightingKind(StrEnum):
    """What a verify can show of a class on a host."""

    HELD = 'held'
    """A merge verify whose units replayed or would have."""
    REPLAYED = 'replayed'
    LEFT_OUT = 'left_out'
    """A program nobody needed was not built."""


@dataclass(frozen=True)
class Sighting:
    """The last verify event that showed *kind* of *unit_class* on *host*, and when it was admitted."""

    unit_class: TestUnitClass
    host: str
    kind: SightingKind
    evidence_event_id: int
    at: datetime


class NoticeKind(StrEnum):
    """What the loop tells somebody: a change of state, for Leo, or a fault of the loop's own."""

    STATE_CHANGED = 'state_changed'
    RETURNED_OFTEN = 'returned_often'
    STORM = 'storm'
    NOT_PAYING = 'not_paying'
    CANARY_FAILING = 'canary_failing'
    CACHE_UNUSABLE = 'cache_unusable'


@dataclass(frozen=True)
class Notice:
    """One thing to tell about *subject*, a class or a host, that happened at *at*: in a line that says
    it alone, and in full."""

    kind: NoticeKind
    subject: str
    at: datetime
    headline: str
    text: str

    def __post_init__(self) -> None:
        require_aware('notice.at', self.at)


@dataclass(frozen=True)
class Moved:
    """A class's record after a judgement, and what there is to tell about it."""

    record: ClassRecord
    notices: tuple[Notice, ...]


# --- log to on -----------------------------------------------------------------------------------


class Condition(StrEnum):
    """What must hold for a class in log to turn on."""

    CLEAN_PERIOD = 'clean_period'
    MERGE_VERIFIES = 'merge_verifies'
    CHECKS = 'checks'
    NO_UNCLASSIFIED_PIN = 'no_unclassified_pin'
    CANARY = 'canary'
    NOT_INHIBITED = 'not_inhibited'


@dataclass(frozen=True)
class ConditionStatus:
    """Whether *condition* is met, and the figure that says so."""

    condition: Condition
    met: bool
    detail: str


def conditions(record: ClassRecord, facts: ClassFacts, now: datetime) -> tuple[ConditionStatus, ...]:
    """Every condition of turning on, in Condition's order, as *record* and *facts* meet it at *now*.
    The period's start alone says it is clean: whatever spoils it starts it again."""
    unclassified = [pin.subject for pin in facts.pins if pin.divergence is DivergenceKind.UNCLASSIFIED]
    return (
        ConditionStatus(
            Condition.CLEAN_PERIOD, now - record.period_start >= CLEAN_PERIOD,
            f'no missed input and no wrong build since {record.period_start.isoformat()}, {_hours(CLEAN_PERIOD)} wanted',
        ),
        ConditionStatus(
            Condition.MERGE_VERIFIES, record.merge_verifies >= MERGE_VERIFIES_WANTED,
            f'{record.merge_verifies} merge verifies since then, {MERGE_VERIFIES_WANTED} wanted',
        ),
        _checks(record, facts),
        ConditionStatus(
            Condition.NO_UNCLASSIFIED_PIN, not unclassified,
            f'unclassified and still pinned: {_listed(unclassified)}' if unclassified else 'nothing pinned is unclassified',
        ),
        _canary(facts.hosts, now),
        ConditionStatus(Condition.NOT_INHIBITED, not record.inhibitions, _inhibited(record)),
    )


def _checks(record: ClassRecord, facts: ClassFacts) -> ConditionStatus:
    if record.unit_class is not CHECKED_BY_UNIT:
        wanted = CHECKS_WANTED[record.unit_class]
        return ConditionStatus(
            Condition.CHECKS, record.checks >= wanted,
            f'{record.checks} held recordings checked by a real run since then, {wanted} wanted',
        )
    if not facts.recorded_units:
        return ConditionStatus(Condition.CHECKS, False, 'no unit that can be recorded yet')
    enough = sum(record.unit_checks.get(unit, 0) >= CHECKS_PER_UNIT_WANTED for unit in facts.recorded_units)
    return ConditionStatus(
        Condition.CHECKS, enough == len(facts.recorded_units),
        f'{enough} of {len(facts.recorded_units)} recorded units checked by {CHECKS_PER_UNIT_WANTED} real runs since then',
    )


def _canary(hosts: Iterable[HostRecord], now: datetime) -> ConditionStatus:
    asked = [host for host in hosts if host.verified_at is not None and now - host.verified_at <= CANARY_WITHIN]
    if not asked:
        return ConditionStatus(Condition.CANARY, False, f'no host ran a verify in the last {_hours(CANARY_WITHIN)}')
    unpassed = [host.host for host in asked if not _canary_passes(host, now)]
    if unpassed:
        return ConditionStatus(
            Condition.CANARY, False, f'no canary passed in the last {_hours(CANARY_WITHIN)} on {_listed(unpassed)}')
    return ConditionStatus(
        Condition.CANARY, True,
        f'the canary passed in the last {_hours(CANARY_WITHIN)} on {_listed(host.host for host in asked)}')


def _canary_passes(host: HostRecord, now: datetime) -> bool:
    return (
        host.canary_failing_since is None
        and host.canary_passed_at is not None and now - host.canary_passed_at <= CANARY_WITHIN
    )


def _inhibited(record: ClassRecord) -> str:
    if not record.inhibitions:
        return 'not inhibited'
    return 'inhibited by ' + ' and '.join(
        f'{inhibition.reason} since {inhibition.since.isoformat()}' for inhibition in record.inhibitions)


# --- what a verify adds --------------------------------------------------------------------------


def counted(record: ClassRecord, verify: TestUnitsRecord) -> ClassRecord:
    """*record*, of a class *verify* allowed, with what it adds to the clean period: one merge verify,
    however many reports it brought, and every held recording its real runs checked."""
    checked = Counter(
        unit.test_unit for report in verify.reports for unit in report.units
        if unit.checked and unit.unit_class is record.unit_class
    )
    by_unit = Counter(record.unit_checks) + checked if record.unit_class is CHECKED_BY_UNIT else record.unit_checks
    return dataclasses.replace(
        record, merge_verifies=record.merge_verifies + (verify.role == 'merge'),
        checks=record.checks + checked.total(), unit_checks=by_unit,
    )


def seen(verify: TestUnitsRecord, host: str, evidence_event_id: int, now: datetime) -> tuple[Sighting, ...]:
    """What *verify*, event *evidence_event_id* on *host*, shows of each class: nothing for an
    offline recording. Only rust's programs are left out."""
    if verify.offline_recording:
        return ()
    shown: set[tuple[TestUnitClass, SightingKind]] = set()
    for report in verify.reports:
        for unit in report.units:
            if unit.decision is TestUnitDecision.REPLAY:
                shown.add((unit.unit_class, SightingKind.REPLAYED))
            if unit.decision is not TestUnitDecision.RUN and verify.role == 'merge':
                shown.add((unit.unit_class, SightingKind.HELD))
        if report.left_out:
            shown.add((TestUnitClass.RUST, SightingKind.LEFT_OUT))
    return tuple(Sighting(unit_class, host, kind, evidence_event_id, now) for unit_class, kind in sorted(shown))


# --- what spoils the clean period -----------------------------------------------------------------


def missed(record: ClassRecord, count: int, now: datetime) -> ClassRecord:
    """*record* after *count* divergences of RESTARTS_THE_PERIOD *now*, forgetting those RETURN_WITHIN ago."""
    kept = tuple(instant for instant in record.missed_inputs if now - instant <= RETURN_WITHIN)
    return dataclasses.replace(record.period_started_again(now), missed_inputs=kept + (now,) * count)


# --- the switch ----------------------------------------------------------------------------------


def moved(record: ClassRecord, facts: ClassFacts, now: datetime) -> Moved:
    """*record* in the state it has at *now*, given *facts*, and the notices of its change, if it
    changed. The inhibitions come first, so one that starts now returns a class that is on to log now."""
    storm = _storm_settled(record, facts, now)
    paid = _economics_settled(storm.record, facts, now)
    if paid.record.state is ClassState.LOG:
        switched = _turned_on(paid.record, conditions(paid.record, facts, now), now)
    else:
        switched = _returned_to_log(paid.record, now)
    return Moved(switched.record, storm.notices + paid.notices + switched.notices)


def _turned_on(record: ClassRecord, statuses: tuple[ConditionStatus, ...], now: datetime) -> Moved:
    if not all(status.met for status in statuses):
        return Moved(record, ())
    said = _changed(record.unit_class, ClassState.ON, now, [status.detail for status in statuses])
    return Moved(dataclasses.replace(record, state=ClassState.ON, state_since=now), (said,))


def _returned_to_log(record: ClassRecord, now: datetime) -> Moved:
    missed = _close_together(
        (instant for instant in record.missed_inputs if instant >= record.state_since), RETURN_MISSES, RETURN_WITHIN)
    because = [
        *([_inhibited(record)] if record.inhibitions else []),
        *([f'{RETURN_MISSES} missed inputs or wrong builds within {RETURN_WITHIN.days} days since it turned on at '
           f'{record.state_since.isoformat()}: {_listed(instant.isoformat() for instant in missed)}'] if missed else []),
    ]
    if not because:
        return Moved(record, ())
    returns = (*(at for at in record.returns_to_log if now - at <= RETURNS_OFTEN_WITHIN), now)
    notices = [_changed(record.unit_class, ClassState.LOG, now, because)]
    if len(returns) >= RETURNS_OFTEN:
        notices.append(Notice(
            NoticeKind.RETURNED_OFTEN, record.unit_class.value, now,
            f'{record.unit_class} returned to log {len(returns)} times in {RETURNS_OFTEN_WITHIN.days} days',
            f'At {_listed(at.isoformat() for at in returns)}. It may turn itself on again.',
        ))
    return Moved(
        dataclasses.replace(
            record.period_started_again(now), state=ClassState.LOG, state_since=now, returns_to_log=returns),
        tuple(notices),
    )


def _changed(unit_class: TestUnitClass, to: ClassState, now: datetime, because: Iterable[str]) -> Notice:
    return Notice(
        NoticeKind.STATE_CHANGED, unit_class.value, now, f'{unit_class} is {to} since {now.isoformat()}',
        '\n'.join(f'- {reason}' for reason in because),
    )


# --- storms --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class _HeldBack:
    """How many units of a class its pins hold back, of how many it is known to have."""

    units: int
    known: int

    @property
    def too_many(self) -> bool:
        return self.units >= STORM_UNITS and self.units > STORM_SHARE * self.known


def _held_back(facts: ClassFacts) -> _HeldBack:
    """What *facts*' pins hold back: each pinned unit, and each recorded unit of a pinned program, which
    for rust alone its id names."""
    units = {pin.subject for pin in facts.pins if pin.subject_kind is PinSubject.TEST_UNIT}
    programs = {
        pin.subject for pin in facts.pins
        if pin.subject_kind is PinSubject.PROGRAM and pin.unit_class is TestUnitClass.RUST
    }
    if programs:
        units.update(unit for unit in facts.recorded_units if rust_unit_program(unit) in programs)
    return _HeldBack(len(units), len(facts.recorded_units | units))


def _storm_settled(record: ClassRecord, facts: ClassFacts, now: datetime) -> Moved:
    """*record* with the storm that began or ended now. One that is on ends once neither many units are
    held back nor any day of the window reached the cap; no other inhibition is touched."""
    held_back = _held_back(facts)
    today = day_of(now)
    capped = [
        filing.day for filing in record.filings
        if filing.filed >= TASKS_A_DAY and (today - filing.day).days < STORM_WINDOW_DAYS
    ]
    others = _inhibitions_but(record, InhibitionReason.STORM)
    if others != record.inhibitions:
        ended = not held_back.too_many and not capped
        return Moved(dataclasses.replace(record, inhibitions=others) if ended else record, ())
    because = [
        *([f'its pins hold back {held_back.units} of {held_back.known} units'] if held_back.too_many else []),
        *([f'it filed {TASKS_A_DAY} tasks a day on {_listed(day.isoformat() for day in capped)}']
          if len(capped) >= STORM_CAPPED_DAYS else []),
    ]
    if not because:
        return Moved(record, ())
    notice = Notice(
        NoticeKind.STORM, record.unit_class.value, now, f'{record.unit_class} is inhibited by a storm since {now.isoformat()}',
        f'{" and ".join(because)}. It stays in log until fewer are held back and {STORM_WINDOW_DAYS} days have passed '
        f'without {TASKS_A_DAY} tasks in one.',
    )
    storm = Inhibition(InhibitionReason.STORM, now)
    return Moved(dataclasses.replace(record, inhibitions=(*others, storm)), (notice,))


# --- paying for itself ---------------------------------------------------------------------------


def _economics_settled(record: ClassRecord, facts: ClassFacts, now: datetime) -> Moved:
    """*record* inhibited from *now* when its week does not pay, and no longer once one does. A week of
    too few days to judge changes nothing either way."""
    judged = week(facts.days, day_of(now))
    others = _inhibitions_but(record, InhibitionReason.ECONOMICS)
    if others != record.inhibitions:
        return Moved(dataclasses.replace(record, inhibitions=others) if judged.verdict is Verdict.PAYS else record, ())
    if judged.verdict is not Verdict.DOES_NOT_PAY:
        return Moved(record, ())
    notice = Notice(
        NoticeKind.NOT_PAYING, record.unit_class.value, now,
        f'{record.unit_class} saves no more than it costs since {now.isoformat()}',
        f'{judged.detail}. Cost is the tracer\'s CPU, saving the CPU of the runs that replays spared or, in log, would '
        f'have. It stays in log, which costs as much, until its last {WINDOW_DAYS} days pay. Set '
        f'verify_cache.units_{record.unit_class} to off to end the cost.',
    )
    unpaid = Inhibition(InhibitionReason.ECONOMICS, now)
    return Moved(dataclasses.replace(record, inhibitions=(*others, unpaid)), (notice,))


def _inhibitions_but(record: ClassRecord, reason: InhibitionReason) -> tuple[Inhibition, ...]:
    return tuple(inhibition for inhibition in record.inhibitions if inhibition.reason is not reason)


def _close_together(instants: Iterable[datetime], count: int, within: timedelta) -> tuple[datetime, ...]:
    """The latest *count* of *instants* that lie *within* one span, or none."""
    ordered = sorted(instants)
    for start in reversed(range(len(ordered) - count + 1)):
        group = tuple(ordered[start:start + count])
        if group[-1] - group[0] <= within:
            return group
    return ()


# --- hosts ---------------------------------------------------------------------------------------


@dataclass(frozen=True)
class HostMoved:
    """A host's record after an event on it, and what there is to tell about it."""

    record: HostRecord
    notices: tuple[Notice, ...] = ()


def canary_due(host: HostRecord | None, now: datetime) -> bool:
    """Whether a session of *host* (None: no row yet) starting *now* must run the canary first: once a
    day, and in every session from a failure until it passes."""
    return (
        host is None or host.canary_failing_since is not None or host.canary_passed_at is None
        or now - host.canary_passed_at >= CANARY_EVERY
    )


def trusted(host: HostRecord, session: LegSession) -> bool:
    """Whether what *session* of *host* brought may be believed. Once the host has failed its canary, it
    may only when the session started after the last failure and passed its own, or started no earlier
    than another session's pass was admitted. Until then that pass may still be to come, and the
    session need not have run a canary: whether one is due was decided when its verify was prepared."""
    started_at, failed_at, recovered_at = session.started_at, host.canary_failed_at, host.canary_recovered_at
    if started_at is None:
        return False
    if failed_at is None or session.canary_passed and started_at > failed_at:
        return True
    return recovered_at is not None and started_at >= recovered_at


def believed(verify: TestUnitsRecord, host: HostRecord | None) -> TestUnitsRecord:
    """*verify* with only its trusted sessions, *host* being its host's record (None: no row)."""
    if host is None:
        return verify
    return dataclasses.replace(
        verify, sessions=tuple(session for session in verify.sessions if trusted(host, session)))


def suspect_since(host: HostRecord, verify: TestUnitsRecord) -> datetime | None:
    """From when on a failed canary of *verify* puts what *host* recorded in doubt, *host* being its
    record before *verify*: since its last pass, or None, all it ever recorded, when no pass is known to
    have come before every session that failed. Only the newest pass is kept, and a session that started
    after the failed one may have been admitted before it."""
    passed_at = host.canary_passed_at
    failed = [session.started_at for session in verify.sessions if session.canary_failed]
    if passed_at is None or any(started_at is None or started_at <= passed_at for started_at in failed):
        return None
    return passed_at


def canary_failed(host: HostRecord, now: datetime) -> HostMoved:
    """*host* after a report admitted *now* said its canary failed; told once it has failed for
    CANARY_FAILS_FOR."""
    since = host.canary_failing_since or now
    told_already = host.canary_failing_since is not None and (host.canary_failed_at or since) - since >= CANARY_FAILS_FOR
    failed = dataclasses.replace(host, canary_failing_since=since, canary_failed_at=now, canary_recovered_at=None)
    if told_already or now - since < CANARY_FAILS_FOR:
        return HostMoved(failed)
    return HostMoved(failed, (Notice(
        NoticeKind.CANARY_FAILING, host.host, now, f'the canary fails on {host.host} since {since.isoformat()}',
        f'It last passed {"never" if host.canary_passed_at is None else host.canary_passed_at.isoformat()}. Until it '
        f'passes, nothing on {host.host} replays, is left out or is recorded, and no class can turn on. The faults of '
        f'its verifies\' sessions say which half fails.',
    ),))


def canary_passed(host: HostRecord, started_at: datetime, now: datetime) -> HostRecord:
    """*host* after a report admitted *now* said that its canary passed in a session handed over at
    *started_at*, unless that session started no later than the last failure, when its pass says
    nothing. The canary ran somewhere between the two instants. So the pass is dated by the first, lest
    it vouch for more than it saw, and the host's recovery by the second."""
    if host.canary_failed_at is not None and started_at <= host.canary_failed_at:
        return host
    passed_at = started_at if host.canary_passed_at is None else max(started_at, host.canary_passed_at)
    passed = dataclasses.replace(host, canary_passed_at=passed_at, canary_failing_since=None)
    if host.canary_failed_at is None:
        return passed
    return dataclasses.replace(passed, canary_recovered_at=host.canary_recovered_at or now)


def canaries_noted(host: HostRecord, verify: TestUnitsRecord, now: datetime) -> HostMoved:
    """*host* after what the canaries of *verify*'s sessions found, its failed ones before its passed ones."""
    moved = canary_failed(host, now) if verify.canary_failed else HostMoved(host)
    record = moved.record
    for started_at in verify.canary_passes:
        record = canary_passed(record, started_at, now)
    return HostMoved(record, moved.notices)


def asked_the_cache(host: HostRecord, *, could_use_it: bool, merge: bool, now: datetime) -> HostMoved:
    """*host* after a verify of it, a merge verify or not, that asked something of the cache *now*;
    told at the UNUSABLE_IN_A_ROW-th in a row that could not use it."""
    streak = 0 if could_use_it else host.unusable_streak + 1
    asked = dataclasses.replace(
        host, unusable_streak=streak, verified_at=now, merge_verified_at=now if merge else host.merge_verified_at)
    if streak != UNUSABLE_IN_A_ROW:
        return HostMoved(asked)
    return HostMoved(asked, (Notice(
        NoticeKind.CACHE_UNUSABLE, host.host, now, f'{streak} verifies in a row on {host.host} could not use the test-unit cache',
        'Each verify event\'s test_unit field says how its sessions ended and with what faults. The verifies '
        'themselves are not affected: everything was built and run.',
    ),))


def _hours(span: timedelta) -> str:
    return f'{span // timedelta(hours=1)} h'


def _listed(names: Iterable[str]) -> str:
    """*names* in order, the first few in full, so no notice and no line outgrows its reader."""
    names = list(names)
    return ', '.join(names[:_LISTED]) + (f' and {len(names) - _LISTED} more' if len(names) > _LISTED else '')

