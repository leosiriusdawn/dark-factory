"""What a verify's test-unit sessions add up to (plans/verify-result-cache-prd-a8-recorded-runs.md
A8.4 How a session ended, R1, R2).

Each test or lint command's session ends one of five ways (SessionUse): off, when it was handed no
variables, for an OffReason; unused, when its journal holds nothing but faults and runs that waited
for its first use; reported, with a complete report; void, a complete report with a shared-path
divergence; or unreported, used but with no complete report that could be read, for an
UnreportedReason. Whatever the ending, the session says what went wrong with the cache in it (its
faults), since every such fault only costs the cache and so shows nowhere else. A verify has one
record of them, joining every leg's and module's sessions, so it is counted once.

R1 gives a verify no verdict from its sessions together: a passing verify with a void session, or
with an unreported one whose class was on; or a failing verify where no unit ended in failure and
some session the dispatcher did not stop left a unit unended, or given up before it was entered. A
pass is asked only of the sessions it rests on: one whose command's result another attempt replaced is
superseded, and stays on the record for everything else. R2 adds a fourth: a replay whose citation the
store does not back (the dispatcher checks it, units/dispatch.py), the build recording of a program
left out among them. A verify with no verdict is run once
more with no sessions, and that run's record says so. R1 is settled on the verdict the commands gave: a
later step that turns that red into a pass asks refuses_later_pass first.
"""
from __future__ import annotations

import dataclasses
import math
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final

from orchestrator.deployed_sha import DeployedSha
from orchestrator.verify_cache.modes import VerifyRole
from orchestrator.verify_cache.units.documents import (
    CanaryState,
    DecisionReason,
    NotRecordedReason,
    ReplayCitation,
    SessionReport,
    TestUnitClass,
    TestUnitDecision,
)
from orchestrator.verify_evidence import Leg

#: The role of an offline recording's sessions and record (A8.5), which no verify of this cache has.
RECORDING_ROLE: Final[VerifyRole] = 'background'


class OffReason(StrEnum):
    """Why a leg command was handed no session."""

    NO_CLASS_ALLOWED = 'no_class_allowed'
    FORCED_OFF = 'forced_off'
    KILL_SWITCH = 'kill_switch'
    KILL_SWITCH_UNREADABLE = 'kill_switch_unreadable'
    NO_CLIENT = 'no_client'
    NO_ACCESS = 'no_access'
    NOT_PREPARED = 'not_prepared'
    SECOND_RUN = 'second_run'


class SessionUse(StrEnum):
    """How one leg command's session ended."""

    OFF = 'off'
    UNUSED = 'unused'
    REPORTED = 'reported'
    VOID = 'void'
    UNREPORTED = 'unreported'


class UnreportedReason(StrEnum):
    """Why a used session has no complete report."""

    NO_REPORT = 'no_report'
    INCOMPLETE_REPORT = 'incomplete_report'
    REPORT_NOT_LOADED = 'report_not_loaded'
    SESSION_UNREADABLE = 'session_unreadable'


_REASON_OF: Final[Mapping[SessionUse, type[OffReason | UnreportedReason]]] = MappingProxyType({
    SessionUse.OFF: OffReason, SessionUse.UNREPORTED: UnreportedReason,
})


#: The off reasons that leave a verify without a cache it asked for; the rest are by rule.
_COULD_NOT_BE_USED: Final = frozenset({OffReason.NO_CLIENT, OffReason.NOT_PREPARED, OffReason.KILL_SWITCH_UNREADABLE})

#: The reasons for which a unit ran because something the cache needs to decide it failed.
_NOT_LOOKED_UP: Final = frozenset({DecisionReason.UNDECIDED, DecisionReason.FLAKE_DEBT_UNREADABLE})


class CacheUse(StrEnum):
    """Whether a verify used the cache, for the streak of verifies that could not (R1)."""

    USED = 'used'
    UNUSABLE = 'unusable'
    NOT_ASKED = 'not_asked'
    """It asked nothing of the cache: off by rule, or no command of it used its session."""


class NoVerdict(StrEnum):
    """Why a verify's sessions leave it no verdict (R1, R2)."""

    VOID = 'void'
    UNREPORTED = 'unreported'
    UNENDED = 'unended'
    UNBACKED = 'unbacked'


@dataclass(frozen=True)
class LegSession:
    """How one *leg* command of *module* used its session: its ending and, when off or
    unreported, why; its complete report (reported or void only); whether a unit ended in failure,
    whether a unit was left unended or given up before it was entered, whether the dispatcher stopped
    the command; the session's classes on; what went wrong with the cache in it, for a reader; whether it
    is superseded, the verify's verdict resting on another attempt's result instead of its command's;
    when it was handed over (None: it never was); and the units that fell back, started without the cache
    by a `run` that met a fault first, which no report names (journal.units_fell_back)."""

    module: str | None
    leg: Leg
    use: SessionUse
    reason: OffReason | UnreportedReason | None
    report: SessionReport | None
    failed_units: bool
    unended: bool
    stopped_by_dispatcher: bool
    classes_on: frozenset[TestUnitClass]
    faults: tuple[str, ...] = ()
    superseded: bool = False
    started_at: datetime | None = None
    fell_back: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if type(self.reason) is not _REASON_OF.get(self.use, type(None)):
            raise ValueError(f'session of {self.module} {self.leg}: an off or an unreported session alone has a '
                             f'reason, one of its own kind, got {self.use} with {self.reason!r}')
        complete = self.use in (SessionUse.REPORTED, SessionUse.VOID)
        if complete != (self.report is not None and self.report.complete):
            raise ValueError(f'session of {self.module} {self.leg}: a reported or void session alone has a '
                             f'complete report, got {self.use}')
        if complete and self.report is not None and self.report.void != (self.use is SessionUse.VOID):
            raise ValueError(f'session of {self.module} {self.leg}: a void report is a void session')

    @classmethod
    def off(cls, module: str | None, leg: Leg, reason: OffReason) -> LegSession:
        return cls(module, leg, SessionUse.OFF, reason, None, False, False, False, frozenset())

    @property
    def replayed(self) -> bool:
        """Whether the leg's green rests on a replay, a unit replayed or a program left out (R7), or may:
        a session with a class on and no complete report cannot rule one out."""
        report = self.report
        if report is None:
            return self.use is SessionUse.UNREPORTED and bool(self.classes_on)
        return bool(report.left_out) or any(unit.decision is TestUnitDecision.REPLAY for unit in report.units)

    @property
    def cache_use(self) -> CacheUse:
        """Whether this session used the cache. Its report notwithstanding, it could not when its canary
        failed, when no call of it ended its canary (then no conf was written, so nothing was decided,
        traced or recorded), when a unit of it fell back (no conf could be written for it, or its `run`
        met another fault before the test started), when it ran a unit no call had decided (its `open` or
        the unit's `decide` failed or was given up on) or one because the flake debt could not be read
        (then nothing of it can replay, R5), or when it ran one without a tracer."""
        if self.report is not None:
            never_ended = self.report.canary is CanaryState.DUE
            untraced = self.report.not_recorded.get(NotRecordedReason.UNTRACED, 0)
            not_looked_up = any(unit.reason in _NOT_LOOKED_UP for unit in self.report.units)
            could_not = self.canary_failed or never_ended or self.fell_back or not_looked_up or untraced
            return CacheUse.UNUSABLE if could_not else CacheUse.USED
        unusable = (
            self.use is SessionUse.UNREPORTED
            or self.use is SessionUse.UNUSED and bool(self.faults)
            or self.reason in _COULD_NOT_BE_USED
        )
        return CacheUse.UNUSABLE if unusable else CacheUse.NOT_ASKED

    @property
    def canary_failed(self) -> bool:
        return self.report is not None and self.report.canary is CanaryState.FAILED

    @property
    def canary_passed(self) -> bool:
        return self.report is not None and self.report.canary is CanaryState.PASSED

    def event_fields(self) -> dict[str, Any]:
        return {
            'module': self.module, 'leg': self.leg.value, 'ending': self.use.value,
            'reason': None if self.reason is None else self.reason.value,
            'faults': list(self.faults), 'superseded': self.superseded,
        }


@dataclass(frozen=True)
class TestUnitsRecord:
    """Every session of one verify, the deployed code that decided them, and the verify's
    no-verdict, whether it was run a second time for it, and the citations no recording backed;
    the classes the verify allowed, the only ones whose runs and builds it admits, and those of them
    whose units ran unobserved, the offline lane recording them; and its role and the host it ran on
    (None for a verify given no access)."""

    __test__ = False

    deployed_sha: str | None
    deployed_flagged: bool | None
    sessions: tuple[LegSession, ...]
    no_verdict: NoVerdict | None = None
    second_run: bool = False
    unbacked: tuple[ReplayCitation, ...] = ()
    classes: frozenset[TestUnitClass] = frozenset()
    role: VerifyRole | None = None
    host: str | None = None
    unobserved: frozenset[TestUnitClass] = frozenset()

    @classmethod
    def of(
        cls, deployed: DeployedSha | None, sessions: Iterable[LegSession], *,
        classes: frozenset[TestUnitClass] = frozenset(), unobserved: frozenset[TestUnitClass] = frozenset(),
        role: VerifyRole | None = None, host: str | None = None,
    ) -> TestUnitsRecord:
        return cls(
            deployed_sha=None if deployed is None else deployed.sha,
            deployed_flagged=None if deployed is None else deployed.flagged,
            sessions=tuple(sessions),
            classes=classes,
            role=role,
            host=host,
            unobserved=unobserved,
        )

    @classmethod
    def joined(cls, records: Iterable[TestUnitsRecord]) -> TestUnitsRecord | None:
        """One record of the sessions of every one of *records*; None when there are none."""
        records = tuple(records)
        if not records:
            return None
        first = records[0]
        return cls(
            deployed_sha=first.deployed_sha, deployed_flagged=first.deployed_flagged,
            sessions=tuple(session for record in records for session in record.sessions),
            no_verdict=next((record.no_verdict for record in records if record.no_verdict is not None), None),
            second_run=any(record.second_run for record in records),
            unbacked=tuple(citation for record in records for citation in record.unbacked),
            classes=frozenset().union(*(record.classes for record in records)),
            role=first.role,
            host=first.host,
            unobserved=frozenset().union(*(record.unobserved for record in records)),
        )

    @property
    def reports(self) -> tuple[SessionReport, ...]:
        """Every complete report, of a reported or a void session."""
        return tuple(session.report for session in self.sessions if session.report is not None)

    @property
    def of_a_verify(self) -> bool:
        """Whether a verify made it, and not an offline recording. That command runs only for the cache: what
        replays in it spares nothing, and shows nothing of a verify."""
        return self.role != RECORDING_ROLE

    def saved_cpu_seconds(self, unit_class: TestUnitClass | None = None) -> float:
        """The recorded CPU of the units of *unit_class*, or of any, that replayed or in log would have;
        nothing for an offline recording."""
        if not self.of_a_verify:
            return 0.0
        return math.fsum(
            unit.saved_cpu_seconds for report in self.reports for unit in report.units
            if unit_class is None or unit.unit_class is unit_class
        )

    @property
    def cache_use(self) -> CacheUse:
        """Whether the verify used the cache: it could not when it ran a second time, or when any session
        of it could not."""
        uses = {session.cache_use for session in self.sessions}
        if self.second_run or CacheUse.UNUSABLE in uses:
            return CacheUse.UNUSABLE
        return CacheUse.USED if CacheUse.USED in uses else CacheUse.NOT_ASKED

    @property
    def canary_failed(self) -> bool:
        """Whether the canary of any session failed."""
        return any(session.canary_failed for session in self.sessions)

    @property
    def canary_passes(self) -> tuple[datetime, ...]:
        """When each session was handed over whose canary passed."""
        return tuple(
            session.started_at for session in self.sessions
            if session.started_at is not None and session.canary_passed
        )

    @property
    def replay_citations(self) -> tuple[ReplayCitation, ...]:
        """The citation of every unit decided REPLAY, those of programs left out among them, and then of every
        program left out: what R2 backs before the verdict counts."""
        return (
            *(unit.cites for report in self.reports for unit in report.units
              if unit.decision is TestUnitDecision.REPLAY and unit.cites is not None),
            *(program.cites for report in self.reports for program in report.left_out),
        )

    @property
    def rests_on_replays(self) -> bool:
        """Whether a complete report says that a unit replayed or a program was left out."""
        return any(session.report is not None and session.replayed for session in self.sessions)

    def without(self, other: TestUnitsRecord) -> TestUnitsRecord:
        """This record of only those sessions *other* does not have."""
        return dataclasses.replace(
            self, sessions=tuple(session for session in self.sessions if session not in other.sessions))

    def no_verdict_for(self, passed: bool) -> NoVerdict | None:
        """R1 for a verify that *passed*, over the sessions its pass rests on, or did not, over every session."""
        sessions = self.sessions
        if passed:
            rested_on = [session for session in sessions if not session.superseded]
            if any(session.use is SessionUse.VOID for session in rested_on):
                return NoVerdict.VOID
            if any(session.use is SessionUse.UNREPORTED and session.classes_on for session in rested_on):
                return NoVerdict.UNREPORTED
            return None
        if any(session.failed_units for session in sessions):
            return None
        if any(session.unended and not session.stopped_by_dispatcher for session in sessions):
            return NoVerdict.UNENDED
        return None

    def refuses_later_pass(self) -> NoVerdict | None:
        """Why a red settled with this record may not be turned into a pass: the no-verdict R1 would have
        given that pass. None when it may, as after a second run, whose verdict rests on no session."""
        return None if self.second_run else self.no_verdict_for(True)

    def settled(self, no_verdict: NoVerdict | None, unbacked: Iterable[ReplayCitation] = ()) -> TestUnitsRecord:
        return dataclasses.replace(self, no_verdict=no_verdict, unbacked=tuple(unbacked))

    def second_ran(self) -> TestUnitsRecord:
        """This record, of a verify whose no-verdict ran it once more with no sessions."""
        return dataclasses.replace(self, second_run=True)

    def event_fields(self) -> dict[str, Any]:
        """The ``test_unit`` field of a verify event: counts, never per-unit lists, and the names of the programs
        left out. The units of those are among the replayed."""
        reports = self.reports
        units = [unit for report in reports for unit in report.units]
        decisions = Counter(unit.decision for unit in units)
        not_recorded: Counter[str] = Counter()
        for report in reports:
            not_recorded.update({reason.value: count for reason, count in report.not_recorded.items()})
        return {
            'deployed_sha': self.deployed_sha,
            'deployed_sha_flagged': self.deployed_flagged,
            'sessions': [session.event_fields() for session in self.sessions],
            'replayed': decisions[TestUnitDecision.REPLAY],
            'would_replay': decisions[TestUnitDecision.WOULD_REPLAY],
            'ran': decisions[TestUnitDecision.RUN],
            'ran_because': dict(Counter(unit.reason.value for unit in units if unit.decision is TestUnitDecision.RUN)),
            'not_recorded': dict(not_recorded),
            'recordings': sum(len(report.recordings) for report in reports),
            'builds': sum(len(report.builds) for report in reports),
            'programs_built': sum(len(report.built) for report in reports),
            'programs_left_out': sorted(program.program for report in reports for program in report.left_out),
            'contents_checked': sum(len(report.checked_builds) for report in reports),
            'checked': sum(report.checked for report in reports),
            'divergences': dict(Counter(
                divergence.kind.value for report in reports for divergence in report.divergences)),
            'saved_cpu_seconds': self.saved_cpu_seconds(),
            'tracer_cpu_seconds': math.fsum(report.tracer_cpu_seconds for report in reports),
            'no_verdict': None if self.no_verdict is None else self.no_verdict.value,
            'second_run': self.second_run,
        }
