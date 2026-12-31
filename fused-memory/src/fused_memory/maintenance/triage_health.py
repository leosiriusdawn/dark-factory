"""The rollout's operational health, derived from durable evidence (PRD plans/write-triage-shadow-prd.md §6).

I/O-free: ``server/triage_evaluation.py`` reads the stores into one
:class:`HealthEvidence`, and :func:`operational_health` is the only place each
measurement is defined. A value the evidence does not hold is ``None``, which
the gates (``maintenance/triage_gates.py``) fail closed on.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from fractions import Fraction
from typing import Final

from fused_memory.maintenance.triage_audit import baseline_link
from fused_memory.maintenance.triage_cohort import Arm, FailOpenCounts, OperationalHealth
from fused_memory.maintenance.triage_statistics import nearest_rank
from fused_memory.maintenance.triage_sweep_evidence import ProjectBacklog
from fused_memory.services.triage_evidence import (
    PER_WRITE_GAPS,
    SEPARATIONS,
    EvaluatedTrial,
    GapReason,
    Phase,
    PhaseChange,
    TrialEvidence,
    TrialRecord,
    TrialState,
    WorkState,
)

#: The gaps that are writes the journal or the store saw with no settled trial: each is an unreconciled
#: write. A write outside the epoch's scope is excluded, not unreconciled.
RECONCILIATION_GAPS: Final = (PER_WRITE_GAPS - {GapReason.OUT_OF_SCOPE}) | {GapReason.RECEIPT_EXPIRED}
#: The smallest sample whose nearest-rank p95 is not simply its maximum.
MIN_P95_SAMPLES: Final = 20
_P95: Final = Fraction(95, 100)


@dataclass(frozen=True, slots=True)
class Window:
    """The instants from *start* up to, and not including, *end*."""

    start: datetime
    end: datetime


def _to_date(start: datetime, now: datetime) -> Window:
    return Window(start, now + timedelta.resolution)


def _began(phase: Phase, history: Sequence[PhaseChange]) -> datetime | None:
    return next((change.at for change in history if change.to_phase is phase), None)


def baseline_window(history: Sequence[PhaseChange], now: datetime) -> Window | None:
    """The epoch's BASELINE phase: what the later phases are compared against. ``None`` when it never had one."""
    start = _began(Phase.BASELINE, history)
    if start is None:
        return None
    ended = next((change.at for change in history if change.from_phase is Phase.BASELINE), None)
    return _to_date(start, now) if ended is None else Window(start, ended)


def decision_window(
    phase: Phase, history: Sequence[PhaseChange], now: datetime, *, health_window: timedelta,
) -> Window | None:
    """What an evaluation of *phase* judges: the phase to date, or in FULL the trailing *health_window*."""
    if phase is Phase.FULL:
        return _to_date(now - health_window, now)
    start = _began(phase, history)
    return None if start is None else _to_date(start, now)


@dataclass(frozen=True, slots=True)
class LatencyValues:
    """Durations in milliseconds, each ascending.

    *baseline_adds* cover :func:`baseline_window`; the rest cover
    :func:`decision_window`. A read's duration is what decoration added to the
    reply, so each reply is its own control.
    """

    adds: Sequence[float] = ()
    baseline_adds: Sequence[float] = ()
    #: Replies with no related note to consider.
    plain_reads: Sequence[float] = ()
    noted_reads: Sequence[float] = ()


@dataclass(frozen=True)
class HealthEvidence:
    """What the stores hold for one evaluation of an epoch in *phase* at *now*."""

    phase: Phase
    now: datetime
    history: Sequence[PhaseChange]
    settled: Sequence[EvaluatedTrial]
    #: The FAILED and AMBIGUOUS trials: triaged writes that no one record settled.
    unlanded: Sequence[EvaluatedTrial]
    gaps: Mapping[GapReason, int]
    #: ``None`` when the sweep's ledger could not be read.
    backlog: Mapping[str, ProjectBacklog] | None
    arm_of: Callable[[TrialRecord], Arm]
    #: FULL judges the trailing window of this length, not the whole phase.
    health_window: timedelta
    #: The largest overdue-repair count sampled on each UTC day of the baseline.
    overdue_days: Mapping[date, int] = field(default_factory=dict)
    latencies: LatencyValues = field(default_factory=LatencyValues)


def overdue_repairs(backlog: Mapping[str, ProjectBacklog]) -> int:
    """The pending heals older than the sweep allows, over every project."""
    return sum(project.overdue_heals for project in backlog.values())


def operational_health(evidence: HealthEvidence) -> OperationalHealth:
    """Every health measurement of *evidence*.

    The shares are the epoch's cumulative counts: coverage is the verdicts over
    the unsteered, hashed baseline links whose candidate work has ended, and
    reconciliation is the settled trials over those plus every
    :data:`RECONCILIATION_GAPS` gap. A share over no writes is no measurement.
    """
    settled, backlog = evidence.settled, evidence.backlog
    eligible = [
        trial for trial in settled
        if _comparable(trial) and baseline_link(trial) is not None
        and not (trial.evidence.verdict is None and trial.evidence.record.work is WorkState.PENDING)
    ]
    executed = sum(1 for trial in eligible if trial.evidence.verdict is not None)
    journal = len(settled) + sum(evidence.gaps.get(reason, 0) for reason in RECONCILIATION_GAPS)
    fail_opens = _FailOpens(evidence)
    latencies = evidence.latencies
    return OperationalHealth(
        fail_open=fail_opens.window(),
        baseline_fail_open=fail_opens.of_phase(Phase.BASELINE),
        control_fail_open=(
            fail_opens.of_phase(Phase.CANARY, Arm.CONTROL) if evidence.phase is Phase.CANARY else None
        ),
        eligible_pairs=len(eligible) if eligible else None,
        executed_pairs=executed if eligible else None,
        journal_writes=journal if journal else None,
        reconciled_writes=len(settled) if journal else None,
        overdue_repair=None if backlog is None else overdue_repairs(backlog),
        sweep_overdue=None if backlog is None else any(project.sweep_overdue for project in backlog.values()),
        baseline_overdue_repair_max=_baseline_overdue_max(evidence),
        decorated_read_extra_p95_ms=_decorated_read_p95(latencies),
        decorated_reads=len(latencies.plain_reads) + len(latencies.noted_reads),
        noted_reads=len(latencies.noted_reads),
        add_p95_extra_ms=_add_p95_extra(latencies) if evidence.phase is Phase.SHADOW else None,
        add_samples=len(latencies.adds),
        baseline_add_samples=len(latencies.baseline_adds),
    )


def _complete_days(window: Window) -> Iterator[date]:
    """Each UTC day that lies wholly inside *window*."""
    day = window.start.astimezone(UTC).date()
    if datetime.combine(day, time(), UTC) < window.start:
        day += timedelta(days=1)
    while datetime.combine(day, time(), UTC) + timedelta(days=1) <= window.end:
        yield day
        day += timedelta(days=1)


def _baseline_overdue_max(evidence: HealthEvidence) -> int | None:
    """The baseline's worst sampled day; ``None`` when a complete day has no sample, whose maximum is then unknown."""
    window = baseline_window(evidence.history, evidence.now)
    if window is None:
        return None
    first, last = (at.astimezone(UTC).date() for at in (window.start, window.end))
    sampled = {day: overdue for day, overdue in evidence.overdue_days.items() if first <= day <= last}
    if not sampled or any(day not in sampled for day in _complete_days(window)):
        return None
    return max(sampled.values())


def _p95(ascending: Sequence[float]) -> float | None:
    return nearest_rank(ascending, _P95) if len(ascending) >= MIN_P95_SAMPLES else None


def _add_p95_extra(latencies: LatencyValues) -> float | None:
    window, baseline = _p95(latencies.adds), _p95(latencies.baseline_adds)
    return None if window is None or baseline is None else window - baseline


def _decorated_read_p95(latencies: LatencyValues) -> float | None:
    """The larger of the p95 over every reply and over those that considered a note, once either has enough.

    Most replies have no note to consider, so a p95 over all of them alone
    would hide slow ones that did.
    """
    every = _p95(sorted((*latencies.plain_reads, *latencies.noted_reads)))
    noted = _p95(latencies.noted_reads)
    return every if every is None or noted is None else max(every, noted)


def _comparable(trial: EvaluatedTrial) -> bool:
    record, measures = trial.evidence.record, trial.evidence.measures
    return record.stored_id is not None and not (measures is not None and measures.excluded)


def _failed_open(evidence: TrialEvidence, arm: Arm) -> bool | None:
    """Whether triage gave up on this write and let it be stored as it came; ``None`` without its measures.

    Either a stage failed when the write was triaged, or triage chose a parent
    and the durable write links none. A treated separation links none on
    purpose. An AMBIGUOUS trial's parent is not kept, so only its stage counts.
    """
    record, measures = evidence.record, evidence.measures
    if measures is None:
        return None
    if measures.fail_open_stage is not None:
        return True
    if measures.canonical_id is None or record.linked_parent_id is not None or record.state is TrialState.AMBIGUOUS:
        return False
    separated = evidence.verdict is not None and evidence.verdict.action in SEPARATIONS
    return not (arm is Arm.TREATED and separated)


class _FailOpens:
    """The fail-open counts over the triaged writes of a phase, an arm or the trailing window."""

    def __init__(self, evidence: HealthEvidence) -> None:
        self._evidence = evidence
        self._phases = {change.version: change.to_phase for change in evidence.history}
        self._attempts = [
            (trial.evidence, evidence.arm_of(trial.evidence.record))
            for trial in (*evidence.settled, *evidence.unlanded)
            if not (trial.evidence.measures is not None and trial.evidence.measures.excluded)
        ]

    def window(self) -> FailOpenCounts | None:
        """What the evaluated phase is judged on: its own writes, the treated arm's where there are arms."""
        phase = self._evidence.phase
        if phase is Phase.FULL:
            since = self._evidence.now - self._evidence.health_window
            return self._count(
                lambda record, arm: arm is Arm.TREATED
                and record.settled_at is not None and record.settled_at > since,
            )
        return self.of_phase(phase, Arm.TREATED if phase is Phase.CANARY else None)

    def of_phase(self, phase: Phase, arm: Arm | None = None) -> FailOpenCounts | None:
        """The writes offered in *phase*, of *arm* when one is named."""
        return self._count(
            lambda record, its_arm: self._phases.get(record.phase_version) is phase
            and (arm is None or its_arm is arm),
        )

    def _count(self, covers: Callable[[TrialRecord, Arm], bool]) -> FailOpenCounts | None:
        """``None`` when any covered write has no measures: how it was triaged is then unknown."""
        answers = [_failed_open(trial, arm) for trial, arm in self._attempts if covers(trial.record, arm)]
        fail_opens = 0
        for answer in answers:
            if answer is None:
                return None
            fail_opens += answer
        return FailOpenCounts(attempts=len(answers), fail_opens=fail_opens)
