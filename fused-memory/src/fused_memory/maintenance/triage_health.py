"""The rollout's operational health, derived from durable evidence (PRD plans/write-triage-shadow-prd.md §6).

I/O-free: ``server/triage_evaluation.py`` reads the stores into one
:class:`HealthEvidence`, and :func:`operational_health` is the only place each
measurement is defined. A value the evidence does not hold is ``None``, which
the gates (``maintenance/triage_gates.py``) fail closed on.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final

from fused_memory.maintenance.triage_audit import baseline_link
from fused_memory.maintenance.triage_cohort import Arm, FailOpenCounts, OperationalHealth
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

#: The gaps that are writes the journal or the store saw with no settled trial: each is an unreconciled write.
RECONCILIATION_GAPS: Final = PER_WRITE_GAPS | {GapReason.RECEIPT_EXPIRED}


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
    )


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
