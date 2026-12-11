"""Recover a live workflow stranded in the merge phase before it enqueued (task 4589).

A strand is a live workflow that has held the scheduler's pre-enqueue
merge-phase stamp past ``merge_phase_strand.threshold_secs`` while no
merge-lane request or train and no pinning escalation holds the task.  Its
heartbeat is fresh, so no liveness sweep sees it.  The stamp's age starts no
earlier than the last usage-pause resume or the task's latest escalation
resolution.  A first strand is restarted; a repeat is parked behind a pinning
L1.  The operator's view: OPERATIONS.md § "A merge phase stranded before
enqueue (`merge_phase_stranded`, task 4589)".
"""

from __future__ import annotations

import enum
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from escalation.categories import EscalationCategory
from escalation.models import Escalation, EvidenceEntry
from shared.task_deferral import parse_utc_timestamp
from shared.task_statuses import TaskStatus

from orchestrator.merge_phase_strand_config import MergePhaseStrandConfig
from orchestrator.pause_floor import PauseFloor
from orchestrator.recovery_pins import records_pin_recovery

logger = logging.getLogger(__name__)

MERGE_PHASE_STRAND_ROLE = 'harness-merge-phase-strand'
_RUNBOOK = 'OPERATIONS.md § "A merge phase stranded before enqueue (`merge_phase_stranded`, task 4589)"'
_ABSENT_OWNERS = (
    'no merge-lane request or train, no pinning escalation and no escalation resolved within the threshold'
)


class StrandRecovery(enum.Enum):
    """What the sweep does to a strand: the status it writes and the teardown action that writes it."""

    RESTART = (TaskStatus.PENDING, 'restart')
    PARK = (TaskStatus.BLOCKED, 'park')

    @property
    def target_status(self) -> TaskStatus:
        return self.value[0]

    @property
    def action(self) -> str:
        return self.value[1]


class StrandHolder(enum.StrEnum):
    NO_WORKFLOW = 'no_workflow'
    MERGE_LANE = 'merge_lane'
    ESCALATION = 'escalation'
    NONE = 'none'


class PreEnqueueStamps(Protocol):
    """Seconds since each task's pre-enqueue merge-phase stamp; the Scheduler is one."""

    def merge_phase_ages(self) -> Mapping[str, float]: ...


class LiveWorkflows(Protocol):
    """Which tasks hold a live workflow slot; the Harness is one."""

    def is_workflow_active(self, task_id: str) -> bool: ...


class StrandEscalations(Protocol):
    """What the sweep needs of the escalation store; EscalationQueue is one."""

    def get_by_task(self, task_id: str, status: str | None = None) -> list[Escalation]: ...

    def make_id(self, key: str) -> str: ...

    def submit(self, escalation: Escalation) -> str: ...


RecoverStrand = Callable[[str, StrandRecovery, str], Awaitable[None]]


@dataclass(frozen=True)
class StrandSources:
    """The collaborators one pass reads and acts through."""

    stamps: PreEnqueueStamps
    lane_held: Callable[[], frozenset[str]]
    workflows: LiveWorkflows
    escalations: StrandEscalations | None
    recover: RecoverStrand


@dataclass(frozen=True)
class StrandPassReport:
    holders: Mapping[str, StrandHolder]
    recovered: Mapping[str, StrandRecovery]


_NOTHING_SWEPT = StrandPassReport(holders={}, recovered={})


@dataclass(frozen=True)
class _History:
    """The three facts one read of a task's escalation history, archive included, yields."""

    pending: tuple[Escalation, ...]
    latest_resolution: datetime | None
    stranded_before: bool


@dataclass(frozen=True)
class _Strand:
    task_id: str
    age: float
    recovery: StrandRecovery


@dataclass(frozen=True)
class _Filing:
    level: int
    severity: str
    suggested_action: str
    outcome: str


_FILINGS: Mapping[StrandRecovery, _Filing] = {
    StrandRecovery.RESTART: _Filing(
        level=0, severity='info', suggested_action='close_only',
        outcome='first strand: re-pended and its workflow cancelled; a repeat is parked blocked',
    ),
    StrandRecovery.PARK: _Filing(
        level=1, severity='blocking', suggested_action='investigate_merge_phase_strand',
        outcome='repeat strand: parked blocked for a human, because an earlier strand was already restarted',
    ),
}


class MergePhaseStrandSweep:
    """Each pass restarts, or on a repeat parks, every unowned live workflow stranded before enqueue.

    The instance keeps only its fleet-pause floor; the strand count is the
    task's escalation history.
    """

    def __init__(self) -> None:
        self._pause_floor = PauseFloor()

    async def run_pass(
        self,
        *,
        settings: MergePhaseStrandConfig,
        fleet_paused: bool,
        now: datetime,
        sources: StrandSources,
    ) -> StrandPassReport:
        running = self._pause_floor.observe(paused=fleet_paused, now=now)
        if not settings.enabled or not running:
            return _NOTHING_SWEPT
        candidates = sorted(self._stranded_ages(sources.stamps, settings, now))
        escalations = sources.escalations
        if escalations is None:
            if candidates:
                logger.warning('Merge-phase strand sweep: no escalation queue — not recovering %s', candidates)
            return _NOTHING_SWEPT
        holders: dict[str, StrandHolder] = {}
        recovered: dict[str, StrandRecovery] = {}
        for task_id in candidates:
            age = self._stranded_ages(sources.stamps, settings, now).get(task_id)
            if age is None:
                continue
            holder, recovery = _judge(task_id, sources, escalations, settings.threshold_secs, now)
            holders[task_id] = holder
            strand = None if recovery is None else _Strand(task_id, age, recovery)
            if strand is not None and await _recover(strand, escalations, sources.recover, settings, now):
                recovered[task_id] = strand.recovery
        logger.info(
            'Merge-phase strand sweep: holders %s; recovered %s',
            {tid: str(holder) for tid, holder in holders.items()},
            {tid: recovery.action for tid, recovery in recovered.items()},
        )
        return StrandPassReport(holders=holders, recovered=recovered)

    def _stranded_ages(
        self, stamps: PreEnqueueStamps, settings: MergePhaseStrandConfig, now: datetime,
    ) -> dict[str, float]:
        """Each stamp's age, floored at the last resume, kept when it reaches the threshold."""
        resumed_at = self._pause_floor.resumed_at
        since_resume = None if resumed_at is None else max((now - resumed_at).total_seconds(), 0.0)
        floored = {
            tid: age if since_resume is None else min(age, since_resume)
            for tid, age in stamps.merge_phase_ages().items()
        }
        return {tid: age for tid, age in floored.items() if age >= settings.threshold_secs}


def _judge(
    task_id: str, sources: StrandSources, escalations: StrandEscalations, threshold_secs: float, now: datetime,
) -> tuple[StrandHolder, StrandRecovery | None]:
    if not sources.workflows.is_workflow_active(task_id):
        return StrandHolder.NO_WORKFLOW, None
    if task_id in sources.lane_held():
        return StrandHolder.MERGE_LANE, None
    history = _read_history(escalations, task_id)
    if history is None or _escalation_holds(task_id, history, threshold_secs, now):
        return StrandHolder.ESCALATION, None
    return StrandHolder.NONE, StrandRecovery.PARK if history.stranded_before else StrandRecovery.RESTART


def _escalation_holds(task_id: str, history: _History, threshold_secs: float, now: datetime) -> bool:
    """A pinning open record, or a resolution younger than the threshold: its workflow may not have re-stamped yet."""
    if records_pin_recovery(task_id, history.pending, live_claimant=True):
        return True
    resolved = history.latest_resolution
    return resolved is not None and (now - resolved).total_seconds() < threshold_secs


def _read_history(escalations: StrandEscalations, task_id: str) -> _History | None:
    """``None`` (which holds the task) when the history cannot be read or a resolution time cannot be parsed."""
    try:
        records = escalations.get_by_task(task_id, status=None)
    except Exception:
        logger.warning(
            'Merge-phase strand sweep: escalations of %s unreadable — treating it as held', task_id, exc_info=True,
        )
        return None
    try:
        resolutions = [parse_utc_timestamp(r.resolved_at) for r in records if r.resolved_at is not None]
    except ValueError:
        logger.warning(
            'Merge-phase strand sweep: an escalation of %s has an unparsable resolved_at — treating it as held',
            task_id, exc_info=True,
        )
        return None
    return _History(
        pending=tuple(r for r in records if r.status == 'pending'),
        latest_resolution=max(resolutions, default=None),
        stranded_before=any(r.agent_role == MERGE_PHASE_STRAND_ROLE for r in records),
    )


async def _recover(
    strand: _Strand,
    escalations: StrandEscalations,
    recover: RecoverStrand,
    settings: MergePhaseStrandConfig,
    now: datetime,
) -> bool:
    """File the record first, then act: an unrecorded restart would lose the one-restart bound."""
    action, task_id = strand.recovery.action, strand.task_id
    try:
        escalation_id = escalations.submit(
            _escalation(escalations.make_id(task_id), strand, settings.threshold_secs, now),
        )
    except Exception:
        logger.warning(
            'Merge-phase strand sweep: filing the %s record for %s failed — not acting', action, task_id, exc_info=True,
        )
        return False
    try:
        await recover(task_id, strand.recovery, escalation_id)
    except Exception:
        logger.exception(
            'Merge-phase strand sweep: %s of %s raised — continuing with the remaining tasks', action, task_id,
        )
        return False
    return True


def _escalation(escalation_id: str, strand: _Strand, threshold_secs: float, now: datetime) -> Escalation:
    filing = _FILINGS[strand.recovery]
    evidence: EvidenceEntry = {
        'observation': f'pre-enqueue merge-phase stamp age {strand.age:.0f}s',
        'measured_at': now.isoformat(),
        'ref': 'scheduler pre-enqueue merge-phase stamp',
    }
    return Escalation(
        id=escalation_id,
        task_id=strand.task_id,
        agent_role=MERGE_PHASE_STRAND_ROLE,
        category=EscalationCategory.MERGE_PHASE_STRANDED,
        level=filing.level,
        severity=filing.severity,
        suggested_action=filing.suggested_action,
        summary=(
            f'Merge phase of {strand.task_id} stranded before enqueue for {strand.age:.0f}s: '
            f'{strand.recovery.action}'
        ),
        detail='\n'.join((
            f'A live workflow held the pre-enqueue merge-phase stamp for {strand.age:.0f}s '
            f'(threshold {threshold_secs:.0f}s) with {_ABSENT_OWNERS}.',
            f'Action: {filing.outcome}.',
            f'Runbook: {_RUNBOOK}.',
        )),
        evidence=[evidence],
    )
