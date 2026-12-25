"""Escalates a held workflow slot whose task has written no runs.db event for longer than its phase's threshold.

It never reads the task's claimant or heartbeat (task 3171): a workflow can be
alive, heartbeating and doing nothing, and that quadrant is the one this module
exists to see.  The thresholds and their measured basis are in OPERATIONS.md
§"A workflow that makes no progress".

:class:`ProgressAgeDetector` only escalates: it never cancels, re-pends or
pins a task.  It files under a synthetic sentinel id, so its L1 is never read
as a hold on the real task, and it resolves that L1 itself once the task
records an event or leaves its slot, discharging the L2 wrappers of that L1
with it by the rule in ``sentinel_alarm_wrappers.py``.

An allowance-reserve wait floors the silence too, up to the reserve's release;
see OPERATIONS.md §"A workflow that makes no progress".
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from escalation.categories import EscalationCategory
from escalation.models import EvidenceEntry

from orchestrator.config import ProgressAgeConfig
from orchestrator.critical_gate import critical_filing_gate
from orchestrator.event_store import EventType
from orchestrator.pause_floor import PauseFloor
from orchestrator.reserve_wait_floor import ReserveExcuse, ReserveWaitFloor
from orchestrator.sentinel_alarm_wrappers import discharge_sentinel_wrappers
from orchestrator.sentinel_l1 import (
    SentinelL1,
    file_sentinel_l1,
    open_sentinel_l1s,
    resolve_sentinel_l1,
)
from orchestrator.slot_lease import await_listing, culprit, suspended_slot_tasks
from orchestrator.strict_event_reads import EventReadError, TaskEvent, task_event_reader
from orchestrator.workflow_types import WorkflowState

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue
    from shared.account_reserve import ReserveRefusal

    from orchestrator.event_store import EventStore

logger = logging.getLogger(__name__)

PROGRESS_STALL_SENTINEL_PREFIX = '__progress_stall__'
PROGRESS_AGE_ROLE = 'orchestrator-progress-age'
PROGRESS_AGE_UNREADABLE_SENTINEL = '__progress_age_unreadable__'
UNREADABLE_PASSES_TO_ESCALATE = 3

_QUEUE_WAIT_PHASES: frozenset[WorkflowState] = frozenset({
    WorkflowState.VERIFY,
    WorkflowState.MERGE,
    WorkflowState.MERGE_DEFERRED,
})


@dataclass(frozen=True)
class HeldSlot:
    """A workflow slot the harness holds: when its permit was granted, and the task running it."""

    started_at: datetime
    task: asyncio.Task


@dataclass(frozen=True)
class SlotEvents:
    """The newest event of a slot's task in this run, and its newest phase_enter."""

    last: TaskEvent | None
    last_phase_enter: TaskEvent | None


@dataclass(frozen=True)
class ProgressAge:
    """How long a held slot's task has gone without recording an event, against its phase's limit.

    ``silent_secs`` is the time since the task's newest event, its slot's
    start, or the latest instant an allowance-reserve wait excused it,
    whichever is latest.  ``age_secs`` is the same time floored at the fleet's
    last resume: a pause postpones a filing, but it is no evidence that a task
    progressed.  ``reserve`` is the task's reserve-wait excuse, if it has one.
    """

    task_id: str
    phase: WorkflowState | None
    last: TaskEvent | None
    measured_from: datetime
    age_secs: float
    silent_secs: float
    threshold_secs: float
    reserve: ReserveExcuse | None = None

    @property
    def breached(self) -> bool:
        return self.age_secs >= self.threshold_secs

    @property
    def within_threshold(self) -> bool:
        return self.silent_secs < self.threshold_secs


def threshold_secs_for(phase: WorkflowState | None, cfg: ProgressAgeConfig) -> float:
    """The seconds without an event a slot in *phase* may go before it is escalated."""
    if phase is WorkflowState.ESCALATED:
        return cfg.escalated_threshold_secs
    if phase in _QUEUE_WAIT_PHASES:
        return cfg.queue_wait_threshold_secs
    return cfg.threshold_secs


def _slot_phase(task_id: str, slot: HeldSlot, phase_enter: TaskEvent | None) -> WorkflowState | None:
    if phase_enter is None or phase_enter.timestamp < slot.started_at:
        return None
    try:
        return WorkflowState(phase_enter.phase)
    except ValueError as exc:
        raise ValueError(f'task {task_id!r} entered unknown phase {phase_enter.phase!r}') from exc


def measure(
    task_id: str,
    slot: HeldSlot,
    events: SlotEvents,
    *,
    resumed_at: datetime | None,
    now: datetime,
    cfg: ProgressAgeConfig,
    reserve: ReserveExcuse | None = None,
) -> ProgressAge:
    """The progress age of *slot*: time since its newest event, no earlier than the slot's start, its reserve
    excuse or the fleet's resume."""
    active_at = slot.started_at
    if events.last is not None:
        active_at = max(active_at, events.last.timestamp)
    if reserve is not None:
        active_at = max(active_at, reserve.excused_until)
    measured_from = active_at if resumed_at is None else max(active_at, resumed_at)
    phase = _slot_phase(task_id, slot, events.last_phase_enter)
    return ProgressAge(
        task_id=task_id,
        phase=phase,
        last=events.last,
        measured_from=measured_from,
        age_secs=(now - measured_from).total_seconds(),
        silent_secs=(now - active_at).total_seconds(),
        threshold_secs=threshold_secs_for(phase, cfg),
        reserve=reserve,
    )


def stall_sentinel(task_id: str) -> str:
    return f'{PROGRESS_STALL_SENTINEL_PREFIX}{task_id}'


def read_slot_events(
    db_path: str | os.PathLike[str], run_id: str, task_ids: Collection[str],
) -> dict[str, SlotEvents]:
    """Each task's newest event and newest phase_enter in *run_id*; raises EventReadError on an unreadable store.

    Shared with ``orchestrator/src/orchestrator/idle_workflow_reaper.py::IdleWorkflowReaper``.
    """
    with task_event_reader(db_path) as reader:
        return {
            task_id: SlotEvents(
                last=reader.latest_task_event(run_id, task_id, exclude=(EventType.workflow_progress_stalled,)),
                last_phase_enter=reader.latest_task_event(run_id, task_id, only=EventType.phase_enter),
            )
            for task_id in task_ids
        }


def _where(phase: WorkflowState | None) -> str:
    return f'in phase {phase.value}' if phase is not None else 'before entering a phase'


def _describe(event: TaskEvent | None) -> str:
    if event is None:
        return 'none in this run'
    return f'{event.event_type} ({event.role})' if event.role else event.event_type


def _hours(secs: float) -> str:
    return f'{secs / 3600:.1f}h'


def _evidence(age: ProgressAge, run_id: str, now: datetime) -> tuple[EvidenceEntry, ...]:
    """The silence measured at *now*, then the task's newest event at its own time when it has one in this run."""
    ref = f'run_id={run_id}'
    silence: EvidenceEntry = {
        'observation': (
            f'task {age.task_id}: {_hours(age.age_secs)} without a runs.db event, measured from '
            f'{age.measured_from.isoformat()}; newest: {_describe(age.last)}'
        ),
        'measured_at': now.isoformat(),
        'ref': ref,
    }
    if age.last is None:
        return (silence,)
    newest: EvidenceEntry = {
        'observation': f'newest runs.db event of task {age.task_id}: {_describe(age.last)}',
        'measured_at': age.last.timestamp.isoformat(),
        'ref': ref,
    }
    return (silence, newest)


def _waiting_on(age: ProgressAge) -> ReserveRefusal | None:
    """The reserve refusal the task waits under now, or None when it is in no reserve wait."""
    return age.reserve.refused if age.reserve is not None else None


def _stall_summary(age: ProgressAge) -> str:
    """The L1 summary, kept within the queue's 200 characters; a reserve overrun leads with the wait."""
    where = _where(age.phase)
    threshold = _hours(age.threshold_secs)
    refused = _waiting_on(age)
    if refused is None:
        return (
            f'Task {age.task_id} recorded no runs.db event for {_hours(age.age_secs)} {where} '
            f'(threshold {threshold}); newest: {_describe(age.last)}'
        )
    return (
        f'Task {age.task_id} waited on the allowance reserve {refused.account} past its release at '
        f'{refused.release_at.isoformat()}; no runs.db event for {_hours(age.age_secs)} since, {where} '
        f'(threshold {threshold})'
    )


def _overrun_detail(refused: ReserveRefusal | None) -> str:
    """The detail paragraph for a task still in a reserve wait past its release."""
    if refused is None:
        return ''
    return (
        f'It has waited on the allowance reserve {refused.account} past its release at '
        f'{refused.release_at.isoformat()}. The silence is measured from that release: the usage gate '
        'should have released this wait by then.\n\n'
    )


def _stall_l1(age: ProgressAge, slot: HeldSlot, run_id: str, now: datetime) -> SentinelL1:
    stuck = suspended_slot_tasks(slot.task)
    blamed = culprit(stuck)
    where = _where(age.phase)
    return SentinelL1(
        sentinel=stall_sentinel(age.task_id),
        category=EscalationCategory.WORKFLOW_PROGRESS_STALLED,
        summary=_stall_summary(age),
        detail=(
            f'Culprit: {blamed.name} at {blamed.culprit_frame}\n\n'
            f'{_overrun_detail(_waiting_on(age))}'
            f'Task {age.task_id} holds a workflow slot granted at {slot.started_at.isoformat()} and is {where}. '
            f'It has written no runs.db event in run {run_id} since {age.measured_from.isoformat()}: '
            f'{_hours(age.age_secs)} against a threshold of {_hours(age.threshold_secs)}. '
            f'Its newest event: {_describe(age.last)}.\n\n'
            'The slot is held by a live workflow coroutine. Claimant liveness was not consulted: the '
            'heartbeat runs in its own task and stays fresh while the workflow body waits forever. Do not '
            'cancel or re-pend the task blindly: it may hold uncommitted work in its worktree. This record '
            'resolves itself when the task records an event or leaves its slot.\n\n'
            f'The Culprit line is the innermost await outside asyncio of {blamed.name}. Every task of the '
            f'slot, with the awaits it is suspended in (outermost first):\n{await_listing(stuck)}\n'
        ),
        suggested_action='investigate_stalled_workflow',
        agent_role=PROGRESS_AGE_ROLE,
        workflow_state=age.phase.value if age.phase is not None else None,
        evidence=_evidence(age, run_id, now),
        target_task_id=age.task_id,
    )


def _stall_facts(age: ProgressAge, slot: HeldSlot) -> dict[str, object]:
    refused = _waiting_on(age)
    return {
        'age_secs': age.age_secs,
        'threshold_secs': age.threshold_secs,
        'measured_from': age.measured_from.isoformat(),
        'slot_started_at': slot.started_at.isoformat(),
        'last_event_type': age.last.event_type if age.last is not None else None,
        'last_event_role': age.last.role if age.last is not None else None,
        'last_event_at': age.last.timestamp.isoformat() if age.last is not None else None,
        'reserve_account': refused.account if refused is not None else None,
        'reserve_release_at': refused.release_at.isoformat() if refused is not None else None,
    }


def _cleared_resolution(age: ProgressAge) -> str:
    refused = _waiting_on(age)
    if refused is not None:
        return (
            f'task {age.task_id} is waiting on the allowance reserve {refused.account} until '
            f'{refused.release_at.isoformat()}; the usage gate owns that wait'
        )
    newest = (
        f'{_describe(age.last)} at {age.last.timestamp.isoformat()}' if age.last is not None else _describe(None)
    )
    return (
        f'task {age.task_id} is {_hours(age.silent_secs)} without a runs.db event (newest: {newest}), '
        f'under its {_hours(age.threshold_secs)} threshold {_where(age.phase)}'
    )


def _unreadable_l1(streak: int, exc: EventReadError) -> SentinelL1:
    return SentinelL1(
        sentinel=PROGRESS_AGE_UNREADABLE_SENTINEL,
        category=EscalationCategory.INFRA_ISSUE,
        summary=f'progress-age: runs.db unreadable for {streak} consecutive passes; stalled workflows go undetected',
        detail=(
            f'The progress-age detector could not read runs.db for {streak} consecutive passes, so it '
            f'neither files nor resolves workflow_progress_stalled alarms. Last error: {exc}\n\n'
            'The next readable pass resolves this.'
        ),
        suggested_action='check that runs.db exists, is a sqlite database and is not held locked',
        agent_role=PROGRESS_AGE_ROLE,
    )


class ProgressAgeDetector:
    """Each pass escalates every held slot past its phase's threshold and resolves the alarms that cleared.

    Collaborators are read when a pass runs, because the harness binds the
    event store and the escalation queue after it builds its services.  The
    instance keeps only what must outlive a pass: its pause floor, its
    reserve-wait floor and the unreadable streak.
    """

    def __init__(
        self,
        *,
        slots: Callable[[], Mapping[str, HeldSlot]],
        event_store: Callable[[], EventStore | None],
        queue: Callable[[], EscalationQueue | None],
        fleet_paused: Callable[[], bool],
        reserve_waits: Callable[[], Mapping[str, ReserveRefusal]],
        settings: Callable[[], ProgressAgeConfig],
        clock: Callable[[], datetime],
    ) -> None:
        self._slots = slots
        self._event_store = event_store
        self._queue = queue
        self._fleet_paused = fleet_paused
        self._reserve_waits = reserve_waits
        self._settings = settings
        self._clock = clock
        self._pause_floor = PauseFloor()
        self._reserve_floor = ReserveWaitFloor()
        self._unreadable_passes = 0

    async def run_pass(self) -> None:
        """One sweep; with no slot held it reads nothing, so it keeps the unreadable streak and alarm as they are."""
        settings = self._settings()
        if not settings.enabled:
            return
        now = self._clock()
        if not self._fleet_running(now):
            return
        store, queue = self._event_store(), self._queue()
        if store is None or queue is None:
            return
        slots = dict(self._slots())
        excuses = self._reserve_floor.observe(self._reserve_waits(), held=slots.keys(), now=now)
        open_sentinels = open_sentinel_l1s(queue, agent_role=PROGRESS_AGE_ROLE)
        if not slots:
            self._resolve_cleared(queue, _cleared_stalls(open_sentinels, {}))
            return
        try:
            events = await asyncio.to_thread(read_slot_events, store.db_path, store.run_id, tuple(slots))
        except EventReadError as exc:
            self._on_unreadable_pass(queue, exc)
            return
        self._unreadable_passes = 0
        ages = {
            task_id: measure(
                task_id, slot, events[task_id], resumed_at=self._pause_floor.resumed_at, now=now, cfg=settings,
                reserve=excuses.get(task_id),
            )
            for task_id, slot in slots.items()
        }
        for age in ages.values():
            if age.breached and stall_sentinel(age.task_id) not in open_sentinels:
                await self._file_stall(queue, store, age, slots[age.task_id], now)
        cleared = _cleared_stalls(open_sentinels, ages)
        if PROGRESS_AGE_UNREADABLE_SENTINEL in open_sentinels:
            cleared.append((
                PROGRESS_AGE_UNREADABLE_SENTINEL,
                f'runs.db is readable again: this pass read the newest event of each of {len(slots)} held slot(s)',
            ))
        self._resolve_cleared(queue, cleared)

    def _fleet_running(self, now: datetime) -> bool:
        """False while the fleet is paused; the first pass after a pause floors every age at *now*."""
        return self._pause_floor.observe(paused=self._fleet_paused(), now=now)

    def _on_unreadable_pass(self, queue: EscalationQueue, exc: EventReadError) -> None:
        self._unreadable_passes += 1
        logger.warning('progress-age: runs.db unreadable (%d consecutive passes): %s', self._unreadable_passes, exc)
        if critical_filing_gate(streak=self._unreadable_passes, threshold=UNREADABLE_PASSES_TO_ESCALATE):
            file_sentinel_l1(queue, _unreadable_l1(self._unreadable_passes, exc))

    async def _file_stall(
        self, queue: EscalationQueue, store: EventStore, age: ProgressAge, slot: HeldSlot, now: datetime,
    ) -> None:
        file_sentinel_l1(queue, _stall_l1(age, slot, store.run_id, now))
        await asyncio.to_thread(
            store.emit,
            EventType.workflow_progress_stalled,
            task_id=age.task_id,
            phase=age.phase.value if age.phase is not None else None,
            data=_stall_facts(age, slot),
        )

    def _resolve_cleared(self, queue: EscalationQueue, cleared: Collection[tuple[str, str]]) -> None:
        """Resolve each cleared (sentinel, resolution) alarm, then discharge the L2 wrappers it leaves behind."""
        if not cleared:
            return
        for sentinel, resolution in cleared:
            resolve_sentinel_l1(queue, sentinel, resolution, agent_role=PROGRESS_AGE_ROLE)
        try:
            pending = queue.get_pending()
        except Exception:
            logger.warning('progress-age: pending escalations unreadable; L2 wrappers left pending', exc_info=True)
            return
        for sentinel, resolution in cleared:
            discharge_sentinel_wrappers(
                queue, pending, alarm_role=PROGRESS_AGE_ROLE, sentinel=sentinel, resolution=resolution,
            )


def _cleared_stalls(
    open_sentinels: Collection[str], ages: Mapping[str, ProgressAge],
) -> list[tuple[str, str]]:
    """Each open stall sentinel whose task left its slot or is now within its threshold, with its resolution."""
    cleared: list[tuple[str, str]] = []
    for sentinel in open_sentinels:
        if not sentinel.startswith(PROGRESS_STALL_SENTINEL_PREFIX):
            continue
        age = ages.get(sentinel.removeprefix(PROGRESS_STALL_SENTINEL_PREFIX))
        if age is None:
            cleared.append((sentinel, 'slot no longer held: the task left its workflow slot'))
        elif age.within_threshold:
            cleared.append((sentinel, _cleared_resolution(age)))
    return cleared
