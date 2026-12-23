"""Evicts a held workflow slot whose task has been silent well past its progress-age threshold (task 5153).

The older reapers never see this slot. The terminal-status watcher acts only on
done/cancelled rows, the stranded-in-progress reconcile skips a row with a live
workflow, and zero-progress requeue acts only when a workflow ends. A workflow
that stays registered and in-progress while it records nothing therefore holds
its slot and module locks until a restart.

"Silent" means what ``progress_age.py`` measures: the time since the task's
newest runs.db event, floored at its slot grant and the fleet's last resume,
and floored also at the latest instant an allowance-reserve wait excused it,
never later than the reserve's release.
It never means the claimant heartbeat, which stays fresh while the body waits
forever. The reaper evicts only once that age passes the phase threshold PLUS
``idle_workflow_reaper.evict_grace_secs``, so a human has had the
``workflow_progress_stalled`` alarm for the whole grace first.

The first idle eviction of a task re-pends it ('pending'); after
``retries_before_hold`` of them the next parks it on 'infra-hold' with a
``workflow_slot_wedged`` L1 (``workflow_eviction.py``). The count is
process-local.

It leaves alone a wait the system owns: a SEALED attempt, and a merge-phase wait
on a live attempt the task is built on (plans/start-on-queued-work-prd.md 5.2
and 5.6, where time alone never ends that wait). It also leaves a task with a
pending escalation that only a human can dispose of (``escalation.pins.needs_human``).
An allowance-reserve wait is owned by the usage gate until the reserve's
release, so the task keeps its slot and module locks for that wait, as
plans/allowance-reserve-by-account-prd.md §9 rules; a wait overrunning its
release by the threshold plus the grace is evicted as usual.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime
from typing import TYPE_CHECKING

from escalation.pins import needs_human

from orchestrator.attempt_register import AttemptState, AttemptView
from orchestrator.config import IdleWorkflowReaperConfig, ProgressAgeConfig
from orchestrator.lock_table import Edge
from orchestrator.pause_floor import PauseFloor
from orchestrator.progress_age import HeldSlot, ProgressAge, measure, read_slot_events
from orchestrator.queued_work_view import merge_entry_waits
from orchestrator.reserve_wait_floor import ReserveWaitFloor
from orchestrator.strict_event_reads import EventReadError
from orchestrator.workflow_eviction import EvictionResult, EvictionTarget
from orchestrator.workflow_types import WorkflowState

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue
    from shared.account_reserve import ReserveRefusal

    from orchestrator.event_store import EventStore

logger = logging.getLogger(__name__)

__all__ = [
    'IDLE_REAPER_INTERVAL_SECS',
    'IdleEvictionLedger',
    'IdleWorkflowReaper',
    'overdue',
    'owned_wait',
]

IDLE_REAPER_INTERVAL_SECS = 900.0


def overdue(age: ProgressAge, grace_secs: float) -> bool:
    """True once the slot's age reaches its phase threshold plus *grace_secs*."""
    return age.age_secs >= age.threshold_secs + grace_secs


def owned_wait(
    task_id: str, phase: WorkflowState | None, attempts: AttemptView, edges: Sequence[Edge],
) -> str | None:
    """Why the task's silence is a wait the system owns, or None when it is not."""
    current = attempts.current(task_id)
    if current is not None and attempts.state(current) is AttemptState.SEALED:
        return f'attempt {current.serial} is sealed'
    waits = merge_entry_waits(phase, attempts, edges)
    if not waits:
        return None
    first = waits[0].built_on
    return f'waits at merge entry on live attempt {first.serial} of task {first.task_id}'


class IdleEvictionLedger:
    """How many times this process idle-evicted each task."""

    def __init__(self) -> None:
        self._evictions: Counter[str] = Counter()

    def record(self, task_id: str) -> int:
        self._evictions[task_id] += 1
        return self._evictions[task_id]

    def target_for(self, task_id: str, *, retries_before_hold: int) -> EvictionTarget:
        if self._evictions[task_id] >= retries_before_hold:
            return EvictionTarget.HOLD
        return EvictionTarget.RETRY


class IdleWorkflowReaper:
    """Each pass evicts every held slot overdue past its threshold plus the grace, unless exempt.

    Collaborators are read when a pass runs, as in ``ProgressAgeDetector``. The
    instance keeps only its pause floor, its reserve-wait floor and its eviction
    ledger.
    """

    def __init__(
        self,
        *,
        slots: Callable[[], Mapping[str, HeldSlot]],
        event_store: Callable[[], EventStore | None],
        queue: Callable[[], EscalationQueue | None],
        attempts: Callable[[], AttemptView],
        edges: Callable[[str], Sequence[Edge]],
        fleet_paused: Callable[[], bool],
        reserve_waits: Callable[[], Mapping[str, ReserveRefusal]],
        thresholds: Callable[[], ProgressAgeConfig],
        settings: Callable[[], IdleWorkflowReaperConfig],
        clock: Callable[[], datetime],
        evict: Callable[[str, EvictionTarget, float], Awaitable[EvictionResult]],
    ) -> None:
        self._slots = slots
        self._event_store = event_store
        self._queue = queue
        self._attempts = attempts
        self._edges = edges
        self._fleet_paused = fleet_paused
        self._reserve_waits = reserve_waits
        self._thresholds = thresholds
        self._settings = settings
        self._clock = clock
        self._evict = evict
        self._pause_floor = PauseFloor()
        self._reserve_floor = ReserveWaitFloor()
        self._ledger = IdleEvictionLedger()

    async def run_pass(self) -> None:
        settings = self._settings()
        if not settings.enabled:
            return
        now = self._clock()
        if not self._pause_floor.observe(paused=self._fleet_paused(), now=now):
            return
        store = self._event_store()
        slots = dict(self._slots())
        excuses = self._reserve_floor.observe(self._reserve_waits(), held=slots.keys(), now=now)
        if store is None or not slots:
            return
        try:
            events = await asyncio.to_thread(read_slot_events, store.db_path, store.run_id, tuple(slots))
        except EventReadError as exc:
            logger.warning('idle-workflow-reaper: runs.db unreadable, evicting nothing: %s', exc)
            return
        cfg = self._thresholds()
        ages = (
            measure(
                task_id, slot, events[task_id], resumed_at=self._pause_floor.resumed_at, now=now, cfg=cfg,
                reserve=excuses.get(task_id),
            )
            for task_id, slot in slots.items()
        )
        candidates = [age for age in ages if overdue(age, settings.evict_grace_secs)]
        evictable = [age for age in candidates if self._evictable(age)]
        if not evictable:
            return
        results = await asyncio.gather(*(
            self._evict(
                age.task_id,
                self._ledger.target_for(age.task_id, retries_before_hold=settings.retries_before_hold),
                age.age_secs,
            )
            for age in evictable
        ))
        for result in results:
            self._note(result)

    def _evictable(self, age: ProgressAge) -> bool:
        owned = owned_wait(age.task_id, age.phase, self._attempts(), self._edges(age.task_id))
        if owned is not None:
            logger.info('idle-workflow-reaper: task %s silent %.0fs but left alone: %s', age.task_id, age.age_secs, owned)
            return False
        human = self._human_owned(age.task_id)
        if human is None:
            return False
        if human:
            logger.info(
                'idle-workflow-reaper: task %s silent %.0fs but left alone: a pending escalation needs a human',
                age.task_id, age.age_secs,
            )
            return False
        return True

    def _human_owned(self, task_id: str) -> bool | None:
        """Whether a pending escalation of *task_id* needs a human; None when that cannot be read."""
        queue = self._queue()
        if queue is None:
            logger.warning('idle-workflow-reaper: no escalation queue; task %s not evicted', task_id)
            return None
        try:
            pending = queue.get_by_task(task_id, status='pending')
        except Exception:
            logger.warning(
                'idle-workflow-reaper: escalations of task %s unreadable; not evicted', task_id, exc_info=True,
            )
            return None
        return any(needs_human(record) for record in pending)

    def _note(self, result: EvictionResult) -> None:
        if not result.evicted:
            logger.info(
                'idle-workflow-reaper: eviction of task %s refused (%s, status %s)',
                result.task_id, result.refusal, result.observed_status,
            )
            return
        count = self._ledger.record(result.task_id)
        logger.warning(
            'idle-workflow-reaper: evicted task %s to %s (cleared by %s, idle eviction %d)',
            result.task_id, result.target, result.cleared_by, count,
        )
