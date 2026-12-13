"""The periodic pass that files one L1 for each rejoining task left undispatched past ``merge_rejoin.max_wait_secs``, keeping its hold (plans/one-merge-request-per-task-prd.md D19)."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Protocol

from escalation.models import Escalation

from orchestrator.event_store import EventType

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.event_store import EventStore
    from orchestrator.recovered_merge_holds import OverdueRejoin, RecoveredMergeHolds

logger = logging.getLogger(__name__)

__all__ = ['AGENT_ROLE', 'CATEGORY', 'RejoinWaitPass', 'TaskStatuses']

AGENT_ROLE = 'harness-rejoin-wait'
CATEGORY = 'merge_request_stuck'


class TaskStatuses(Protocol):
    async def get_statuses(
        self, ids: list[str] | None = ...,
    ) -> tuple[dict[str, str], Exception | None]: ...


@dataclass(frozen=True)
class RejoinWaitPass:
    holds: RecoveredMergeHolds
    tasks: TaskStatuses
    escalations: EscalationQueue | None
    event_store: EventStore | None
    max_wait_secs: Callable[[], float]
    clock: Callable[[], datetime]
    _alerted: set[tuple[str, str]] = field(default_factory=set, init=False)

    async def run_pass(self) -> None:
        self.holds.forget_ended()
        statuses = await self._read_statuses()
        if statuses is None:
            return
        self.holds.release_void(statuses)
        for overdue in self.holds.overdue_rejoins(self.clock(), self.max_wait_secs()):
            self._alert(overdue)

    async def _read_statuses(self) -> dict[str, str] | None:
        ids = self.holds.stamp_owned_ids()
        if not ids:
            return {}
        try:
            statuses, error = await self.tasks.get_statuses(ids)
        except Exception:
            logger.warning('Rejoin wait: reading the statuses of %s raised; pass skipped', ids, exc_info=True)
            return None
        if error is not None:
            logger.warning('Rejoin wait: reading the statuses of %s failed (%r); pass skipped', ids, error)
            return None
        return statuses

    def _alert(self, overdue: OverdueRejoin) -> None:
        key = (overdue.task_id, overdue.stamp.request_id)
        if key in self._alerted or self.escalations is None:
            return
        self._alerted.add(key)
        if self.escalations.has_open_l1(overdue.task_id, category=CATEGORY):
            return
        esc = _escalation(self.escalations.make_id(overdue.task_id), overdue)
        self.escalations.submit(esc)
        if self.event_store is not None:
            self.event_store.emit(
                EventType.escalation_created,
                task_id=esc.task_id,
                data={
                    'escalation_id': esc.id,
                    'category': esc.category,
                    'severity': esc.severity,
                    'level': esc.level,
                    'reason': 'rejoin-wait-exceeded',
                },
            )
        logger.warning(
            'Filed L1 %s: task %s has waited %.0fs to rejoin its merge phase', esc.id,
            esc.task_id, overdue.age_secs,
        )


def _escalation(esc_id: str, overdue: OverdueRejoin) -> Escalation:
    stamp = overdue.stamp
    return Escalation(
        id=esc_id,
        task_id=overdue.task_id,
        agent_role=AGENT_ROLE,
        severity='blocking',
        category=CATEGORY,
        summary=(
            f'Task {overdue.task_id} has waited {overdue.age_secs / 3600:.1f}h to rejoin '
            f'its merge phase after recovered merge request {stamp.request_id} failed'
        )[:200],
        detail='\n'.join((
            f'Recovered merge request {stamp.request_id} finished {stamp.outcome_kind.value}: '
            f'{stamp.reason}',
            f'stamped_at: {stamp.stamped_at}',
            f'age_secs: {overdue.age_secs:.0f}',
            f'files held for it: {", ".join(stamp.files)}',
            'The task is pending with its rejoin stamp and still holds those files, '
            'but no dispatch has picked it up. The hold is kept.',
        )),
        suggested_action='investigate_and_retry',
        level=1,
    )
