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

__all__ = [
    'AGENT_ROLE', 'CATEGORY', 'RejoinWaitPass', 'RowFacts', 'RowUnread', 'TaskStatuses',
    'close_wait_alarms',
]

AGENT_ROLE = 'harness-rejoin-wait'
CATEGORY = 'merge_request_stuck'


class TaskStatuses(Protocol):
    async def get_statuses(
        self, ids: list[str] | None = ...,
    ) -> tuple[dict[str, str], Exception | None]: ...
    async def get_task(self, task_id: str, /) -> dict | None: ...


@dataclass(frozen=True)
class RowFacts:
    """What an overdue task's row said when its L1 was filed."""

    status: str | None
    claimant_run_id: str | None
    heartbeat_at: str | None


@dataclass(frozen=True)
class RowUnread:
    """The overdue task's row could not be read; *error* says why."""

    error: str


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
        self.holds.release_settled()
        statuses = await self._read_statuses()
        if statuses is None:
            return
        self.holds.release_void(statuses)
        for overdue in self.holds.overdue_rejoins(self.clock(), self.max_wait_secs()):
            await self._alert(overdue)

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

    async def _alert(self, overdue: OverdueRejoin) -> None:
        key = (overdue.task_id, overdue.stamp.request_id)
        if key in self._alerted or self.escalations is None:
            return
        self._alerted.add(key)
        if self.escalations.has_open_l1(overdue.task_id, category=CATEGORY):
            return
        row = await self._read_row(overdue.task_id)
        if self.holds.stamp_owned(overdue.task_id) is None:
            logger.info('Rejoin wait: the hold of task %s ended while its row was read; no L1 filed', overdue.task_id)
            return
        esc = _escalation(self.escalations.make_id(overdue.task_id), overdue, row)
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


    async def _read_row(self, task_id: str) -> RowFacts | RowUnread:
        try:
            row = await self.tasks.get_task(task_id)
        except Exception as exc:
            logger.warning('Rejoin wait: reading the row of task %s raised', task_id, exc_info=True)
            return RowUnread(repr(exc))
        if row is None:
            return RowUnread('the task store returned no row')
        return RowFacts(row.get('status'), row.get('claimant_run_id'), row.get('heartbeat_at'))


def close_wait_alarms(
    escalations: EscalationQueue | None, task_id: str, *, request_id: str,
) -> list[str]:
    """Resolve the pending L1s this pass filed for *task_id*, whose start consumed the stamp from *request_id*.

    A queue that fails is logged and never raises: closing an alarm must not stop the start.
    """
    if escalations is None:
        return []
    try:
        alarms = [
            esc for esc in escalations.get_by_task(task_id, status='pending', agent_role=AGENT_ROLE)
            if esc.category == CATEGORY
        ]
    except Exception:
        logger.warning('Rejoin wait: could not read the alarms of task %s', task_id, exc_info=True)
        return []
    return [esc.id for esc in alarms if _closed(escalations, esc, request_id)]


def _closed(escalations: EscalationQueue, esc: Escalation, request_id: str) -> bool:
    try:
        escalations.resolve(
            esc.id,
            f'Task {esc.task_id} was started and consumed its merge_rejoin stamp from '
            f'recovered merge request {request_id}.',
            resolved_by=AGENT_ROLE,
        )
    except Exception:
        logger.warning('Rejoin wait: could not close alarm %s of task %s', esc.id, esc.task_id, exc_info=True)
        return False
    logger.info('Closed rejoin-wait alarm %s: task %s started', esc.id, esc.task_id)
    return True


def _row_lines(row: RowFacts | RowUnread) -> tuple[str, ...]:
    if isinstance(row, RowUnread):
        return (f'row unread: {row.error}',)
    claimant = (
        f'claimant: {row.claimant_run_id} (heartbeat {row.heartbeat_at})'
        if row.claimant_run_id else 'claimant: none'
    )
    return (f'status: {row.status}', claimant)


def _escalation(esc_id: str, overdue: OverdueRejoin, row: RowFacts | RowUnread) -> Escalation:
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
            *_row_lines(row),
            'No start of the task has been confirmed since its stamp, it still holds '
            'those files, and the hold is kept.',
        )),
        suggested_action='investigate_and_retry',
        level=1,
    )
