"""File the escalation for a merge carrier held past its bound (task 15758).

A carrier hold keeps the abandoned merge-deferred sweep from ever re-driving a
hand-parked task, so a hold nobody ends stalls the carrier's whole batch in
silence.  This alarm is what ends the silence; it never ends the hold.  What an
operator does about it is OPERATIONS.md § "Abandoned merge-deferred members
(task 4737)".
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Final

from escalation.categories import EscalationCategory
from escalation.filing import (
    EscalationDraft,
    EscalationFiler,
    FilingPolicy,
    OpenAtLevel,
    TaskSubject,
)
from shared.merge_carrier_hold import (
    CARRIER_HOLD_RECORD_SHAPE,
    MERGE_CARRIER_HOLD_KEY,
    CarrierHold,
    LegacyCarrierHold,
)

if TYPE_CHECKING:
    from escalation.models import Escalation
    from escalation.queue import EscalationQueue

logger = logging.getLogger(__name__)

CARRIER_HOLD_ALARM_AFTER: Final = timedelta(hours=24)

PARKED_SWEEP_ROLE: Final = 'harness-merge-deferred-recovery'
PARKED_SWEEP_RUNBOOK: Final = 'OPERATIONS.md § "Abandoned merge-deferred members (task 4737)"'

_CATEGORY: Final = EscalationCategory.MERGE_CARRIER_HOLD_OVERDUE
_ONE_OPEN_PER_TASK: Final = FilingPolicy(
    dedup=OpenAtLevel(any_level=True, category=_CATEGORY), level=1,
)


async def alarm_overdue_hold(
    queue: EscalationQueue | None, task_id: str, hold: CarrierHold, *, now: datetime,
) -> None:
    """File one blocking L1 on *task_id* when *hold* is past its bound and none is open.

    A legacy hold's age is unknown, so it is always past it.  A start further
    ahead than the bound is a mistyped one, which would otherwise never alarm.
    Never raises: a filing that fails is logged.
    """
    if not _overdue(hold, now):
        return
    if queue is None:
        logger.warning(
            'No escalation queue: the overdue carrier hold on task %s is not filed', task_id,
        )
        return
    try:
        await EscalationFiler(queue).file(_draft(task_id, hold, now), _ONE_OPEN_PER_TASK)
    except Exception:
        logger.warning(
            'Filing the overdue carrier hold on task %s failed', task_id, exc_info=True,
        )


def is_hold_alarm(record: Escalation) -> bool:
    """Whether *record* is this module's alarm, which reports a hold and is not itself one."""
    return record.category == _CATEGORY


def _overdue(hold: CarrierHold, now: datetime) -> bool:
    return isinstance(hold, LegacyCarrierHold) or abs(now - hold.since) > CARRIER_HOLD_ALARM_AFTER


def _hours(span: timedelta) -> str:
    return f'{span / timedelta(hours=1):.0f} h'


def _draft(task_id: str, hold: CarrierHold, now: datetime) -> EscalationDraft:
    summary, facts = _account(task_id, hold, now)
    return EscalationDraft(
        subject=TaskSubject(task_id),
        agent_role=PARKED_SWEEP_ROLE,
        category=_CATEGORY,
        severity='blocking',
        suggested_action='land_restamp_or_release_the_carrier',
        summary=summary,
        detail='\n'.join((
            facts,
            f'Bound: {_hours(CARRIER_HOLD_ALARM_AFTER)}. The abandoned merge-deferred sweep '
            'never re-drives a held carrier, so nothing moves this task until someone acts.',
            'Do one of:',
            '- land the carrier;',
            f'- if it is still being carried, re-stamp the whole metadata.{MERGE_CARRIER_HOLD_KEY} '
            f'record with a new since: {CARRIER_HOLD_RECORD_SHAPE};',
            f'- if nobody carries it, release it by setting metadata.{MERGE_CARRIER_HOLD_KEY} '
            'to false.',
            'Then close this record.',
            f'Runbook: {PARKED_SWEEP_RUNBOOK}.',
        )),
    )


def _account(task_id: str, hold: CarrierHold, now: datetime) -> tuple[str, str]:
    """The summary, and the detail's first line, of what is known about *hold*."""
    if isinstance(hold, LegacyCarrierHold):
        return (
            f'Merge carrier {task_id} is held by an unknown holder for an unknown time',
            f'Holder, start, reason and age are unknown: metadata.{MERGE_CARRIER_HOLD_KEY} is a '
            'bare true.',
        )
    age = now - hold.since
    timing = (
        f'for {_hours(age)}' if age > timedelta(0)
        else f'with a start {_hours(-age)} in the future'
    )
    return (
        f'Merge carrier {task_id} is held by {hold.holder} {timing}',
        f'Holder: {hold.holder}. Since: {hold.since.isoformat()}. Reason: {hold.reason}.',
    )
