"""What the deferral sweep tells a human: a dead holder's notice and a stuck flip's alarm.

Contract: plans/deferral-flip-condition-prd.md decision 7, "Notices" and "Storm escape".
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Final

from escalation.categories import EscalationCategory
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.process_identity import ProcessIdentity

from orchestrator.born_at_l2 import BornAtL2Alarm, file_deduped_born_at_l2

if TYPE_CHECKING:
    from orchestrator.event_store import EventStore

logger = logging.getLogger(__name__)

SWEEP_AGENT_ID: Final = 'orchestrator-deferral-sweep'
NOTICE_ID_KEY: Final = 'deferral-holder'


def holder_sentinel(identity: ProcessIdentity) -> str:
    """The stable task id a holder's notice is filed against."""
    return (
        f'deferral-holder:{identity.host}:{identity.boot_id[:8]}:'
        f'{identity.pid}:{identity.start_ticks}'
    )


@dataclass(frozen=True)
class HeldTask:
    """One task a dead holder held; release_at is when its grace ends."""

    task_id: str
    worktree: Path | None
    branch: str | None
    release_at: datetime


@dataclass(frozen=True)
class HolderNotice:
    identity: ProcessIdentity
    slug: str | None
    held: tuple[HeldTask, ...]
    noticed_at: datetime
    paused: bool


def _fate(task: HeldTask, notice: HolderNotice) -> str:
    grace_left = task.release_at > notice.noticed_at
    if notice.paused:
        not_before = f', not before {task.release_at.isoformat()}' if grace_left else ''
        return f'will be released when the scheduler resumes{not_before}'
    return f'released to pending at {task.release_at.isoformat()}' if grace_left else 'released now'


def _held_line(task: HeldTask, notice: HolderNotice) -> str:
    where = (
        'no worktree' if task.worktree is None
        else f'worktree {task.worktree}, branch {task.branch}'
    )
    return f'- task {task.task_id}: {where}; {_fate(task, notice)}'


def _detail(notice: HolderNotice) -> str:
    holder = notice.identity
    session = 'session unknown' if notice.slug is None else f'session {notice.slug}'
    lines = [
        f'The deferral holder pid {holder.pid} ({session}) on {holder.host} has exited. '
        f'It held {len(notice.held)} deferred task(s):',
        *(_held_line(task, notice) for task in notice.held),
        '',
        'Nothing waits on this notice: the deferral sweep releases each task on its own. '
        'To keep a hold, /resume the session and re-stamp it before its grace ends.',
    ]
    return '\n'.join(lines)


def file_holder_notice(
    queue: EscalationQueue, notice: HolderNotice, *, filing_claimant_run_id: str | None,
) -> Escalation:
    """File the holder's one informational level-2 notice; raises when filing fails."""
    holder = notice.identity
    escalation = Escalation(
        id=queue.make_id(NOTICE_ID_KEY),
        task_id=holder_sentinel(holder),
        agent_role=SWEEP_AGENT_ID,
        severity='info',
        category=EscalationCategory.DEFERRAL_HOLDER_LOST,
        level=2,
        summary=(
            f'Informational: deferral holder pid {holder.pid} exited; its '
            f'{len(notice.held)} held task(s) are released on their own and nothing waits on this'
        ),
        detail=_detail(notice),
        filing_claimant_run_id=filing_claimant_run_id,
    )
    queue.submit(escalation)
    return escalation


def notice_exists(queue: EscalationQueue, sentinel: str) -> bool:
    """Whether the holder behind *sentinel* already has a notice, in any status."""
    return bool(queue.get_by_task(sentinel, agent_role=SWEEP_AGENT_ID))


def ensure_flip_stuck_alarm(
    queue: EscalationQueue | None,
    *,
    task_id: str,
    failures: int,
    last_error: str,
    event_store: EventStore | None,
    filing_claimant_run_id: str | None,
) -> bool:
    """Put the born-at-L2 for a task whose release has failed *failures* passes in a row on file.

    True when that alarm is pending once the call returns: filed now, or already
    pending, since there is one pending alarm per task
    (born_at_l2.py::file_deduped_born_at_l2). False when there is no queue or the
    queue failed; that is logged, never raised.
    """
    if queue is None:
        logger.warning('deferral sweep: no escalation queue for the stuck flip of task %s', task_id)
        return False
    alarm = BornAtL2Alarm(
        root_cause=f'deferral-flip-stuck:{task_id}',
        task_id=f'deferral-flip:{task_id}',
        role=SWEEP_AGENT_ID,
        category=EscalationCategory.DEFERRAL_FLIP_STUCK,
        suggested_action='find why the write to pending is refused, then release or re-stamp',
        created_reason='deferral-flip-stuck',
    )
    filed = file_deduped_born_at_l2(
        queue,
        alarm,
        summary=(
            f'Deferral sweep cannot release task {task_id}: {failures} flips to pending '
            'failed in a row'
        ),
        detail=(
            f'The deferral sweep found the hold on task {task_id} lapsed, but its write to '
            f'pending failed {failures} passes in a row. The last failure: {last_error}\n\n'
            'The sweep has stopped retrying this task until its deferral record changes. '
            'The task stays deferred.'
        ),
        event_store=event_store,
        filing_claimant_run_id=filing_claimant_run_id,
    )
    if filed is not None:
        return True
    try:
        return queue.find_pending_l2_by_root_cause(alarm.root_cause) is not None
    except Exception:
        logger.warning(
            'deferral sweep: whether task %s has a stuck-flip alarm is unreadable', task_id,
            exc_info=True,
        )
        return False
