"""What the deferral sweep tells a human: a dead holder's notice and a stuck flip's alarm.

Contract: plans/deferral-flip-condition-prd.md decision 7, "Notices" and "Storm escape".
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Final

from escalation.categories import EscalationCategory
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.process_identity import ProcessIdentity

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
