"""Run an abandon's cancels against fused-memory.

Reads the cascade's get_cancel_children views, judges the pre-flight over them, cancels
the cascade's tasks children before parents, and re-files a cancel the gate refuses
late; stateless functions that take the scheduler, loop and queue they use. The pure decisions are
escalation/src/escalation/abandon_children.py; the contract is
plans/cancel-with-children-prd.md §4.12.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Coroutine, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from escalation.abandon_children import (
    AbandonDispositions,
    Clear,
    PreflightVerdict,
    TaskCancelArgs,
    ViewUnavailable,
    cascade_order,
    cascade_task_args,
    child_row_evidence,
    preflight_verdict,
    unverified,
)
from escalation.categories import EscalationCategory
from escalation.models import Escalation, EvidenceEntry, cascade_resolved_by
from shared.cancel_dispositions import (
    CANCEL_CHILDREN_SKILL,
    CancelChildrenRefusalCode,
    CancelChildrenView,
    rows_to_json,
)
from shared.eval_lane import eval_lane_provenance
from shared.task_submit import looks_like_task_id

from orchestrator.born_at_l2 import BornAtL2Alarm, file_deduped_born_at_l2
from orchestrator.scheduler import CancelChildrenRejection, Scheduler

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.event_store import EventStore

__all__ = [
    'ABANDON_REFUSAL_ROLE',
    'PREFLIGHT_TIMEOUT_SECS',
    'CascadeStep',
    'cascade_steps',
    'cascade_task_ids',
    'fetch_views',
    'file_abandon_refusal',
    'preflight',
    'preflight_from_worker_thread',
    'run_cascade',
]

logger = logging.getLogger(__name__)

PREFLIGHT_TIMEOUT_SECS = 10.0
ABANDON_REFUSAL_ROLE = 'harness-abandon-cancel-children'


async def fetch_views(
    scheduler: Scheduler, task_ids: Sequence[str], superseded_by: Sequence[int] | None,
) -> dict[int, CancelChildrenView | ViewUnavailable]:
    """Each cascade task's view, read concurrently, in *task_ids* order.

    An id the task store cannot name is skipped: no gate runs when it is cancelled.
    """
    tasks = list(dict.fromkeys(int(task) for task in task_ids if looks_like_task_id(task)))
    views = await asyncio.gather(*(
        scheduler.get_cancel_children(task, superseded_by=superseded_by) for task in tasks
    ))
    return dict(zip(tasks, views, strict=True))


async def preflight(
    scheduler: Scheduler, task_ids: Sequence[str], dispositions: AbandonDispositions,
) -> PreflightVerdict:
    """Whether the gate would refuse the abandon's cancels of *task_ids*, the head first."""
    views = await fetch_views(scheduler, task_ids, dispositions.superseded_by_json())
    if not views:
        return Clear()
    head = next(iter(views))
    return preflight_verdict(
        views, head=head, cascade=frozenset(views), dispositions=dispositions,
    )


def _running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def preflight_from_worker_thread(
    loop: asyncio.AbstractEventLoop | None,
    scheduler: Scheduler,
    task_ids: Sequence[str],
    dispositions: AbandonDispositions,
) -> PreflightVerdict:
    """:func:`preflight` run on *loop*, waited for from a worker thread; fails closed.

    No reachable loop, a call on *loop*'s own thread (waiting there would block the very
    loop the views need), a wait past PREFLIGHT_TIMEOUT_SECS or a raised pre-flight all
    answer cancel_children_unverified.
    """
    head = task_ids[0] if task_ids else ''
    if loop is None or loop.is_closed():
        return unverified('no orchestrator event loop is reachable', task_id=head)
    if _running_loop() is loop:
        return unverified(
            'the pre-flight was called on the orchestrator loop, which waiting would block',
            task_id=head,
        )
    future = asyncio.run_coroutine_threadsafe(
        preflight(scheduler, task_ids, dispositions), loop,
    )
    timeout = PREFLIGHT_TIMEOUT_SECS
    try:
        return future.result(timeout=timeout)
    except TimeoutError:
        future.cancel()
        logger.warning('abandon pre-flight of %s timed out after %s s', list(task_ids), timeout)
        return unverified(f'the pre-flight timed out after {timeout} s', task_id=head)
    except Exception as exc:
        logger.warning('abandon pre-flight of %s raised', list(task_ids), exc_info=True)
        return unverified(f'the pre-flight raised {exc!r}', task_id=head)


def cascade_task_ids(queue: EscalationQueue | None, head: Escalation) -> list[str]:
    """The tasks an abandoned L2 cancels: its own, then each member's that it closed or
    that is still open. An eval-lane member names a production task it must not touch."""
    closed_by_head = cascade_resolved_by(head.id)
    members = [] if queue is None else [queue.get(member) for member in head.members]
    member_tasks = [
        member.task_id for member in members
        if member is not None
        and (member.status == 'pending' or member.resolved_by == closed_by_head)
        and eval_lane_provenance(member.task_id, member.worktree) is None
    ]
    return list(dict.fromkeys([head.task_id, *member_tasks]))


@dataclass(frozen=True)
class CascadeStep:
    """One task's cancel in an abandoned cascade, and the arguments it carries."""

    task_id: str
    args: TaskCancelArgs


async def cascade_steps(
    scheduler: Scheduler,
    task_ids: Sequence[str],
    *,
    children_json: dict[str, dict] | None,
    superseded_by: Sequence[int] | None,
) -> list[CascadeStep]:
    """The cascade's cancels, children before parents, each with its own arguments.

    The views are read once, before any cancel: a member cancelled first is still named in
    its parent's co_cancelled. An id the task store cannot name is cancelled last, bare.
    """
    views = await fetch_views(scheduler, task_ids, superseded_by)
    cascade = frozenset(views)
    spelled = {int(task): task for task in task_ids if looks_like_task_id(task)}
    gated = [
        CascadeStep(spelled[task], cascade_task_args(
            task, views[task],
            children_json=children_json, superseded_by=superseded_by, cascade=cascade,
        ))
        for task in cascade_order(views, cascade)
    ]
    ungated = [
        CascadeStep(task, TaskCancelArgs())
        for task in dict.fromkeys(task_ids) if not looks_like_task_id(task)
    ]
    return [*gated, *ungated]


def _map_size(args: TaskCancelArgs) -> int:
    return len(args.children or {}) + len(args.co_cancelled or ())


async def run_cascade(
    steps: Sequence[CascadeStep],
    *,
    cancel_one: Callable[[CascadeStep], Coroutine[Any, Any, None]],
    bound: Callable[[int], float],
    spawn: Callable[[Coroutine[Any, Any, None]], asyncio.Task[None]],
) -> None:
    """Run each step's cancel in order, waiting at most *bound* of its map size.

    A cancel still running past its bound counts as returned and is left running: the
    next task's cancel names it in co_cancelled, so its gate stamps it for the backstop.
    """
    for step in steps:
        running = spawn(cancel_one(step))
        limit = bound(_map_size(step.args))
        done, _ = await asyncio.wait({running}, timeout=limit)
        if not done:
            logger.warning(
                'abandon cascade: the cancel of task %s is still running after %s s; '
                'continuing without it', step.task_id, limit,
            )


def _refusal_summary(rejection: CancelChildrenRejection) -> str:
    if rejection.code is CancelChildrenRefusalCode.UNDISPOSITIONED:
        undispositioned = rejection.payload.get('undispositioned') or []
        count = rejection.payload.get('undispositioned_total', len(undispositioned))
        return f'abandon refused: {count} undispositioned children'
    return f'abandon refused: {rejection.code.value}'


def _refusal_detail(rejection: CancelChildrenRejection, task_id: str) -> str:
    return (
        f"The cancel of task {task_id} that an abandon asked for was refused "
        f"({rejection.code.value}), so the task's status was left unchanged.\n\n"
        f"{rejection.payload.get('hint', '')}\n\n"
        f'Remedy: decide each child with {CANCEL_CHILDREN_SKILL} {task_id}, then resolve '
        "this escalation with action='abandon' and children={...}."
    )


_PAYLOAD_FRAME = frozenset({'success', 'error', 'error_type', 'task_id', 'hint'})


def _refusal_evidence(
    rejection: CancelChildrenRejection, *, escalation_id: str, measured_at: str,
) -> list[EvidenceEntry]:
    """One entry per refused child row; with none, one entry carrying the refusal's fields."""
    if rejection.rows:
        return [child_row_evidence(row, measured_at=measured_at) for row in rejection.rows]
    fields = ', '.join(
        f'{name}={rejection.payload[name]!r}'
        for name in sorted(rejection.payload) if name not in _PAYLOAD_FRAME
    )
    return [EvidenceEntry(
        observation=(
            f"set_task_status({rejection.task_id}, 'cancelled') refused with "
            f'{rejection.code.value}: {fields}'
        ),
        measured_at=measured_at,
        ref=f'escalation:{escalation_id}',
    )]


def file_abandon_refusal(
    queue: EscalationQueue | None,
    rejection: CancelChildrenRejection,
    *,
    task_id: str,
    escalation_id: str,
    event_store: EventStore | None,
    filing_claimant_run_id: str | None,
) -> Escalation | None:
    """Re-file an abandon whose cancel the gate refused as a born-at-L2 owning the task.

    The task stays blocked with its abandoned escalation closed, so a human gets a new
    record carrying the refused child rows. Keyed on the abandoned escalation: duplicate
    arms of one resolution file once.
    """
    alarm = BornAtL2Alarm(
        root_cause=f'abandon-cancel-children-refused:{task_id}:{escalation_id}',
        task_id=task_id,
        role=ABANDON_REFUSAL_ROLE,
        category=EscalationCategory.SCOPE_VIOLATION,
        suggested_action=CANCEL_CHILDREN_SKILL,
        created_reason='abandon-cancel-children-refused',
    )
    return file_deduped_born_at_l2(
        queue,
        alarm,
        summary=_refusal_summary(rejection),
        detail=_refusal_detail(rejection, task_id),
        event_store=event_store,
        filing_claimant_run_id=filing_claimant_run_id,
        evidence=_refusal_evidence(
            rejection, escalation_id=escalation_id, measured_at=datetime.now(UTC).isoformat(),
        ),
        cancel_children=rows_to_json(rejection.rows) or None,
    )
