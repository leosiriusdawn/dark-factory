"""Run an abandon's cancels against fused-memory.

Reads the cascade's get_cancel_children views and judges the pre-flight over them, and
re-files a cancel the gate refuses late; stateless functions that take the scheduler,
loop and queue they use. The pure decisions are
escalation/src/escalation/abandon_children.py; the contract is
plans/cancel-with-children-prd.md §4.12.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from escalation.abandon_children import (
    AbandonDispositions,
    Clear,
    PreflightVerdict,
    ViewUnavailable,
    child_row_evidence,
    preflight_verdict,
    unverified,
)
from escalation.categories import EscalationCategory
from escalation.models import Escalation, EvidenceEntry
from shared.cancel_dispositions import (
    CANCEL_CHILDREN_SKILL,
    CancelChildrenRefusalCode,
    CancelChildrenView,
    rows_to_json,
)
from shared.task_submit import looks_like_task_id

from orchestrator.born_at_l2 import BornAtL2Alarm, file_deduped_born_at_l2
from orchestrator.scheduler import CancelChildrenRejection, Scheduler

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.event_store import EventStore

__all__ = [
    'ABANDON_REFUSAL_ROLE',
    'PREFLIGHT_TIMEOUT_SECS',
    'fetch_views',
    'file_abandon_refusal',
    'preflight',
    'preflight_from_worker_thread',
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
