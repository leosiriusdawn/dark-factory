"""Run an abandon's cancels against fused-memory.

Reads the cascade's get_cancel_children views and judges the pre-flight over them;
stateless functions that take the scheduler and loop they use. The pure decisions are
escalation/src/escalation/abandon_children.py; the contract is
plans/cancel-with-children-prd.md §4.12.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence

from escalation.abandon_children import (
    AbandonDispositions,
    Clear,
    PreflightVerdict,
    ViewUnavailable,
    preflight_verdict,
    unverified,
)
from shared.cancel_dispositions import CancelChildrenView
from shared.task_submit import looks_like_task_id

from orchestrator.scheduler import Scheduler

__all__ = [
    'PREFLIGHT_TIMEOUT_SECS',
    'fetch_views',
    'preflight',
    'preflight_from_worker_thread',
]

logger = logging.getLogger(__name__)

PREFLIGHT_TIMEOUT_SECS = 10.0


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
