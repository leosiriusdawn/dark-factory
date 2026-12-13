"""Files the deferred review-suggestion queue (task 8031) of done tasks no workflow flushed,
whatever route made them done (task 12181).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path

from shared.task_statuses import TaskStatus

from orchestrator.artifacts import TaskArtifacts, TaskRootArtifacts
from orchestrator.task_meta_gc import StatusReader

logger = logging.getLogger(__name__)

RECOVERY_INTERVAL_SECS = 600.0


def tasks_with_deferred_suggestions(worktree_base: Path) -> list[str]:
    return sorted(
        task_id for task_id in TaskArtifacts.task_roots(worktree_base)
        if TaskRootArtifacts.of(worktree_base, task_id).read_deferred_suggestions()
    )


async def run_recovery_pass(
    worktree_base: Path,
    *,
    read_statuses: StatusReader,
    is_live: Callable[[str], bool],
    flush: Callable[[str], Awaitable[bool]],
) -> None:
    """Flush each queued task that is done and held by no live workflow.

    *flush* returns whether it drained the task's queue. A listing ``OSError``
    propagates; a status-read failure or one task's failing flush is logged
    and leaves the queue for the next pass.
    """
    queued = await asyncio.to_thread(tasks_with_deferred_suggestions, worktree_base)
    if not queued:
        return
    statuses, error = await read_statuses(queued)
    if error is not None:
        logger.warning(
            'Deferred-suggestion recovery: reading the statuses of %d queued task(s) '
            'failed; their queues stay for the next pass: %s',
            len(queued), error,
        )
        return
    drained = 0
    for task_id in queued:
        if statuses.get(task_id) != TaskStatus.DONE or is_live(task_id):
            continue
        try:
            if await flush(task_id):
                drained += 1
        except Exception:
            logger.warning(
                'Deferred-suggestion recovery: flushing task %s failed; its queue '
                'stays for the next pass',
                task_id, exc_info=True,
            )
            continue
    if drained:
        logger.info(
            'Deferred-suggestion recovery: drained the deferred review-suggestion '
            'queue of %d done task(s)',
            drained,
        )
