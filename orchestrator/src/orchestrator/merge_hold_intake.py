"""At a merge request's intake, takes the free files of a task no workflow holds (task 10214).

A merge submitted through the ``merge_request`` MCP tool or by the stranded
verified-green reaper has no workflow holding its task's files, so another task
could take them while the merge waits. :meth:`MergeHoldIntake.prepare` does the
slow part before the lane's coalesce gate: it reads the task and the branch's
changed files and derives the lock keys. The lane then calls the returned
:class:`PreparedMergeHold`'s ``take`` synchronously, right before it journals
the request (``merge_lane/intake.py::enqueue_merge_request``), so the
journalled request records the keys it took and a restart restores them.

The take goes through
``orchestrator/src/orchestrator/recovered_merge_holds.py::RecoveredMergeHolds.take_for_merge``:
the free keys are held by a sealed hand-carry attempt, and a key another task
holds or parks is named in the receipt, never waited for. The take then hands
the request to the one
``orchestrator/src/orchestrator/recovered_merge_owner.py::RecoveredMergeOwner``,
which owns its outcome as it owns a request recovered at startup, and ends the
hold once that outcome is routed.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

from shared.branch_names import QueuedBranch
from shared.task_read import TaskAbsent, TaskFound, TaskRead
from shared.task_submit import looks_like_task_id

from orchestrator.declared_files import declared_files
from orchestrator.merge_lane import HeldElsewhere, MergeHold, MergeRequest
from orchestrator.recovered_merge_owner import ScheduleCoro

if TYPE_CHECKING:
    from orchestrator.lock_table import UncontestedAcquisition

logger = logging.getLogger(__name__)

__all__ = [
    'BranchFiles',
    'IntakeHolds',
    'IntakeTasks',
    'MergeHoldIntake',
    'PreparedMergeHold',
    'RequestOwner',
]


class IntakeTasks(Protocol):
    """What the intake needs of the task store; the Scheduler is one."""

    async def read_task(self, task_id: str, /) -> TaskRead: ...
    def held_lock_keys(self, tid: str, /) -> frozenset[str]: ...
    async def flush_state_snapshot(self) -> None: ...


class BranchFiles(Protocol):
    """The files a branch changed; ``git_ops.py::GitOps`` is one."""

    async def get_branch_changed_files(self, ref: str, /) -> tuple[list[str], Exception | None]: ...


class IntakeHolds(Protocol):
    """The holds of tasks no workflow runs; ``recovered_merge_holds.py::RecoveredMergeHolds`` is one."""

    def keys_for(self, task_id: str, files: list[str], /) -> list[str]: ...
    def may_take_for_merge(self, task_id: str, /) -> bool: ...
    def take_for_merge(self, request: MergeRequest, keys: list[str], /) -> UncontestedAcquisition: ...
    def release(self, task_id: str, request_id: str, /) -> None: ...


class RequestOwner(Protocol):
    """Owns the outcome of a request no workflow awaits; ``recovered_merge_owner.py::RecoveredMergeOwner`` is one."""

    def adopt(self, requests: Iterable[MergeRequest], *, schedule: ScheduleCoro) -> None: ...


def _task_declared_files(task: Mapping[str, Any]) -> list[str]:
    """*task*'s declared ``metadata.files``; empty when its metadata is not a mapping."""
    metadata = task.get('metadata')
    return declared_files(metadata) if isinstance(metadata, Mapping) else []


@dataclass(frozen=True)
class PreparedMergeHold:
    """The hold of one submission, its keys derived: taken once, at the request's enqueue."""

    task_id: str
    keys: tuple[str, ...]
    tasks: IntakeTasks
    holds: IntakeHolds
    owner: RequestOwner
    schedule: ScheduleCoro

    def take(self, req: MergeRequest) -> MergeHold | None:
        """Take the free keys for *req* and hand its outcome to the owner.

        None when the task was dispatched, or its hold passed to a rejoin stamp,
        since it was prepared: that owner keeps the task, and no hold is taken.
        Otherwise the owner adopts *req* whether or not a key was free, once
        per enqueue. A raise after the take gives the hold back before it
        propagates, so a request the lane journals without keys never strands
        a hold no owner ends.
        """
        tid = self.task_id
        if not self.holds.may_take_for_merge(tid):
            logger.info(
                'Task %s was dispatched, or its hold passed to a rejoin stamp, since its '
                'merge request %s was prepared: no file hold taken', tid, req.request_id,
            )
            return None
        acquisition = self.holds.take_for_merge(req, list(self.keys))
        try:
            self.owner.adopt([req], schedule=self.schedule)
            receipt = MergeHold(
                held=tuple(sorted(self.tasks.held_lock_keys(tid))),
                held_by_others=tuple(
                    HeldElsewhere(key=blocker.module, holder=blocker.owner, kind=blocker.kind.value)
                    for blocker in acquisition.contested
                ),
            )
        except BaseException:
            self.holds.release(tid, req.request_id)
            raise
        self._schedule_flush()
        return receipt

    def abandon(self, req: MergeRequest) -> None:
        """Give back what :meth:`take` took for *req*, whose put failed."""
        self.holds.release(self.task_id, req.request_id)

    def _schedule_flush(self) -> None:
        """Persist the scheduler snapshot in the background; a refused schedule only loses that write."""
        flush = self._flush()
        try:
            self.schedule(flush, label=f'merge-hold-snapshot-{self.task_id}')
        except Exception:
            flush.close()
            logger.warning(
                'Scheduling the snapshot flush after task %s took its merge hold raised',
                self.task_id, exc_info=True,
            )

    async def _flush(self) -> None:
        try:
            await self.tasks.flush_state_snapshot()
        except Exception:
            logger.warning(
                'Flushing the scheduler snapshot after task %s took its merge hold raised',
                self.task_id, exc_info=True,
            )


@dataclass(frozen=True)
class MergeHoldIntake:
    """Prepares the file hold of each merge submitted for a task no workflow holds."""

    tasks: IntakeTasks
    branch_files: BranchFiles
    holds: IntakeHolds
    owner: RequestOwner
    schedule: ScheduleCoro

    async def prepare(self, task_id: str, branch: QueuedBranch) -> PreparedMergeHold | None:
        """The hold *branch*'s merge would take for task *task_id*; None when it takes none.

        Never raises: a merge is never refused for its hold, so an error while
        deriving the keys is logged and the merge goes without one. This is the
        one containment both doors (``merge_request`` and the stranded reaper)
        rely on.
        """
        try:
            return await self._prepare(task_id, branch)
        except Exception:
            logger.warning(
                'Merge of %s: preparing task %s\'s file hold raised; submitting without one',
                branch.full_name, task_id, exc_info=True,
            )
            return None

    async def _prepare(self, task_id: str, branch: QueuedBranch) -> PreparedMergeHold | None:
        if not looks_like_task_id(task_id):
            logger.debug('Merge of %s: %r is not a task id, no file hold', branch.full_name, task_id)
            return None
        tid = task_id
        read = await self.tasks.read_task(tid)
        if isinstance(read, TaskAbsent):
            logger.info('Merge of %s: task %s does not exist, no file hold', branch.full_name, tid)
            return None
        if isinstance(read, TaskFound):
            declared = _task_declared_files(read.task)
        else:
            logger.warning(
                'Merge of %s: task %s could not be read (%s); holding its changed files only',
                branch.full_name, tid, read.reason,
            )
            declared = []
        if not self.holds.may_take_for_merge(tid):
            return None
        changed, error = await self.branch_files.get_branch_changed_files(branch.full_name)
        if error is not None:
            logger.warning(
                'Merge of %s: its changed files could not be read (%r); holding task %s\'s '
                'declared files only', branch.full_name, error, tid,
            )
            changed = []
        keys = self.holds.keys_for(tid, list(dict.fromkeys([*declared, *changed])))
        if not keys:
            return None
        return PreparedMergeHold(
            tid, tuple(keys), self.tasks, self.holds, self.owner, self.schedule,
        )
