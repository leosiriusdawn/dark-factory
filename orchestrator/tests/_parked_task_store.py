"""A task store with merge-deferred members parked in it, and a single carrier
merge request submitted the way the ``merge_request`` MCP tool submits one.

Shared by the abandoned merge-deferred sweep tests (task 4737) and the carrier
landing tests (task 13019).  Imported by bare module name
(``from _parked_task_store import ...``), matching the flat-test-helper
convention of ``_orch_helpers.py`` (orchestrator/tests/ has no
``__init__.py``).
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable

from _workflow_helpers import FakeScheduler
from escalation.queue import EscalationQueue
from shared.branch_names import QueuedBranch
from shared.task_read import TaskAbsent, TaskFound, TaskRead, TaskReadFailed

from orchestrator.config import OrchestratorConfig
from orchestrator.merge_deferred_recovery import MERGE_DEFERRED_ABANDONED_CATEGORY
from orchestrator.merge_lane import InFlightMergeRegistry, MergeRequest
from orchestrator.merge_lane.intake import dedupe_merge_request


class ParkedScheduler(FakeScheduler):
    """FakeScheduler plus the reads the abandoned-member sweep and the carrier closer make.

    ``held`` is the set of ids a workflow holds: ``is_actively_held`` and
    ``is_workflow_held`` both answer True for them. ``merge_held`` is the set of
    ids whose only locks are a hold no workflow runs, such as a merge's
    (task 10214): ``is_actively_held`` answers True for them and
    ``is_workflow_held`` False. ``unreadable_status`` is the set of ids whose
    ``get_status`` answers None and whose ``read_task`` answers
    ``TaskReadFailed``, as the real scheduler does when the task store cannot
    be read.
    """

    def __init__(self) -> None:
        super().__init__()
        self.held: set[str] = set()
        self.merge_held: set[str] = set()
        self.unreadable_status: set[str] = set()

    async def get_status(self, task_id: str) -> str | None:
        if task_id in self.unreadable_status:
            return None
        return await super().get_status(task_id)

    async def read_task(self, task_id: str) -> TaskRead:
        if task_id in self.unreadable_status:
            return TaskReadFailed(f'the task store could not read {task_id}')
        history = self.statuses.get(task_id)
        if not history:
            return TaskAbsent()
        row = self.task_data.get(task_id) or {}
        metadata = dict(row.get('metadata') or {})
        if task_id in self.provenance:
            metadata['done_provenance'] = dict(self.provenance[task_id])
        return TaskFound({**row, 'id': task_id, 'status': history[-1], 'metadata': metadata})

    async def get_tasks(
        self, *, statuses: Iterable[str] | None = None, distinguish_failure: bool = False,
    ) -> list[dict]:
        wanted = None if statuses is None else set(statuses)
        return [
            {
                'id': tid,
                'status': history[-1],
                'metadata': dict((self.task_data.get(tid) or {}).get('metadata') or {}),
            }
            for tid, history in self.statuses.items()
            if history and (wanted is None or history[-1] in wanted)
        ]

    def is_actively_held(self, tid: str) -> bool:
        return tid in self.held or tid in self.merge_held

    def is_workflow_held(self, tid: str) -> bool:
        return tid in self.held

    async def park(self, *tids: str, train_id: str | None = None) -> None:
        for order, tid in enumerate(tids):
            if train_id is not None:
                self.task_data[tid] = {
                    'id': tid, 'metadata': {'train': {'id': train_id, 'order': order}},
                }
            await self.set_task_status(tid, 'merge-deferred')


def single_request(
    config: OrchestratorConfig, tid: str, *, awaited_by_workflow: bool = False,
) -> MergeRequest:
    """A single (not a train) merge request for *tid*'s branch.

    *awaited_by_workflow* is False by default, as on the request the
    ``merge_request`` MCP tool builds.
    """
    prefix = config.git.branch_prefix
    return MergeRequest(
        task_id=tid,
        branch=QueuedBranch.parse(f'{prefix}{tid}', prefix),
        worktree=config.project_root / '.worktrees' / tid,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        awaited_by_workflow=awaited_by_workflow,
    )


async def submit_single(
    registry: InFlightMergeRegistry, req: MergeRequest, intake: asyncio.Queue | None = None,
) -> None:
    """Submit *req* the way the ``merge_request`` MCP tool does; nothing drains a
    fresh *intake*, so the request stays queued."""
    dispatch = await dedupe_merge_request(
        asyncio.Queue() if intake is None else intake, req, None, registry,
    )
    assert dispatch.dispatched


def abandoned_records(queue: EscalationQueue, tid: str) -> list[tuple[int, str]]:
    """``(level, severity)`` of each pending merge_deferred_abandoned record on *tid*."""
    return [
        (esc.level, esc.severity) for esc in queue.get_by_task(tid, status='pending')
        if esc.category == MERGE_DEFERRED_ABANDONED_CATEGORY
    ]
