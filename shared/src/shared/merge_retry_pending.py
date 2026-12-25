"""``metadata.merge_retry_pending``, the durable merge-phase resume obligation (task 2795); read by ``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._resume_merge_retry_if_pending``."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict

__all__ = [
    'MERGE_RETRY_PENDING_KEY',
    'MergeRetryPending',
    'merge_retry_pending_stamp',
]

MERGE_RETRY_PENDING_KEY = 'merge_retry_pending'


class MergeRetryPending(BaseModel):
    """``metadata.merge_retry_pending`` — a durable merge-phase resume obligation (task 2795).

    Two writers stamp it:

    - the escalation resume (``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._stamp_merge_retry_pending``):
      when a merge-phase escalation is resolved via ``resume``, the in-place
      merge retry that ``_requeue`` performs is otherwise IN-RAM ONLY (the task
      stays ``in-progress`` and its merge-queue entry was already finalised),
      so a restart mid-retry silently loses the "this task owes a merge
      resubmission" obligation (Reify 5166);
    - the abandoned-member re-drive
      (``orchestrator/src/orchestrator/harness.py::build_train_callback_factory``,
      task 6658), which re-pends a verified, reviewed train member whose branch
      is not on main.

    Persisting ``{branch_head, base_sha, resolved_at}`` lets the resume guard in
    ``_drive`` reconstruct that obligation on re-dispatch and jump straight
    back to the merge phase when the worktree HEAD still equals
    ``branch_head``.

    ``extra='allow'`` matches the milestone/routing precedent so a newer
    writer's field survives round-trip untouched (I1).
    """

    model_config = ConfigDict(extra='allow')

    branch_head: str
    base_sha: str
    resolved_at: str


def merge_retry_pending_stamp(
    *, branch_head: str, base_sha: str, recorded_at: datetime,
) -> dict[str, Any]:
    """The value stored under :data:`MERGE_RETRY_PENDING_KEY`, built through :class:`MergeRetryPending`.

    The key stays ``resolved_at`` because stamps already persisted on live
    tasks carry it.
    """
    return MergeRetryPending(
        branch_head=branch_head,
        base_sha=base_sha,
        resolved_at=recorded_at.isoformat(),
    ).model_dump()
