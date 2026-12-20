"""The merge-retry obligation stamp (task 2795): its metadata key and persisted shape.

Read by ``workflow.py::TaskWorkflow._resume_merge_retry_if_pending``; written by
``workflow.py::TaskWorkflow._stamp_merge_retry_pending`` and by
``harness.py::build_train_callback_factory``'s ``redrive_member`` (task 6658).
"""

from __future__ import annotations

from datetime import datetime

MERGE_RETRY_PENDING_KEY = 'merge_retry_pending'


def merge_retry_pending_stamp(
    *, branch_head: str, base_sha: str, recorded_at: datetime,
) -> dict[str, str]:
    """The value stored under :data:`MERGE_RETRY_PENDING_KEY`.

    The key stays ``resolved_at`` because stamps already persisted on live
    tasks carry it.
    """
    return {
        'branch_head': branch_head,
        'base_sha': base_sha,
        'resolved_at': recorded_at.isoformat(),
    }
