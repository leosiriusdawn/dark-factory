"""Drives for the merge gates' measurements: a reporter or settler to pass in, and the rows it wrote."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.gate_measurement import (
    GateSettler,
    GateUnmeasuredReporter,
    OnUnmeasured,
)
from orchestrator.merge_lane.gates import _check_post_merge_equivalence, files_dropped_by_merge


def gate_reporter(event_store: EventStore | None = None) -> GateUnmeasuredReporter:
    return GateUnmeasuredReporter(event_store=event_store, escalations=None)


def gate_settler(
    event_store: EventStore | None = None, *, task_id: str | None = None,
) -> GateSettler:
    return GateSettler(gate_reporter(event_store), task_id=task_id)


def unmeasured_rows(event_store: EventStore) -> list[dict[str, Any]]:
    """The data of every ``merge_gate_unmeasured`` row, oldest first."""
    return [row['data'] for row in event_store.fetch_events_by_type(EventType.merge_gate_unmeasured)]


async def dropped_files(
    merge_sha: str,
    git_ops: GitOps,
    main_sha: str,
    *,
    task_id: str | None = None,
    event_store: EventStore | None = None,
) -> list[str]:
    """What the drop guard finds in merge *merge_sha*, settled as the lane settles it."""
    return await files_dropped_by_merge(
        merge_sha, git_ops, main_sha,
        settler=gate_settler(event_store, task_id=task_id), task_id=task_id,
    )


async def diverging_paths(
    worktree: Path,
    advanced_sha: str,
    git_ops: GitOps,
    main_sha: str,
    *,
    task_id: str | None = None,
    merged_tip: str | None = None,
    allow_worktree_head_fallback: bool = True,
    event_store: EventStore | None = None,
) -> list[str]:
    """What the equivalence gate finds in a landing; no paths when it could not measure."""
    settler = gate_settler(event_store, task_id=task_id)
    found = settler.settle(await _check_post_merge_equivalence(
        worktree, advanced_sha, git_ops, main_sha,
        settler=settler, task_id=task_id, merged_tip=merged_tip,
        allow_worktree_head_fallback=allow_worktree_head_fallback,
    ))
    return [] if isinstance(found, OnUnmeasured) else found
