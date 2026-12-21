"""Read-only warm-lane pool status: the census plus one row per lane, memory beside record."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from orchestrator.lane_lifecycle import LaneRecord
from orchestrator.lane_lifecycle import LaneState as DurableLaneState
from orchestrator.warm_lane_pool import LaneState, WarmLanePool, WarmLanePoolCensus

if TYPE_CHECKING:
    from orchestrator.git_ops import GitOps


@dataclass(frozen=True)
class WarmLaneRow:
    """One lane: its in-memory state and task beside its durable record.

    ``state`` is None for a record-only lane, one this pool recognises that
    has a durable record but no in-memory membership.
    """

    lane: str
    state: LaneState | None
    task_id: str | None
    record_state: DurableLaneState | None
    record_task_id: str | None


@dataclass(frozen=True)
class WarmLaneStatus:
    """The census, the lane rows, and why the durable records were unreadable, if they were."""

    census: WarmLanePoolCensus
    lanes: tuple[WarmLaneRow, ...]
    records_error: str | None


def _row(
    lane: str, state: LaneState | None, task_id: str | None, record: LaneRecord | None,
) -> WarmLaneRow:
    return WarmLaneRow(
        lane=lane,
        state=state,
        task_id=task_id,
        record_state=record.state if record is not None else None,
        record_task_id=record.task_id if record is not None else None,
    )


def lane_rows(
    pool: WarmLanePool, records: Mapping[str, LaneRecord], worktree_base: Path,
) -> tuple[WarmLaneRow, ...]:
    """One row per member lane in pool order, then record-only pool lanes by name.

    Records for lanes this pool does not recognise (``_spec-*``, foreign
    names) produce no row.
    """
    task_by_lane = {lane: task for task, lane in pool.assignments_snapshot().items()}
    members = pool.lane_states()
    member_names = {lane.name for lane in members}
    rows = [
        _row(lane.name, state, task_by_lane.get(lane), records.get(lane.name))
        for lane, state in members.items()
    ]
    rows.extend(
        _row(name, None, None, records[name])
        for name in sorted(records)
        if name not in member_names and pool.is_lane(worktree_base / name)
    )
    return tuple(rows)


def read_warm_lane_status(git_ops: GitOps) -> WarmLaneStatus | None:
    """Snapshot the task-dispatch warm-lane pool, or None when it is disabled.

    Synchronous with no ``await``: call it on the event-loop thread, so no
    pool mutation interleaves with the reads.  An unreadable durable record
    degrades to ``records_error`` with every row's record fields None.
    """
    pool = git_ops.warm_lane_pool
    if pool is None:
        return None
    census = git_ops.warm_lane_census()
    records_error: str | None = None
    try:
        records = git_ops.lane_records()
    except OSError as exc:
        records = {}
        records_error = f'{type(exc).__name__}: {exc}'
    return WarmLaneStatus(
        census=census,
        lanes=lane_rows(pool, records, git_ops.worktree_base),
        records_error=records_error,
    )
