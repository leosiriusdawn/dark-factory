"""A warm-lane acquire leaves the pool's assignment map and the durable lane record agreeing.

:func:`assert_map_matches_record` reads both sides through public seams only:
``WarmLanePool.assignment_for``/``is_assigned`` for the map, and a standalone
``LaneLifecycle.read`` for the record.
"""
from __future__ import annotations

from orchestrator.git_ops import GitOps, WorktreeInfo
from orchestrator.lane_lifecycle import LaneLifecycle, LaneState

_HELD_STATES = frozenset({LaneState.ASSIGNED, LaneState.IN_USE})


def assert_map_matches_record(git_ops: GitOps, task_id: str, info: WorktreeInfo) -> None:
    """*task_id* maps to *info*'s lane, which is ASSIGNED in the pool and held for *task_id* on disk."""
    pool = git_ops.warm_lane_pool
    assert pool is not None, 'a warm-lane acquire needs a warm-lane pool'
    mapped = pool.assignment_for(task_id)
    record = LaneLifecycle(git_ops.worktree_base).read(info.path)
    both_sides = f'map: {task_id!r} -> {mapped}; record for {info.path.name}: {record}'
    assert mapped == info.path, f'the map does not point {task_id!r} at the acquired lane ({both_sides})'
    assert pool.is_assigned(info.path), f'the pool does not hold the acquired lane ASSIGNED ({both_sides})'
    assert record is not None, f'the acquired lane has no durable record ({both_sides})'
    assert record.state in _HELD_STATES, f'the durable record does not hold the lane ({both_sides})'
    assert record.task_id == task_id, f'the durable record holds the lane for another task ({both_sides})'
