"""Tests for orchestrator/src/orchestrator/warm_lane_status.py::read_warm_lane_status.

The status joins the warm-lane pool census with one row per lane: the lane's
in-memory state and assigned task, and its durable ``.lane-state`` record.
Every test drives a real GitOps through public calls only; durable records
are written and inspected through a fresh ``LaneLifecycle`` on the same
worktree base.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _warm_lane_scenes import warm_pool_config

from orchestrator.git_ops import GitOps
from orchestrator.lane_lifecycle import LaneLifecycle
from orchestrator.lane_lifecycle import LaneState as DurableLaneState
from orchestrator.warm_lane_pool import LaneState
from orchestrator.warm_lane_status import read_warm_lane_status

# Every test builds a real repo (git spawns).
pytestmark = pytest.mark.medium


@pytest.fixture
def git_ops(tmp_path: Path) -> GitOps:
    ops = GitOps(warm_pool_config(), seed_repo(tmp_path / 'repo'), warm_lane_pool_size=3)
    ops.warm_lane_dispatched_predicate = lambda task: task == '42'
    return ops


async def _hold_two(git_ops: GitOps) -> tuple[Path, Path]:
    pool = git_ops.warm_lane_pool
    assert pool is not None
    first = await pool.acquire_for('42')
    second = await pool.acquire_for('43')
    assert first is not None and second is not None
    return first[0], second[0]


def _row_tuples(status) -> list[tuple]:
    return [
        (row.lane, row.state, row.task_id, row.dispatched, row.record_state, row.record_task_id)
        for row in status.lanes
    ]


@pytest.mark.asyncio
async def test_two_held_lanes_are_reported_with_census_and_records(git_ops: GitOps) -> None:
    await _hold_two(git_ops)

    status = read_warm_lane_status(git_ops)

    assert status is not None
    assert status.census == git_ops.warm_lane_census()
    assert status.census.size == 3
    assert status.census.n_free == 1
    assert status.census.n_assigned_dispatched == 1
    assert status.census.n_pinned_non_dispatched == 1
    assert _row_tuples(status) == [
        ('_lane-0', LaneState.ASSIGNED, '42', True, DurableLaneState.ASSIGNED, '42'),
        ('_lane-1', LaneState.ASSIGNED, '43', False, DurableLaneState.ASSIGNED, '43'),
        ('_lane-2', LaneState.FREE, None, None, None, None),
    ]
    assert status.records_error is None


@pytest.mark.asyncio
async def test_without_a_dispatch_predicate_assigned_rows_read_dispatched_unknown(
    git_ops: GitOps,
) -> None:
    git_ops.warm_lane_dispatched_predicate = None
    await _hold_two(git_ops)

    status = read_warm_lane_status(git_ops)

    assert status is not None
    assert [row.dispatched for row in status.lanes] == [None, None, None]
    assert status.census.n_unknown_dispatch == 2


@pytest.mark.asyncio
async def test_a_released_lane_reads_free_with_a_released_record(git_ops: GitOps) -> None:
    lane_42, _ = await _hold_two(git_ops)
    pool = git_ops.warm_lane_pool
    assert pool is not None
    await pool.release(lane_42)

    status = read_warm_lane_status(git_ops)

    assert status is not None
    row = next(row for row in status.lanes if row.lane == lane_42.name)
    assert (row.state, row.task_id, row.record_state, row.record_task_id) == (
        LaneState.FREE, None, DurableLaneState.RELEASED, None,
    )


@pytest.mark.asyncio
async def test_a_record_disagreeing_with_memory_is_reported_as_it_stands(
    git_ops: GitOps,
) -> None:
    await _hold_two(git_ops)
    LaneLifecycle(git_ops.worktree_base).transition('_lane-2', DurableLaneState.QUARANTINED)

    status = read_warm_lane_status(git_ops)

    assert status is not None
    row = next(row for row in status.lanes if row.lane == '_lane-2')
    assert (row.state, row.record_state) == (LaneState.FREE, DurableLaneState.QUARANTINED)
    assert status.census.n_quarantined == 1


@pytest.mark.asyncio
async def test_a_record_only_pool_lane_gets_a_trailing_row_and_spec_lanes_none(
    git_ops: GitOps,
) -> None:
    await _hold_two(git_ops)
    records = LaneLifecycle(git_ops.worktree_base)
    records.transition('_lane-5', DurableLaneState.SEED)
    records.transition('_spec-0', DurableLaneState.SEED)

    status = read_warm_lane_status(git_ops)

    assert status is not None
    assert len(status.lanes) == 4
    assert _row_tuples(status)[-1] == ('_lane-5', None, None, None, DurableLaneState.SEED, None)
    assert '_spec-0' not in [row.lane for row in status.lanes]


def test_a_disabled_pool_gives_none(tmp_path: Path) -> None:
    ops = GitOps(warm_pool_config(), seed_repo(tmp_path / 'repo'), warm_lane_pool_size=0)

    assert read_warm_lane_status(ops) is None


@pytest.mark.asyncio
async def test_unreadable_records_degrade_to_records_error(git_ops: GitOps) -> None:
    if os.geteuid() == 0:
        pytest.skip('root reads a mode-000 file')
    pool = git_ops.warm_lane_pool
    assert pool is not None
    acquired = await pool.acquire_for('42')
    assert acquired is not None
    record_file = LaneLifecycle(git_ops.worktree_base).state_dir / f'{acquired[0].name}.json'
    assert record_file.is_file()
    record_file.chmod(0o000)
    try:
        status = read_warm_lane_status(git_ops)
    finally:
        record_file.chmod(0o600)

    assert status is not None
    assert isinstance(status.records_error, str) and status.records_error
    assert all(row.record_state is None and row.record_task_id is None for row in status.lanes)
    assert [(row.lane, row.state, row.task_id) for row in status.lanes] == [
        ('_lane-0', LaneState.ASSIGNED, '42'),
        ('_lane-1', LaneState.FREE, None),
        ('_lane-2', LaneState.FREE, None),
    ]
    assert status.census.size == 3
