"""A task resumes its own warm lane on the in-memory REUSE route (task 13950).

The pool maps task A to _lane-0. Acquiring for A again must resume A's lane
whatever its title now says: a task's identity is its id, and a retitle must
not reset task/A, wipe its plan or drop its WIP. When the lane's worktree
registration is lost beyond repair, the acquire is demoted to the create-once
route, which must still keep A mapped and reattach A's own branch. Every
acquire ends with the pool's assignment map and the durable lane record
agreeing on the lane, and every map hit restamps the record's ``updated_at``,
the age clock warm-lane-gc.sh's record gate reads, whatever route it takes.
"""
from __future__ import annotations

import logging
import shutil
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _git_fixtures import GitScene
from _lane_test_helpers import make_plan
from _scene_git import commit, git
from _warm_lane_assignment import assert_map_matches_record
from _warm_lane_scenes import (
    HeldLane,
    HeldLaneFacts,
    build_warm_scripts,
    copy_held_lane,
    hold_lane,
    holding,
    warm_pool_config,
)
from _worktree_registrations import lane_admin_dir

from orchestrator.artifacts import TaskArtifacts
from orchestrator.git_ops import GitOps, WorktreeInfo
from orchestrator.lane_lifecycle import LaneLifecycle, LaneRecord
from orchestrator.scope_drift import ScopeRequest

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]


async def _build_a_held(root: Path) -> HeldLaneFacts:
    head = (await build_warm_scripts(root)).head
    return await hold_lane(root, 'A', head, head)


A_HELD_SCENE = GitScene(name='same-task-reuse-a-held', build=_build_a_held, facts=HeldLaneFacts)


@pytest.fixture
def held(tmp_path: Path) -> HeldLane:
    """_lane-0 held for task A at main's tip, still mapped in the pool."""
    return copy_held_lane(tmp_path / 'repo', A_HELD_SCENE)


@pytest.fixture
def route_log(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    caplog.set_level(logging.INFO, logger='orchestrator.git_ops')
    return caplog


def _lane_task_id(lane: Path) -> str | None:
    return TaskArtifacts.read_lane_task_id(TaskArtifacts.meta_root_for(lane.parent, lane.name))


def _assert_branch_contains(repo: Path, branch: str, sha: str) -> None:
    assert git(repo, 'merge-base', sha, branch) == sha, f'{branch} lost commit {sha}'


def _backdate_record(git_ops: GitOps, lane: Path, *, days: int) -> datetime:
    """Rewrite *lane*'s durable record ``updated_at`` to *days* ago; return that stamp."""
    path = LaneLifecycle(git_ops.worktree_base).state_dir / f'{lane.name}.json'
    stamp = datetime.now(UTC) - timedelta(days=days)
    record = LaneRecord.from_json(path.read_text(encoding='utf-8'))
    path.write_text(replace(record, updated_at=stamp.isoformat()).to_json(), encoding='utf-8')
    return stamp


def _lane_as_held(held: HeldLane) -> None:
    """Leave the lane as the scene holds it: a plain in-memory REUSE."""


def _orphan_lane(held: HeldLane) -> None:
    """Lose the lane's worktree registration beyond repair: an orphan demote."""
    shutil.rmtree(lane_admin_dir(held.lane))


def _record_task_b_in_lane(held: HeldLane) -> None:
    """Make the lane root record task B: a records-another-task demote."""
    TaskArtifacts.for_task(held.lane, 'B').init('B', 'B title', 'd')


async def test_retitled_task_reuses_its_lane_with_commits_plan_and_wip(
    held: HeldLane, route_log: pytest.LogCaptureFixture,
):
    git_ops = holding(warm_pool_config(), held, 'A')
    lane = held.lane
    committed = commit(lane, 'work on task/A', {'committed.txt': 'committed work\n'})
    (lane / 'committed.txt').write_text('edited, uncommitted\n')
    (lane / 'untracked.txt').write_text('untracked work\n')
    artifacts = TaskArtifacts.for_task(lane, 'A')
    artifacts.init('A', 'Old title', 'd')
    artifacts.write_plan(make_plan(1, 2, 'A'))
    artifacts.ensure_lane_symlinks()
    scope_request = ScopeRequest('docs/notes.md', 'A needs it')
    artifacts.write_scope_request(scope_request)

    info = await git_ops.acquire_warm_lane('A', held.main_tip, expected_title='New title')

    assert isinstance(info, WorktreeInfo), f'a retitled task must resume its lane, got {info!r}'
    assert info.path == lane
    assert artifacts.read_scope_requests() == (scope_request,)
    _assert_branch_contains(held.repo, 'task/A', committed)
    assert (lane / 'committed.txt').read_text() == 'edited, uncommitted\n'
    assert (lane / 'untracked.txt').read_text() == 'untracked work\n'
    assert _lane_task_id(lane) == 'A'
    steps = [(s['id'], s['status']) for s in artifacts.read_plan()['steps']]
    assert steps == [('step-1', 'done'), ('step-2', 'pending')]
    assert 'route=reuse edge=' in route_log.text
    assert_map_matches_record(git_ops, 'A', info)


async def test_lane_recording_another_task_keeps_this_tasks_commits(
    held: HeldLane, route_log: pytest.LogCaptureFixture,
):
    git_ops = holding(warm_pool_config(), held, 'A')
    lane = held.lane
    committed = commit(lane, 'work on task/A', {'committed.txt': 'committed work\n'})
    TaskArtifacts.for_task(lane, 'B').init('B', 'B title', 'd')

    info = await git_ops.acquire_warm_lane('A', held.main_tip, expected_title='A title')

    assert isinstance(info, WorktreeInfo), f'task A must still get a lane, got {info!r}'
    _assert_branch_contains(held.repo, 'task/A', committed)
    assert _lane_task_id(lane) is None
    assert 'route=reset_in_place_reattach edge=' in route_log.text
    assert_map_matches_record(git_ops, 'A', info)


async def test_orphan_demoted_lane_keeps_map_entry(held: HeldLane):
    git_ops = holding(warm_pool_config(), held, 'A')
    committed = commit(held.lane, 'work on task/A', {'committed.txt': 'committed work\n'})
    shutil.rmtree(lane_admin_dir(held.lane))

    info = await git_ops.acquire_warm_lane('A', held.main_tip)

    assert isinstance(info, WorktreeInfo), f'an orphaned lane must be rebuilt, got {info!r}'
    assert info.path == held.lane
    _assert_branch_contains(held.repo, 'task/A', committed)
    assert git(info.path, 'rev-parse', '--abbrev-ref', 'HEAD') == 'task/A'
    assert_map_matches_record(git_ops, 'A', info)


async def test_orphan_demoted_lane_with_branch_at_main_reattaches_its_own_branch(held: HeldLane):
    git_ops = holding(warm_pool_config(), held, 'A')
    shutil.rmtree(lane_admin_dir(held.lane))

    info = await git_ops.acquire_warm_lane('A', held.main_tip)

    assert isinstance(info, WorktreeInfo), f'task/A at main must be reattached, got {info!r}'
    assert git(info.path, 'rev-parse', '--abbrev-ref', 'HEAD') == 'task/A'
    assert_map_matches_record(git_ops, 'A', info)


@pytest.mark.parametrize(
    'reach_route', [_lane_as_held, _orphan_lane, _record_task_b_in_lane],
    ids=['reuse', 'orphan-demoted', 'records-another-task'],
)
async def test_every_map_hit_restamps_the_gc_record_clock(
    held: HeldLane, reach_route: Callable[[HeldLane], None],
):
    git_ops = holding(warm_pool_config(), held, 'A')
    backdated = _backdate_record(git_ops, held.lane, days=30)
    reach_route(held)

    info = await git_ops.acquire_warm_lane('A', held.main_tip)

    assert isinstance(info, WorktreeInfo), f'task A must keep its lane, got {info!r}'
    record = LaneLifecycle(git_ops.worktree_base).read(info.path)
    assert record is not None
    assert datetime.fromisoformat(record.updated_at) > backdated + timedelta(days=29), (
        f'a map hit left the GC record clock at first assignment: {record}'
    )
