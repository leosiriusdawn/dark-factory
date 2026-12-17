"""Lane git operations over a skip-worktree-flagged ``.mcp.json`` (task 14286).

Reify's ``scripts/setup-worktree-debug-port.sh`` patches each lane's
``.mcp.json`` with a per-lane port and flags it skip-worktree.  Once main
commits a change to that file, git refuses every rebase, checkout and reset
that would update it.  These tests drive the lane's public seams over real
repos and pin that a committed ``.mcp.json`` change no longer breaks them.
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path

import pytest
import pytest_asyncio
from _acquire_route_log import assert_route_logged
from _dispatch_base_scene import is_ancestor
from _git_fixtures import seed_repo
from _lane_test_helpers import acquire_lane, add_warm_lane_scripts, make_warm_lane_repo
from _review_merge_repo import commit_on_main
from _scene_git import commit, git
from _skip_worktree_scene import (
    MCP_FILE,
    PATCHING_DEBUG_PORT_STUB,
    flag_patched,
    scene_run,
    skip_worktree_paths,
)
from _workflow_helpers import _make_git_ops

from orchestrator.branch_stack import rebase_own_delta
from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps, WorktreeInfo
from orchestrator.lane_lifecycle import AcquireRoute
from orchestrator.rebase_recovery import operation_still_in_progress

pytestmark = pytest.mark.medium

PATCHED = 'v1+lane\n'


@dataclass(frozen=True)
class TaskWorktree:
    """Task worktree '1' off main (.mcp.json 'v1'), holding one commit of its
    own, with .mcp.json patched to PATCHED and flagged."""

    repo: Path
    git_ops: GitOps
    worktree: Path
    fork_point: str


@pytest_asyncio.fixture
async def task_worktree(tmp_path: Path) -> TaskWorktree:
    repo = seed_repo(tmp_path / 'repo')
    fork_point = commit_on_main(repo, {MCP_FILE: 'v1\n'}, 'add .mcp.json')
    git_ops = _make_git_ops(repo)
    worktree = (await git_ops.create_worktree('1')).path
    commit(worktree, 'own work', {'own.txt': 'own\n'})
    flag_patched(worktree, PATCHED)
    return TaskWorktree(repo, git_ops, worktree, fork_point)


def _own_subjects(worktree: Path) -> str:
    return git(worktree, 'log', '--format=%s', 'main..HEAD')


def _assert_rolled_back(worktree: Path, old_tip: str) -> None:
    """*worktree* is back on task/1 at *old_tip*, with no rebase left in progress."""
    assert git(worktree, 'symbolic-ref', '--short', 'HEAD') == 'task/1'
    assert git(worktree, 'rev-parse', 'HEAD') == old_tip
    assert not operation_still_in_progress(worktree)


@pytest.mark.asyncio
class TestLaneRebaseOverAFlaggedFile:
    async def test_rebase_onto_a_main_that_changed_the_flagged_file(
        self, task_worktree: TaskWorktree,
    ) -> None:
        wt = task_worktree.worktree
        main_tip = commit_on_main(task_worktree.repo, {MCP_FILE: 'v2\n'}, 'mcp v2')

        assert await task_worktree.git_ops.rebase_onto_main(wt) is True

        assert is_ancestor(wt, main_tip, 'HEAD')
        assert _own_subjects(wt) == 'own work'
        assert (wt / MCP_FILE).read_text() == 'v2\n'
        assert MCP_FILE not in skip_worktree_paths(wt)

    async def test_rebase_that_leaves_the_flagged_file_keeps_the_lane_patch(
        self, task_worktree: TaskWorktree,
    ) -> None:
        wt = task_worktree.worktree
        main_tip = commit_on_main(task_worktree.repo, {'unrelated.txt': 'u\n'}, 'unrelated')

        assert await task_worktree.git_ops.rebase_onto_main(wt) is True

        assert is_ancestor(wt, main_tip, 'HEAD')
        assert (wt / MCP_FILE).read_text() == PATCHED
        assert MCP_FILE in skip_worktree_paths(wt)

    async def test_own_delta_restack_onto_a_main_that_changed_the_flagged_file(
        self, task_worktree: TaskWorktree,
    ) -> None:
        wt = task_worktree.worktree
        main_tip = commit_on_main(task_worktree.repo, {MCP_FILE: 'v2\n'}, 'mcp v2')

        result = await rebase_own_delta(
            scene_run, wt, onto=main_tip, cut=task_worktree.fork_point,
        )

        assert result.ok, result.stderr
        assert is_ancestor(wt, main_tip, 'HEAD')
        assert _own_subjects(wt) == 'own work'
        assert (wt / MCP_FILE).read_text() == 'v2\n'

    async def test_rebase_past_an_abandoned_index_lock_onto_a_main_that_changed_the_flagged_file(
        self, task_worktree: TaskWorktree,
    ) -> None:
        """The preflight that sweeps an abandoned index.lock runs before the flag
        lift, which that lock would otherwise refuse."""
        wt = task_worktree.worktree
        lock = wt / git(wt, 'rev-parse', '--git-path', 'index.lock')
        lock.touch()
        os.utime(lock, (0, 0))
        main_tip = commit_on_main(task_worktree.repo, {MCP_FILE: 'v2\n'}, 'mcp v2')

        assert await task_worktree.git_ops.rebase_onto_main(wt) is True

        assert not lock.exists()
        assert is_ancestor(wt, main_tip, 'HEAD')
        assert (wt / MCP_FILE).read_text() == 'v2\n'
        assert MCP_FILE not in skip_worktree_paths(wt)

    async def test_a_conflicted_rebase_aborts_over_the_re_flagged_file(
        self, task_worktree: TaskWorktree,
    ) -> None:
        """The caller-owned ``rebase --abort`` needs no lift of its own: the
        stop left .mcp.json's blob unchanged, so it is re-flagged over the lane
        bytes, and git moves over a flagged path whose blob does not change."""
        wt = task_worktree.worktree
        old_tip = git(wt, 'rev-parse', 'HEAD')
        commit_on_main(task_worktree.repo, {'own.txt': 'main\n'}, 'conflicting own.txt')

        assert await task_worktree.git_ops.rebase_onto_main(wt) is False

        _assert_rolled_back(wt, old_tip)
        assert (wt / MCP_FILE).read_text() == PATCHED
        assert MCP_FILE in skip_worktree_paths(wt)

    async def test_a_conflicted_rebase_onto_a_main_that_changed_the_flagged_file_aborts(
        self, task_worktree: TaskWorktree,
    ) -> None:
        """The stop changed .mcp.json's blob, so it stays unflagged, and the
        abort restores the old tip's committed content."""
        wt = task_worktree.worktree
        old_tip = git(wt, 'rev-parse', 'HEAD')
        commit_on_main(
            task_worktree.repo, {MCP_FILE: 'v2\n', 'own.txt': 'main\n'},
            'mcp v2 and a conflicting own.txt',
        )

        assert await task_worktree.git_ops.rebase_onto_main(wt) is False

        _assert_rolled_back(wt, old_tip)
        assert (wt / MCP_FILE).read_text() == 'v1\n'
        assert MCP_FILE not in skip_worktree_paths(wt)


DEBUG_PORT_SCRIPT = 'scripts/setup-worktree-debug-port.sh'
LANE_PATCH = 'lane-port 39411\n'


@dataclass(frozen=True)
class WarmRepo:
    """A repo with warm-lane scripts, whose main (S0) carries .mcp.json 'v1'
    and a setup-worktree-debug-port.sh that patches and flags it, and a
    one-lane pooled GitOps over it."""

    repo: Path
    git_ops: GitOps
    s0: str


@pytest_asyncio.fixture
async def warm_repo(tmp_path: Path) -> WarmRepo:
    repo = make_warm_lane_repo(tmp_path)
    await add_warm_lane_scripts(repo)
    script = repo / DEBUG_PORT_SCRIPT
    script.write_text(PATCHING_DEBUG_PORT_STUB)
    script.chmod(0o755)
    s0 = commit_on_main(
        repo, {MCP_FILE: 'v1\n', DEBUG_PORT_SCRIPT: PATCHING_DEBUG_PORT_STUB},
        'patching debug-port stub',
    )
    config = GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False, warm_lane_pool=True,
    )
    return WarmRepo(repo, GitOps(config, repo, warm_lane_pool_size=1), s0)


def _assert_reprovisioned_over(lane: Path, committed: str) -> None:
    """The lane's .mcp.json is *committed* plus the stub's patch, and flagged."""
    assert (lane / MCP_FILE).read_text() == committed + LANE_PATCH
    assert MCP_FILE in skip_worktree_paths(lane)


@pytest.mark.asyncio
class TestWarmLaneAcquireAfterACommittedChange:
    async def test_recycle_resets_over_the_flagged_file_and_reprovisions(
        self, warm_repo: WarmRepo, caplog: pytest.LogCaptureFixture,
    ) -> None:
        git_ops = warm_repo.git_ops
        lane = await acquire_lane(git_ops, 'A', warm_repo.s0)
        _assert_reprovisioned_over(lane, 'v1\n')
        await git_ops.release_warm_lane(lane, 'A')
        s1 = commit_on_main(warm_repo.repo, {MCP_FILE: 'v2\n'}, 'mcp v2')

        with caplog.at_level(logging.INFO, logger='orchestrator.git_ops'):
            result = await git_ops.acquire_warm_lane('B', s1)

        assert isinstance(result, WorktreeInfo), f'acquire failed: {result!r}'
        assert result.path == lane
        assert_route_logged(caplog, AcquireRoute.RECYCLE)
        assert git(lane, 'rev-parse', 'HEAD') == s1
        assert git(lane, 'symbolic-ref', '--short', 'HEAD') == 'task/B'
        _assert_reprovisioned_over(lane, 'v2\n')

    async def test_reset_in_place_reattach_checks_out_over_the_flagged_file(
        self, warm_repo: WarmRepo, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        git_ops = warm_repo.git_ops
        repo = warm_repo.repo
        lane = await acquire_lane(git_ops, 'seed', warm_repo.s0)
        assert git_ops.warm_lane_pool is not None
        await git_ops.warm_lane_pool.release(lane)
        s1 = commit_on_main(repo, {MCP_FILE: 'v2\n'}, 'mcp v2')
        orphan = tmp_path / 'orphan_f'
        git(repo, 'worktree', 'add', '-b', 'task/F', str(orphan), s1)
        wip = commit(orphan, 'wip', {'wip.txt': 'wip\n'})
        git(repo, 'worktree', 'remove', '--force', str(orphan))

        with caplog.at_level(logging.INFO, logger='orchestrator.git_ops'):
            result = await git_ops.acquire_warm_lane('F', s1)

        assert isinstance(result, WorktreeInfo), f'acquire failed: {result!r}'
        assert result.path == lane
        assert_route_logged(caplog, AcquireRoute.RESET_IN_PLACE_REATTACH)
        assert git(lane, 'symbolic-ref', '--short', 'HEAD') == 'task/F'
        assert is_ancestor(lane, wip, 'HEAD')
        _assert_reprovisioned_over(lane, 'v2\n')


@pytest.mark.asyncio
class TestSameTaskResumeOverAForeignHead:
    async def test_resume_from_a_foreign_head_whose_flagged_file_differs(
        self, warm_repo: WarmRepo,
    ) -> None:
        git_ops = warm_repo.git_ops
        lane = await acquire_lane(git_ops, 'V', warm_repo.s0)
        # Stage c1.txt alone: _scene_git.commit's `git add -A` would also
        # commit the lane's seeded target/seeded.bin.
        (lane / 'c1.txt').write_text('c1\n')
        git(lane, 'add', '--', 'c1.txt')
        git(lane, 'commit', '-m', 'c1')
        s1 = commit_on_main(warm_repo.repo, {MCP_FILE: 'v2\n'}, 'mcp v2')
        # An earlier occupant left the lane detached on main, patched and flagged.
        git(lane, 'update-index', '--no-skip-worktree', '--', MCP_FILE)
        git(lane, 'checkout', '--', MCP_FILE)
        git(lane, 'checkout', '--detach', 'main')
        flag_patched(lane, 'v2\nlane-port 1\n')

        result = await git_ops.acquire_warm_lane('V', s1)

        assert isinstance(result, WorktreeInfo), f'acquire failed: {result!r}'
        assert result.path == lane
        assert git(lane, 'symbolic-ref', '--short', 'HEAD') == 'task/V'
        assert git(warm_repo.repo, 'show', 'task/V:c1.txt') == 'c1'
        assert is_ancestor(lane, s1, 'HEAD')
        _assert_reprovisioned_over(lane, 'v2\n')
