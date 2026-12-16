"""Lane git operations over a skip-worktree-flagged ``.mcp.json`` (task 14286).

Reify's ``scripts/setup-worktree-debug-port.sh`` patches each lane's
``.mcp.json`` with a per-lane port and flags it skip-worktree.  Once main
commits a change to that file, git refuses every rebase, checkout and reset
that would update it.  These tests drive the lane's public seams over real
repos and pin that a committed ``.mcp.json`` change no longer breaks them.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _review_merge_repo import commit_on_main
from _scene_git import commit, git
from _skip_worktree_scene import MCP_FILE, flag_patched, scene_run, skip_worktree_paths
from _workflow_helpers import _make_git_ops

from orchestrator.branch_stack import rebase_own_delta
from orchestrator.git_ops import GitOps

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


def _carries(worktree: Path, ancestor: str) -> bool:
    """Whether *worktree*'s HEAD contains *ancestor*."""
    return git(worktree, 'merge-base', 'HEAD', ancestor) == ancestor


def _own_subjects(worktree: Path) -> str:
    return git(worktree, 'log', '--format=%s', 'main..HEAD')


@pytest.mark.asyncio
class TestLaneRebaseOverAFlaggedFile:
    async def test_rebase_onto_a_main_that_changed_the_flagged_file(
        self, task_worktree: TaskWorktree,
    ) -> None:
        wt = task_worktree.worktree
        main_tip = commit_on_main(task_worktree.repo, {MCP_FILE: 'v2\n'}, 'mcp v2')

        assert await task_worktree.git_ops.rebase_onto_main(wt) is True

        assert _carries(wt, main_tip)
        assert _own_subjects(wt) == 'own work'
        assert (wt / MCP_FILE).read_text() == 'v2\n'
        assert MCP_FILE not in skip_worktree_paths(wt)

    async def test_rebase_that_leaves_the_flagged_file_keeps_the_lane_patch(
        self, task_worktree: TaskWorktree,
    ) -> None:
        wt = task_worktree.worktree
        main_tip = commit_on_main(task_worktree.repo, {'unrelated.txt': 'u\n'}, 'unrelated')

        assert await task_worktree.git_ops.rebase_onto_main(wt) is True

        assert _carries(wt, main_tip)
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
        assert _carries(wt, main_tip)
        assert _own_subjects(wt) == 'own work'
        assert (wt / MCP_FILE).read_text() == 'v2\n'
