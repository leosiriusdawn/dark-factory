"""Lifting a worktree's skip-worktree flags around a tree-moving git operation (task 14286).

A lane's ``.mcp.json`` is patched per lane and flagged skip-worktree.  When the
target of a checkout, reset, rebase or merge changes that file's committed
content, git refuses the operation.  These tests drive
``orchestrator/src/orchestrator/skip_worktree.py`` over a real scratch repo.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest
from _dispatch_base_scene import is_ancestor
from _git_fixtures import seed_repo
from _scene_git import commit, git
from _skip_worktree_scene import MCP_FILE, flag_patched, scene_run, skip_worktree_paths

from orchestrator.ref_ledger import GitRunner
from orchestrator.skip_worktree import (
    clear_skip_worktree,
    reflag_unchanged,
    skip_worktree_cleared,
)

pytestmark = pytest.mark.medium

PATCHED = 'v1+lane\n'


@dataclass(frozen=True)
class Scene:
    """main is C1 (.mcp.json v1) -> C2 (.mcp.json v2) -> C3 (other.txt only).
    task/1 is C1 plus T1 (f.txt), checked out in *repo*; 'other' is at C2."""

    repo: Path
    c1: str
    c2: str
    c3: str
    t1: str


@pytest.fixture
def scene(tmp_path: Path) -> Scene:
    repo = seed_repo(tmp_path / 'repo')
    c1 = commit(repo, 'C1', {MCP_FILE: 'v1\n', 'f.txt': 'f0\n'})
    c2 = commit(repo, 'C2', {MCP_FILE: 'v2\n'})
    c3 = commit(repo, 'C3', {'other.txt': 'o\n'})
    git(repo, 'branch', 'other', c2)
    git(repo, 'checkout', '-q', '-b', 'task/1', c1)
    t1 = commit(repo, 'T1', {'f.txt': 'f1\n'})
    flag_patched(repo, PATCHED)
    return Scene(repo=repo, c1=c1, c2=c2, c3=c3, t1=t1)


def _head(repo: Path) -> str:
    return git(repo, 'rev-parse', 'HEAD')


def _refusing(*refused: str) -> GitRunner:
    """``scene_run``, except that a git argv holding any word of *refused* exits 128."""

    async def run(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
        if any(word in cmd for word in refused):
            return 128, '', 'fatal: Unable to create index.lock: File exists'
        return await scene_run(cmd, cwd=cwd)

    return run


def _status(repo: Path) -> str:
    return git(repo, 'status', '--porcelain')


@dataclass(frozen=True)
class LaneOperation:
    """A tree-moving git command; '{c2}' in *args* is replaced with C2's sha."""

    args: tuple[str, ...]
    lands_on_c2: bool  # False: HEAD must instead contain main's tip


_MOVES_MCP = {
    'checkout-B': LaneOperation(('checkout', '-f', '-B', 'task/2', '{c2}'), lands_on_c2=True),
    'checkout-branch': LaneOperation(('checkout', '-f', 'other'), lands_on_c2=True),
    'reset-hard': LaneOperation(('reset', '--hard', '{c2}'), lands_on_c2=True),
    'rebase': LaneOperation(('rebase', 'main'), lands_on_c2=False),
    'merge': LaneOperation(('merge', '--no-edit', 'main'), lands_on_c2=False),
}


@pytest.mark.asyncio
class TestSkipWorktreeCleared:
    @pytest.mark.parametrize('operation', list(_MOVES_MCP.values()), ids=list(_MOVES_MCP))
    async def test_an_operation_that_changes_the_flagged_file_succeeds_and_leaves_it_committed(
        self, scene: Scene, operation: LaneOperation, caplog: pytest.LogCaptureFixture,
    ) -> None:
        args = [arg.replace('{c2}', scene.c2) for arg in operation.args]
        async with skip_worktree_cleared(scene_run, scene.repo):
            rc, _, err = await scene_run(['git', *args], cwd=scene.repo)
        assert rc == 0, f'git {" ".join(args)} failed: {err}'
        if operation.lands_on_c2:
            assert _head(scene.repo) == scene.c2
        else:
            assert is_ancestor(scene.repo, scene.c3, 'HEAD')
        assert (scene.repo / MCP_FILE).read_text() == 'v2\n'
        assert MCP_FILE not in skip_worktree_paths(scene.repo)
        assert f'Left {MCP_FILE} unflagged in {scene.repo}' in caplog.text

    @pytest.mark.parametrize(
        'args',
        [('checkout', '-f', '-B', 'task/3', '{t1}'), ('reset', '--hard', 'HEAD')],
        ids=['checkout-B-same-blob', 'reset-hard-head'],
    )
    async def test_an_operation_that_keeps_the_committed_blob_restores_the_patch_and_flag(
        self, scene: Scene, args: tuple[str, ...],
    ) -> None:
        cmd = ['git', *(arg.replace('{t1}', scene.t1) for arg in args)]
        async with skip_worktree_cleared(scene_run, scene.repo) as cleared:
            assert [p.path for p in cleared.paths] == [MCP_FILE]
            rc, _, err = await scene_run(cmd, cwd=scene.repo)
            assert rc == 0, err
        assert (scene.repo / MCP_FILE).read_text() == PATCHED
        assert MCP_FILE in skip_worktree_paths(scene.repo)

    async def test_a_flagged_path_absent_from_the_worktree_is_left_alone(
        self, scene: Scene,
    ) -> None:
        (scene.repo / MCP_FILE).unlink()
        async with skip_worktree_cleared(scene_run, scene.repo) as cleared:
            assert cleared.paths == ()
        assert MCP_FILE in skip_worktree_paths(scene.repo)
        assert not (scene.repo / MCP_FILE).exists()

    async def test_nothing_flagged_clears_nothing_and_leaves_the_worktree_untouched(
        self, tmp_path: Path,
    ) -> None:
        repo = seed_repo(tmp_path / 'repo')
        commit(repo, 'C1', {MCP_FILE: 'v1\n'})
        before = _head(repo)
        async with skip_worktree_cleared(scene_run, repo) as cleared:
            assert cleared.paths == ()
        assert _head(repo) == before
        assert _status(repo) == ''
        assert (repo / MCP_FILE).read_text() == 'v1\n'


@pytest.mark.asyncio
class TestClearSkipWorktree:
    async def test_the_bare_clear_unflags_and_restores_committed_content(
        self, scene: Scene,
    ) -> None:
        cleared = await clear_skip_worktree(scene_run, scene.repo)
        assert [p.path for p in cleared.paths] == [MCP_FILE]
        assert cleared.worktree == scene.repo
        assert MCP_FILE not in skip_worktree_paths(scene.repo)
        assert (scene.repo / MCP_FILE).read_text() == 'v1\n'

    async def test_a_failed_listing_clears_nothing_and_runs_nothing_else(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        calls: list[list[str]] = []

        async def failing(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
            calls.append(cmd)
            return 128, '', 'fatal: index file corrupt'

        cleared = await clear_skip_worktree(failing, tmp_path)
        assert cleared.paths == ()
        assert calls == [['git', 'ls-files', '-v', '-z']]
        assert 'index file corrupt' in caplog.text

    async def test_a_failed_flag_change_clears_nothing(
        self, scene: Scene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        cleared = await clear_skip_worktree(_refusing('update-index'), scene.repo)
        assert cleared.paths == ()
        assert MCP_FILE in skip_worktree_paths(scene.repo)
        assert 'index.lock' in caplog.text

    async def test_a_failed_restore_re_flags_the_lane_bytes_and_clears_nothing(
        self, scene: Scene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        cleared = await clear_skip_worktree(_refusing('checkout'), scene.repo)
        assert cleared.paths == ()
        assert MCP_FILE in skip_worktree_paths(scene.repo)
        assert (scene.repo / MCP_FILE).read_text() == PATCHED
        assert _status(scene.repo) == ''
        assert 'index.lock' in caplog.text

    async def test_a_failed_restore_and_re_flag_report_the_path_so_the_exit_retries(
        self, scene: Scene,
    ) -> None:
        cleared = await clear_skip_worktree(
            _refusing('checkout', '--skip-worktree'), scene.repo,
        )
        assert [p.path for p in cleared.paths] == [MCP_FILE]
        assert await reflag_unchanged(scene_run, cleared) == (MCP_FILE,)
        assert MCP_FILE in skip_worktree_paths(scene.repo)
        assert (scene.repo / MCP_FILE).read_text() == PATCHED
        assert _status(scene.repo) == ''


@pytest.mark.asyncio
class TestReflagUnchanged:
    async def test_a_runner_that_raises_is_logged_not_raised(
        self, scene: Scene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        cleared = await clear_skip_worktree(scene_run, scene.repo)

        async def vanished(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
            raise FileNotFoundError(cwd)

        assert await reflag_unchanged(vanished, cleared) == ()
        assert 'Could not re-flag' in caplog.text

    async def test_a_refused_re_flag_leaves_the_committed_content_not_the_lane_bytes(
        self, scene: Scene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        cleared = await clear_skip_worktree(scene_run, scene.repo)

        assert await reflag_unchanged(_refusing('--skip-worktree'), cleared) == ()

        assert MCP_FILE not in skip_worktree_paths(scene.repo)
        assert (scene.repo / MCP_FILE).read_text() == 'v1\n'
        assert _status(scene.repo) == ''
        assert 'index.lock' in caplog.text
