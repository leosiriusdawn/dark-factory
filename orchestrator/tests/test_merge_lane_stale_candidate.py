"""``merge_lane/stale_candidate.py::overtaken_candidate`` on real git (task 3962).

A candidate merges its branch's tip as the merge commit's second parent. When
the branch has since gained content that tip lacks, a red verdict on the
candidate says nothing about the branch as it is now: task 3618's red was
blamed on a branch a steward had fixed six minutes into the verify. The
classifier names that case, and stays silent for every other one, so a red it
cannot account for stands as before.
"""
from __future__ import annotations

import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _orch_helpers import git_env_with_ceiling

from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.outcome_facts import StaleCandidate
from orchestrator.merge_lane.stale_candidate import overtaken_candidate

pytestmark = pytest.mark.medium

TASK_ID = 'stale-1'
BRANCH = f'task/{TASK_ID}'


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=cwd, env=git_env_with_ceiling(cwd),
        check=True, capture_output=True, text=True,
    ).stdout.strip()


def _is_ancestor(repo: Path, ancestor: str, descendant: str) -> bool:
    return subprocess.run(
        ['git', 'merge-base', '--is-ancestor', ancestor, descendant],
        cwd=repo, env=git_env_with_ceiling(repo), capture_output=True,
    ).returncode == 0


@dataclass(frozen=True)
class _Scene:
    git_ops: GitOps
    repo: Path
    worktree: Path
    merge_sha: str
    merged_tip: str

    def live_tip(self) -> str:
        return _git(self.repo, 'rev-parse', BRANCH)

    async def commit(self, name: str, text: str, message: str) -> str:
        (self.worktree / name).write_text(text)
        sha = await self.git_ops.commit(self.worktree, message)
        assert sha is not None
        return self.live_tip()

    async def overtaken(self, merge_sha: str | None = None) -> StaleCandidate | None:
        return await overtaken_candidate(
            self.git_ops, merge_sha=merge_sha or self.merge_sha, branch=BRANCH,
        )


@pytest_asyncio.fixture
async def scene(tmp_path: Path) -> _Scene:
    """task/<TASK_ID> with one commit, merged into a fresh merge worktree."""
    repo = seed_repo(tmp_path / 'repo')
    git_ops = GitOps(
        GitConfig(
            main_branch='main', branch_prefix='task/', remote='origin',
            worktree_dir='.worktrees', push_after_advance=False,
        ),
        repo,
    )
    worktree = (await git_ops.create_worktree(TASK_ID)).path
    (worktree / 'feature.txt').write_text('feature\n')
    assert await git_ops.commit(worktree, 'Add feature') is not None
    merged = await git_ops.merge_to_main(worktree, BRANCH)
    assert merged.success and merged.merge_commit is not None, merged
    return _Scene(git_ops, repo, worktree, merged.merge_commit, _git(repo, 'rev-parse', BRANCH))


class TestOvertakenCandidate:
    @pytest.mark.asyncio
    async def test_an_unmoved_branch_is_not_stale(self, scene: _Scene):
        assert await scene.overtaken() is None

    @pytest.mark.asyncio
    async def test_a_new_commit_on_the_branch_makes_the_candidate_stale(self, scene: _Scene):
        live = await scene.commit('fix.txt', 'fix\n', 'Fix the bug')

        stale = await scene.overtaken()

        assert stale == StaleCandidate(verified_tip=scene.merged_tip, live_tip=live)
        assert stale.verified_tip == _git(scene.repo, 'rev-parse', f'{scene.merge_sha}^2')
        assert stale.live_tip == _git(scene.repo, 'rev-parse', BRANCH)

    @pytest.mark.asyncio
    async def test_a_branch_reset_behind_the_merged_tip_is_not_stale(self, scene: _Scene):
        _git(scene.worktree, 'reset', '--hard', 'main')

        assert scene.live_tip() != scene.merged_tip
        assert await scene.overtaken() is None

    @pytest.mark.asyncio
    async def test_a_patch_equal_rewrite_is_not_stale(self, scene: _Scene):
        _git(scene.worktree, 'reset', '--hard', 'main')
        live = await scene.commit('feature.txt', 'feature\n', 'Add feature, rewritten')

        assert not _is_ancestor(scene.repo, scene.merged_tip, live)
        assert not _is_ancestor(scene.repo, live, scene.merged_tip)
        assert await scene.overtaken() is None

    @pytest.mark.asyncio
    async def test_a_rewrite_with_new_content_is_stale(self, scene: _Scene):
        _git(scene.worktree, 'reset', '--hard', 'main')
        live = await scene.commit('other.txt', 'other\n', 'Something else')
        assert not _is_ancestor(scene.repo, scene.merged_tip, live)

        assert await scene.overtaken() == StaleCandidate(
            verified_tip=scene.merged_tip, live_tip=live,
        )

    @pytest.mark.asyncio
    async def test_a_commit_with_no_second_parent_is_not_stale(self, scene: _Scene):
        await scene.commit('fix.txt', 'fix\n', 'Fix the bug')

        assert await scene.overtaken(_git(scene.repo, 'rev-parse', 'main')) is None

    @pytest.mark.asyncio
    async def test_a_deleted_branch_is_not_stale(self, scene: _Scene):
        _git(scene.repo, 'worktree', 'remove', '--force', str(scene.worktree))
        _git(scene.repo, 'branch', '-D', BRANCH)

        assert subprocess.run(
            ['git', 'rev-parse', '--verify', f'refs/heads/{BRANCH}'],
            cwd=scene.repo, env=git_env_with_ceiling(scene.repo), capture_output=True,
        ).returncode != 0
        assert await scene.overtaken() is None
