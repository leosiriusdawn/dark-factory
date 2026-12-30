"""``merge_lane/stale_candidate.py::overtaken_candidate`` on real git (task 3962).

A candidate merges its branch's tip as the merge commit's second parent. When
the branch has since gained content that tip lacks, a red verdict on the
candidate says nothing about the branch as it is now: task 3618's red was
blamed on a branch a steward had fixed six minutes into the verify. The
classifier names that case, and stays silent for every other one, so a red it
cannot account for stands as before.
"""
from __future__ import annotations

import logging
import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _git_runner_fakes import ScriptedGitRunner
from _git_runner_fakes import git_runner as git_runner
from _orch_helpers import git_env_with_ceiling

from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.outcome_facts import StaleCandidate
from orchestrator.merge_lane.stale_candidate import overtaken_candidate

pytestmark = pytest.mark.medium

TASK_ID = 'stale-1'
BRANCH = f'task/{TASK_ID}'
OTHER_ID = 'stale-other'


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=cwd, env=git_env_with_ceiling(cwd),
        check=True, capture_output=True, text=True,
    ).stdout.strip()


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

    async def land_another_task(self) -> str:
        """Land a second task on main with a ``--no-ff`` merge; main's new tip."""
        other = (await self.git_ops.create_worktree(OTHER_ID)).path
        (other / 'other-task.txt').write_text('other task\n')
        assert await self.git_ops.commit(other, 'Another task') is not None
        _git(self.repo, 'merge', '--no-ff', '-m', 'Land another task', f'task/{OTHER_ID}')
        return _git(self.repo, 'rev-parse', 'main')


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

        assert stale is not None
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

        assert not await scene.git_ops.is_ancestor(scene.merged_tip, live)
        assert not await scene.git_ops.is_ancestor(live, scene.merged_tip)
        assert await scene.overtaken() is None

    @pytest.mark.asyncio
    async def test_a_rewrite_with_new_content_is_stale(self, scene: _Scene):
        _git(scene.worktree, 'reset', '--hard', 'main')
        live = await scene.commit('other.txt', 'other\n', 'Something else')
        assert not await scene.git_ops.is_ancestor(scene.merged_tip, live)

        assert await scene.overtaken() == StaleCandidate(
            verified_tip=scene.merged_tip, live_tip=live,
        )

    @pytest.mark.asyncio
    async def test_a_commit_with_no_second_parent_is_not_stale(
        self, scene: _Scene, caplog: pytest.LogCaptureFixture,
    ):
        await scene.commit('fix.txt', 'fix\n', 'Fix the bug')
        caplog.set_level(logging.DEBUG, logger=_LOGGER)

        assert await scene.overtaken(_git(scene.repo, 'rev-parse', 'main')) is None
        # A solo or rebased re-verify head is linear: routine, not a failure.
        assert not _warnings(caplog)

    @pytest.mark.asyncio
    async def test_a_merge_main_already_holds_is_no_candidate(
        self, scene: _Scene, caplog: pytest.LogCaptureFixture,
    ):
        # A rebase whose every commit is upstream leaves HEAD on main's own
        # merge of another branch: its second parent is not this branch's tip.
        main_merge = await scene.land_another_task()
        caplog.set_level(logging.DEBUG, logger=_LOGGER)

        assert await scene.overtaken(main_merge) is None
        assert not _warnings(caplog)

    @pytest.mark.asyncio
    async def test_a_rebase_onto_a_newer_main_is_not_stale(self, scene: _Scene):
        await scene.land_another_task()
        _git(scene.worktree, 'rebase', 'main')

        assert scene.live_tip() != scene.merged_tip
        assert await scene.overtaken() is None

    @pytest.mark.asyncio
    async def test_merging_a_newer_main_in_is_not_stale(self, scene: _Scene):
        await scene.land_another_task()
        _git(scene.worktree, 'merge', '--no-ff', '-m', 'Merge main in', 'main')

        assert await scene.git_ops.is_ancestor(scene.merged_tip, scene.live_tip())
        assert await scene.overtaken() is None

    @pytest.mark.asyncio
    async def test_a_new_commit_after_a_rebase_onto_a_newer_main_is_stale(self, scene: _Scene):
        await scene.land_another_task()
        _git(scene.worktree, 'rebase', 'main')
        live = await scene.commit('fix.txt', 'fix\n', 'Fix the bug')

        assert await scene.overtaken() == StaleCandidate(
            verified_tip=scene.merged_tip, live_tip=live,
        )

    @pytest.mark.asyncio
    async def test_a_deleted_branch_is_not_stale(self, scene: _Scene):
        _git(scene.repo, 'worktree', 'remove', '--force', str(scene.worktree))
        _git(scene.repo, 'branch', '-D', BRANCH)

        assert subprocess.run(
            ['git', 'rev-parse', '--verify', f'refs/heads/{BRANCH}'],
            cwd=scene.repo, env=git_env_with_ceiling(scene.repo), capture_output=True,
        ).returncode != 0
        assert await scene.overtaken() is None


_LOGGER = 'orchestrator.merge_lane.stale_candidate'


def _warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record for record in caplog.records
        if record.name == _LOGGER and record.levelno >= logging.WARNING
    ]


def _red_stands_logged(caplog: pytest.LogCaptureFixture) -> bool:
    return any(
        record.levelno == logging.WARNING and BRANCH in record.getMessage()
        for record in caplog.records
        if record.name == _LOGGER
    )


class TestAGitErrorClaimsNoStaleness:
    """A git read that cannot answer never makes a candidate stale.

    The reads are ``merge_lane/git_read.py``'s, which runs git on its own
    runner, not on the scene's GitOps. So ``lane_reads`` puts the scripted
    runner there, and a fault never touches the scene's own commits.
    """

    @pytest.fixture
    def lane_reads(
        self, git_runner: ScriptedGitRunner, monkeypatch: pytest.MonkeyPatch,
    ) -> ScriptedGitRunner:
        monkeypatch.setattr(
            'orchestrator.merge_lane.git_read.run_in_worktree_triple', git_runner.triple,
        )
        return git_runner

    @pytest.mark.defect('review:3962:6b304ac160e5')
    @pytest.mark.asyncio
    async def test_a_reset_branch_with_unreadable_ancestry_and_commit_list_is_not_stale(
        self, scene: _Scene, lane_reads: ScriptedGitRunner, caplog: pytest.LogCaptureFixture,
    ):
        _git(scene.worktree, 'reset', '--hard', 'main')
        lane_reads.fail('git', 'merge-base')
        lane_reads.fail('git', 'rev-list')
        caplog.set_level(logging.WARNING, logger=_LOGGER)

        assert await scene.overtaken() is None
        assert _red_stands_logged(caplog)

    @pytest.mark.defect('review:3962:6b304ac160e5')
    @pytest.mark.asyncio
    async def test_a_patch_equal_rewrite_with_an_unreadable_commit_list_is_not_stale(
        self, scene: _Scene, lane_reads: ScriptedGitRunner, caplog: pytest.LogCaptureFixture,
    ):
        _git(scene.worktree, 'reset', '--hard', 'main')
        await scene.commit('feature.txt', 'feature\n', 'Add feature, rewritten')
        lane_reads.fail('git', 'rev-list')
        caplog.set_level(logging.WARNING, logger=_LOGGER)

        assert await scene.overtaken() is None
        assert _red_stands_logged(caplog)

    @pytest.mark.defect('review:3962:6b304ac160e5')
    @pytest.mark.asyncio
    async def test_a_new_commit_with_unreadable_ancestry_claims_nothing(
        self, scene: _Scene, lane_reads: ScriptedGitRunner, caplog: pytest.LogCaptureFixture,
    ):
        await scene.commit('fix.txt', 'fix\n', 'Fix the bug')
        lane_reads.fail('git', 'merge-base')
        caplog.set_level(logging.WARNING, logger=_LOGGER)

        assert await scene.overtaken() is None
        assert _red_stands_logged(caplog)

    @pytest.mark.asyncio
    async def test_a_new_commit_with_an_unreadable_commit_list_claims_nothing(
        self, scene: _Scene, lane_reads: ScriptedGitRunner, caplog: pytest.LogCaptureFixture,
    ):
        await scene.commit('fix.txt', 'fix\n', 'Fix the bug')
        lane_reads.fail('git', 'rev-list')
        caplog.set_level(logging.WARNING, logger=_LOGGER)

        assert await scene.overtaken() is None
        assert _red_stands_logged(caplog)
