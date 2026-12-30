"""GitOps's runner port: every process GitOps starts goes through the ``runner`` it was built with."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _git_runner_fakes import ScriptedGitRunner
from _git_runner_fakes import git_runner as git_runner
from _review_merge_repo import commit_off_main

from orchestrator import git_ops as git_ops_module
from orchestrator.branch_stack import StackRecordState
from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps
from orchestrator.git_run import GitQueryError, WorktreeMissing


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def git_ops(repo: Path, git_runner: ScriptedGitRunner) -> GitOps:
    return GitOps(GitConfig(push_after_advance=False), repo, runner=git_runner)


@pytest.mark.asyncio
@pytest.mark.medium
class TestEveryGitOpsProcessGoesThroughTheRunner:
    async def test_create_worktree_absorbs_one_injected_add_failure(
        self, git_ops: GitOps, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'worktree', 'add', stderr='lock contention', times=1)

        info = await git_ops.create_worktree('x')

        assert (info.path / 'README.md').is_file()
        assert await git_ops.resolve_branch_sha('task/x') == info.base_commit
        assert len(git_runner.matching('git', 'worktree', 'add')) == 2

    async def test_a_read_runs_in_the_project_root(
        self, repo: Path, git_ops: GitOps, git_runner: ScriptedGitRunner,
    ) -> None:
        await git_ops.get_main_sha()

        [call] = git_runner.calls
        assert (call.argv, call.cwd) == (('git', 'rev-parse', 'main'), repo)

    async def test_a_collaborator_that_takes_a_runner_gets_the_same_one(
        self, git_ops: GitOps, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'for-each-ref')

        read = await git_ops.stack_base_read('task/x')

        assert read.state is StackRecordState.UNREADABLE

    async def test_the_main_gate_command_goes_through_it_too(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_ops = GitOps(
            GitConfig(push_after_advance=False, main_gate_mark_command='echo mark'),
            repo, runner=git_runner,
        )
        sha = commit_off_main(repo, 'main', {'x.txt': 'x\n'}, 'add x')

        outcome = await git_ops.advance_main(sha)

        assert outcome.result == 'advanced'
        assert [call.cwd for call in git_runner.matching('sh', '-c', 'echo mark')] == [repo]

    async def test_the_conflict_marker_gate_reads_through_it(
        self, repo: Path, git_ops: GitOps, git_runner: ScriptedGitRunner,
    ) -> None:
        sha = commit_off_main(repo, 'main', {'x.txt': 'x\n'}, 'add x')

        outcome = await git_ops.advance_main(sha)

        assert outcome.result == 'advanced'
        assert git_runner.matching('git', 'grep')


@pytest.mark.asyncio
class TestWhatTheAdaptersAddToTheRunner:
    @pytest.mark.medium
    async def test_a_failed_query_names_its_command_exit_and_stderr(
        self, git_ops: GitOps, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'cat-file', returncode=128, stderr='fatal: broken object store')

        with pytest.raises(GitQueryError) as failed:
            await git_ops.commits_named(['abc123'])

        assert str(failed.value) == (
            'git cat-file --batch-check=%(objectname) exited 128: fatal: broken object store'
        )

    async def test_a_vanished_project_root_raises_before_the_runner_is_called(
        self, tmp_path: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_ops = GitOps(GitConfig(), tmp_path / 'gone', runner=git_runner)

        with pytest.raises(WorktreeMissing):
            await git_ops.get_main_sha()

        assert git_runner.calls == []


class TestGitOpsHoldsNoSecondSpawnPrimitive:
    """Source-level guard against a REGROWN duplicate of the spawn primitive.

    A source scan rather than a behavioural assertion because the failure mode
    is additive: a future edit that reintroduces a second
    ``create_subprocess_exec`` into git_ops would leave every behavioural test
    of the runner green while the two copies silently drift apart.

    AST-based, not a substring scan: prose may legitimately NAME
    ``asyncio.create_subprocess_exec``, and it should not be collateral
    damage of a guard aimed at calls.
    """

    def test_git_ops_makes_no_direct_create_subprocess_exec_call(self) -> None:
        source = Path(git_ops_module.__file__).read_text()
        tree = ast.parse(source)

        offenders = [
            node.lineno
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == 'create_subprocess_exec'
        ]

        assert offenders == [], (
            f'git_ops calls create_subprocess_exec directly at line(s) {offenders}; '
            'it must delegate its spawn to shared.git_async instead of keeping a '
            'second copy of the primitive (INV-5 no-lockstep-duplication)'
        )
