"""The contract of _git_runner_fakes.py::ScriptedGitRunner, driven only by calling it."""

from __future__ import annotations

from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _git_runner_fakes import (
    GitCall,
    ScriptedGitRunner,
    failed_add_leaving_its_target,
    run_for_real,
)
from _git_runner_fakes import git_runner as git_runner
from _git_runner_fakes import gitless_runner as gitless_runner
from shared.git_async import GitResult

from orchestrator.git_run import WorktreeMissing, run_in_worktree_triple

HEAD_SHA_LENGTH = 40


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.mark.asyncio
@pytest.mark.medium
class TestUnscriptedCalls:
    async def test_reaches_real_git_and_is_recorded(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        result = await git_runner(['git', 'rev-parse', 'HEAD'], repo)

        assert result.ok
        assert len(result.stdout) == HEAD_SHA_LENGTH
        assert git_runner.calls == [GitCall(('git', 'rev-parse', 'HEAD'), repo)]

    async def test_stdin_reaches_real_git_and_is_recorded(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        argv = ['git', 'hash-object', '--stdin']

        fed = await git_runner(argv, repo, input_text='x')

        assert fed.ok
        assert fed != await git_runner(argv, repo, input_text='y')
        assert [call.input_text for call in git_runner.calls] == ['x', 'y']


@pytest.mark.asyncio
@pytest.mark.medium
class TestFail:
    async def test_defaults_to_a_fatal_exit_and_leaves_other_subcommands_real(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'rev-parse')

        failed = await git_runner(['git', 'rev-parse', 'HEAD'], repo)
        real = await git_runner(['git', 'status', '--porcelain'], repo)

        assert failed.returncode == 128
        assert failed.stdout == ''
        assert failed.stderr.startswith('fatal:')
        assert real == GitResult(0, '', '')

    async def test_the_whole_result_can_be_chosen(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'rev-parse', returncode=1, stdout='out', stderr='err')

        assert await git_runner(['git', 'rev-parse', 'HEAD'], repo) == GitResult(1, 'out', 'err')


@pytest.mark.asyncio
@pytest.mark.medium
class TestMatching:
    async def test_a_pattern_is_one_glob_per_leading_argv_token(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'update-ref', 'refs/dark-factory/stack-base/*', stderr='scripted')

        inside = await git_runner(
            ['git', 'update-ref', 'refs/dark-factory/stack-base/task/x', 'HEAD'], repo)
        sibling = await git_runner(
            ['git', 'update-ref', 'refs/dark-factory/stack-base-edges/x', 'HEAD'], repo)

        assert inside.stderr == 'scripted'
        assert sibling.ok

    async def test_a_glob_never_spans_two_tokens(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'rev-parse*HEAD')

        assert (await git_runner(['git', 'rev-parse', 'HEAD'], repo)).ok

    async def test_a_pattern_longer_than_the_argv_does_not_match(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'status', '*')

        assert (await git_runner(['git', 'status'], repo)).ok

    async def test_leading_config_options_are_skipped_but_recorded(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'rebase', '--abort', stderr='scripted')
        argv = ['git', '-c', 'rerere.enabled=false', '-c', 'a.b=c', 'rebase', '--abort']

        result = await git_runner(argv, repo)

        assert result.stderr == 'scripted'
        assert git_runner.matching('git', 'rebase') == [GitCall(tuple(argv), repo)]

    async def test_a_command_other_than_git_keeps_its_own_options(
        self, tmp_path: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('sh', '-c', 'exit *', returncode=7)

        assert (await git_runner(['sh', '-c', 'exit 3'], tmp_path)).returncode == 7

    async def test_matching_returns_only_the_matching_calls_in_order(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        await git_runner(['git', 'rev-parse', 'HEAD'], repo)
        await git_runner(['git', 'status'], repo)
        await git_runner(['git', 'rev-parse', 'main'], repo)

        assert [call.argv[-1] for call in git_runner.matching('git', 'rev-parse')] == ['HEAD', 'main']
        assert git_runner.matching('git', 'rev-parse', 'm*') == [
            GitCall(('git', 'rev-parse', 'main'), repo),
        ]


@pytest.mark.asyncio
@pytest.mark.medium
class TestWhenARuleApplies:
    async def test_after_and_times_bound_the_scripted_calls(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'rev-parse', after=1, times=1)

        results = [await git_runner(['git', 'rev-parse', 'HEAD'], repo) for _ in range(3)]

        assert [result.ok for result in results] == [True, False, True]

    async def test_rules_for_one_pattern_answer_in_the_order_added(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'rev-parse', stderr='first', times=1)
        git_runner.fail('git', 'rev-parse', stderr='second', times=1)

        results = [await git_runner(['git', 'rev-parse', 'HEAD'], repo) for _ in range(3)]

        assert [result.stderr for result in results] == ['first', 'second', '']

    async def test_cwd_restricts_a_rule_to_one_directory(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        elsewhere = repo / 'sub'
        elsewhere.mkdir()
        git_runner.fail('git', 'rev-parse', cwd=elsewhere)

        assert (await git_runner(['git', 'rev-parse', 'HEAD'], repo)).ok
        assert not (await git_runner(['git', 'rev-parse', 'HEAD'], elsewhere)).ok

    async def test_disarm_drops_every_rule_and_keeps_the_calls(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'rev-parse')
        git_runner.fail('git', 'status')
        await git_runner(['git', 'rev-parse', 'HEAD'], repo)

        git_runner.disarm()

        assert (await git_runner(['git', 'rev-parse', 'HEAD'], repo)).ok
        assert (await git_runner(['git', 'status'], repo)).ok
        assert len(git_runner.calls) == 3


@pytest.mark.asyncio
@pytest.mark.medium
class TestReplies:
    async def test_a_result_is_returned(self, repo: Path, git_runner: ScriptedGitRunner) -> None:
        answer = GitResult(0, 'abc', '')
        git_runner.answer('git', 'rev-parse', reply=answer)

        assert await git_runner(['git', 'rev-parse', 'HEAD'], repo) == answer

    async def test_an_exception_is_raised(self, repo: Path, git_runner: ScriptedGitRunner) -> None:
        git_runner.answer('git', 'rev-parse', reply=OSError(24, 'Too many open files'))

        with pytest.raises(OSError, match='Too many open files'):
            await git_runner(['git', 'rev-parse', 'HEAD'], repo)

        assert len(git_runner.calls) == 1

    async def test_an_async_callable_is_given_the_call_and_answers_it(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        seen: list[GitCall] = []

        async def _race(call: GitCall) -> GitResult:
            seen.append(call)
            real = await run_for_real(call)
            return GitResult(real.returncode, f'raced {real.stdout}', real.stderr)

        git_runner.answer('git', 'hash-object', reply=_race)

        result = await git_runner(['git', 'hash-object', '--stdin'], repo, input_text='x')

        assert seen == [GitCall(('git', 'hash-object', '--stdin'), repo, 'x')]
        assert result.ok
        assert len(result.stdout) == len('raced ') + HEAD_SHA_LENGTH


@pytest.mark.asyncio
@pytest.mark.medium
class TestTriple:
    async def test_unpacks_real_and_scripted_results(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'rev-parse', returncode=1, stdout='out', stderr='err')

        assert await git_runner.triple(['git', 'rev-parse', 'HEAD'], cwd=repo) == (1, 'out', 'err')
        assert await git_runner.triple(['git', 'status', '--porcelain'], cwd=repo) == (0, '', '')

    async def test_a_vanished_cwd_raises_before_the_runner_is_called(
        self, tmp_path: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        with pytest.raises(WorktreeMissing):
            await git_runner.triple(['git', 'status'], cwd=tmp_path / 'gone')

        assert git_runner.calls == []

    async def test_the_runner_serves_run_in_worktree_triple(
        self, repo: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        git_runner.fail('git', 'rev-parse', stderr='scripted')

        _, _, err = await run_in_worktree_triple(
            ['git', 'rev-parse', 'HEAD'], repo, runner=git_runner)

        assert err == 'scripted'


@pytest.mark.asyncio
class TestGitlessRunner:
    async def test_an_unscripted_command_succeeds_silently(
        self, tmp_path: Path, gitless_runner: ScriptedGitRunner,
    ) -> None:
        assert await gitless_runner(['no-such-binary', 'arg'], tmp_path) == GitResult(0, '', '')

    @pytest.mark.parametrize('options', [(), ('--detach',)])
    async def test_a_worktree_add_creates_its_target(
        self, tmp_path: Path, gitless_runner: ScriptedGitRunner, options: tuple[str, ...],
    ) -> None:
        target = tmp_path / 'worktrees' / 'x'

        result = await gitless_runner(
            ['git', 'worktree', 'add', *options, str(target), 'main'], tmp_path)

        assert result.ok
        assert target.is_dir()

    async def test_a_scripted_failure_still_wins(
        self, tmp_path: Path, gitless_runner: ScriptedGitRunner,
    ) -> None:
        gitless_runner.fail('git', 'worktree', 'add', times=1)
        target = tmp_path / 'x'

        failed = await gitless_runner(['git', 'worktree', 'add', str(target), 'main'], tmp_path)

        assert not failed.ok
        assert not target.exists()

    async def test_a_failed_add_can_leave_its_target_behind(
        self, tmp_path: Path, gitless_runner: ScriptedGitRunner,
    ) -> None:
        failure = GitResult(128, '', 'fatal: lock contention')
        gitless_runner.answer(
            'git', 'worktree', 'add', reply=failed_add_leaving_its_target(failure))
        target = tmp_path / 'worktrees' / 'x'

        result = await gitless_runner(['git', 'worktree', 'add', str(target), 'main'], tmp_path)

        assert result == failure
        assert target.is_dir()
