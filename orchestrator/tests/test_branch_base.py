"""``own_work_base``: the base whose ``...HEAD`` range is the branch's own work;
``commits_above``: how many commits sit above a base.

Every test runs against real git repositories under ``tmp_path``: the
answer is git's, so a fake would only test the fake.
"""
from __future__ import annotations

import logging
from pathlib import Path

import pytest
from _merged_in_branch import MergedInBranch, branch_with_main_merged_in, git

from orchestrator.branch_base import commits_above, own_work_base

pytestmark = pytest.mark.medium


def _files_since(checkout: Path, base: str) -> list[str]:
    return git(checkout, 'diff', '--name-only', f'{base}...HEAD').splitlines()


def _branch_forked_in_parallel(merged: MergedInBranch, tmp_path: Path) -> Path:
    """A second task branch from the creation sha, with main advanced past it and never merged in."""
    worktree = tmp_path / 'parallel'
    git(merged.repo, 'worktree', 'add', '-q', '-b', 'task/51', str(worktree), merged.creation_sha)
    (worktree / 'a.py').write_text('a = 3\n')
    git(worktree, 'commit', '-q', '-am', 'parallel task work')
    return worktree


@pytest.mark.asyncio
class TestOwnWorkBase:
    async def test_main_merged_in_bases_on_the_merged_main_tip(self, tmp_path: Path):
        merged = branch_with_main_merged_in(tmp_path)

        base = await own_work_base(merged.worktree, 'main', merged.creation_sha)

        assert base == merged.main_tip
        fork_point = git(merged.worktree, 'merge-base', 'HEAD', 'main')
        own_work = git(merged.worktree, 'diff', '--name-only', fork_point, 'HEAD').splitlines()
        assert _files_since(merged.worktree, base) == own_work == ['a.py']
        assert 'm1.py' in _files_since(merged.worktree, merged.creation_sha)

    async def test_main_advanced_in_parallel_bases_on_the_creation_sha(self, tmp_path: Path):
        merged = branch_with_main_merged_in(tmp_path)
        worktree = _branch_forked_in_parallel(merged, tmp_path)

        base = await own_work_base(worktree, 'main', None)

        assert base == merged.creation_sha
        assert _files_since(worktree, base) == ['a.py']

    async def test_main_already_containing_head_keeps_the_stored_base(self, tmp_path: Path):
        merged = branch_with_main_merged_in(tmp_path)
        git(merged.repo, 'merge', '-q', '--no-ff', '--no-edit', 'task/50')
        assert git(merged.worktree, 'merge-base', 'HEAD', 'main') == git(
            merged.worktree, 'rev-parse', 'HEAD',
        )

        base = await own_work_base(merged.worktree, 'main', merged.creation_sha)

        assert base == merged.creation_sha
        assert _files_since(merged.worktree, base)

    async def test_an_unresolvable_main_falls_back_to_the_stored_base(self, tmp_path: Path):
        merged = branch_with_main_merged_in(tmp_path)

        base = await own_work_base(merged.worktree, 'no-such-branch', merged.creation_sha)

        assert base == merged.creation_sha

    async def test_an_unresolvable_main_without_a_stored_base_is_the_main_name(
        self, tmp_path: Path,
    ):
        merged = branch_with_main_merged_in(tmp_path)

        assert await own_work_base(merged.worktree, 'no-such-branch', None) == 'no-such-branch'

    async def test_an_unresolvable_main_is_logged_with_the_fallback_it_chose(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        merged = branch_with_main_merged_in(tmp_path)

        with caplog.at_level(logging.WARNING, logger='orchestrator.branch_base'):
            base = await own_work_base(merged.worktree, 'no-such-branch', merged.creation_sha)

        [warning] = [r for r in caplog.records if r.name == 'orchestrator.branch_base']
        assert warning.levelno == logging.WARNING
        for named in (str(merged.worktree), 'no-such-branch', base):
            assert named in warning.getMessage()

    async def test_main_already_containing_head_falls_back_silently(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        merged = branch_with_main_merged_in(tmp_path)
        git(merged.repo, 'merge', '-q', '--no-ff', '--no-edit', 'task/50')

        with caplog.at_level(logging.WARNING, logger='orchestrator.branch_base'):
            await own_work_base(merged.worktree, 'main', merged.creation_sha)

        assert not [r for r in caplog.records if r.name == 'orchestrator.branch_base']


def _commit_n(checkout: Path, n: int) -> None:
    for i in range(n):
        (checkout / f'grown_{i}.py').write_text(f'g = {i}\n')
        git(checkout, 'add', f'grown_{i}.py')
        git(checkout, 'commit', '-q', '-m', f'grow {i}')


@pytest.mark.asyncio
class TestCommitsAbove:
    async def test_counts_the_commits_above_the_base(self, tmp_path: Path):
        merged = branch_with_main_merged_in(tmp_path)
        base = git(merged.worktree, 'rev-parse', 'HEAD')
        _commit_n(merged.worktree, 4)

        assert await commits_above(merged.worktree, base) == 4

    async def test_head_at_the_base_is_zero(self, tmp_path: Path):
        merged = branch_with_main_merged_in(tmp_path)

        assert await commits_above(merged.worktree, git(merged.worktree, 'rev-parse', 'HEAD')) == 0

    async def test_from_the_own_work_base_main_merged_in_is_not_counted(self, tmp_path: Path):
        merged = branch_with_main_merged_in(tmp_path)

        base = await own_work_base(merged.worktree, 'main', merged.creation_sha)

        # The branch's one own commit plus the merge commit; main's commit is below the base.
        assert await commits_above(merged.worktree, base) == 2
        assert await commits_above(merged.worktree, merged.creation_sha) == 3

    async def test_an_unresolvable_base_is_none_and_logged(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        merged = branch_with_main_merged_in(tmp_path)

        with caplog.at_level(logging.WARNING, logger='orchestrator.branch_base'):
            count = await commits_above(merged.worktree, 'no-such-ref')

        assert count is None
        [warning] = [r for r in caplog.records if r.name == 'orchestrator.branch_base']
        assert warning.levelno == logging.WARNING
        assert 'no-such-ref' in warning.getMessage()
        assert 'fatal:' in warning.getMessage()
