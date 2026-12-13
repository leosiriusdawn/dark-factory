"""Whether a commit's tree holds the home switch, the guard that masks a session's home (A7.20)."""

from __future__ import annotations

from pathlib import Path

import pytest
from _git_checkouts import git
from _git_fixtures import seed_repo
from _stage1_report_fixtures import commit_home_switch_guard

from orchestrator.verify_cache.stage1.home_switch import HOME_SWITCH_GUARD, holds_home_switch
from orchestrator.verify_cache.tree_objects import TreeReadError

pytestmark = pytest.mark.medium


@pytest.fixture
def repo(tmp_path: Path) -> tuple[Path, str, str]:
    """A repository of two commits, the second adding the home switch's guard; with both shas."""
    repo = seed_repo(tmp_path / 'repo')
    first = git('rev-parse', 'HEAD', cwd=repo)
    return repo, first, commit_home_switch_guard(repo)


@pytest.mark.asyncio
async def test_a_commit_without_the_guard_does_not_hold_the_switch(repo: tuple[Path, str, str]) -> None:
    path, first, _ = repo
    assert not await holds_home_switch(path, first)


@pytest.mark.asyncio
async def test_a_commit_with_the_guard_holds_the_switch(repo: tuple[Path, str, str]) -> None:
    path, _, second = repo
    assert await holds_home_switch(path, second)


@pytest.mark.asyncio
async def test_the_answer_is_read_from_the_commit_not_the_working_copy(repo: tuple[Path, str, str]) -> None:
    path, _, second = repo
    (path / HOME_SWITCH_GUARD).unlink()
    assert await holds_home_switch(path, second)


@pytest.mark.asyncio
async def test_an_unknown_sha_is_a_tree_read_error(repo: tuple[Path, str, str]) -> None:
    path, _, _ = repo
    with pytest.raises(TreeReadError):
        await holds_home_switch(path, 'f' * 40)
