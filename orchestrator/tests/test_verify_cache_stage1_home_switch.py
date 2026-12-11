"""Whether a commit's tree holds the home switch, the guard that masks a session's home (A7.20)."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from orchestrator.verify_cache.stage1.home_switch import HOME_SWITCH_GUARD, holds_home_switch
from orchestrator.verify_cache.tree_objects import TreeReadError

pytestmark = pytest.mark.medium


def _git(repo: Path, *args: str) -> str:
    done = subprocess.run(
        ['git', '-c', 'user.email=t@t', '-c', 'user.name=t', *args],
        cwd=repo, check=True, capture_output=True, text=True,
    )
    return done.stdout.strip()


@pytest.fixture
def repo(tmp_path: Path) -> tuple[Path, str, str]:
    """A repository of two commits, the second adding the home switch's guard; with both shas."""
    repo = tmp_path / 'repo'
    repo.mkdir()
    _git(repo, 'init')
    (repo / 'README').write_text('readme\n')
    _git(repo, 'add', 'README')
    _git(repo, 'commit', '-m', 'first')
    first = _git(repo, 'rev-parse', 'HEAD')
    guard = repo / HOME_SWITCH_GUARD
    guard.parent.mkdir(parents=True)
    guard.write_text('def test_masked():\n    pass\n')
    _git(repo, 'add', HOME_SWITCH_GUARD)
    _git(repo, 'commit', '-m', 'second')
    return repo, first, _git(repo, 'rev-parse', 'HEAD')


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


def test_the_guard_is_the_one_a7_20_names() -> None:
    assert HOME_SWITCH_GUARD == 'tests/repo_guards/test_session_home_is_masked.py'
