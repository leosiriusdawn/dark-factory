"""``GitOps.head_carries_changes_of``: does a worktree's HEAD carry every change of a recorded tip, by patch content."""

import logging
import subprocess
from pathlib import Path

import pytest
from _git_fixtures import seed_repo

from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(['git', *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def _commit_file(cwd: Path, name: str, text: str, message: str) -> str:
    (cwd / name).write_text(text)
    _git(cwd, 'add', name)
    _git(cwd, 'commit', '-q', '-m', message)
    return _git(cwd, 'rev-parse', 'HEAD')


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def git_ops(repo: Path) -> GitOps:
    return GitOps(GitConfig(main_branch='main', push_after_advance=False), repo)


async def _task_worktree(git_ops: GitOps, task_id: str = '101') -> tuple[Path, str]:
    info = await git_ops.create_worktree(task_id)
    tip = _commit_file(info.path, f'task_{task_id}.py', f'work = {task_id}\n', f'task {task_id}: work')
    return info.path, tip


async def test_the_tip_itself_is_carried(git_ops: GitOps) -> None:
    worktree, tip = await _task_worktree(git_ops)

    assert await git_ops.head_carries_changes_of(worktree, tip) is True


async def test_a_tip_with_a_commit_added_on_top_is_carried(git_ops: GitOps) -> None:
    worktree, tip = await _task_worktree(git_ops)
    _commit_file(worktree, 'more.py', 'more = 1\n', 'task 101: more work')

    assert await git_ops.head_carries_changes_of(worktree, tip) is True


async def test_a_tip_rebased_onto_a_main_that_took_a_disjoint_commit_is_carried(
    git_ops: GitOps, repo: Path,
) -> None:
    worktree, tip = await _task_worktree(git_ops)
    _commit_file(repo, 'landed.py', 'landed = 1\n', 'another task landed')
    _git(worktree, 'rebase', '-q', 'main')

    assert _git(worktree, 'rev-parse', 'HEAD') != tip
    assert not await git_ops.is_ancestor(tip, _git(worktree, 'rev-parse', 'HEAD'))
    assert await git_ops.head_carries_changes_of(worktree, tip) is True


async def test_a_tip_carrying_a_merge_from_main_that_was_rebased_is_carried(
    git_ops: GitOps, repo: Path,
) -> None:
    worktree, _first = await _task_worktree(git_ops)
    _commit_file(repo, 'landed.py', 'landed = 1\n', 'another task landed')
    _git(worktree, 'merge', '-q', '--no-ff', '--no-edit', 'main')
    tip = _git(worktree, 'rev-parse', 'HEAD')
    _commit_file(repo, 'landed_later.py', 'later = 1\n', 'a third task landed')
    _git(worktree, 'rebase', '-q', 'main')

    assert await git_ops.head_carries_changes_of(worktree, tip) is True


async def test_a_branch_reset_to_main_does_not_carry_the_tip(git_ops: GitOps, repo: Path) -> None:
    worktree, tip = await _task_worktree(git_ops)
    _commit_file(repo, 'landed.py', 'landed = 1\n', 'another task landed')
    _git(worktree, 'reset', '-q', '--hard', 'main')

    assert await git_ops.head_carries_changes_of(worktree, tip) is False


async def test_a_head_carrying_another_branchs_work_does_not_carry_the_tip(git_ops: GitOps) -> None:
    _worktree, tip = await _task_worktree(git_ops, '101')
    other, _other_tip = await _task_worktree(git_ops, '102')

    assert await git_ops.head_carries_changes_of(other, tip) is False


async def test_an_unknown_tip_answers_false_and_warns(
    git_ops: GitOps, caplog: pytest.LogCaptureFixture,
) -> None:
    worktree, _tip = await _task_worktree(git_ops)
    unknown = 'f' * 40

    with caplog.at_level(logging.WARNING, logger='orchestrator.git_ops'):
        assert await git_ops.head_carries_changes_of(worktree, unknown) is False

    [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert unknown in warning.getMessage()
    assert str(worktree) in warning.getMessage()


async def test_a_missing_worktree_answers_false(git_ops: GitOps, tmp_path: Path) -> None:
    _worktree, tip = await _task_worktree(git_ops)

    assert await git_ops.head_carries_changes_of(tmp_path / 'gone', tip) is False
