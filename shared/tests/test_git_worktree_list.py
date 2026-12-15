"""``git worktree list --porcelain`` parsed into typed entries."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from shared.git_worktree_list import WorktreeEntry, parse_worktree_list

pytestmark = pytest.mark.whole_tree_guard

_HEAD = 'a' * 40


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(['git', *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


def test_nothing_listed_parses_to_no_entries() -> None:
    assert parse_worktree_list('') == ()


def test_each_block_is_one_entry_with_its_attributes() -> None:
    porcelain = (
        f'worktree /repo\nHEAD {_HEAD}\nbranch refs/heads/main\n\n'
        f'worktree /repo/.worktrees/with space\nHEAD {_HEAD}\ndetached\nlocked held by a lane\n\n'
        f'worktree /repo/.worktrees/gone\nHEAD {_HEAD}\nbranch refs/heads/task/7\n'
        'prunable gitdir file points to non-existent location\n'
    )

    assert parse_worktree_list(porcelain) == (
        WorktreeEntry(Path('/repo'), _HEAD, 'refs/heads/main', detached=False, bare=False, locked=False, prunable=False),
        WorktreeEntry(
            Path('/repo/.worktrees/with space'), _HEAD, None, detached=True, bare=False, locked=True, prunable=False,
        ),
        WorktreeEntry(
            Path('/repo/.worktrees/gone'), _HEAD, 'refs/heads/task/7',
            detached=False, bare=False, locked=False, prunable=True,
        ),
    )


def test_a_bare_repository_lists_no_head_or_branch() -> None:
    [entry] = parse_worktree_list('worktree /srv/repo.git\nbare\n')

    assert entry == WorktreeEntry(
        Path('/srv/repo.git'), None, None, detached=False, bare=True, locked=False, prunable=False,
    )


@pytest.mark.medium
def test_what_git_itself_prints_for_a_removed_worktree_parses_as_prunable(tmp_path: Path) -> None:
    repo = tmp_path / 'repo'
    repo.mkdir()
    _git(repo, 'init', '-q', '-b', 'main')
    _git(repo, '-c', 'user.email=t@t', '-c', 'user.name=t', 'commit', '-q', '--allow-empty', '-m', 'root')
    _git(repo, 'worktree', 'add', '-q', '-b', 'task/1', str(tmp_path / 'one'))
    shutil.rmtree(tmp_path / 'one')

    entries = parse_worktree_list(_git(repo, 'worktree', 'list', '--porcelain'))

    assert [(entry.branch, entry.prunable) for entry in entries] == [
        ('refs/heads/main', False),
        ('refs/heads/task/1', True),
    ]
