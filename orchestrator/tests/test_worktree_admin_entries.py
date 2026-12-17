"""Real-git tests for dropping a vanished worktree's own admin entry.

The subject is ``orchestrator/src/orchestrator/worktree_admin_entries.py::deregister_vanished_worktree``.
"""
from __future__ import annotations

import shutil
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _scene_git import git
from _worktree_registrations import lane_admin_dir, registered_worktree_paths

from orchestrator.worktree_admin_entries import deregister_vanished_worktree

pytestmark = pytest.mark.medium


def _registered_tree(tmp_path: Path) -> tuple[Path, Path, Path]:
    """A repo with one real linked worktree under ``.worktrees``; returns ``(repo, tree, admin_entry)``."""
    repo = seed_repo(tmp_path / 'repo')
    tree = repo / '.worktrees' / '_culpritscan-x'
    tree.parent.mkdir()
    git(repo, 'worktree', 'add', '--detach', str(tree), 'HEAD')
    return repo, tree, lane_admin_dir(tree)


def test_the_entry_of_a_vanished_tree_is_removed(tmp_path: Path) -> None:
    repo, tree, admin = _registered_tree(tmp_path)
    shutil.rmtree(tree)

    assert deregister_vanished_worktree(repo / '.git', tree, 'test') is True
    assert not admin.exists()
    assert str(tree.resolve()) not in registered_worktree_paths(repo)


def test_the_entry_of_a_tree_that_still_exists_is_kept(tmp_path: Path) -> None:
    repo, tree, admin = _registered_tree(tmp_path)

    assert deregister_vanished_worktree(repo / '.git', tree, 'test') is False
    assert admin.is_dir()
    assert str(tree.resolve()) in registered_worktree_paths(repo)


def test_an_entry_that_names_another_tree_is_kept(tmp_path: Path) -> None:
    repo, tree, admin = _registered_tree(tmp_path)
    (admin / 'gitdir').write_text(f'{tmp_path / "elsewhere" / ".git"}\n', encoding='utf-8')
    shutil.rmtree(tree)

    assert deregister_vanished_worktree(repo / '.git', tree, 'test') is False
    assert admin.is_dir()


def test_a_tree_with_no_entry_is_nothing_to_remove(tmp_path: Path) -> None:
    repo = seed_repo(tmp_path / 'repo')
    never_registered = repo / '.worktrees' / '_culpritscan-never'

    assert deregister_vanished_worktree(repo / '.git', never_registered, 'test') is False


def test_an_entry_that_cannot_be_removed_is_reported_not_raised(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    repo, tree, admin = _registered_tree(tmp_path)
    moved_aside = tmp_path / 'moved-aside-entry'
    admin.rename(moved_aside)
    admin.symlink_to(moved_aside, target_is_directory=True)
    shutil.rmtree(tree)

    assert deregister_vanished_worktree(repo / '.git', tree, 'test') is False
    assert (moved_aside / 'gitdir').is_file()
    assert 'could not remove admin entry' in caplog.text
