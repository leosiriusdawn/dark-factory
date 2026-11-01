"""Tests for orchestrator.merge_lane.finalize_head_liveness (task 3235).

The module detects a finalize head that the merge lane still reports as live
although nothing behind it is: its pending verify/gate task is dead, every
worktree it advertises is gone from disk and from git's registry, and its
verify is older than the no-progress budget.  Every case here goes through
the module's public functions; the registry arm runs against real git.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from orchestrator.merge_lane.finalize_head_liveness import worktree_gone

# ---------------------------------------------------------------------------
# Fixtures + helpers (per-file duplication convention — see
# test_merge_queue_request_liveness.py)
# ---------------------------------------------------------------------------


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=repo, check=True, capture_output=True, text=True,
    ).stdout


def _setup_repo(repo: Path) -> None:
    """Initialise a git repository with a single commit on main."""
    _git(repo, 'init', '-b', 'main')
    _git(repo, 'config', 'user.email', 'test@test.com')
    _git(repo, 'config', 'user.name', 'Test')
    (repo / 'README.md').write_text('# Test\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-m', 'Initial commit')


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    repo = tmp_path / 'repo'
    repo.mkdir()
    _setup_repo(repo)
    return repo


def _listed_worktrees(repo: Path) -> set[Path]:
    """Every worktree path ``git worktree list --porcelain`` names."""
    return {
        Path(line.removeprefix('worktree ')).resolve()
        for line in _git(repo, 'worktree', 'list', '--porcelain').splitlines()
        if line.startswith('worktree ')
    }


def _add_worktree(repo: Path, name: str, branch: str) -> Path:
    path = repo / '.worktrees' / name
    _git(repo, 'worktree', 'add', str(path), '-b', branch)
    return path


# ---------------------------------------------------------------------------
# Signal (a): worktree_gone
# ---------------------------------------------------------------------------


class TestWorktreeGone:
    def test_registered_worktree_on_disk_is_not_gone(self, git_repo: Path) -> None:
        path = _add_worktree(git_repo, '_merge-aaaa1111', 'x')

        assert worktree_gone(path, git_dir=git_repo / '.git') is False

    def test_removed_from_disk_but_still_registered_is_not_gone(
        self, git_repo: Path,
    ) -> None:
        path = _add_worktree(git_repo, '_merge-aaaa1111', 'x')
        shutil.rmtree(path)

        assert path.resolve() in _listed_worktrees(git_repo)
        assert worktree_gone(path, git_dir=git_repo / '.git') is False

    def test_removed_and_pruned_is_gone(self, git_repo: Path) -> None:
        path = _add_worktree(git_repo, '_merge-aaaa1111', 'x')
        shutil.rmtree(path)
        _git(git_repo, 'worktree', 'prune')

        assert path.resolve() not in _listed_worktrees(git_repo)
        assert worktree_gone(path, git_dir=git_repo / '.git') is True

    def test_never_created_without_any_registry_is_gone(self, git_repo: Path) -> None:
        path = git_repo / '.worktrees' / '_merge-never000'

        assert not (git_repo / '.git' / 'worktrees').exists()
        assert worktree_gone(path, git_dir=git_repo / '.git') is True

    def test_unrelated_registration_does_not_count(self, git_repo: Path) -> None:
        _add_worktree(git_repo, '_merge-other222', 'y')
        path = git_repo / '.worktrees' / '_merge-never000'

        assert worktree_gone(path, git_dir=git_repo / '.git') is True

