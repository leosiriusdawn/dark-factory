"""Committed git repos for the task-8400 tests-only selection tests: built from a path-to-text map, re-committed after edits."""

from __future__ import annotations

import subprocess
from pathlib import Path

from _git_fixtures import RepoSeed, build_repo
from _orch_helpers import git_env_with_ceiling
from df_pytest_isolation import git_redirect_env


def init_repo(root: Path, files: dict[str, str]) -> Path:
    """Make *root* a git repo on ``main`` whose one commit holds exactly *files*."""
    return build_repo(root, RepoSeed(files=tuple(files.items()), message='initial commit'))


def commit_all(root: Path) -> None:
    """Commit every change in *root*'s working copy, untracked files included."""
    _git(root, 'add', '-A')
    _git(root, 'commit', '-q', '-m', 'change')


def _git(root: Path, *args: str) -> None:
    env = git_env_with_ceiling(root)
    for key in git_redirect_env(env):
        del env[key]
    subprocess.run(['git', *args], cwd=root, env=env, check=True, capture_output=True, text=True)
