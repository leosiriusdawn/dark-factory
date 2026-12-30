"""Builds real git checkouts under a test's tmp dir: a main checkout and its linked worktrees.

For tests of code that tells a main checkout from a linked worktree, which only
a real ``git worktree add`` can exercise. The main checkout is committed once,
empty, with signing off and a fixed identity, so a worktree can branch from it
on any host. It is a testing module, so it is never re-exported from
``shared/__init__.py`` and no src module imports it.
"""

from __future__ import annotations

import subprocess
from pathlib import Path


def git(cwd: Path, *args: str) -> str:
    """Stdout of ``git -C cwd args``; raises CalledProcessError on a non-zero exit."""
    return subprocess.run(
        ['git', '-C', str(cwd), *args], check=True, capture_output=True, text=True
    ).stdout


def git_main_repo(main: Path) -> Path:
    """Initialise *main* as a main checkout on branch ``main`` with one empty commit."""
    subprocess.run(['git', 'init', '-q', '-b', 'main', str(main)], check=True, capture_output=True)
    git(main, 'config', 'user.email', 'git-checkout-test@example.com')
    git(main, 'config', 'user.name', 'Git Checkout Test')
    git(main, 'config', 'commit.gpgsign', 'false')
    git(main, 'commit', '-q', '--allow-empty', '--no-verify', '-m', 'seed')
    return main


def add_linked_worktree(main: Path, worktree: Path, branch: str) -> Path:
    """Add *worktree* to *main* as a linked worktree on a new *branch*."""
    git(main, 'worktree', 'add', '-q', str(worktree), '-b', branch)
    return worktree
