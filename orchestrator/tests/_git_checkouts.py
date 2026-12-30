"""Git checkouts built from nothing: a loud one-command runner, and a main checkout with one linked lane.

The runner exists to build a checkout, starting with a ``git init`` in a directory
that is not yet a repository, which ``orchestrator/tests/_scene_git.py::git``
refuses by design. Work inside a repository that already exists, and any read of
git's output, goes through that guarded runner.

Every task runs in a linked worktree that ``git worktree remove`` deletes, so a
record a lane files must land in its MAIN checkout. The plan-tools and
verdict-tools suites both pin that resolution against the checkout built here.
"""
from __future__ import annotations

import subprocess
from pathlib import Path


def git(*args: str, cwd: Path) -> None:
    """Run one git command in *cwd*, failing loudly."""
    subprocess.run(
        ['git', *args], cwd=str(cwd), check=True, capture_output=True, text=True,
    )


def main_checkout_with_lane(root: Path) -> tuple[Path, Path]:
    """``(checkout, lane)``: a committed repo under *root* and one linked worktree of it.

    The checkout's own repo config carries the commit identity, which its linked
    lane shares, so a commit in either tree needs no git configuration from
    outside the repository.
    """
    checkout = root / 'repo'
    checkout.mkdir()
    git('init', cwd=checkout)
    git('config', 'user.email', 't@t', cwd=checkout)
    git('config', 'user.name', 't', cwd=checkout)
    git('commit', '--allow-empty', '-m', 'root', cwd=checkout)
    lane = root / 'lane'
    git('worktree', 'add', str(lane), '-b', 'task/1', cwd=checkout)
    return checkout, lane
