"""Detect a dead finalize head the merge lane still reports as live, and alarm.

A finalize-head candidate is a phantom when three signals hold together:
nothing finalize could wait on is still running, its verify is older than the
no-progress budget, and every worktree it advertises is gone from disk and
from git's worktree registry.  The incident record is the blast-radius bullet
of ``plans/two-layer-merge-queue-prd.md`` §5.3.
"""

from __future__ import annotations

import logging
from pathlib import Path

logger = logging.getLogger('orchestrator.merge_lane')


def worktree_gone(path: Path, *, git_dir: Path) -> bool:
    """True iff *path* is absent from disk AND unregistered with git.

    Reads ``<git_dir>/worktrees/*/gitdir``, which is what ``git worktree list``
    reads, so no subprocess runs.  An OSError other than a concurrently pruned
    entry propagates rather than reading as 'absent'.
    """
    if path.exists():
        return False
    return not _registered_with_git(path, git_dir)


def _registered_with_git(path: Path, git_dir: Path) -> bool:
    try:
        entries = list((git_dir / 'worktrees').iterdir())
    except FileNotFoundError:
        return False
    expected = (path / '.git').resolve()
    for entry in entries:
        try:
            text = (entry / 'gitdir').read_text()
        except (FileNotFoundError, NotADirectoryError):
            continue
        if Path(text.strip()).resolve() == expected:
            return True
    return False
