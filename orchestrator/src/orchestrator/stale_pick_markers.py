"""Clear the per-worktree pick markers a sandboxed git concluded but could not delete.

The measured rationale is in docs/shared-repo-git-maintenance.md, section
"Pseudo-refs a sandboxed git cannot delete".
"""

from __future__ import annotations

import logging
import os
import subprocess
from pathlib import Path

from orchestrator.rebase_recovery import resolve_git_dirs

logger = logging.getLogger(__name__)

STALE_PICK_MARKERS = ('CHERRY_PICK_HEAD', 'REVERT_HEAD')

_IN_PROGRESS_DIRS = ('rebase-merge', 'rebase-apply', 'sequencer')

_GIT_TIMEOUT_SECONDS = 10.0


def clear_stale_pick_markers(worktree: Path) -> tuple[str, ...]:
    """Delete *worktree*'s pick markers that have nothing left to conclude.

    A marker is stale when no rebase or sequencer state exists and the index
    matches HEAD.  Returns the names deleted, in :data:`STALE_PICK_MARKERS`
    order; never raises.
    """
    if not os.path.isdir(worktree):
        return ()
    dirs = resolve_git_dirs(worktree)
    if dirs is None:
        return ()
    git_dir = dirs[0]
    present = [name for name in STALE_PICK_MARKERS if os.path.lexists(git_dir / name)]
    if not present or not _nothing_left_to_conclude(worktree, git_dir):
        return ()
    cleared = tuple(name for name in present if _delete_marker(worktree, name))
    if cleared:
        logger.info(
            'Cleared stale pick markers %s in %s', ', '.join(cleared), worktree,
            extra={
                'event': 'stale_pick_markers_cleared',
                'worktree': str(worktree),
                'markers': list(cleared),
            },
        )
    return cleared


def _nothing_left_to_conclude(worktree: Path, git_dir: Path) -> bool:
    if any(os.path.lexists(git_dir / name) for name in _IN_PROGRESS_DIRS):
        return False
    index_vs_head = _git(worktree, 'diff-index', '--cached', '--quiet', 'HEAD', '--')
    if index_vs_head is None:
        return False
    if index_vs_head.returncode not in (0, 1):
        _warn_refused(worktree, 'could not compare its index with HEAD', index_vs_head)
    return index_vs_head.returncode == 0


def _delete_marker(worktree: Path, marker: str) -> bool:
    read = _git(worktree, 'rev-parse', '-q', '--verify', marker)
    if read is None or read.returncode != 0:
        return False
    oid = read.stdout.strip()
    deleted = _git(worktree, 'update-ref', '--no-deref', '-d', marker, oid)
    if deleted is None:
        return False
    if deleted.returncode != 0:
        _warn_refused(worktree, f'could not delete stale {marker}', deleted)
    return deleted.returncode == 0


def _warn_refused(worktree: Path, failure: str, proc: subprocess.CompletedProcess) -> None:
    logger.warning(
        'git in %s %s (rc=%d: %s); leaving its pick markers in place.',
        worktree, failure, proc.returncode, proc.stderr.strip(),
        extra={
            'event': 'stale_pick_markers_clear_refused',
            'worktree': str(worktree),
            'returncode': proc.returncode,
        },
    )


def _git(worktree: Path, *args: str) -> subprocess.CompletedProcess | None:
    try:
        return subprocess.run(
            ['git', *args], cwd=str(worktree), capture_output=True, text=True,
            check=False, timeout=_GIT_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        logger.warning(
            'git %s in %s failed (%s); leaving its pick markers in place.',
            ' '.join(args), worktree, exc,
        )
        return None
