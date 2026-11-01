"""Detect a dead finalize head the merge lane still reports as live, and alarm.

A finalize-head candidate is a phantom when three signals hold together:
nothing finalize could wait on is still running, its verify is older than the
no-progress budget, and every worktree it advertises is gone from disk and
from git's worktree registry.  The incident record is the blast-radius bullet
of ``plans/two-layer-merge-queue-prd.md`` §5.3.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path

from orchestrator.merge_lane.types import InflightEntry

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


@dataclass(frozen=True)
class PhantomHeadEvidence:
    """The structured fact set (INV-2) carried to the log, the escalation and the event."""

    request_id: str
    task_id: str
    branch: str
    host: str | None
    phase: str
    worktrees: tuple[str, ...]
    verify_started_at: float
    verify_age_secs: float
    budget_secs: float
    result_resolved: bool
    measured_at: float


def assess_finalize_head(
    entry: InflightEntry,
    *,
    now: float,
    budget_secs: float,
    git_dir: Path,
    phase: str,
) -> PhantomHeadEvidence | None:
    """Evidence that *entry* is a phantom finalize head, else None.

    Signals are evaluated cheapest first: (b) nothing finalize waits on is
    running, (c) the verify is past *budget_secs*, (a) every advertised
    worktree is gone.
    """
    if (task := entry.pending_task) is not None and not task.done():
        return None
    started_at = entry.started_at
    if started_at is None or now - started_at < budget_secs:
        return None
    advertised = _advertised_worktrees(entry)
    if not all(worktree_gone(path, git_dir=git_dir) for path in advertised):
        return None
    request = entry.item.request
    return PhantomHeadEvidence(
        request_id=request.request_id,
        task_id=request.task_id,
        branch=request.branch.bare_id,
        host=entry.lease.name if entry.lease is not None else None,
        phase=phase,
        worktrees=tuple(str(path) for path in advertised),
        verify_started_at=started_at,
        verify_age_secs=now - started_at,
        budget_secs=budget_secs,
        result_resolved=request.result.done(),
        measured_at=now,
    )


def _advertised_worktrees(entry: InflightEntry) -> tuple[Path, ...]:
    """The entry's merge worktree, then its verify lane — where the finalize
    CAS and a gate re-verify run on the local warm path
    (``merge_lane/types.py::VerifyWorktreeHandle``)."""
    lane = entry.verify_wt.merge_wt if entry.verify_wt is not None else None
    candidates = (entry.merge_wt, lane if lane != entry.merge_wt else None)
    return tuple(path for path in candidates if path is not None)
