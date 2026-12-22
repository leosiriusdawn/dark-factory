"""Whether a verified candidate's branch has moved past the tip the candidate merged."""

from __future__ import annotations

import logging

from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.git_read import (
    git_read,
    is_ancestor_or_raise,
    resolve_commit_or_none_in,
)
from orchestrator.merge_lane.outcome_facts import StaleCandidate

logger = logging.getLogger(__name__)


async def overtaken_candidate(
    git_ops: GitOps, *, merge_sha: str, branch: str,
) -> StaleCandidate | None:
    """The candidate *merge_sha*'s tips when *branch* now carries task content its merged tip lacks.

    The merged tip is ``merge_sha^2``, the commit ``merge_to_main``'s
    ``--no-ff`` merge took from the branch (the tip task 1658 pins landing
    to). A *merge_sha* that is no such merge answers None, logged at DEBUG:
    a linear commit (a solo or rebased re-verify head) has no second parent,
    and a commit main already holds is main's own merge of another branch.

    Stale means the live tip carries a non-merge commit whose patch the
    merged tip lacks and that main does not hold (:func:`_new_task_commits`).
    Main's commits are not new content, so rebasing the branch onto a newer
    main, or merging main into it, is not stale; nor is a patch-equal
    rewrite. SAME, SUBSET, a missing ref and any git failure answer None: no
    staleness is claimed that git cannot prove, and the red stands.
    """
    try:
        verified = await _merged_branch_tip(git_ops, merge_sha)
        if verified is None:
            return None
        live = await git_ops.resolve_branch_sha(branch)
        if live is None or live == verified:
            return None
        if not await _new_task_commits(git_ops, verified=verified, live=live):
            return None
        return StaleCandidate(verified_tip=verified, live_tip=live)
    except Exception:  # fail-open: an unproven staleness leaves the red standing
        logger.warning(
            'overtaken_candidate: could not compare %s with branch %s; the red stands',
            merge_sha, branch, exc_info=True,
        )
        return None


async def _merged_branch_tip(git_ops: GitOps, merge_sha: str) -> str | None:
    """``merge_sha^2`` when *merge_sha* is an unlanded merge, else None; a git error raises."""
    verified = await resolve_commit_or_none_in(git_ops.project_root, f'{merge_sha}^2')
    if verified is None:
        logger.debug(
            'overtaken_candidate: %s has no second parent, so it merged no branch tip to compare',
            merge_sha,
        )
        return None
    main = git_ops.config.main_branch
    if await is_ancestor_or_raise(git_ops, ancestor=merge_sha, descendant=main):
        logger.debug(
            'overtaken_candidate: %s is already on %s, so it is no candidate of this branch',
            merge_sha, main,
        )
        return None
    return verified


async def _new_task_commits(git_ops: GitOps, *, verified: str, live: str) -> list[str]:
    """The non-merge commits on *live* whose patch *verified* lacks and main does not hold.

    One ``git rev-list`` read, the shape
    ``git_ops.py::GitOps._commits_its_train_did_not_stack`` uses: a git error
    raises :class:`~orchestrator.merge_lane.git_read.GitReadFailed`. A merge
    commit is not counted, so a conflict resolution made while merging main
    in claims nothing and the red stands.
    """
    out = await git_read(git_ops, [
        'git', 'rev-list', '--right-only', '--cherry-pick', '--no-merges',
        f'{verified}...{live}', '--not', git_ops.config.main_branch, '--',
    ])
    return out.split()
