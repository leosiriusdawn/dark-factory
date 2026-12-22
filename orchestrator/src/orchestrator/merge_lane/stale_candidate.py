"""Whether a verified candidate's branch has moved past the tip the candidate merged."""

from __future__ import annotations

import logging

from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.git_read import is_ancestor_or_raise, second_parents
from orchestrator.merge_lane.landing_evidence import Containment, classify_containment
from orchestrator.merge_lane.outcome_facts import StaleCandidate

logger = logging.getLogger(__name__)


async def overtaken_candidate(
    git_ops: GitOps, *, merge_sha: str, branch: str,
) -> StaleCandidate | None:
    """The candidate *merge_sha*'s tips when *branch* now carries content its merged tip lacks.

    The merged tip is ``merge_sha^2``, the commit ``merge_to_main``'s
    ``--no-ff`` merge took from the branch (the tip task 1658 pins landing
    to). Stale means the merged tip is an ancestor of the live tip, or
    neither tip is an ancestor of the other and ``git cherry`` finds a commit
    on the live tip whose patch the merged tip lacks, so a patch-equal rebase
    is not stale. SAME, SUBSET, a missing ref and any git failure answer
    None: no staleness is claimed that git cannot prove, and the red stands.
    """
    try:
        (verified,) = await second_parents(git_ops, [merge_sha])
        live = await git_ops.resolve_branch_sha(branch)
        if live is None or live == verified:
            return None
        if not await _carries_new_content(git_ops, branch=branch, verified=verified, live=live):
            return None
        return StaleCandidate(verified_tip=verified, live_tip=live)
    except Exception:  # fail-open: an unproven staleness leaves the red standing
        logger.warning(
            'overtaken_candidate: could not compare %s with branch %s; the red stands',
            merge_sha, branch, exc_info=True,
        )
        return None


async def _carries_new_content(
    git_ops: GitOps, *, branch: str, verified: str, live: str,
) -> bool:
    """Whether *live* carries a commit *verified* lacks; an ancestry git error raises.

    Every read is error-aware: ``is_ancestor_or_raise`` raises rather than
    folding git's rc 128 into "not an ancestor", and a containment git could
    not read is UNKNOWN, which claims nothing.
    """
    if await is_ancestor_or_raise(git_ops, ancestor=verified, descendant=live):
        return True
    if await is_ancestor_or_raise(git_ops, ancestor=live, descendant=verified):
        return False
    containment = await classify_containment(git_ops, tip=live, target=verified)
    if containment is Containment.UNKNOWN:
        logger.warning(
            'overtaken_candidate: git could not read whether branch %s tip %s '
            'carries content beyond the verified tip %s; the red stands',
            branch, live, verified,
        )
    return containment is Containment.NOT_CONTAINED
