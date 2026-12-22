"""Whether a verified candidate's branch has moved past the tip the candidate merged."""

from __future__ import annotations

import logging

from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.git_read import second_parents
from orchestrator.merge_lane.outcome_facts import StaleCandidate
from orchestrator.merge_lane.tip_relation import (
    TipRelation,
    classify_tip_relation,
    resolve_divergent,
)

logger = logging.getLogger(__name__)


async def overtaken_candidate(
    git_ops: GitOps, *, merge_sha: str, branch: str,
) -> StaleCandidate | None:
    """The candidate *merge_sha*'s tips when *branch* now carries content its merged tip lacks.

    The merged tip is ``merge_sha^2``, the commit ``merge_to_main``'s
    ``--no-ff`` merge took from the branch (the tip task 1658 pins landing
    to). "Carries content it lacks" is the tip table's SUPERSET, with a
    DIVERGENT rewrite folded by patch-id, so a patch-equal rebase is not
    stale. SAME, SUBSET, a missing ref and any git failure answer None: no
    staleness is claimed that git cannot prove, and the red stands.
    """
    try:
        (verified,) = await second_parents(git_ops, [merge_sha])
        live = await git_ops.resolve_branch_sha(branch)
        if live is None or live == verified:
            return None
        relation = await classify_tip_relation(live, verified, git_ops)
        if relation is TipRelation.DIVERGENT:
            relation = await resolve_divergent(live, verified, git_ops)
        if relation is not TipRelation.SUPERSET:
            return None
        return StaleCandidate(verified_tip=verified, live_tip=live)
    except Exception:  # fail-open: an unproven staleness leaves the red standing
        logger.warning(
            'overtaken_candidate: could not compare %s with branch %s; the red stands',
            merge_sha, branch, exc_info=True,
        )
        return None
