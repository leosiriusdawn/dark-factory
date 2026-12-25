"""Promote a level-0 escalation to level 1 without losing its finding.

The L0's finding is copied verbatim, behind any caller prefix or suffix, into
a new level-1 record, which is written first; only then is the L0 dismissed,
with a resolution naming the L1 that now carries it. The two records cite each
other, and a failure between the writes leaves the L0 pending rather than the
finding nowhere.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from escalation.categories import EscalationCategory
from escalation.filing import (
    Contained,
    EscalationDraft,
    EscalationFiler,
    Filed,
    FilingFailed,
    FilingPolicy,
    Unpersisted,
    subject_for,
)

if TYPE_CHECKING:
    from escalation.models import Escalation
    from escalation.queue import EscalationQueue

logger = logging.getLogger(__name__)

#: A promotion always writes its own record, at level 1 unless the filing
#: door's born-at-L2 rule stamps it level 2 (a critical or urgent draft under
#: a harness sentinel role).
_PROMOTION_POLICY = FilingPolicy.none(level=1)


def _l1_draft(
    l0: Escalation,
    *,
    agent_role: str,
    why: str,
    detail_suffix: str,
    filing_claimant_run_id: str | None,
    summary_prefix: str,
    worktree: str | None,
) -> EscalationDraft:
    return EscalationDraft(
        subject=subject_for(l0.task_id),
        agent_role=agent_role,
        severity=l0.severity,
        category=EscalationCategory(l0.category),
        summary=f'{summary_prefix}{l0.summary}',
        detail=f'{l0.detail}\n\n[promoted from {l0.id}: {why}]{detail_suffix}',
        suggested_action=l0.suggested_action or 'manual_intervention',
        worktree=worktree,
        workflow_state=l0.workflow_state,
        options=tuple(l0.options),
        evidence=tuple(l0.evidence),
        root_cause=l0.root_cause,
        project_id=l0.project_id,
        filing_claimant_run_id=filing_claimant_run_id,
        original_severity=l0.original_severity,
        hypothesis=l0.hypothesis,
        failure_signature=l0.failure_signature,
    )


async def promote_l0_to_l1(
    queue: EscalationQueue,
    l0: Escalation,
    *,
    agent_role: str,
    why: str,
    detail_suffix: str,
    filing_claimant_run_id: str | None,
    resolved_by: str,
    summary_prefix: str = '',
    worktree: str | None = None,
) -> Escalation:
    """File *l0*'s finding as a level-1 record, then dismiss *l0* naming it; return the L1.

    The record is level 1 unless the filing door's born-at-L2 rule applies: a
    critical or urgent *l0* promoted under a harness sentinel *agent_role* is
    stamped level 2, and the dismissal names the level the record carries.

    Raises ``ValueError`` for a record that is not a pending L0, and
    ``FilingFailed`` when the L1 cannot be written or confirmed, in which case
    the L0 is left pending.  A write the door accepted but could not confirm
    (``Unpersisted``), or one it cannot read back, is withdrawn first, best
    effort, so the next promotion of the still-pending L0 does not stack a
    second record on the same finding.
    """
    if l0.level != 0 or l0.status != 'pending':
        raise ValueError(
            'only a pending level-0 escalation can be promoted: '
            f'{l0.id} has level={l0.level} status={l0.status!r}'
        )
    draft = _l1_draft(
        l0, agent_role=agent_role, why=why, detail_suffix=detail_suffix,
        filing_claimant_run_id=filing_claimant_run_id, summary_prefix=summary_prefix,
        worktree=worktree,
    )
    outcome = await EscalationFiler(queue).file(draft, _PROMOTION_POLICY)
    if not isinstance(outcome, Filed | Contained):
        if isinstance(outcome, Unpersisted):
            await _withdraw(queue, outcome, l0, resolved_by=resolved_by)
        raise FilingFailed(
            f'promoting {l0.id} to level 1 did not confirm a new record: {outcome!r}',
            subject=draft.subject.task_id, category=str(draft.category),
        )
    l1 = queue.get(outcome.id)
    if l1 is None:
        await _withdraw(queue, outcome, l0, resolved_by=resolved_by)
        raise FilingFailed(
            f'promoting {l0.id}: level-1 record {outcome.id} was filed but cannot be read back',
            subject=draft.subject.task_id, category=str(draft.category),
        )
    queue.resolve(
        l0.id,
        f'Auto-promoted to level {l1.level} as {l1.id} — {why}',
        dismiss=True,
        resolved_by=resolved_by,
    )
    return l1


async def _withdraw(
    queue: EscalationQueue, outcome: Filed | Contained | Unpersisted, l0: Escalation, *,
    resolved_by: str,
) -> None:
    """Resolve the record a failed promotion of *l0* may have left; never raises.

    The L0 stays pending, so its finding is not lost; only the filing door's
    own record is touched (``resolve_filed`` leaves a Contained one alone).
    """
    try:
        await EscalationFiler(queue).resolve_filed(
            outcome,
            f'Withdrawn: promoting {l0.id} was not confirmed, so this record does not '
            f'carry it; {l0.id} stays pending',
            resolution_class='benign', resolved_by=resolved_by,
        )
    except Exception:
        logger.exception('could not withdraw %s, filed while promoting %s', outcome.id, l0.id)
