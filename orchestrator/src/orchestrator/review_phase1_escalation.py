"""Files a review checkpoint's red Phase 1 that no reviewer verdict carries, as one level-1 escalation kept current."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

from escalation.categories import EscalationCategory
from escalation.filing import (
    EscalationDraft,
    EscalationFiler,
    FilingOutcome,
    FilingPolicy,
    SentinelSubject,
)
from escalation.models import Sentinel

from orchestrator.review_phase1 import Phase1Result, render_phase1_evidence
from orchestrator.reviewer_failure import ReviewerFailure

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

REVIEW_CHECKPOINT_ROLE: Final = 'review-checkpoint'
_SUGGESTED_ACTION: Final = (
    'Read the failing output. If the failure is real on main, file a fix task or confirm that one exists; '
    'otherwise resolve this record, naming the flake or the environment cause.'
)


@dataclass(frozen=True)
class UnheardPhase1:
    """A red Phase 1 whose reviewer reported no findings, and why.

    ``reviewer_session_id`` is empty when no reviewer session ran.
    """

    review_id: str
    phase1: Phase1Result
    reviewer_failure: ReviewerFailure
    reviewer_session_id: str


async def file_unheard_phase1(queue: EscalationQueue, unheard: UnheardPhase1) -> FilingOutcome:
    """File *unheard*, or refresh the open record with it."""
    draft = EscalationDraft(
        subject=SentinelSubject(Sentinel.REVIEW, 'phase1'),
        agent_role=REVIEW_CHECKPOINT_ROLE,
        severity='blocking',
        category=EscalationCategory.RISK_IDENTIFIED,
        summary=(
            f'Review Phase 1 is red at {unheard.phase1.commit[:12]} and no reviewer verdict reports it'
        ),
        detail=_detail(unheard),
        suggested_action=_SUGGESTED_ACTION,
    )
    return await EscalationFiler(queue).file(draft, FilingPolicy.refresh_open(level=1))


def _detail(unheard: UnheardPhase1) -> str:
    return f"""\
Commit verified: {unheard.phase1.commit}
Phase 1 summary: {unheard.phase1.verify.summary}
Review: {unheard.review_id}
Why no verdict: {unheard.reviewer_failure.describe()}
{_session_line(unheard)}

A later red Phase 1 without a verdict refreshes this record in place while it is open.
{render_phase1_evidence(unheard.phase1)}"""


def _session_line(unheard: UnheardPhase1) -> str:
    if not unheard.reviewer_session_id:
        return 'Reviewer session: no reviewer session ran'
    return (
        f'Reviewer session: {unheard.reviewer_session_id}. Tasks it filed or amended before it stopped '
        f'carry metadata.review_id = {unheard.review_id}.'
    )
