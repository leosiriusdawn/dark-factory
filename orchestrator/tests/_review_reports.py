"""A ``ReviewReport`` builder for tests that feed review outcomes to the harness or its run report."""

from __future__ import annotations

from _review_phase1 import phase1_result

from orchestrator.review_checkpoint import ReviewOutcome, ReviewReport
from orchestrator.reviewer_failure import ReviewerFailure


def review_report(
    outcome: ReviewOutcome,
    *,
    review_id: str = 'r-1',
    findings_count: int = 0,
    tasks_created: tuple[str, ...] = (),
    cost_usd: float = 0.0,
    reviewer_failure: ReviewerFailure | None = None,
) -> ReviewReport:
    return ReviewReport(
        review_id=review_id,
        mode='focused',
        phase1=phase1_result(),
        outcome=outcome,
        briefing_missing=False,
        findings_count=findings_count,
        tasks_created=list(tasks_created),
        cost_usd=cost_usd,
        reviewer_failure=reviewer_failure,
    )
