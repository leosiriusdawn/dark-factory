"""The triggers for tests that call TaskWorkflow's session entry points directly and do not read triggers."""

from shared.session_trigger import SessionCause, SpawnSite, TriggerKind

DIRECT_INVOKE_TRIGGER = SessionCause(TriggerKind.FIRST_ATTEMPT).at(SpawnSite.IMPLEMENTER_ITERATION)

DIRECT_REVIEW_CAUSE = SessionCause(TriggerKind.REVIEW_ISSUES, review_cycle=1)
"""The cause for direct calls of the review-rework helpers (_replan, _amend), whose sites record only review_issues."""
