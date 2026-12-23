"""The blocker severity check: demote the review's needless blocking findings, never drop one.

Task 12182, on Leo's ruling of 2026-11-29 after the task-11727 pilot. A Fable
5.2 verifier judges the aggregated review's findings, and each BLOCKING one it
calls not_real or suggestion-worthy is demoted to a suggestion with a marker
carrying its verdict and evidence.

This is the ONE review post-processor that moves blocking findings, and it
only demotes: it never drops a finding. Every other post-processor keeps
"blocking findings are never filtered": workflow.py::TaskWorkflow._scope_review_suggestions,
workflow.py::TaskWorkflow._apply_amendment_delta_scope and
workflow.py::TaskWorkflow._suppress_resettled_suggestions.

Trigger rule (Leo, 2026-11-29): no blocking finding means no call. Any
admission refusal, error, timeout or invalid verdict fails safe: every
blocker is kept.

Admission is checked for the role default model (claude-fable-5-2) alone,
before dispatch; the dispatch then resolves its model through the normal
routing layers. So a metadata.model_overrides pin or a routing.rules rule
for blocker_severity_checker takes effect only while Fable itself is
admitted: when Fable is refused, the check is skipped as
model_not_admitted even if the pinned or ruled model would be admitted.
"""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from shared.cli_result import AgentResult

from orchestrator.agents.blocker_severity_checker import (
    VERIFIER_SCHEMA,
    CheckerVerdict,
    FindingVerdict,
    InvalidVerdict,
    SeverityOpinion,
    build_verifier_prompt,
    parse_verdicts,
)
from orchestrator.artifacts import ReviewAggregation
from orchestrator.review_issue_contract import IssueField, IssueSeverity

logger = logging.getLogger(__name__)

DEMOTION_KEY = 'severity_check_demotion'


class SkipReason(StrEnum):
    NO_BLOCKING_FINDINGS = 'no_blocking_findings'
    MODEL_NOT_ADMITTED = 'model_not_admitted'
    BASE_UNAVAILABLE = 'base_unavailable'
    INVOKE_RAISED = 'invoke_raised'
    NOT_SUCCESSFUL = 'not_successful'
    TIMED_OUT = 'timed_out'
    INVALID_VERDICT = 'invalid_verdict'

    @property
    def failed(self) -> bool:
        """Whether this skip is the check failing, as opposed to a skip by rule or by admission."""
        return self not in (SkipReason.NO_BLOCKING_FINDINGS, SkipReason.MODEL_NOT_ADMITTED)


@dataclass(frozen=True)
class Demotion:
    """One blocking finding the check moved to suggestions, with the verdict that moved it."""

    finding: Mapping[str, Any]
    verdict: FindingVerdict

    def to_record(self) -> dict[str, Any]:
        return {
            'reviewer': self.finding.get('reviewer'),
            'location': self.finding.get(IssueField.LOCATION),
            'category': self.finding.get(IssueField.CATEGORY),
            'description': self.finding.get(IssueField.DESCRIPTION),
            'verdict': self.verdict.verdict.value,
            'severity_opinion': self.verdict.severity_opinion.value,
            'confidence': self.verdict.confidence.value,
            'evidence': self.verdict.evidence,
        }


def _finding_count(reviews: ReviewAggregation) -> int:
    return len(reviews.blocking_issues) + len(reviews.suggestions)


@dataclass(frozen=True)
class SeverityCheckOutcome:
    """What one review's severity check did: the review before and after, and why it skipped if it did."""

    reviews_in: ReviewAggregation
    reviews_out: ReviewAggregation
    demotions: tuple[Demotion, ...]
    skip_reason: SkipReason | None
    skip_detail: str | None
    cost_usd: float

    def __post_init__(self) -> None:
        count_in, count_out = _finding_count(self.reviews_in), _finding_count(self.reviews_out)
        if count_in != count_out:
            raise ValueError(
                f'severity check must conserve findings: {count_in} in, {count_out} out'
            )

    @property
    def checked(self) -> bool:
        return self.skip_reason is None

    def event_data(self) -> dict[str, Any]:
        return {
            'checked': self.checked,
            'skip_reason': None if self.skip_reason is None else self.skip_reason.value,
            'skip_detail': self.skip_detail,
            'blocking_in': len(self.reviews_in.blocking_issues),
            'blocking_out': len(self.reviews_out.blocking_issues),
            'suggestions_in': len(self.reviews_in.suggestions),
            'suggestions_out': len(self.reviews_out.suggestions),
            'demoted': len(self.demotions),
            'demotions': [demotion.to_record() for demotion in self.demotions],
            'cost_usd': self.cost_usd,
        }


def _demotes(verdict: FindingVerdict) -> bool:
    return (
        verdict.verdict is CheckerVerdict.NOT_REAL
        or verdict.severity_opinion is SeverityOpinion.SUGGESTION
    )


def _demoted_copy(finding: Mapping[str, Any], verdict: FindingVerdict) -> dict[str, Any]:
    return {
        **finding,
        IssueField.SEVERITY.value: IssueSeverity.SUGGESTION.value,
        DEMOTION_KEY: {
            'from_severity': IssueSeverity.BLOCKING.value,
            'verdict': verdict.verdict.value,
            'severity_opinion': verdict.severity_opinion.value,
            'confidence': verdict.confidence.value,
            'evidence': verdict.evidence,
        },
    }


def demote_blockers(
    reviews: ReviewAggregation, verdicts: tuple[FindingVerdict, ...],
) -> tuple[ReviewAggregation, tuple[Demotion, ...]]:
    """Move each blocker the verdicts demote to the end of suggestions; never mutate the input.

    *verdicts* are indexed like the prompt's findings: blockers first, then
    suggestions. Only blocker indices are read. Fewer verdicts than blockers
    raises ValueError rather than dropping the unjudged blockers.
    """
    if len(verdicts) < len(reviews.blocking_issues):
        raise ValueError(
            f'{len(verdicts)} verdicts for {len(reviews.blocking_issues)} blocking findings'
        )
    kept: list[dict] = []
    demotions: list[Demotion] = []
    for finding, verdict in zip(reviews.blocking_issues, verdicts, strict=False):
        if _demotes(verdict):
            demotions.append(Demotion(finding=finding, verdict=verdict))
        else:
            kept.append(finding)
    demoted = [_demoted_copy(d.finding, d.verdict) for d in demotions]
    reviews_out = dataclasses.replace(
        reviews,
        blocking_issues=kept,
        suggestions=[*reviews.suggestions, *demoted],
        has_blocking_issues=bool(kept),
    )
    return reviews_out, tuple(demotions)


def _skipped(
    reviews: ReviewAggregation, reason: SkipReason, detail: str | None = None, cost_usd: float = 0.0,
) -> SeverityCheckOutcome:
    return SeverityCheckOutcome(
        reviews_in=reviews, reviews_out=reviews, demotions=(),
        skip_reason=reason, skip_detail=detail, cost_usd=cost_usd,
    )


def _result_failure(result: AgentResult | None) -> SkipReason | None:
    if result is None:
        return SkipReason.NOT_SUCCESSFUL
    if result.timed_out:
        return SkipReason.TIMED_OUT
    if not result.success:
        return SkipReason.NOT_SUCCESSFUL
    return None


async def check_blocker_severity(
    reviews: ReviewAggregation,
    *,
    task: Mapping[str, Any],
    plan: Mapping[str, Any] | None,
    own_work_base: Callable[[], Awaitable[str]],
    admission: Callable[[], Awaitable[str | None]],
    invoke: Callable[[str, dict[str, Any]], Awaitable[AgentResult | None]],
) -> SeverityCheckOutcome:
    """Run the check on *reviews*, failing safe to keeping every blocker.

    asyncio.CancelledError is never caught.
    """
    if not reviews.blocking_issues:
        return _skipped(reviews, SkipReason.NO_BLOCKING_FINDINGS)
    rejection = await admission()
    if rejection is not None:
        return _skipped(reviews, SkipReason.MODEL_NOT_ADMITTED, rejection)
    try:
        base = await own_work_base()
    except Exception as exc:
        return _skipped(reviews, SkipReason.BASE_UNAVAILABLE, str(exc))
    findings = [*reviews.blocking_issues, *reviews.suggestions]
    prompt = build_verifier_prompt(task, plan, findings, base)
    try:
        result = await invoke(prompt, dict(VERIFIER_SCHEMA))
    except Exception as exc:
        logger.warning('blocker severity check: the checker invocation raised', exc_info=True)
        return _skipped(reviews, SkipReason.INVOKE_RAISED, f'{type(exc).__name__}: {exc}')
    cost_usd = float(result.cost_usd or 0.0) if result is not None else 0.0
    failure = _result_failure(result)
    if failure is not None:
        return _skipped(reviews, failure, cost_usd=cost_usd)
    assert result is not None
    try:
        verdicts = parse_verdicts(result.structured_output, len(findings))
    except InvalidVerdict as exc:
        return _skipped(reviews, SkipReason.INVALID_VERDICT, str(exc), cost_usd)
    reviews_out, demotions = demote_blockers(reviews, verdicts)
    return SeverityCheckOutcome(
        reviews_in=reviews, reviews_out=reviews_out, demotions=demotions,
        skip_reason=None, skip_detail=None, cost_usd=cost_usd,
    )
