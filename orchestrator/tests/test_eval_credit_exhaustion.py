"""Whether a credit plan's refusal means the plan is exhausted (evals/credit_exhaustion.py)."""

from __future__ import annotations

import pytest

from orchestrator.evals.credit_exhaustion import (
    exhausting_refusal,
    exhaustion_classifier,
    plan_exhausted,
)
from orchestrator.evals.credits import CreditPlan
from orchestrator.evals.metrics import ProviderRefusalRecord

_BODIES = {
    400: 'API Error: 400 {"error":{"message":"bad request"}}',
    401: 'API Error: 401 {"error":{"message":"invalid token-plan key"}}',
    402: 'API Error: 402 {"error":{"message":"insufficient credits"}}',
    403: 'API Error: 403 {"error":{"message":"plan suspended"}}',
    429: 'API Error: 429 {"error":{"message":"quota exceeded"}}',
    500: 'API Error: 500 {"error":{"message":"internal error"}}',
    503: 'API Error: 503 {"error":{"message":"service unavailable"}}',
}


def _refusal(status: int, later: int = 0) -> ProviderRefusalRecord:
    return ProviderRefusalRecord(
        role='implementer', status=status, message=_BODIES[status], later_candidate_invocations=later,
    )


@pytest.mark.parametrize('model', ['mimo-v2.6-pro', 'mimo-v2.6-flash'])
@pytest.mark.parametrize('status', sorted(_BODIES))
def test_mimo_fails_safe_on_an_uncaptured_refusal(model: str, status: int) -> None:
    assert plan_exhausted(model, [_refusal(status)]) is True


def test_no_refusal_is_no_exhaustion() -> None:
    assert plan_exhausted('mimo-v2.6-pro', []) is False


def test_a_refusal_the_run_recovered_from_is_no_exhaustion() -> None:
    assert plan_exhausted('mimo-v2.6-pro', [_refusal(503, later=1)]) is False


def test_the_refusal_of_the_last_candidate_invocation_is_judged() -> None:
    assert plan_exhausted('mimo-v2.6-pro', [_refusal(503, later=3), _refusal(403, later=0)]) is True


def test_the_exhausting_refusal_is_the_one_judged() -> None:
    terminal = _refusal(403, later=0)
    assert exhausting_refusal('mimo-v2.6-pro', [_refusal(503, later=3), terminal]) == terminal


def test_no_exhausting_refusal_without_a_classifier() -> None:
    assert exhausting_refusal('glm-5.3', [_refusal(429)]) is None


@pytest.mark.parametrize('model', ['glm-5.3', 'glm-5.3-flash'])
def test_a_plan_without_a_classifier_is_not_judged(model: str) -> None:
    assert plan_exhausted(model, [_refusal(429)]) is False


def test_a_model_without_a_tariff_is_not_judged() -> None:
    assert plan_exhausted('sonnet', [_refusal(429)]) is False


def test_only_the_mimo_token_plan_registers_a_classifier() -> None:
    assert exhaustion_classifier(CreditPlan.MIMO_TOKEN_PLAN) is not None
    assert exhaustion_classifier(CreditPlan.GLM_CODING_PLAN) is None
