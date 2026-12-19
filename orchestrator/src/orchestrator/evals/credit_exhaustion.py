"""Whether a credit plan's refusal means the plan is exhausted, decided per plan.

No MiMo Token Plan exhaustion response has been captured (plans/mimo-code-harness-probe-2026-11.md,
2026-11-13 live run: 272/272 calls returned 200), so its classifier fails safe: any refusal is
exhaustion. A false brake costs one excluded cell and a CREDIT_WINDOW hold; a missed one scores a dead
plan as the candidate's failure. When a real response is captured, narrow it and pin a test over it.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from types import MappingProxyType

from orchestrator.evals.credits import CREDIT_TARIFFS, CreditPlan
from orchestrator.evals.metrics import ProviderRefusalRecord, terminal_refusal

ExhaustionClassifier = Callable[[ProviderRefusalRecord], bool]


def _mimo_token_plan_exhausted(refusal: ProviderRefusalRecord) -> bool:
    return True


EXHAUSTION_CLASSIFIERS: Mapping[CreditPlan, ExhaustionClassifier] = MappingProxyType({
    CreditPlan.MIMO_TOKEN_PLAN: _mimo_token_plan_exhausted,
})


def exhaustion_classifier(plan: CreditPlan) -> ExhaustionClassifier | None:
    return EXHAUSTION_CLASSIFIERS.get(plan)


def exhausting_refusal(
    model: str, refusals: Sequence[ProviderRefusalRecord],
) -> ProviderRefusalRecord | None:
    """The refusal of the run's last candidate invocation when *model*'s credit plan reads it as
    exhaustion; None when the plan has no classifier, the last invocation was not refused, or the
    classifier says the refusal is something else."""
    tariff = CREDIT_TARIFFS.get(model)
    classifier = exhaustion_classifier(tariff.plan) if tariff is not None else None
    terminal = terminal_refusal(refusals)
    if classifier is None or terminal is None or not classifier(terminal):
        return None
    return terminal


def plan_exhausted(model: str, refusals: Sequence[ProviderRefusalRecord]) -> bool:
    return exhausting_refusal(model, refusals) is not None
