"""The credit tariff of each subscription-billed candidate model (evals/credits.py).

Every expected figure is a literal, never computed from the table under test.
"""

from __future__ import annotations

from datetime import UTC, datetime, time

import pytest

from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.evals.configs import CANDIDATE_ENDPOINT_PRICES, antigravity_plan_models
from orchestrator.evals.credits import (
    CREDIT_TARIFFS,
    CreditCharge,
    CreditPlan,
    CreditRate,
    CreditTariff,
    NoCreditTariff,
    OffPeak,
    PeakHours,
    credits_for_usage,
)
from orchestrator.shadow_types import CostBasis

_USAGE = TokenUsage(input_tokens=1_000, cache_create_tokens=200, cache_read_tokens=5_000, output_tokens=300)


def _at(day: int, hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, day, hour, minute, tzinfo=UTC)


def _charge(model: str, started_at: datetime, ended_at: datetime) -> CreditCharge:
    return credits_for_usage(model, _USAGE, started_at=started_at, ended_at=ended_at)


@pytest.mark.parametrize('window', [
    (_at(7, 7), _at(7, 8)),
    (_at(7, 17), _at(7, 23)),
    (_at(12, 16), _at(12, 23, 59)),
])
def test_mimo_pro_charges_the_full_token_plan_rate_at_any_hour(window) -> None:
    assert _charge('mimo-v2.6-pro', *window) == CreditCharge(credits=552_500.0, coefficient=1.0)


def test_mimo_flash_charges_its_own_token_plan_rate() -> None:
    assert _charge('mimo-v2.6-flash', _at(7, 17), _at(7, 18)) == CreditCharge(credits=190_000.0, coefficient=1.0)


def test_glm_inside_peak_hours_charges_the_full_rate() -> None:
    charge = _charge('glm-5.4', _at(7, 7), _at(7, 8))
    assert charge.credits == pytest.approx(1.582)
    assert charge.coefficient == 1.0


@pytest.mark.parametrize('window', [
    pytest.param((_at(7, 12), _at(7, 13)), id='weekday-afternoon'),
    pytest.param((_at(12, 7), _at(12, 8)), id='saturday-peak-clock'),
])
def test_glm_wholly_off_peak_charges_half(window) -> None:
    charge = _charge('glm-5.4', *window)
    assert charge.credits == pytest.approx(0.791)
    assert charge.coefficient == 0.5


@pytest.mark.parametrize('window', [
    pytest.param((_at(7, 5, 30), _at(7, 6, 30)), id='straddles-peak-start'),
    pytest.param((_at(6, 20), _at(8, 1)), id='sunday-evening-to-tuesday'),
])
def test_glm_touching_peak_hours_charges_the_full_rate(window) -> None:
    charge = _charge('glm-5.4', *window)
    assert charge.credits == pytest.approx(1.582)
    assert charge.coefficient == 1.0


def test_glm_flash_at_peak_charges_its_list_rate() -> None:
    charge = _charge('glm-5.3-flash', _at(7, 7), _at(7, 8))
    assert charge.credits == pytest.approx(0.796)
    assert charge.coefficient == 1.0


@pytest.mark.parametrize('model', ['sonnet', 'kimi-latest', 'glm-5.3'])
def test_an_unrated_model_has_no_credit_tariff(model) -> None:
    with pytest.raises(NoCreditTariff, match=model) as raised:
        _charge(model, _at(7, 7), _at(7, 8))
    assert raised.value.model == model


def test_an_inverted_window_is_refused_naming_both_instants() -> None:
    started_at, ended_at = _at(7, 8), _at(7, 7)
    with pytest.raises(ValueError) as raised:
        _charge('mimo-v2.6-pro', started_at, ended_at)
    assert started_at.isoformat() in str(raised.value)
    assert ended_at.isoformat() in str(raised.value)


def test_every_subscription_price_row_has_one_plan_billing_and_no_other() -> None:
    """A subscription row bills a credit tariff or the Antigravity plan's quota, never both, never neither."""
    subscription = {
        model for model, price in CANDIDATE_ENDPOINT_PRICES.items()
        if price.cost_basis is CostBasis.SUBSCRIPTION
    }
    assert subscription == set(CREDIT_TARIFFS) | antigravity_plan_models()
    assert not set(CREDIT_TARIFFS) & antigravity_plan_models()
    assert set(CREDIT_TARIFFS) == {'glm-5.4', 'glm-5.3-flash', 'mimo-v2.6-pro', 'mimo-v2.6-flash'}


def test_the_running_campaigns_tariffs_are_unchanged() -> None:
    """The tariffs of the subscription arms shadow_eval has run since 2026-12-18 (PRD decision 12: a trial is frozen)."""
    assert CREDIT_TARIFFS['glm-5.3-flash'] == CreditTariff(
        CreditPlan.GLM_CODING_PLAN,
        CreditRate(2.3, 0.56, 8, 10_000),
        OffPeak(0.5, PeakHours(frozenset(range(5)), time(6, 0), time(10, 0))),
    )
    assert CREDIT_TARIFFS['mimo-v2.6-pro'] == CreditTariff(CreditPlan.MIMO_TOKEN_PLAN, CreditRate(300, 2.5, 600, 1), None)
    assert CREDIT_TARIFFS['mimo-v2.6-flash'] == CreditTariff(CreditPlan.MIMO_TOKEN_PLAN, CreditRate(100, 2, 200, 1), None)
