"""What one scored shadow cell cost on one basis, and how each role's model is bought (evals/shadow_cell_pricing.py).

Every price is a round placeholder chosen for the arithmetic, never a real one.
"""

from __future__ import annotations

import datetime
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from _shadow_report_seed import build_cell, write_result
from shared.config_models import UsageCapConfig

from orchestrator.evals import configs
from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.evals.credits import CreditPlan
from orchestrator.evals.metrics import resolve_cost_usd, summarize_cost_sources
from orchestrator.evals.price_sheet import (
    ChatGptLogin,
    ClaudeSeat,
    CreditPlanPrice,
    LevelTwoShare,
    MissingPriceSheet,
    Period,
    PriceSheet,
)
from orchestrator.evals.shadow_cell_pricing import (
    PriceBasis,
    Priced,
    Purchase,
    PurchaseKind,
    PurchaseRules,
    Unmeasured,
    Unpriced,
    price_cell,
    purchase_of,
)
from orchestrator.evals.shadow_cell_readings import ScoredCell, read_settled_cell, shape_rule
from orchestrator.shadow_types import CostBasis, ShadowShape

FABLE = 'claude-fable-5-2'

RULES = PurchaseRules(
    allowed_models=frozenset({'opus', 'sonnet', 'haiku', FABLE}),
    usage_cap=UsageCapConfig(scoped_cap_models=[FABLE]),
    chatgpt_login_models=frozenset({configs.CODEX_SOL_MODEL}),
)

SEAT = ClaudeSeat(
    monthly_price=52.0, usd_per_currency_unit=1.0,
    weekly_limit_list_usd=100.0, scoped_weekly_limit_list_usd=10.0,
)
"""A weekly seat price of 12 dollars: 0.12 per list dollar, 1.2 per scoped list dollar."""

SHEET = PriceSheet(
    seat=SEAT,
    credit_plans={
        CreditPlan.GLM_CODING_PLAN: CreditPlanPrice(
            price_usd=10.0, price_period=Period.WEEK, credits=1000.0, credits_period=Period.WEEK,
        ),
    },
    chatgpt_login=ChatGptLogin(price_usd=10.0, period=Period.WEEK, weekly_capacity_list_usd=None),
    verify_usd_per_hour=2.0,
    escalation_charge_usd=10.0,
    level_two_share=LevelTwoShare(
        share=0.5, window_from=datetime.date(2026, 11, 1), window_before=datetime.date(2026, 12, 1), failed_runs=4, method='m',
    ),
)

MISSING = MissingPriceSheet(Path('/nowhere/sheet.yaml'), 'no eval price sheet at /nowhere/sheet.yaml')


def usage(cost_usd: float, cost_source: str = 'cli') -> dict[str, Any]:
    return {
        'invocations': 1, 'turns': 1, 'input_tokens': 1, 'output_tokens': 1,
        'cache_read_tokens': 0, 'cache_create_tokens': 0,
        'cost_usd': cost_usd, 'cost_source': cost_source,
    }


def dispatch(model: str) -> dict[str, Any]:
    return {
        'model': model, 'served_model_id': None, 'source_layer': 'role_config',
        'rule_id': None, 'configured_model': model, 'rejected': [],
    }


def scored(
    tmp_path: Path,
    *,
    role_usage: dict[str, Any] | None,
    dispatched: dict[str, list[str]] | None,
    verify_wall_secs: float | None = 1800.0,
    **cell_overrides: Any,
) -> ScoredCell:
    cell = build_cell(**cell_overrides)
    dispatched_models = None if dispatched is None else {
        role: [dispatch(model) for model in models] for role, models in dispatched.items()
    }
    path = write_result(
        tmp_path, cell, role_usage=role_usage, dispatched_models=dispatched_models,
        verify_wall_secs=verify_wall_secs,
    )
    reading = read_settled_cell(replace(cell, result_path=path), shape_rule(ShadowShape.IMPLEMENTER))
    assert isinstance(reading, ScoredCell)
    return reading


def opus_cell(tmp_path: Path, **overrides: Any) -> ScoredCell:
    """An opus implementer (3.0), debugger (1.0) and reviewer (2.0), with a 50.0 judge, half an hour of verify."""
    fields: dict[str, Any] = {
        'role_usage': {
            'implementer': usage(3.0), 'debugger': usage(1.0),
            'reviewer': usage(2.0), 'judge': usage(50.0),
        },
        'dispatched': {
            'implementer': ['opus'], 'debugger': ['opus'], 'reviewer': ['opus'], 'judge': ['sonnet'],
        },
        'configured_model': 'opus',
    }
    fields.update(overrides)
    return scored(tmp_path, **fields)


def assert_priced(price: object, usd: float) -> None:
    assert isinstance(price, Priced), price
    assert price.usd == pytest.approx(usd)


class TestPurchase:
    @pytest.mark.parametrize(('model', 'plan'), [
        (configs.GLM_MODEL, CreditPlan.GLM_CODING_PLAN),
        (configs.MIMO_FLASH_MODEL, CreditPlan.MIMO_TOKEN_PLAN),
    ])
    def test_a_credit_tariff_model_is_bought_on_its_credit_plan(self, model: str, plan: CreditPlan) -> None:
        assert purchase_of(model, RULES) == Purchase(PurchaseKind.CREDIT_PLAN, plan)

    def test_a_metered_endpoint_model_is_pay_as_you_go(self) -> None:
        assert purchase_of(configs.DEEPSEEK_MODEL, RULES) == Purchase(PurchaseKind.PAY_AS_YOU_GO, None)

    def test_a_codex_model_runs_on_the_chatgpt_login(self) -> None:
        assert purchase_of(configs.CODEX_SOL_MODEL, RULES) == Purchase(PurchaseKind.CHATGPT_LOGIN, None)

    def test_a_scoped_cap_model_is_the_seat_at_its_own_limit(self) -> None:
        assert purchase_of(FABLE, RULES) == Purchase(PurchaseKind.CLAUDE_SCOPED, None)

    def test_an_allowed_claude_model_is_the_seat(self) -> None:
        assert purchase_of('opus', RULES) == Purchase(PurchaseKind.CLAUDE_SEAT, None)

    def test_an_unknown_model_has_no_purchase_rule(self) -> None:
        assert purchase_of('no-such-model', RULES) is None


class TestListBasis:
    def test_the_roles_list_dollars_without_the_judge_plus_verify(self, tmp_path: Path) -> None:
        priced = price_cell(opus_cell(tmp_path), basis=PriceBasis.LIST, sheet=SHEET, rules=RULES)
        assert_priced(priced, 3.0 + 1.0 + 2.0 + 0.5 * 2.0)

    def test_without_a_sheet_the_verify_term_is_absent(self, tmp_path: Path) -> None:
        priced = price_cell(opus_cell(tmp_path), basis=PriceBasis.LIST, sheet=MISSING, rules=RULES)
        assert_priced(priced, 6.0)

    def test_an_unpriced_proxy_role_has_no_list_price(self, tmp_path: Path) -> None:
        reading = opus_cell(
            tmp_path,
            role_usage={'implementer': usage(3.0, 'unpriced_proxy'), 'reviewer': usage(2.0)},
            dispatched={'implementer': ['mystery-model'], 'reviewer': ['opus']},
        )
        priced = price_cell(reading, basis=PriceBasis.LIST, sheet=SHEET, rules=RULES)
        assert isinstance(priced, Unpriced)
        assert 'implementer' in priced.reason and 'mystery-model' in priced.reason


    # The two labels below are metrics.py's vocabulary. Each case takes its label
    # from the producer that writes it rather than a literal, so a renamed label
    # turns these red instead of letting a FALLBACK_PRICE figure pass as a list price.

    def test_the_label_resolve_cost_usd_gives_an_unlisted_proxied_model_has_no_list_price(
        self, tmp_path: Path,
    ) -> None:
        _, source = resolve_cost_usd(
            TokenUsage(input_tokens=1), model='mystery-model', prices=None,
            cli_cost_usd=0.0, cli_cost_untrusted=True,
        )
        reading = opus_cell(
            tmp_path,
            role_usage={'implementer': usage(3.0, source), 'reviewer': usage(2.0)},
            dispatched={'implementer': ['mystery-model'], 'reviewer': ['opus']},
        )
        assert isinstance(price_cell(reading, basis=PriceBasis.LIST, sheet=SHEET, rules=RULES), Unpriced)

    def test_a_blend_summarize_cost_sources_labels_across_two_models_has_no_list_price(
        self, tmp_path: Path,
    ) -> None:
        source = summarize_cost_sources(['cli', 'unpriced_proxy'])
        reading = opus_cell(
            tmp_path,
            role_usage={'implementer': usage(3.0, source), 'reviewer': usage(2.0)},
            dispatched={'implementer': ['opus', 'mystery-model'], 'reviewer': ['opus']},
        )
        priced = price_cell(reading, basis=PriceBasis.LIST, sheet=SHEET, rules=RULES)
        assert isinstance(priced, Unpriced)
        assert 'implementer' in priced.reason

    def test_a_blend_on_one_model_keeps_its_list_price(self, tmp_path: Path) -> None:
        source = summarize_cost_sources(['price_table', 'price_table_no_cache_rate'])
        reading = opus_cell(
            tmp_path,
            role_usage={'implementer': usage(3.0, source), 'reviewer': usage(2.0)},
            dispatched={'implementer': ['opus'], 'reviewer': ['opus']},
        )
        assert_priced(price_cell(reading, basis=PriceBasis.LIST, sheet=SHEET, rules=RULES), 5.0 + 1.0)


class TestPlanBasis:
    def test_claude_roles_are_their_list_dollars_at_the_seat_rate(self, tmp_path: Path) -> None:
        priced = price_cell(opus_cell(tmp_path), basis=PriceBasis.PLAN, sheet=SHEET, rules=RULES)
        assert_priced(priced, 6.0 * 0.12 + 1.0)

    def test_a_scoped_model_role_is_priced_at_the_scoped_rate(self, tmp_path: Path) -> None:
        reading = opus_cell(
            tmp_path,
            role_usage={'implementer': usage(3.0), 'reviewer': usage(2.0)},
            dispatched={'implementer': [FABLE], 'reviewer': ['opus']},
        )
        priced = price_cell(reading, basis=PriceBasis.PLAN, sheet=SHEET, rules=RULES)
        assert_priced(priced, 3.0 * 1.2 + 2.0 * 0.12 + 1.0)

    def test_a_credit_plan_cell_is_its_credits_at_the_plan_rate_counted_once(self, tmp_path: Path) -> None:
        reading = opus_cell(
            tmp_path,
            role_usage={
                'implementer': usage(3.0, 'price_table'), 'debugger': usage(1.0, 'price_table'),
                'reviewer': usage(2.0),
            },
            dispatched={
                'implementer': [configs.GLM_MODEL], 'debugger': [configs.GLM_MODEL], 'reviewer': ['opus'],
            },
            cost_basis=CostBasis.SUBSCRIPTION, cost_credits=500.0, cost_usd=4.0,
        )
        priced = price_cell(reading, basis=PriceBasis.PLAN, sheet=SHEET, rules=RULES)
        assert_priced(priced, 500.0 * 0.01 + 2.0 * 0.12 + 1.0)

    def test_a_pay_as_you_go_role_is_its_metered_dollars(self, tmp_path: Path) -> None:
        reading = opus_cell(
            tmp_path,
            role_usage={'implementer': usage(3.0, 'price_table'), 'reviewer': usage(2.0)},
            dispatched={'implementer': [configs.DEEPSEEK_MODEL], 'reviewer': ['opus']},
        )
        priced = price_cell(reading, basis=PriceBasis.PLAN, sheet=SHEET, rules=RULES)
        assert_priced(priced, 3.0 + 2.0 * 0.12 + 1.0)

    def test_a_chatgpt_login_with_unmeasured_capacity_is_unpriced(self, tmp_path: Path) -> None:
        reading = opus_cell(
            tmp_path,
            role_usage={'implementer': usage(3.0, 'price_table'), 'reviewer': usage(2.0)},
            dispatched={'implementer': [configs.CODEX_SOL_MODEL], 'reviewer': ['opus']},
        )
        priced = price_cell(reading, basis=PriceBasis.PLAN, sheet=SHEET, rules=RULES)
        assert isinstance(priced, Unpriced)
        assert 'ChatGPT login' in priced.reason

    def test_a_role_on_two_models_bought_differently_is_unpriced_naming_the_role(
        self, tmp_path: Path,
    ) -> None:
        reading = opus_cell(
            tmp_path,
            role_usage={'implementer': usage(3.0), 'reviewer': usage(2.0)},
            dispatched={'implementer': ['opus', FABLE], 'reviewer': ['opus']},
        )
        priced = price_cell(reading, basis=PriceBasis.PLAN, sheet=SHEET, rules=RULES)
        assert isinstance(priced, Unpriced)
        assert 'implementer' in priced.reason

    def test_an_unknown_model_is_unpriced_naming_the_model(self, tmp_path: Path) -> None:
        reading = opus_cell(
            tmp_path,
            role_usage={'implementer': usage(3.0), 'reviewer': usage(2.0)},
            dispatched={'implementer': ['no-such-model'], 'reviewer': ['opus']},
        )
        priced = price_cell(reading, basis=PriceBasis.PLAN, sheet=SHEET, rules=RULES)
        assert isinstance(priced, Unpriced)
        assert 'no-such-model' in priced.reason

    def test_without_a_sheet_the_plan_basis_carries_the_sheets_reason(self, tmp_path: Path) -> None:
        priced = price_cell(opus_cell(tmp_path), basis=PriceBasis.PLAN, sheet=MISSING, rules=RULES)
        assert priced == Unpriced(MISSING.reason)


class TestUnmeasured:
    @pytest.mark.parametrize('basis', list(PriceBasis))
    def test_no_role_usage_is_unmeasured_never_zero(self, tmp_path: Path, basis: PriceBasis) -> None:
        reading = opus_cell(tmp_path, role_usage=None)
        assert price_cell(reading, basis=basis, sheet=SHEET, rules=RULES) == Unmeasured(
            'role_usage', reading.cell.cell_id,
        )

    @pytest.mark.parametrize('basis', list(PriceBasis))
    def test_no_dispatched_models_is_unmeasured(self, tmp_path: Path, basis: PriceBasis) -> None:
        reading = opus_cell(tmp_path, dispatched=None)
        assert price_cell(reading, basis=basis, sheet=SHEET, rules=RULES) == Unmeasured(
            'dispatched_models', reading.cell.cell_id,
        )

    @pytest.mark.parametrize('basis', list(PriceBasis))
    def test_no_verify_time_with_a_sheet_is_unmeasured(self, tmp_path: Path, basis: PriceBasis) -> None:
        reading = opus_cell(tmp_path, verify_wall_secs=None)
        assert price_cell(reading, basis=basis, sheet=SHEET, rules=RULES) == Unmeasured(
            'verify_wall_secs', reading.cell.cell_id,
        )

    def test_no_verify_time_without_a_sheet_still_prices_the_list_basis(self, tmp_path: Path) -> None:
        reading = opus_cell(tmp_path, verify_wall_secs=None)
        priced = price_cell(reading, basis=PriceBasis.LIST, sheet=MISSING, rules=RULES)
        assert_priced(priced, 6.0)
