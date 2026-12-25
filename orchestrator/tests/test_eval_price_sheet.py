"""The private eval price sheet: where it lives, its schema and its per-unit rates (evals/price_sheet.py).

Every number below is a round placeholder chosen for the arithmetic, never a
real price.
"""

from __future__ import annotations

import datetime
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

from orchestrator.evals.credits import CreditPlan
from orchestrator.evals.price_sheet import (
    PRICE_SHEET_ENV,
    PRICE_SHEET_NAME,
    MissingPriceSheet,
    Period,
    PriceSheet,
    PriceSheetError,
    load_price_sheet,
    price_sheet_path,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLE_SHEET = REPO_ROOT / 'config' / 'eval-price-sheet.example.yaml'

WEEKS_PER_MONTH = 52 / 12


def sheet_document(**overrides: Any) -> dict[str, Any]:
    document: dict[str, Any] = {
        'seat': {
            'monthly_price': 100.0,
            'usd_per_currency_unit': 2.0,
            'weekly_limit_list_usd': 500.0,
            'scoped_weekly_limit_list_usd': 250.0,
        },
        'credit_plans': {
            'glm_coding_plan': {
                'price_usd': 40.0, 'price_period': 'month',
                'credits': 1000.0, 'credits_period': 'week',
            },
        },
        'chatgpt_login': {
            'price_usd': 20.0, 'period': 'month', 'weekly_capacity_list_usd': None,
        },
        'verify_usd_per_hour': 0.5,
        'escalation_charge_usd': 10.0,
        'level_two_share': {
            'share': 0.25,
            'window_from': '2026-11-01',
            'window_before': '2026-12-01',
            'failed_runs': 40,
            'method': 'placeholder method',
        },
    }
    document.update(overrides)
    return document


def write_sheet(tmp_path: Path, document: object) -> Path:
    path = tmp_path / PRICE_SHEET_NAME
    path.write_text(yaml.safe_dump(document))
    return path


class TestLocation:
    def test_the_env_override_wins(self) -> None:
        env = {PRICE_SHEET_ENV: '/x/sheet.yaml', 'XDG_CONFIG_HOME': '/xdg', 'HOME': '/home/u'}
        assert price_sheet_path(env) == Path('/x/sheet.yaml')

    def test_xdg_config_home_comes_next(self) -> None:
        env = {'XDG_CONFIG_HOME': '/xdg', 'HOME': '/home/u'}
        assert price_sheet_path(env) == Path('/xdg/orchestrator/eval-price-sheet.yaml')

    def test_home_dot_config_comes_last(self) -> None:
        assert price_sheet_path({'HOME': '/home/u'}) == Path(
            '/home/u/.config/orchestrator/eval-price-sheet.yaml'
        )

    def test_with_nothing_set_the_error_names_all_three_variables(self) -> None:
        with pytest.raises(PriceSheetError) as raised:
            price_sheet_path({})
        for name in (PRICE_SHEET_ENV, 'XDG_CONFIG_HOME', 'HOME'):
            assert name in str(raised.value)


class TestLoading:
    def test_a_missing_file_is_a_missing_sheet_naming_the_path(self, tmp_path: Path) -> None:
        path = tmp_path / 'absent.yaml'
        loaded = load_price_sheet(path)
        assert isinstance(loaded, MissingPriceSheet)
        assert loaded.path == path
        assert str(path) in loaded.reason

    def test_a_valid_sheet_loads_frozen(self, tmp_path: Path) -> None:
        loaded = load_price_sheet(write_sheet(tmp_path, sheet_document()))
        assert isinstance(loaded, PriceSheet)
        field = 'verify_usd_per_hour'
        with pytest.raises(ValidationError, match='frozen'):
            setattr(loaded, field, 1.0)

    def test_the_seat_rate_is_the_weekly_seat_price_over_the_weekly_list_limit(
        self, tmp_path: Path,
    ) -> None:
        sheet = load_price_sheet(write_sheet(tmp_path, sheet_document()))
        assert isinstance(sheet, PriceSheet)
        weekly_price = 100.0 * 2.0 * 12 / 52
        assert sheet.seat.usd_per_list_usd == pytest.approx(weekly_price / 500.0)
        assert sheet.seat.scoped_usd_per_list_usd == pytest.approx(weekly_price / 250.0)

    def test_a_credit_plan_rate_converts_both_periods_through_weeks(self, tmp_path: Path) -> None:
        sheet = load_price_sheet(write_sheet(tmp_path, sheet_document()))
        assert isinstance(sheet, PriceSheet)
        plan = sheet.credit_plans[CreditPlan.GLM_CODING_PLAN]
        assert plan.usd_per_credit == pytest.approx((40.0 / WEEKS_PER_MONTH) / 1000.0)

    def test_period_weeks(self) -> None:
        assert Period.WEEK.weeks == 1
        assert Period.MONTH.weeks == pytest.approx(WEEKS_PER_MONTH)

    def test_an_unmeasured_chatgpt_capacity_has_no_rate(self, tmp_path: Path) -> None:
        sheet = load_price_sheet(write_sheet(tmp_path, sheet_document()))
        assert isinstance(sheet, PriceSheet)
        assert sheet.chatgpt_login.usd_per_list_usd is None

    def test_a_measured_chatgpt_capacity_gives_the_weekly_price_over_it(self, tmp_path: Path) -> None:
        document = sheet_document(chatgpt_login={
            'price_usd': 20.0, 'period': 'month', 'weekly_capacity_list_usd': 50.0,
        })
        sheet = load_price_sheet(write_sheet(tmp_path, document))
        assert isinstance(sheet, PriceSheet)
        assert sheet.chatgpt_login.usd_per_list_usd == pytest.approx((20.0 / WEEKS_PER_MONTH) / 50.0)

    def test_the_flat_terms_and_the_level_two_share(self, tmp_path: Path) -> None:
        sheet = load_price_sheet(write_sheet(tmp_path, sheet_document()))
        assert isinstance(sheet, PriceSheet)
        assert (sheet.verify_usd_per_hour, sheet.escalation_charge_usd) == (0.5, 10.0)
        share = sheet.level_two_share
        assert share.share == 0.25
        assert (share.window_from, share.window_before) == (
            datetime.date(2026, 11, 1), datetime.date(2026, 12, 1),
        )
        assert (share.failed_runs, share.method) == (40, 'placeholder method')


@pytest.mark.parametrize(('document', 'field'), [
    (sheet_document(surprise=1), 'surprise'),
    (sheet_document(verify_usd_per_hour=-1.0), 'verify_usd_per_hour'),
    (sheet_document(escalation_charge_usd=0), 'escalation_charge_usd'),
    (sheet_document(seat={
        'monthly_price': 0, 'usd_per_currency_unit': 1.0,
        'weekly_limit_list_usd': 1.0, 'scoped_weekly_limit_list_usd': 1.0,
    }), 'monthly_price'),
    (sheet_document(level_two_share={
        'share': 1.5, 'window_from': '2026-11-01', 'window_before': '2026-12-01',
        'failed_runs': 4, 'method': 'm',
    }), 'share'),
    (sheet_document(level_two_share={
        'share': 0.5, 'window_from': '2026-12-01', 'window_before': '2026-12-01',
        'failed_runs': 4, 'method': 'm',
    }), 'window'),
    (sheet_document(level_two_share={
        'share': 0.5, 'window_from': '2026-11-01', 'window_before': '2026-12-01',
        'failed_runs': 0, 'method': 'm',
    }), 'failed_runs'),
    (sheet_document(credit_plans={'no_such_plan': {
        'price_usd': 1.0, 'price_period': 'month', 'credits': 1.0, 'credits_period': 'week',
    }}), 'no_such_plan'),
])
def test_a_bad_field_is_refused_naming_the_file_and_the_field(
    tmp_path: Path, document: dict[str, Any], field: str,
) -> None:
    path = write_sheet(tmp_path, document)
    with pytest.raises(PriceSheetError) as raised:
        load_price_sheet(path)
    assert str(path) in str(raised.value)
    assert field in str(raised.value)


@pytest.mark.parametrize('text', ['', '- a\n- b\n', 'just a string\n'])
def test_an_empty_or_non_mapping_document_is_refused_naming_the_file(
    tmp_path: Path, text: str,
) -> None:
    path = tmp_path / PRICE_SHEET_NAME
    path.write_text(text)
    with pytest.raises(PriceSheetError, match=str(path)):
        load_price_sheet(path)


def test_the_tracked_example_loads() -> None:
    assert isinstance(load_price_sheet(EXAMPLE_SHEET), PriceSheet)


def test_the_tracked_example_carries_an_unmeasured_antigravity_plan() -> None:
    sheet = load_price_sheet(EXAMPLE_SHEET)
    assert isinstance(sheet, PriceSheet)
    assert sheet.antigravity_plan is not None
    assert sheet.antigravity_plan.weekly_capacity_list_usd is None


class TestAntigravityPlan:
    """The optional Antigravity plan: a price and a measured weekly capacity in list dollars, as the ChatGPT login."""

    def test_a_measured_capacity_gives_the_weekly_price_over_it(self, tmp_path: Path) -> None:
        document = sheet_document(antigravity_plan={
            'price_usd': 20.0, 'period': 'month', 'weekly_capacity_list_usd': 50.0,
        })
        sheet = load_price_sheet(write_sheet(tmp_path, document))
        assert isinstance(sheet, PriceSheet)
        assert sheet.antigravity_plan is not None
        assert sheet.antigravity_plan.usd_per_list_usd == pytest.approx((20.0 / WEEKS_PER_MONTH) / 50.0)

    def test_a_sheet_without_the_section_still_loads(self, tmp_path: Path) -> None:
        sheet = load_price_sheet(write_sheet(tmp_path, sheet_document()))
        assert isinstance(sheet, PriceSheet)
        assert sheet.antigravity_plan is None

    def test_an_unmeasured_capacity_has_no_rate(self, tmp_path: Path) -> None:
        document = sheet_document(antigravity_plan={
            'price_usd': 20.0, 'period': 'month', 'weekly_capacity_list_usd': None,
        })
        sheet = load_price_sheet(write_sheet(tmp_path, document))
        assert isinstance(sheet, PriceSheet)
        assert sheet.antigravity_plan is not None
        assert sheet.antigravity_plan.usd_per_list_usd is None

    def test_the_chatgpt_login_keeps_its_own_figures_beside_it(self, tmp_path: Path) -> None:
        document = sheet_document(
            chatgpt_login={'price_usd': 20.0, 'period': 'month', 'weekly_capacity_list_usd': 50.0},
            antigravity_plan={'price_usd': 10.0, 'period': 'week', 'weekly_capacity_list_usd': 40.0},
        )
        sheet = load_price_sheet(write_sheet(tmp_path, document))
        assert isinstance(sheet, PriceSheet)
        assert sheet.chatgpt_login.usd_per_list_usd == pytest.approx((20.0 / WEEKS_PER_MONTH) / 50.0)
        assert sheet.antigravity_plan is not None
        assert sheet.antigravity_plan.usd_per_list_usd == pytest.approx(10.0 / 40.0)

    def test_a_non_positive_price_is_refused_naming_the_field(self, tmp_path: Path) -> None:
        path = write_sheet(tmp_path, sheet_document(antigravity_plan={
            'price_usd': 0, 'period': 'week', 'weekly_capacity_list_usd': None,
        }))
        with pytest.raises(PriceSheetError) as raised:
            load_price_sheet(path)
        assert 'antigravity_plan.price_usd' in str(raised.value)
