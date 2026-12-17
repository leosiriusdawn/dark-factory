"""What the shadow daily budget counts, ``shadow_budget.py`` (plans/live-shadow-eval-prd.md decision 10).

The pure figure both the open gate and the storm guard read: each cell's
spend on the plan basis or, where that cannot price it, at its recorded list
dollars with the reason named (INV-4). Placeholder numbers only.
"""

from __future__ import annotations

import math
from pathlib import Path

import pytest
from _shadow_report_seed import build_cell

from orchestrator.shadow_budget import (
    BudgetSpend,
    CellSpend,
    SpendBasis,
    at_list,
    records_spend,
)
from orchestrator.shadow_types import CostBasis, ShadowCellState

_PLAN = SpendBasis.PLAN
_LIST = SpendBasis.LIST
_RESULT = Path('/results/cell.json')


def _spend(*cells: CellSpend) -> BudgetSpend:
    return BudgetSpend(tuple(cells))


class TestCellSpend:
    @pytest.mark.parametrize('fallback', [None, '', '   '])
    def test_a_list_spend_names_its_fallback(self, fallback):
        with pytest.raises(ValueError, match=r"cell-x.*fallback") as raised:
            CellSpend('cell-x', 1.0, _LIST, fallback)
        assert repr(fallback) in str(raised.value)

    def test_a_plan_spend_carries_no_fallback(self):
        with pytest.raises(ValueError, match=r"cell-x.*'no sheet'"):
            CellSpend('cell-x', 1.0, _PLAN, 'no sheet')

    @pytest.mark.parametrize('usd', [-0.5, math.inf, -math.inf, math.nan])
    def test_usd_is_finite_and_not_negative(self, usd):
        with pytest.raises(ValueError, match='cell-x') as raised:
            CellSpend('cell-x', usd, _PLAN)
        assert repr(usd) in str(raised.value)

    def test_a_coherent_spend_builds(self):
        assert CellSpend('cell-x', 0.0, _PLAN).fallback is None
        assert CellSpend('cell-y', 2.0, _LIST, 'no sheet').fallback == 'no sheet'


class TestBudgetSpendTotals:
    def test_usd_is_the_plan_part_plus_the_list_part(self):
        spend = _spend(
            CellSpend('a', 1.0, _PLAN),
            CellSpend('b', 2.0, _LIST, 'no sheet'),
            CellSpend('c', 4.0, _PLAN),
        )
        assert spend.plan_usd == 5.0
        assert spend.list_usd == 2.0
        assert spend.usd == spend.plan_usd + spend.list_usd == 7.0

    def test_an_empty_spend_is_zero(self):
        empty = BudgetSpend(())
        assert (empty.usd, empty.plan_usd, empty.list_usd) == (0.0, 0.0, 0.0)
        assert dict(empty.fallbacks) == {}

    def test_fallbacks_group_cell_ids_by_reason_in_first_seen_order(self):
        spend = _spend(
            CellSpend('a', 1.0, _LIST, 'no sheet'),
            CellSpend('b', 1.0, _PLAN),
            CellSpend('c', 1.0, _LIST, 'unmeasured role_usage'),
            CellSpend('d', 1.0, _LIST, 'no sheet'),
        )
        assert list(spend.fallbacks.items()) == [
            ('no sheet', ('a', 'd')),
            ('unmeasured role_usage', ('c',)),
        ]


class TestDescribe:
    def test_it_names_the_total_each_part_with_its_cells_and_each_reason_once_with_its_cells(self):
        spend = _spend(
            CellSpend('a', 1.0, _PLAN),
            CellSpend('b', 2.0, _PLAN),
            CellSpend('c', 4.0, _LIST, 'no price sheet'),
            CellSpend('d', 8.0, _LIST, 'no price sheet'),
            CellSpend('e', 16.0, _LIST, 'unmeasured role_usage'),
        )
        text = spend.describe()
        assert '31.00 USD' in text
        assert '3.00 USD on the plan basis over 2 cells' in text
        assert '28.00 USD at list dollars over 3 cells' in text
        assert text.count('no price sheet') == 1
        assert 'no price sheet (2 cells: c, d)' in text
        assert 'unmeasured role_usage (1 cell: e)' in text

    def test_a_reason_over_many_cells_names_the_first_few_and_counts_the_rest(self):
        ids = [f'c{index}' for index in range(7)]
        spend = _spend(*(CellSpend(cell_id, 1.0, _LIST, 'no price sheet') for cell_id in ids))
        assert 'no price sheet (7 cells: c0, c1, c2, c3, c4 and 2 more)' in spend.describe()

    def test_an_all_plan_spend_names_no_fallback(self):
        text = _spend(CellSpend('a', 1.5, _PLAN)).describe()
        assert '1.50 USD on the plan basis over 1 cell' in text
        assert '0.00 USD at list dollars over 0 cells' in text
        assert 'fell back' not in text


class TestRecordsSpend:
    def test_a_row_with_a_result_records_spend_even_at_zero_cost(self):
        assert records_spend(build_cell(result_path=_RESULT))

    def test_a_cap_excluded_row_without_a_result_records_its_cost(self):
        assert records_spend(build_cell(state=ShadowCellState.CAP_EXCLUDED, cost_usd=0.3))
        assert records_spend(build_cell(
            state=ShadowCellState.CAP_EXCLUDED, cost_basis=CostBasis.SUBSCRIPTION, cost_credits=2.0,
        ))

    @pytest.mark.parametrize('state', [ShadowCellState.OPENED, ShadowCellState.RUNNING])
    def test_an_opened_or_running_row_with_nothing_recorded_does_not(self, state):
        assert not records_spend(build_cell(state=state))


class TestAllAtList:
    def test_each_counted_cell_counts_its_own_cost_usd_with_the_reason(self):
        metered = build_cell(cost_usd=0.6, result_path=_RESULT)
        credit_plan = build_cell(
            cost_basis=CostBasis.SUBSCRIPTION, cost_usd=0.5, cost_credits=4.0, result_path=_RESULT,
        )
        capped = build_cell(state=ShadowCellState.CAP_EXCLUDED, cost_usd=0.3)
        opened = build_cell(state=ShadowCellState.OPENED)
        running = build_cell(state=ShadowCellState.RUNNING)

        spend = BudgetSpend.all_at_list([metered, opened, credit_plan, running, capped], 'no price sheet')

        assert spend.cells == (
            CellSpend(metered.cell_id, 0.6, _LIST, 'no price sheet'),
            CellSpend(credit_plan.cell_id, 0.5, _LIST, 'no price sheet'),
            CellSpend(capped.cell_id, 0.3, _LIST, 'no price sheet'),
        )
        assert spend.usd == pytest.approx(1.4)
        assert spend.plan_usd == 0.0

    def test_a_credit_plan_cell_counts_its_imputed_dollars_never_zero(self):
        credit_plan = build_cell(
            cost_basis=CostBasis.SUBSCRIPTION, cost_usd=0.5, cost_credits=4.0, result_path=_RESULT,
        )
        assert at_list(credit_plan, 'no price sheet') == CellSpend(
            credit_plan.cell_id, 0.5, _LIST, 'no price sheet',
        )
