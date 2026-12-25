"""Pricing the shadow budget's window on the plan basis, ``evals/shadow_budget_pricing.py``.

What ``shadow_eval.daily_budget_usd`` counts (plans/live-shadow-eval-prd.md
decision 10): each counted cell's model spend at what its purchase costs, or
its recorded list dollars with the reason named where the plan basis cannot
price it (INV-4). Real result files on tmp_path; every rate is the fixture
sheet's placeholder (seat 0.12 per list dollar, GLM 0.01 per credit, no MiMo
price, a ChatGPT login with no measured capacity), never a real price.
"""

from __future__ import annotations

import logging
import os
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from _shadow_all_in_seed import (
    CODEX,
    CONTROL,
    DEEPSEEK,
    GLM,
    RULES,
    SHEET,
    usage,
    write_sheet_file,
)
from _shadow_budget_seed import RoleSpend, write_roles_result
from _shadow_report_seed import build_cell, write_result

from orchestrator.config import OrchestratorConfig
from orchestrator.evals import configs
from orchestrator.evals.credits import CreditPlan
from orchestrator.evals.price_sheet import PRICE_SHEET_ENV, PriceSheet
from orchestrator.evals.shadow_budget_pricing import (
    NoPlanBasis,
    budget_spend_pricer,
    price_window,
    read_budget_sheet,
)
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_budget import BudgetPricer, BudgetSpend, CellSpend, SpendBasis
from orchestrator.shadow_types import CostBasis, ShadowCellState

_LOGGER = 'orchestrator.evals.shadow_budget_pricing'
_NO_SHEET = NoPlanBasis('no eval price sheet at /nowhere/eval-price-sheet.yaml')


def _result_cell(
    results_dir: Path, roles: dict[str, RoleSpend] | None, **overrides: Any,
) -> ShadowCell:
    """A cell whose result records *roles* (role -> model, list dollars, cost_source), the judge on sonnet at 1.0."""
    cell = build_cell(**overrides)
    if roles is None:
        path = write_result(results_dir, cell, role_usage=None, dispatched_models=None)
    else:
        path = write_roles_result(results_dir, cell, {**roles, 'judge': ('sonnet', 1.0, 'cli')})
    return replace(cell, result_path=path)


def seat_cell(results_dir: Path) -> ShadowCell:
    """An opus implementer 3.0 and reviewer 2.0, the judge 1.0: 6.0 list dollars, all on the seat."""
    return _result_cell(
        results_dir,
        {'implementer': ('opus', 3.0, 'cli'), 'reviewer': ('opus', 2.0, 'cli')},
        candidate=CONTROL, configured_model='opus', cost_usd=6.0,
    )


def glm_cell(results_dir: Path) -> ShadowCell:
    """GLM implementer 1.0 and debugger 0.5 on 100 credits, an opus reviewer 2.0 and the judge 1.0."""
    return _result_cell(
        results_dir,
        {
            'implementer': (configs.GLM_MODEL, 1.0, 'price_table'),
            'debugger': (configs.GLM_MODEL, 0.5, 'price_table'),
            'reviewer': ('opus', 2.0, 'cli'),
        },
        candidate=GLM, configured_model=configs.GLM_MODEL,
        cost_basis=CostBasis.SUBSCRIPTION, cost_credits=100.0, cost_usd=4.5,
    )


def deepseek_cell(results_dir: Path) -> ShadowCell:
    """DeepSeek implementer 1.0 and debugger 0.5, an opus reviewer 2.0 and the judge 1.0."""
    return _result_cell(
        results_dir,
        {
            'implementer': (configs.DEEPSEEK_MODEL, 1.0, 'price_table'),
            'debugger': (configs.DEEPSEEK_MODEL, 0.5, 'price_table'),
            'reviewer': ('opus', 2.0, 'cli'),
        },
        candidate=DEEPSEEK, configured_model=configs.DEEPSEEK_MODEL, cost_usd=4.5,
    )


def codex_cell(results_dir: Path) -> ShadowCell:
    return _result_cell(
        results_dir,
        {'implementer': (configs.CODEX_SOL_MODEL, 2.0, 'price_table'), 'reviewer': ('opus', 2.0, 'cli')},
        candidate=CODEX, configured_model=configs.CODEX_SOL_MODEL, cost_usd=5.0,
    )


def mimo_cell(results_dir: Path) -> ShadowCell:
    return _result_cell(
        results_dir,
        {'implementer': (configs.MIMO_FLASH_MODEL, 1.0, 'price_table'), 'reviewer': ('opus', 2.0, 'cli')},
        candidate='mimo-flash-endpoint', configured_model=configs.MIMO_FLASH_MODEL,
        cost_basis=CostBasis.SUBSCRIPTION, cost_credits=50.0, cost_usd=4.0,
    )


def by_id(spend: BudgetSpend) -> dict[str, CellSpend]:
    return {cell.cell_id: cell for cell in spend.cells}


class TestPlanBasis:
    """Acceptance (a): each cell at what its purchase costs, summed."""

    def test_a_seat_cell_counts_its_list_dollars_at_the_seat_rate(self, tmp_path: Path) -> None:
        cell = seat_cell(tmp_path)
        [counted] = price_window([cell], sheet=SHEET, rules=RULES).cells
        assert (counted.cell_id, counted.basis, counted.fallback) == (cell.cell_id, SpendBasis.PLAN, None)
        assert counted.usd == pytest.approx(6.0 * 0.12)

    def test_a_credit_plan_cell_counts_its_credits_and_its_seat_roles_never_zero(self, tmp_path: Path) -> None:
        cell = glm_cell(tmp_path)
        [counted] = price_window([cell], sheet=SHEET, rules=RULES).cells
        assert counted.basis is SpendBasis.PLAN
        assert counted.usd == pytest.approx(100.0 * 0.01 + (2.0 + 1.0) * 0.12)
        assert counted.usd > 0

    def test_a_pay_as_you_go_cell_counts_its_list_dollars_on_those_roles(self, tmp_path: Path) -> None:
        cell = deepseek_cell(tmp_path)
        [counted] = price_window([cell], sheet=SHEET, rules=RULES).cells
        assert counted.basis is SpendBasis.PLAN
        assert counted.usd == pytest.approx(1.5 + (2.0 + 1.0) * 0.12)

    def test_the_figure_is_the_sum(self, tmp_path: Path) -> None:
        cells = [seat_cell(tmp_path), glm_cell(tmp_path), deepseek_cell(tmp_path)]
        spend = price_window(cells, sheet=SHEET, rules=RULES)
        assert spend.usd == pytest.approx(0.72 + 1.36 + 1.86)
        assert spend.list_usd == 0.0
        assert dict(spend.fallbacks) == {}


class TestNoSheet:
    """Acceptance (b): without a sheet every counted cell counts at its list dollars, the reason named."""

    def test_every_counted_cell_counts_its_cost_usd_with_the_reason(self, tmp_path: Path) -> None:
        cells = [seat_cell(tmp_path), glm_cell(tmp_path), deepseek_cell(tmp_path)]
        spend = price_window(cells, sheet=_NO_SHEET, rules=RULES)
        assert spend.cells == tuple(
            CellSpend(cell.cell_id, cell.cost_usd, SpendBasis.LIST, _NO_SHEET.reason) for cell in cells
        )
        assert by_id(spend)[cells[1].cell_id].usd == 4.5

    def test_no_result_file_is_read(self, tmp_path: Path) -> None:
        cell = replace(seat_cell(tmp_path), result_path=tmp_path / 'never-written.json')
        [counted] = price_window([cell], sheet=_NO_SHEET, rules=RULES).cells
        assert counted.fallback == _NO_SHEET.reason


class TestFallbacks:
    """Acceptance (c): a cell the plan basis cannot price counts at list dollars, its cause named and grouped with it."""

    def _only(self, cell: ShadowCell) -> CellSpend:
        spend = price_window([cell], sheet=SHEET, rules=RULES)
        [counted] = spend.cells
        assert counted.basis is SpendBasis.LIST
        assert counted.usd == cell.cost_usd
        assert counted.fallback is not None
        assert dict(spend.fallbacks) == {counted.fallback: (cell.cell_id,)}
        return counted

    def test_a_chatgpt_login_cell(self, tmp_path: Path) -> None:
        assert 'ChatGPT login' in (self._only(codex_cell(tmp_path)).fallback or '')

    def test_a_credit_plan_with_no_price(self, tmp_path: Path) -> None:
        assert CreditPlan.MIMO_TOKEN_PLAN.value in (self._only(mimo_cell(tmp_path)).fallback or '')

    def test_a_missing_result_file(self, tmp_path: Path) -> None:
        cell = replace(seat_cell(tmp_path), result_path=tmp_path / 'gone.json')
        assert 'gone.json' in (self._only(cell).fallback or '')

    def test_an_unreadable_result_file(self, tmp_path: Path) -> None:
        garbage = tmp_path / 'garbage.json'
        garbage.write_text('{not json')
        cell = replace(seat_cell(tmp_path), result_path=garbage)
        assert 'garbage.json' in (self._only(cell).fallback or '')

    def test_a_result_without_role_usage(self, tmp_path: Path) -> None:
        cell = _result_cell(tmp_path, None, cost_usd=2.0)
        assert 'role_usage' in (self._only(cell).fallback or '')

    def test_a_cap_excluded_row_without_a_result(self, tmp_path: Path) -> None:
        cell = build_cell(state=ShadowCellState.CAP_EXCLUDED, cost_usd=0.3)
        assert 'result_path' in (self._only(cell).fallback or '')

    def test_a_result_that_raises_while_pricing_counts_it_at_list(self, tmp_path: Path) -> None:
        """A dispatch record without its model, as a buggy runner could write: the result loads, pricing raises."""
        cell = build_cell(candidate=CONTROL, configured_model='opus', cost_usd=3.0)
        path = write_result(
            tmp_path, cell,
            role_usage={'implementer': usage(3.0)}, dispatched_models={'implementer': [{}]},
        )
        fallback = self._only(replace(cell, result_path=path)).fallback or ''
        assert 'KeyError' in fallback and "'model'" in fallback


    def test_cells_that_fell_back_for_one_cause_share_one_reason(self, tmp_path: Path) -> None:
        capped = [build_cell(state=ShadowCellState.CAP_EXCLUDED, cost_usd=0.3) for _ in range(2)]
        unmeasured = [_result_cell(tmp_path, None, cost_usd=2.0) for _ in range(2)]
        spend = price_window([*capped, *unmeasured], sheet=SHEET, rules=RULES)
        assert list(spend.fallbacks.values()) == [
            tuple(cell.cell_id for cell in capped), tuple(cell.cell_id for cell in unmeasured),
        ]


class TestCounted:
    @pytest.mark.parametrize('state', [ShadowCellState.OPENED, ShadowCellState.RUNNING])
    @pytest.mark.parametrize('sheet', [SHEET, _NO_SHEET], ids=['sheet', 'no-sheet'])
    def test_a_cell_with_nothing_recorded_is_not_counted(
        self, state: ShadowCellState, sheet: PriceSheet | NoPlanBasis,
    ) -> None:
        cell = build_cell(state=state)
        assert price_window([cell], sheet=sheet, rules=RULES).cells == ()


class TestReadBudgetSheet:
    def test_the_sheet_the_variable_names(self, tmp_path: Path) -> None:
        path = write_sheet_file(tmp_path)
        assert read_budget_sheet({PRICE_SHEET_ENV: str(path)}) == SHEET

    def test_an_absent_file_names_the_path(self, tmp_path: Path) -> None:
        path = tmp_path / 'absent.yaml'
        sheet = read_budget_sheet({PRICE_SHEET_ENV: str(path)})
        assert isinstance(sheet, NoPlanBasis)
        assert str(path) in sheet.reason

    def test_a_malformed_sheet_names_the_file_and_the_field(self, tmp_path: Path) -> None:
        path = write_sheet_file(tmp_path, verify_usd_per_hour='lots')
        sheet = read_budget_sheet({PRICE_SHEET_ENV: str(path)})
        assert isinstance(sheet, NoPlanBasis)
        assert str(path) in sheet.reason and 'verify_usd_per_hour' in sheet.reason

    def test_no_sheet_variables_at_all(self) -> None:
        assert isinstance(read_budget_sheet({}), NoPlanBasis)


class TestBudgetSpendPricer:
    def _warnings(self, caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
        return [
            record for record in caplog.records
            if record.name == _LOGGER and record.levelno == logging.WARNING
        ]

    def test_one_warning_per_call_naming_every_fallback(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        cells = [
            seat_cell(tmp_path), codex_cell(tmp_path),
            build_cell(state=ShadowCellState.CAP_EXCLUDED, cost_usd=0.3),
        ]
        price = budget_spend_pricer(OrchestratorConfig(), {PRICE_SHEET_ENV: str(write_sheet_file(tmp_path))})
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            spend = price(cells)
        [warning] = self._warnings(caplog)
        assert spend.plan_usd == pytest.approx(0.72)
        for reason in spend.fallbacks:
            assert reason in warning.getMessage()

    def test_no_warning_when_every_cell_is_plan_priced(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        price = budget_spend_pricer(OrchestratorConfig(), {PRICE_SHEET_ENV: str(write_sheet_file(tmp_path))})
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            spend = price([seat_cell(tmp_path)])
        assert self._warnings(caplog) == []
        assert spend.list_usd == 0.0

    def test_a_sheet_dropped_in_after_the_first_call_applies_on_the_next(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        sheet_path = tmp_path / 'sheets' / 'eval-price-sheet.yaml'
        price = budget_spend_pricer(OrchestratorConfig(), {PRICE_SHEET_ENV: str(sheet_path)})
        cell = seat_cell(tmp_path)
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            before = price([cell])
            sheet_path.parent.mkdir()
            sheet_path.write_text(write_sheet_file(tmp_path).read_text())
            after = price([cell])
        assert before.cells[0].basis is SpendBasis.LIST
        assert str(sheet_path) in (before.cells[0].fallback or '')
        assert after.cells[0].basis is SpendBasis.PLAN
        assert len(self._warnings(caplog)) == 1


def _overwrite_keeping_stat(path: Path) -> None:
    """Replace *path*'s bytes with garbage of the same length and restore its mtime: a read would now fail."""
    before = path.stat()
    path.write_bytes(b'x' * before.st_size)
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))


class TestPricerMemo:
    """The pricer re-reads a cell's result only when its row, its result file, the sheet or the rules changed."""

    def _pricer(self, tmp_path: Path) -> BudgetPricer:
        return budget_spend_pricer(
            OrchestratorConfig(), {PRICE_SHEET_ENV: str(write_sheet_file(tmp_path))},
        )

    def test_an_unchanged_result_is_not_read_again(self, tmp_path: Path) -> None:
        price = self._pricer(tmp_path)
        cell = seat_cell(tmp_path)
        assert cell.result_path is not None
        first = price([cell])
        _overwrite_keeping_stat(cell.result_path)
        assert first.cells[0].basis is SpendBasis.PLAN
        assert price([cell]) == first

    def test_a_rewritten_result_is_read_again(self, tmp_path: Path) -> None:
        price = self._pricer(tmp_path)
        cell = seat_cell(tmp_path)
        assert cell.result_path is not None
        price([cell])
        cell.result_path.write_text('{not json')
        [again] = price([cell]).cells
        assert again.basis is SpendBasis.LIST
        assert str(cell.result_path) in (again.fallback or '')

    def test_a_changed_row_is_priced_again(self, tmp_path: Path) -> None:
        price = self._pricer(tmp_path)
        cell = glm_cell(tmp_path)
        first = price([cell])
        later = price([replace(cell, cost_credits=200.0)])
        assert later.usd == pytest.approx(first.usd + 100.0 * 0.01)

    def test_a_changed_sheet_prices_the_cell_again(self, tmp_path: Path) -> None:
        price = self._pricer(tmp_path)
        cell = seat_cell(tmp_path)
        first = price([cell])
        write_sheet_file(tmp_path, seat={**SHEET.seat.model_dump(mode='json'), 'monthly_price': 104.0})
        assert price([cell]).usd == pytest.approx(2 * first.usd)
