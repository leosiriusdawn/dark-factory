"""The shadow daily budget's figure: a window's cells priced at what their purchases cost.

The rule (plans/live-shadow-eval-prd.md decision 10): each storm-window cell
that records spend counts its model spend on the plan basis
(``shadow_cell_pricing.py::price_spend``: every role, the eval judge included,
no verify hours). A cell the plan basis cannot price counts at its recorded
list dollars with the reason named, never zero (INV-4): no sheet, an
unreadable sheet or result, an Unmeasured or Unpriced cell, or a raise while
pricing it. The figure's types are ``orchestrator/shadow_budget.py``; this
module holds the reads (the sheet, each cell's result) and the log.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from orchestrator.evals.price_sheet import (
    MissingPriceSheet,
    PriceSheet,
    PriceSheetError,
    load_price_sheet,
    price_sheet_path,
)
from orchestrator.evals.shadow_cell_pricing import (
    Priced,
    PurchaseRules,
    Unmeasured,
    price_spend,
)
from orchestrator.evals.shadow_cell_readings import MissingResult, read_cell_metrics
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_budget import (
    BudgetPricer,
    BudgetSpend,
    CellSpend,
    SpendBasis,
    at_list,
    records_spend,
)

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

logger = logging.getLogger(__name__)

__all__ = [
    'NoPlanBasis',
    'budget_spend_pricer',
    'price_window',
    'read_budget_sheet',
]


@dataclass(frozen=True)
class NoPlanBasis:
    """No price sheet to price on, and why: every counted cell then counts at list dollars."""

    reason: str


def read_budget_sheet(env: Mapping[str, str]) -> PriceSheet | NoPlanBasis:
    """The price sheet *env* locates, or why there is none. Never raises."""
    try:
        sheet = load_price_sheet(price_sheet_path(env))
    except PriceSheetError as exc:
        return NoPlanBasis(f'unreadable eval price sheet: {exc}')
    except Exception as exc:
        return NoPlanBasis(f'unreadable eval price sheet: {type(exc).__name__}: {exc}')
    if isinstance(sheet, MissingPriceSheet):
        return NoPlanBasis(sheet.reason)
    return sheet


def price_window(
    cells: Sequence[ShadowCell], *, sheet: PriceSheet | NoPlanBasis, rules: PurchaseRules,
) -> BudgetSpend:
    """The budget's figure over *cells*: each one that records spend, on the plan basis where it can be."""
    if isinstance(sheet, NoPlanBasis):
        return BudgetSpend.all_at_list(cells, sheet.reason)
    return BudgetSpend(tuple(
        _price_one(cell, sheet, rules) for cell in cells if records_spend(cell)
    ))


def _price_one(cell: ShadowCell, sheet: PriceSheet, rules: PurchaseRules) -> CellSpend:
    """One cell's spend; one bad row counts at list and never disarms the guard (INV-4).

    A fallback reason is the cause alone: the cell is named by its CellSpend,
    so cells that fell back for one cause group under one reason.
    """
    try:
        metrics = read_cell_metrics(cell)
        if isinstance(metrics, MissingResult):
            where = '' if metrics.result_path is None else f' at {metrics.result_path}'
            return at_list(cell, f'no readable result{where} ({metrics.detail})')
        price = price_spend(cell, metrics, sheet=sheet, rules=rules)
        if isinstance(price, Priced):
            return CellSpend(cell.cell_id, price.usd, SpendBasis.PLAN)
    except Exception as exc:
        return at_list(cell, f'pricing raised {type(exc).__name__}: {exc}')
    if isinstance(price, Unmeasured):
        return at_list(cell, f'unmeasured {price.field}')
    return at_list(cell, f'unpriced ({price.reason})')


def budget_spend_pricer(config: OrchestratorConfig, env: Mapping[str, str]) -> BudgetPricer:
    """The coordinator's budget pricer: each call re-reads the sheet and the purchase rules.

    So a newly dropped-in sheet, or a hot-reloaded ``routing.allowed_models``,
    applies at the next storm or open evaluation, without a restart.
    """

    def price(cells: Sequence[ShadowCell]) -> BudgetSpend:
        spend = price_window(
            cells, sheet=read_budget_sheet(env), rules=PurchaseRules.from_config(config),
        )
        if spend.fallbacks:
            logger.warning(
                'shadow budget: counted at list dollars where the plan basis cannot price: %s',
                spend.describe(),
            )
        return spend

    return price
