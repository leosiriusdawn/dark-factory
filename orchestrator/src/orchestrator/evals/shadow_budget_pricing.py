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
from pathlib import Path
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
from orchestrator.shadow_types import CostBasis

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

logger = logging.getLogger(__name__)

__all__ = [
    'NoPlanBasis',
    'SpendMemo',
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


@dataclass(frozen=True)
class _CellKey:
    """What one cell's spend reads besides the sheet and the rules: its row's cost fields and its result file's stat."""

    cell_id: str
    cost_basis: CostBasis
    cost_usd: float
    cost_credits: float
    result_path: Path
    result_inode: int
    result_mtime_ns: int
    result_size: int


def _key_of(cell: ShadowCell) -> _CellKey | None:
    """None when the row names no result file or it cannot be stat'ed: that cell is priced afresh every time."""
    if cell.result_path is None:
        return None
    try:
        stat = cell.result_path.stat()
    except (OSError, ValueError):
        return None
    return _CellKey(
        cell.cell_id, cell.cost_basis, cell.cost_usd, cell.cost_credits,
        cell.result_path, stat.st_ino, stat.st_mtime_ns, stat.st_size,
    )


class SpendMemo:
    """Each window cell's spend as last priced, reused while its key, the sheet and the rules are unchanged.

    So an evaluation re-reads only the results that are new or rewritten. It
    keeps only the last call's cells, so it never outgrows one window. The
    open gate and the storm guard may price at once from their threads, so the
    sheet and rules and the spends priced on them are read and replaced as one
    pair: a racing call can only cost a re-read, never pair a spend with
    another sheet.
    """

    def __init__(self) -> None:
        self._last: tuple[tuple[PriceSheet, PurchaseRules] | None, Mapping[_CellKey, CellSpend]] = (
            None, {},
        )

    def price(
        self, cells: Sequence[ShadowCell], sheet: PriceSheet, rules: PurchaseRules,
    ) -> BudgetSpend:
        basis, last = self._last
        known = last if basis == (sheet, rules) else {}
        kept: dict[_CellKey, CellSpend] = {}
        counted: list[CellSpend] = []
        for cell in cells:
            if not records_spend(cell):
                continue
            key = _key_of(cell)
            spend = None if key is None else known.get(key)
            if spend is None:
                spend = _price_one(cell, sheet, rules)
            if key is not None:
                kept[key] = spend
            counted.append(spend)
        self._last = ((sheet, rules), kept)
        return BudgetSpend(tuple(counted))


def price_window(
    cells: Sequence[ShadowCell],
    *,
    sheet: PriceSheet | NoPlanBasis,
    rules: PurchaseRules,
    memo: SpendMemo | None = None,
) -> BudgetSpend:
    """The budget's figure over *cells*: each one that records spend, on the plan basis where it can be.

    A *memo* kept across calls spares re-reading the results that did not change.
    """
    if isinstance(sheet, NoPlanBasis):
        return BudgetSpend.all_at_list(cells, sheet.reason)
    return (memo or SpendMemo()).price(cells, sheet, rules)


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
    applies at the next storm or open evaluation, without a restart. A cell's
    result is read again only when it, its row, the sheet or the rules changed
    (:class:`SpendMemo`).
    """
    memo = SpendMemo()

    def price(cells: Sequence[ShadowCell]) -> BudgetSpend:
        spend = price_window(
            cells, sheet=read_budget_sheet(env), rules=PurchaseRules.from_config(config), memo=memo,
        )
        if spend.fallbacks:
            logger.warning(
                'shadow budget: counted at list dollars where the plan basis cannot price: %s',
                spend.describe(),
            )
        return spend

    return price
