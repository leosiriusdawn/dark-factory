"""What ``shadow_eval.daily_budget_usd`` counts: each cell's model spend at what its purchase costs.

That is the plan basis, with a cell the plan basis cannot price counted at its
recorded list dollars and the reason named, never at zero (INV-4); see
plans/live-shadow-eval-prd.md decision 10. Pure: the pricing that produces a
figure is ``evals/shadow_budget_pricing.py``, and its readers are the open
gate and the storm guard.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

from orchestrator.run_store import ShadowCell

__all__ = [
    'BudgetPricer',
    'BudgetSpend',
    'CellSpend',
    'SpendBasis',
    'at_list',
    'records_spend',
]


class SpendBasis(StrEnum):
    """Whether a cell's spend is what its purchase cost, or its list dollars as a fallback."""

    PLAN = 'plan'
    LIST = 'list'


@dataclass(frozen=True)
class CellSpend:
    """One cell's counted spend; a list-dollar spend names why the plan basis could not price it.

    *fallback* is the cause alone, never the cell's id, so cells that fell
    back for one cause share one reason (:attr:`BudgetSpend.fallbacks`).
    """

    cell_id: str
    usd: float
    basis: SpendBasis
    fallback: str | None = None

    def __post_init__(self) -> None:
        if not (math.isfinite(self.usd) and self.usd >= 0):
            self._refuse(f'usd must be finite and >= 0 (got usd={self.usd!r})')
        if self.basis is SpendBasis.LIST and (self.fallback is None or not self.fallback.strip()):
            self._refuse(
                f'a list-dollar spend names its fallback reason (got fallback={self.fallback!r})'
            )
        if self.basis is SpendBasis.PLAN and self.fallback is not None:
            self._refuse(
                f'a plan-basis spend fell back to nothing (got fallback={self.fallback!r})'
            )

    def _refuse(self, invariant: str) -> None:
        raise ValueError(f'CellSpend {self.cell_id!r}: {invariant}')


def records_spend(cell: ShadowCell) -> bool:
    """Whether *cell*'s row records any spend: a result, or a non-zero cost (a cap-excluded row has no result)."""
    return cell.result_path is not None or cell.cost_usd > 0 or cell.cost_credits > 0


def at_list(cell: ShadowCell, reason: str) -> CellSpend:
    """*cell* counted at its recorded list dollars, a credit-plan cell at its imputed ones."""
    return CellSpend(cell.cell_id, cell.cost_usd, SpendBasis.LIST, reason)


def _usd(amount: float) -> str:
    return f'{amount:.2f} USD'


def _cells(count: int) -> str:
    return f'{count} cell' if count == 1 else f'{count} cells'


_IDS_SHOWN = 5
"""How many of a fallback's cell ids :meth:`BudgetSpend.describe` names before counting the rest."""


def _cells_named(ids: Sequence[str]) -> str:
    shown = ', '.join(ids[:_IDS_SHOWN])
    rest = len(ids) - _IDS_SHOWN
    return f'{_cells(len(ids))}: {shown}' + (f' and {rest} more' if rest > 0 else '')


@dataclass(frozen=True)
class BudgetSpend:
    """The budget's figure over one window's cells: the plan-basis part plus the list-dollar part."""

    cells: tuple[CellSpend, ...]

    @classmethod
    def all_at_list(cls, cells: Sequence[ShadowCell], reason: str) -> BudgetSpend:
        """Every cell that records spend counted at list dollars for *reason*."""
        return cls(tuple(at_list(cell, reason) for cell in cells if records_spend(cell)))

    def _on(self, basis: SpendBasis) -> tuple[CellSpend, ...]:
        return tuple(cell for cell in self.cells if cell.basis is basis)

    @property
    def plan_usd(self) -> float:
        return sum((cell.usd for cell in self._on(SpendBasis.PLAN)), 0.0)

    @property
    def list_usd(self) -> float:
        return sum((cell.usd for cell in self._on(SpendBasis.LIST)), 0.0)

    @property
    def usd(self) -> float:
        return self.plan_usd + self.list_usd

    @property
    def fallbacks(self) -> Mapping[str, tuple[str, ...]]:
        """Each fallback reason with the cells it covers, in first-seen order."""
        grouped: dict[str, list[str]] = {}
        for cell in self._on(SpendBasis.LIST):
            assert cell.fallback is not None
            grouped.setdefault(cell.fallback, []).append(cell.cell_id)
        return {reason: tuple(ids) for reason, ids in grouped.items()}

    def describe(self) -> str:
        """The total, each basis's part with its cell count, and every fallback reason once with its cells."""
        plan, listed = self._on(SpendBasis.PLAN), self._on(SpendBasis.LIST)
        text = (
            f'{_usd(self.usd)} in all: {_usd(self.plan_usd)} on the plan basis over '
            f'{_cells(len(plan))}, {_usd(self.list_usd)} at list dollars over {_cells(len(listed))}'
        )
        fallbacks = self.fallbacks
        if not fallbacks:
            return text
        reasons = '; '.join(f'{reason} ({_cells_named(ids)})' for reason, ids in fallbacks.items())
        return f'{text}; fell back to list dollars for: {reasons}'


BudgetPricer = Callable[[Sequence[ShadowCell]], BudgetSpend]
"""What the coordinator is handed to count a window's spend (``ShadowCoordinatorDeps.budget_spend``)."""
