"""What one shadow cell cost on one basis, and how each role's model is bought.

Two bases (plans/live-shadow-eval-prd.md C5, "All-in cost per finished task"):

- LIST: each workflow role's recorded list dollars (``EvalMetrics.role_usage``)
  plus the cell's merge-verify hours at the sheet's verify price.
- PLAN: what the operator's purchases make each role cost. How a role's model
  is bought is decided by ordered rules over tracked tables, never by a
  candidate's name (:func:`purchase_of`).

Two scopes share that one rule. The report prices an arm (:func:`price_cell`):
the eval-only judge's spend is an instrument cost, not the arm's, so it is
left out on both bases, and verify hours are in. The daily budget prices
model spend (:func:`price_spend`, plan basis only; decision 10): the judge's
spend is spend, so it is in, and verify hours are machine time, so they are
out. A cell whose inputs were not recorded is :class:`Unmeasured`, never
priced as zero; a cell no rule can price is :class:`Unpriced` with the
reason, never a partial figure.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from shared.config_models import UsageCapConfig
from shared.usage_gate import scope_for

from orchestrator.evals.configs import (
    CANDIDATE_ENDPOINT_PRICES,
    antigravity_plan_models,
    codex_pi_candidates,
)
from orchestrator.evals.credits import CREDIT_TARIFFS, CreditPlan
from orchestrator.evals.metrics import (
    CANDIDATE_WORKFLOW_ROLES,
    EvalMetrics,
    RoleUnderTest,
    RoleUsage,
)
from orchestrator.evals.price_sheet import MissingPriceSheet, PriceSheet
from orchestrator.evals.shadow_cell_readings import ScoredCell
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_types import CostBasis

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

__all__ = [
    'EXCLUDED_ROLES',
    'CellPrice',
    'PriceBasis',
    'Priced',
    'Purchase',
    'PurchaseKind',
    'PurchaseRules',
    'Unmeasured',
    'Unpriced',
    'price_cell',
    'price_spend',
    'purchase_of',
]

EXCLUDED_ROLES: frozenset[str] = CANDIDATE_WORKFLOW_ROLES[RoleUnderTest.JUDGE]
"""The eval-only judge roles, whose spend is the instrument's and never an arm's."""

_SECONDS_PER_HOUR = 3600
_UNPRICED_PROXY = 'unpriced_proxy'
_MIXED = 'mixed'


class PriceBasis(StrEnum):
    PLAN = 'plan'
    LIST = 'list'


class PurchaseKind(StrEnum):
    CLAUDE_SEAT = 'claude_seat'
    CLAUDE_SCOPED = 'claude_scoped'
    CREDIT_PLAN = 'credit_plan'
    PAY_AS_YOU_GO = 'pay_as_you_go'
    CHATGPT_LOGIN = 'chatgpt_login'
    ANTIGRAVITY_PLAN = 'antigravity_plan'


@dataclass(frozen=True)
class Purchase:
    """How one model is bought; *plan* names the credit plan exactly when the kind is CREDIT_PLAN."""

    kind: PurchaseKind
    plan: CreditPlan | None

    def __post_init__(self) -> None:
        if (self.plan is not None) != (self.kind is PurchaseKind.CREDIT_PLAN):
            raise ValueError(f'Purchase: a plan exactly for a credit plan (got {self.kind}, {self.plan})')


@dataclass(frozen=True)
class PurchaseRules:
    """The config-held facts :func:`purchase_of` reads beside the tracked price tables."""

    allowed_models: frozenset[str]
    usage_cap: UsageCapConfig
    chatgpt_login_models: frozenset[str]
    antigravity_models: frozenset[str] = frozenset()

    @classmethod
    def from_config(cls, config: OrchestratorConfig) -> PurchaseRules:
        """Claude-backend models from routing.allowed_models, scoped ones from usage_cap, codex and agy ones from their bundles."""
        return cls(
            allowed_models=frozenset(config.routing.allowed_models),
            usage_cap=config.usage_cap,
            chatgpt_login_models=frozenset(
                candidate.model for candidate in codex_pi_candidates() if candidate.backend == 'codex'
            ),
            antigravity_models=antigravity_plan_models(),
        )


def purchase_of(model: str, rules: PurchaseRules) -> Purchase | None:
    """How *model* is bought, by the first rule that knows it; None when none does."""
    tariff = CREDIT_TARIFFS.get(model)
    if tariff is not None:
        return Purchase(PurchaseKind.CREDIT_PLAN, tariff.plan)
    endpoint = CANDIDATE_ENDPOINT_PRICES.get(model)
    if endpoint is not None and endpoint.cost_basis is CostBasis.METERED:
        return Purchase(PurchaseKind.PAY_AS_YOU_GO, None)
    if model in rules.chatgpt_login_models:
        return Purchase(PurchaseKind.CHATGPT_LOGIN, None)
    if model in rules.antigravity_models:
        return Purchase(PurchaseKind.ANTIGRAVITY_PLAN, None)
    if scope_for(model, rules.usage_cap) is not None:
        return Purchase(PurchaseKind.CLAUDE_SCOPED, None)
    if model in rules.allowed_models:
        return Purchase(PurchaseKind.CLAUDE_SEAT, None)
    return None


@dataclass(frozen=True)
class Priced:
    """What the cell cost in dollars.

    Without a sheet the list basis has no verify price, so it is model spend
    alone; whether a figure includes verify is the sheet's fact, read once by
    the caller (``shadow_all_in.BasisFigure.partial``), not repeated here.
    """

    usd: float


@dataclass(frozen=True)
class Unpriced:
    reason: str


@dataclass(frozen=True)
class Unmeasured:
    """The cell did not record *field*, so it has no price at all."""

    field: str
    cell_id: str


CellPrice = Priced | Unpriced | Unmeasured


@dataclass(frozen=True)
class _Inputs:
    roles: Mapping[str, RoleUsage]
    models: Mapping[str, tuple[str, ...]]
    verify_usd: float | None


@dataclass(frozen=True)
class _Scope:
    """Which roles a price counts, and whether it adds the cell's merge-verify hours when a sheet prices them."""

    excluded_roles: frozenset[str]
    adds_verify: bool


_ARM = _Scope(excluded_roles=EXCLUDED_ROLES, adds_verify=True)
"""The report's scope: an arm's cost, without the instrument's judge, with its verify hours."""
_SPEND = _Scope(excluded_roles=frozenset(), adds_verify=False)
"""The daily budget's scope: every role's model spend, the judge's included, and no machine time."""


def price_cell(
    reading: ScoredCell,
    *,
    basis: PriceBasis,
    sheet: PriceSheet | MissingPriceSheet,
    rules: PurchaseRules,
) -> CellPrice:
    """What *reading*'s cell cost on *basis*, without the eval judge's spend."""
    cell = reading.cell
    inputs = _inputs(cell, reading.metrics, sheet, _ARM)
    if isinstance(inputs, Unmeasured):
        return inputs
    if basis is PriceBasis.LIST:
        return _price_list(inputs)
    if isinstance(sheet, MissingPriceSheet):
        return Unpriced(sheet.reason)
    return _price_plan(cell, inputs, sheet, rules, _ARM)


def price_spend(
    cell: ShadowCell, metrics: EvalMetrics, *, sheet: PriceSheet, rules: PurchaseRules,
) -> CellPrice:
    """What *cell*'s model spend cost on the plan basis: every role, the eval judge in, no verify hours."""
    inputs = _inputs(cell, metrics, sheet, _SPEND)
    if isinstance(inputs, Unmeasured):
        return inputs
    return _price_plan(cell, inputs, sheet, rules, _SPEND)


def _inputs(
    cell: ShadowCell, metrics: EvalMetrics, sheet: PriceSheet | MissingPriceSheet, scope: _Scope,
) -> _Inputs | Unmeasured:
    cell_id = cell.cell_id
    if metrics.role_usage is None:
        return Unmeasured('role_usage', cell_id)
    if metrics.dispatched_models is None:
        return Unmeasured('dispatched_models', cell_id)
    roles = {
        role: used for role, used in metrics.role_usage.items() if role not in scope.excluded_roles
    }
    models: dict[str, tuple[str, ...]] = {}
    for role in roles:
        records = metrics.dispatched_models.get(role)
        if not records:
            return Unmeasured(f'dispatched_models[{role}]', cell_id)
        models[role] = tuple(dict.fromkeys(record['model'] for record in records))
    verify_usd = None
    if scope.adds_verify and isinstance(sheet, PriceSheet):
        if metrics.verify_wall_secs is None:
            return Unmeasured('verify_wall_secs', cell_id)
        verify_usd = metrics.verify_wall_secs / _SECONDS_PER_HOUR * sheet.verify_usd_per_hour
    return _Inputs(roles, models, verify_usd)


def _list_dollars(role: str, used: RoleUsage, models: tuple[str, ...]) -> float | Unpriced:
    """The role's recorded list dollars, or why it has none.

    A role on one model resolves every invocation alike, so a 'mixed' label
    there only blends cache-rate variants; across models it may hide an
    unpriced share, so it is refused.
    """
    source = used['cost_source']
    if source == _UNPRICED_PROXY or (source == _MIXED and len(models) > 1):
        return Unpriced(
            f'role {role} on {", ".join(models)} has no list price (cost_source {source})'
        )
    return used['cost_usd']


def _price_list(inputs: _Inputs) -> CellPrice:
    total = 0.0
    for role, used in inputs.roles.items():
        dollars = _list_dollars(role, used, inputs.models[role])
        if isinstance(dollars, Unpriced):
            return dollars
        total += dollars
    return Priced(total + (inputs.verify_usd or 0.0))


def _price_plan(
    cell: ShadowCell, inputs: _Inputs, sheet: PriceSheet, rules: PurchaseRules, scope: _Scope,
) -> CellPrice:
    # A sheet is always present here, so the verify hours are priced exactly when the scope adds them.
    assert (inputs.verify_usd is not None) == scope.adds_verify, (
        f'cell {cell.cell_id}: verify_usd={inputs.verify_usd!r} on a scope with '
        f'adds_verify={scope.adds_verify}'
    )
    total = 0.0
    credit_plans: set[CreditPlan] = set()
    for role, used in inputs.roles.items():
        purchase = _role_purchase(role, inputs.models[role], rules)
        if isinstance(purchase, Unpriced):
            return purchase
        if purchase.kind is PurchaseKind.CREDIT_PLAN:
            assert purchase.plan is not None
            credit_plans.add(purchase.plan)
            continue
        dollars = _list_dollars(role, used, inputs.models[role])
        if isinstance(dollars, Unpriced):
            return dollars
        rate = _rate_per_list_usd(purchase.kind, sheet)
        if isinstance(rate, Unpriced):
            return rate
        total += dollars * rate
    credits = _credit_dollars(cell, credit_plans, sheet)
    if isinstance(credits, Unpriced):
        return credits
    return Priced(total + credits + (inputs.verify_usd or 0.0))


def _role_purchase(role: str, models: tuple[str, ...], rules: PurchaseRules) -> Purchase | Unpriced:
    purchases = set()
    for model in models:
        purchase = purchase_of(model, rules)
        if purchase is None:
            return Unpriced(f'no purchase rule for model {model} (role {role})')
        purchases.add(purchase)
    if len(purchases) > 1:
        return Unpriced(
            f'role {role} ran on models bought differently ({", ".join(models)})'
        )
    return purchases.pop()


def _rate_per_list_usd(kind: PurchaseKind, sheet: PriceSheet) -> float | Unpriced:
    """Dollars paid per list dollar for a non-credit purchase."""
    if kind is PurchaseKind.CLAUDE_SEAT:
        return sheet.seat.usd_per_list_usd
    if kind is PurchaseKind.CLAUDE_SCOPED:
        return sheet.seat.scoped_usd_per_list_usd
    if kind is PurchaseKind.PAY_AS_YOU_GO:
        return 1.0
    if kind is PurchaseKind.CHATGPT_LOGIN:
        rate = sheet.chatgpt_login.usd_per_list_usd
        if rate is None:
            return Unpriced('the ChatGPT login has no measured weekly capacity in the price sheet')
        return rate
    if kind is PurchaseKind.ANTIGRAVITY_PLAN:
        plan = sheet.antigravity_plan
        if plan is None:
            return Unpriced('the price sheet has no antigravity_plan section')
        rate = plan.usd_per_list_usd
        if rate is None:
            return Unpriced('the Antigravity plan has no measured weekly capacity in the price sheet')
        return rate
    raise ValueError(f'{kind} is not priced per list dollar')


def _credit_dollars(
    cell: ShadowCell, plans: set[CreditPlan], sheet: PriceSheet,
) -> float | Unpriced:
    """The row's credits at the plan's rate, once per cell: the row records one credit total."""
    if not plans:
        return 0.0
    if len(plans) > 1:
        return Unpriced(
            f'cell {cell.cell_id} ran on several credit plans ({", ".join(sorted(plans))}), '
            'whose credits its row does not split'
        )
    [plan] = plans
    if cell.cost_basis is not CostBasis.SUBSCRIPTION:
        return Unpriced(f'cell {cell.cell_id} ran on {plan} but its row records no credits')
    price = sheet.credit_plans.get(plan)
    if price is None:
        return Unpriced(f'the price sheet has no price for the credit plan {plan}')
    return cell.cost_credits * price.usd_per_credit
