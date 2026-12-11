"""The batch rule: what a batch of new and cleared requests is expected to cost, and which batch costs least.

plans/merge-pool-batches-prd.md 6.5. Costs are in verifies. A request is new
until a scan clears it; a red batch is scanned for its culprit while scanning
is on, and otherwise its members take the fallback (the release rule). The
arithmetic mirrors the PRD's reference computation,
plans/merge-pool-batches-prd.evidence/scripts/rulecheck/rule9.py.txt, operation
for operation, because ties at 12 digits decide a plan's members.
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from orchestrator.merge_evidence_config import MergeEvidenceConfig, ScanMode

__all__ = [
    'BatchRuleViolation',
    'Caps',
    'FallbackCost',
    'GoingCosts',
    'Kind',
    'MAX_ITERATIONS',
    'RateCounts',
    'Rates',
    'RuleDidNotConverge',
    'TOLERANCE',
    'batch_cost',
    'fallback_cost',
    'going_costs',
    'scanning',
]

#: Rounds of the going-cost solve before it is declared unsettled.
MAX_ITERATIONS = 500
#: How little both going costs may move in one round for the solve to settle.
TOLERANCE = 1e-9


class Kind(StrEnum):
    NEW = 'new'
    CLEARED = 'cleared'


class BatchRuleViolation(ValueError):
    """A value the batch rule cannot price; the message names the invariant and the values."""

    def __init__(self, invariant: str, what: str, values: str) -> None:
        super().__init__(f'{invariant}: {what} ({values})')
        self.invariant = invariant


class RuleDidNotConverge(BatchRuleViolation):
    """The going costs did not settle within MAX_ITERATIONS rounds at these rates."""


def _require(holds: bool, invariant: str, what: str, values: str) -> None:
    if not holds:
        raise BatchRuleViolation(invariant, what, values)


@dataclass(frozen=True)
class RateCounts:
    """How many trials each fitted rate rests on, one count per field of Rates."""

    defect_rate: int
    cleared_defect_rate: int
    unscannable_share: int
    scan_tree_cost: int

    def __post_init__(self) -> None:
        for name, count in self.to_wire().items():
            _require(count >= 0, 'count_not_negative', 'a rate rests on a negative count', f'{name}={count}')

    def to_wire(self) -> dict[str, int]:
        return {
            'defect_rate': self.defect_rate,
            'cleared_defect_rate': self.cleared_defect_rate,
            'unscannable_share': self.unscannable_share,
            'scan_tree_cost': self.scan_tree_cost,
        }


@dataclass(frozen=True)
class Rates:
    """The rule's four rates.

    defect_rate (q): the chance a new request is defective. cleared_defect_rate
    (r): the same for a cleared one. unscannable_share (u): the share of red
    batches that end in the fallback while scanning is on. scan_tree_cost: one
    scanned tree's cost as a share of a verify.
    """

    defect_rate: float
    cleared_defect_rate: float
    unscannable_share: float
    scan_tree_cost: float
    n: RateCounts

    def __post_init__(self) -> None:
        for name in ('defect_rate', 'cleared_defect_rate'):
            value = getattr(self, name)
            _require(0 <= value < 1, 'rate_in_range', 'a defect rate lies in [0, 1)', f'{name}={value}')
        _require(
            0 <= self.unscannable_share <= 1, 'rate_in_range', 'a share lies in [0, 1]',
            f'unscannable_share={self.unscannable_share}',
        )
        _require(
            self.scan_tree_cost >= 0, 'rate_in_range', 'a tree cost is not negative',
            f'scan_tree_cost={self.scan_tree_cost}',
        )

    def to_wire(self) -> dict[str, object]:
        return {
            'defect_rate': self.defect_rate,
            'cleared_defect_rate': self.cleared_defect_rate,
            'unscannable_share': self.unscannable_share,
            'scan_tree_cost': self.scan_tree_cost,
            'n': self.n.to_wire(),
        }


@dataclass(frozen=True)
class GoingCosts:
    """What one more member of each kind is expected to cost, in verifies (A_new and A_cleared)."""

    new: float
    cleared: float


@dataclass(frozen=True)
class Caps:
    """The most new members, and the most members, one batch may hold."""

    max_fresh: int
    max_total: int

    def __post_init__(self) -> None:
        for name in ('max_fresh', 'max_total'):
            value = getattr(self, name)
            _require(value >= 1, 'cap_at_least_one', 'a batch cap admits one member', f'{name}={value}')

    @classmethod
    def of(cls, settings: MergeEvidenceConfig) -> Caps:
        return cls(max_fresh=settings.max_fresh, max_total=settings.max_total)


#: What a red batch of n new members costs once its members take the fallback,
#: given each member's defect chance p and the going costs.
FallbackCost = Callable[[int, float, GoingCosts], float]


def scanning(mode: ScanMode, rates: Rates, *, max_tree_cost: float) -> bool:
    """Whether a red batch is scanned: always under on, never under off, while a tree is cheap enough under auto."""
    if mode == 'auto':
        return rates.scan_tree_cost <= max_tree_cost
    return mode == 'on'


def fallback_cost(n: int, p: float, costs: GoingCosts) -> float:
    """The release rule: members verify alone in order, and once one is blocked the rest return as new."""
    if n <= 0:
        return 0.0
    r_n = 1 - (1 - p) ** n
    if r_n <= 0:
        return float(n)
    b = sum((j - 1) * (1 - p) ** (j - 1) * p for j in range(1, n + 1)) / r_n
    return b + 1 + (n - 1 - b) * costs.new


def batch_cost(
    new: int, cleared: int, rates: Rates, costs: GoingCosts, *,
    scanning: bool, fallback: FallbackCost = fallback_cost,
) -> float:
    """What a batch of *new* and *cleared* members costs: its verify, then a scan or the fallback when it is red.

    A scan leaves the batch less its expected culprits cleared; the fallback
    returns its cleared members as new.
    """
    q, r = rates.defect_rate, rates.cleared_defect_rate
    n = new + cleared
    if n == 1:
        return 1.0
    p_red = 1 - (1 - q) ** new * (1 - r) ** cleared
    if p_red <= 0:
        return 1.0
    k = (new * q + cleared * r) / p_red
    s = (1 - rates.unscannable_share) if scanning else 0.0
    fb = fallback(new, q, costs) + cleared * costs.new
    return 1 + p_red * (s * (n - k) * costs.cleared + (1 - s) * fb)


def going_costs(
    rates: Rates, *, caps: Caps, scanning: bool, fallback: FallbackCost = fallback_cost,
) -> GoingCosts:
    """The going costs: each kind's cheapest cost per member, solved together from 1 and 1.

    Each round prices cleared members first, then new ones at that new cleared cost.
    """
    current = GoingCosts(new=1.0, cleared=1.0)
    for _ in range(MAX_ITERATIONS):
        cleared = min(
            batch_cost(0, c, rates, current, scanning=scanning, fallback=fallback) / c
            for c in range(1, caps.max_total + 1)
        )
        priced = GoingCosts(new=current.new, cleared=cleared)
        new = min(
            batch_cost(f, 0, rates, priced, scanning=scanning, fallback=fallback) / f
            for f in range(1, caps.max_fresh + 1)
        )
        if abs(cleared - current.cleared) < TOLERANCE and abs(new - current.new) < TOLERANCE:
            return GoingCosts(new=new, cleared=cleared)
        current = GoingCosts(new=new, cleared=cleared)
    raise RuleDidNotConverge(
        'going_costs_settle', f'the going costs did not settle in {MAX_ITERATIONS} rounds',
        f'defect_rate={rates.defect_rate} cleared_defect_rate={rates.cleared_defect_rate} '
        f'unscannable_share={rates.unscannable_share} scanning={scanning}',
    )
