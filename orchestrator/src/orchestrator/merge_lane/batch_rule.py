"""The batch rule: what a batch of new and cleared requests is expected to cost, and which batch costs least.

plans/merge-pool-batches-prd.md 6.5. Costs are in verifies. A request is new
until a scan clears it; a red batch is scanned for its culprit while scanning
is on, and otherwise its members take the fallback (the release rule). The
arithmetic mirrors the PRD's reference computation,
plans/merge-pool-batches-prd.evidence/scripts/rulecheck/rule9.py.txt, operation
for operation, because ties at 12 digits decide a plan's members.
"""
from __future__ import annotations

import math
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, TypeVar

from shared.merge_evidence import MergeEvidenceDecodeError

from orchestrator.merge_evidence_config import MergeEvidenceConfig, ScanMode
from orchestrator.merge_lane import wire

__all__ = [
    'BatchPlan',
    'BatchRuleViolation',
    'Candidate',
    'Caps',
    'FallbackCost',
    'GoingCosts',
    'Kind',
    'MAX_ITERATIONS',
    'RateCounts',
    'Rates',
    'RuleDidNotConverge',
    'RulePlan',
    'TOLERANCE',
    'batch_cost',
    'fallback_cost',
    'going_costs',
    'plan_batch',
    'plan_members',
    'scanning',
]

_T = TypeVar('_T')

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


def _decoded(at: str, build: Callable[[], _T]) -> _T:
    """*build*'s value, with a batch-rule invariant it breaks reported as a decode error at *at*."""
    try:
        return build()
    except BatchRuleViolation as exc:
        raise MergeEvidenceDecodeError(at or '<row>', None, str(exc)) from None


def _number(row: Mapping[str, Any], at: str, key: str) -> float:
    """*row*'s *key* as a finite number; the range is the value type's to check."""
    if key not in row:
        raise MergeEvidenceDecodeError(wire.path(at, key), None, 'missing')
    value = row[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise MergeEvidenceDecodeError(wire.path(at, key), value, 'expected a finite number')
    return float(value)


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

    @classmethod
    def from_wire(cls, data: object, at: str) -> RateCounts:
        """The counts ``to_wire`` wrote, read at *at*; ``MergeEvidenceDecodeError`` names a bad field."""
        row = wire.mapping(data, at)
        return _decoded(at, lambda: cls(
            defect_rate=wire.field(row, at, 'defect_rate', int),
            cleared_defect_rate=wire.field(row, at, 'cleared_defect_rate', int),
            unscannable_share=wire.field(row, at, 'unscannable_share', int),
            scan_tree_cost=wire.field(row, at, 'scan_tree_cost', int),
        ))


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

    @classmethod
    def from_wire(cls, data: object, at: str) -> Rates:
        """The rates ``to_wire`` wrote, read at *at*; ``MergeEvidenceDecodeError`` names a bad field."""
        row = wire.mapping(data, at)
        counts = RateCounts.from_wire(wire.field(row, at, 'n', dict), wire.path(at, 'n'))
        return _decoded(at, lambda: cls(
            defect_rate=_number(row, at, 'defect_rate'),
            cleared_defect_rate=_number(row, at, 'cleared_defect_rate'),
            unscannable_share=_number(row, at, 'unscannable_share'),
            scan_tree_cost=_number(row, at, 'scan_tree_cost'),
            n=counts,
        ))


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


@dataclass(frozen=True)
class BatchPlan:
    """How many members of each kind the rule batches, the chance the batch passes, and its expected cost.

    ``converged`` is False when the going costs did not settle; the plan is then the front alone.
    """

    new: int
    cleared: int
    pass_chance: float
    cost: float
    converged: bool


def _pass_chance(rates: Rates, new: int, cleared: int) -> float:
    return (1 - rates.defect_rate) ** new * (1 - rates.cleared_defect_rate) ** cleared


def _cheapest_size(cost_of: Callable[[int], float], top: int) -> int:
    """The size in 1..top with the least cost per member, a tie at 12 digits going to the larger."""
    return min(range(1, top + 1), key=lambda x: (round(cost_of(x) / x, 12), -x))


def _joined(added_cost: Callable[[int], float], going: float, room: int) -> int:
    """How many of the other kind join, one at a time while the cost each adds is below its going cost."""
    joined = 0
    while joined < room and added_cost(joined) < going:
        joined += 1
    return joined


def _sized(
    front: Kind, waiting: Sequence[Kind], caps: Caps, costs: GoingCosts, cost: Callable[[int, int], float],
) -> tuple[int, int]:
    """The front's kind sized directly, then the other kind joined; both counts include the front."""
    count = Counter(waiting)
    count[front] += 1
    if front is Kind.NEW:
        new = _cheapest_size(lambda x: cost(x, 0), min(caps.max_fresh, caps.max_total, count[Kind.NEW]))
        room = min(count[Kind.CLEARED], caps.max_total - new)
        return new, _joined(lambda c: cost(new, c + 1) - cost(new, c), costs.cleared, room)
    cleared = _cheapest_size(lambda x: cost(0, x), min(caps.max_total, count[Kind.CLEARED]))
    room = min(count[Kind.NEW], caps.max_total - cleared, caps.max_fresh)
    return _joined(lambda f: cost(f + 1, cleared) - cost(f, cleared), costs.new, room), cleared


def plan_batch(
    front: Kind, waiting: Sequence[Kind], rates: Rates, *,
    caps: Caps, scanning: bool, fallback: FallbackCost = fallback_cost,
) -> BatchPlan:
    """The batch the rule picks for *front* from *waiting*, which lists the other requests' kinds in pool order."""
    try:
        costs = going_costs(rates, caps=caps, scanning=scanning, fallback=fallback)
    except RuleDidNotConverge:
        new, cleared = (1, 0) if front is Kind.NEW else (0, 1)
        return BatchPlan(new, cleared, _pass_chance(rates, new, cleared), 1.0, converged=False)

    def cost(new: int, cleared: int) -> float:
        return batch_cost(new, cleared, rates, costs, scanning=scanning, fallback=fallback)

    new, cleared = _sized(front, waiting, caps, costs, cost)
    return BatchPlan(new, cleared, _pass_chance(rates, new, cleared), cost(new, cleared), converged=True)


@dataclass(frozen=True)
class Candidate:
    """A request the rule may batch, and its kind."""

    request_id: str
    kind: Kind


@dataclass(frozen=True)
class RulePlan:
    """The members the rule picks, front first then in pool order, with what it predicted and the inputs it used."""

    members: tuple[Candidate, ...]
    pass_chance: float
    cost: float
    converged: bool
    scanning: bool
    rates: Rates

    @property
    def new(self) -> int:
        return sum(member.kind is Kind.NEW for member in self.members)

    @property
    def cleared(self) -> int:
        return sum(member.kind is Kind.CLEARED for member in self.members)

    def to_wire(self) -> dict[str, object]:
        return {
            'members': [{'request_id': m.request_id, 'kind': m.kind.value} for m in self.members],
            'pass_chance': self.pass_chance,
            'cost': self.cost,
            'converged': self.converged,
            'scanning': self.scanning,
            'rates': self.rates.to_wire(),
        }

    @classmethod
    def from_wire(cls, data: object, at: str) -> RulePlan:
        """The plan ``to_wire`` wrote, read at *at*; ``MergeEvidenceDecodeError`` names a bad field."""
        row = wire.mapping(data, at)
        members_at = wire.path(at, 'members')
        return cls(
            members=tuple(
                _candidate_from_wire(raw, f'{members_at}[{i}]')
                for i, raw in enumerate(wire.field(row, at, 'members', list))
            ),
            pass_chance=_number(row, at, 'pass_chance'),
            cost=_number(row, at, 'cost'),
            converged=wire.field(row, at, 'converged', bool),
            scanning=wire.field(row, at, 'scanning', bool),
            rates=Rates.from_wire(wire.field(row, at, 'rates', dict), wire.path(at, 'rates')),
        )


def _candidate_from_wire(data: object, at: str) -> Candidate:
    row = wire.mapping(data, at)
    return Candidate(request_id=wire.field(row, at, 'request_id', str), kind=wire.member(Kind, row, at, 'kind'))


def plan_members(
    front: Candidate, waiting: Sequence[Candidate], rates: Rates, *, caps: Caps, scanning: bool,
) -> RulePlan:
    """The rule's batch for *front*: the first waiting requests of each kind, as many as plan_batch sizes."""
    plan = plan_batch(front.kind, [c.kind for c in waiting], rates, caps=caps, scanning=scanning)
    room = Counter({Kind.NEW: plan.new, Kind.CLEARED: plan.cleared})
    room[front.kind] -= 1
    joined: list[Candidate] = []
    for candidate in waiting:
        if room[candidate.kind] > 0:
            room[candidate.kind] -= 1
            joined.append(candidate)
    return RulePlan(
        members=(front, *joined), pass_chance=plan.pass_chance, cost=plan.cost,
        converged=plan.converged, scanning=scanning, rates=rates,
    )
