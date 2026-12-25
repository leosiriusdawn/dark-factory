"""The pinned tier inside the scheduler: which tasks a pin reaches, and how the tier orders the dispatch scan.

A pin reaches the pinned task and every unfinished prerequisite of it, direct
or not, and the smallest pin order among them wins; the dispatch scan tries
the pinned tier first by pin order, a pin-reservation holder first inside one
order, then everything else by score (plans/priority-at-later-gates-prd.md
D6/D7).
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field

from shared.task_priorities import PINNED

from orchestrator.id_tie_break import id_tie_break
from orchestrator.task_status import TERMINAL_STATUSES

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PinReach:
    """Each pinned-tier task's pin order (``orders``), and the stored pin orders it was walked from (``own``)."""

    orders: Mapping[str, int] = field(default_factory=dict)
    own: Mapping[str, int] = field(default_factory=dict)

    @classmethod
    def empty(cls) -> PinReach:
        return cls()

    def inherited(self, task_id: str) -> int | None:
        """The order *task_id* has from a pinned dependent; ``None`` when its own stored pin explains its order or no pin reaches it."""
        order = self.orders.get(task_id)
        if order is None or order == self.own.get(task_id):
            return None
        return order

    def inherits_only(self, task_id: str) -> bool:
        """Whether *task_id* is in the pinned tier only through a pinned dependent, with no stored pin of its own."""
        return task_id in self.orders and task_id not in self.own


def pin_reach(
    tasks_by_id: Mapping[str, dict],
    reverse_index: Mapping[str, set[str]],
    status_map: Mapping[str, str],
    own: Mapping[str, int],
) -> PinReach:
    """The pin order of every task a pin reaches: its own, or the smallest of its unfinished dependents'.

    *reverse_index* maps a task to the tasks that depend on it. A dependent
    whose status is terminal passes nothing on. A dependency cycle is cut
    where the walk meets itself: that task contributes only its own pin there.
    """
    own_orders = dict(own)
    memo: dict[str, int | None] = {}
    visiting: set[str] = set()

    def walk(tid: str) -> int | None:
        if tid in memo:
            return memo[tid]
        if tid in visiting:
            logger.warning('Pin reach: cycle detected at task %s; using its own pin only', tid)
            return own_orders.get(tid)
        visiting.add(tid)
        best = own_orders.get(tid)
        for dependent in reverse_index.get(tid, ()):
            if status_map.get(dependent, '') in TERMINAL_STATUSES:
                continue
            reached = walk(dependent)
            if reached is not None and (best is None or reached < best):
                best = reached
        visiting.discard(tid)
        memo[tid] = best
        return best

    for tid in tasks_by_id:
        walk(tid)
    return PinReach(
        orders={tid: order for tid, order in memo.items() if order is not None},
        own=own_orders,
    )


def combined_tiers(base_tiers: Mapping[str, str], pin_orders: Mapping[str, int]) -> dict[str, str]:
    """Each task's tier with pins in force: ``PINNED`` for every task in *pin_orders*, else its base tier."""
    combined = dict(base_tiers)
    combined.update(dict.fromkeys(pin_orders, PINNED))
    return combined


def dispatch_rank(
    pin_order: int | None, score: float, task_id: str, *, holds_pin: bool = False,
) -> tuple[int, int, int, float, float, str]:
    """The dispatch scan's sort key: the pinned tier first by pin order, then score descending, then the id tie-break.

    Inside one pin order a holder of a pin reservation (*holds_pin*) goes
    first.  Prerequisites share their pinned dependent's order, and score
    moves between ticks, so without it the head would follow the score and
    release the keys its reservation had gathered.  *holds_pin* is ignored
    outside the pinned tier.
    """
    if pin_order is None:
        return (1, 0, 0, -score, *id_tie_break(task_id))
    return (0, pin_order, 0 if holds_pin else 1, -score, *id_tie_break(task_id))
