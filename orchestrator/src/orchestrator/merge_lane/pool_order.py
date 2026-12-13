"""The merge pool's take order and its pick rule: which waiting request goes next.

:func:`order_pool` lists every buffered request in the order the pool will
take them, lane by lane (the intake's lane order: high, docs, normal). Under
``merge_pool.order`` ``'arrival'`` that is the buffers as they stand; under
``'priority'`` each lane is sorted by :func:`orchestrator.task_priority.order_key`,
ties on ``request_id``. :func:`pick_next` takes the first entry the pick
filter admits; under ``'arrival'`` it applies task 1891's same-files rule
within the first lane holding an admitted entry. A downward layer: it reads
requests and the conflict graph and never the intake that owns them.
"""
from __future__ import annotations

import dataclasses
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from orchestrator.merge_pool_config import MergePoolOrder
from orchestrator.task_priority import (
    TaskPriority,
    TaskPriorityLookup,
    anchor_from_epoch,
    order_key,
    read_task_priority,
    task_age,
    tier_order,
)

if TYPE_CHECKING:
    from orchestrator.merge_lane.types import MergeRequest
    from orchestrator.suffix_graph import SuffixConflictGraph


@dataclasses.dataclass(frozen=True)
class PoolEntry:
    lane: str
    request: MergeRequest


@dataclasses.dataclass(frozen=True)
class PoolStanding:
    """A request's place at the pick: its ``order_key``, its promoted and unpromoted
    rank, and how long it has waited (``task_priority.task_age``)."""

    key: tuple[int, int, float]
    rank: int
    base_rank: int
    age_secs: float

    def record_fields(self) -> dict[str, object]:
        """``rank`` and ``age_secs`` for a pick record, plus ``base_rank`` when promotion moved it."""
        fields: dict[str, object] = {'rank': self.rank, 'age_secs': round(self.age_secs, 3)}
        if self.base_rank != self.rank:
            fields['base_rank'] = self.base_rank
        return fields


@dataclasses.dataclass(frozen=True)
class PoolRanker:
    """Ranks requests at one instant, *now* (an epoch)."""

    lookup: TaskPriorityLookup | None
    promote_after_secs: float | None
    now: float

    def priority(self, req: MergeRequest) -> TaskPriority:
        return read_task_priority(self.lookup, req.task_id)

    def standing(self, req: MergeRequest) -> PoolStanding:
        priority = self.priority(req)
        now = anchor_from_epoch(self.now) or datetime.now(UTC)
        fallback_anchor = anchor_from_epoch(req.first_enqueued_at)
        key = order_key(
            priority, now=now, waited_secs=self.now - req.enqueued_at,
            promote_after_secs=self.promote_after_secs, fallback_anchor=fallback_anchor,
        )
        promoted_rank, _pin_order, _negated_age = key
        base_rank, _ = tier_order(priority)
        return PoolStanding(
            key=key, rank=promoted_rank, base_rank=base_rank,
            age_secs=task_age(priority, now=now, fallback_anchor=fallback_anchor).secs,
        )


def order_pool(
    buffers: Mapping[str, Iterable[MergeRequest]], lanes: Sequence[str], *,
    order: MergePoolOrder, ranker: PoolRanker,
) -> tuple[PoolEntry, ...]:
    """Every request in *buffers*, lane by lane in *lanes* order, in the order the pool takes them.

    ``'arrival'`` keeps each buffer's own order and asks the lookup nothing.
    """
    entries: list[PoolEntry] = []
    for lane in lanes:
        waiting = list(buffers[lane])
        if order == 'priority':
            waiting.sort(key=lambda req: (ranker.standing(req).key, req.request_id))
        entries.extend(PoolEntry(lane, req) for req in waiting)
    return tuple(entries)


def pick_next(
    entries: Sequence[PoolEntry], *, order: MergePoolOrder,
    pickable: Callable[[PoolEntry], bool], graph: SuffixConflictGraph,
) -> PoolEntry | None:
    """The entry the pool takes next from *entries* (as :func:`order_pool` lists them), or None.

    Only entries *pickable* admits are candidates; the first lane holding one
    decides. Under ``'priority'`` the first candidate is taken; under
    ``'arrival'`` the same-files rule picks within that lane.
    """
    candidates = [entry for entry in entries if pickable(entry)]
    if not candidates:
        return None
    if order == 'priority':
        return candidates[0]
    lane = candidates[0].lane
    return _clique_minimal([entry for entry in candidates if entry.lane == lane], graph)


def aging_key(req: MergeRequest) -> tuple[float, str]:
    """Aging sort key for a merge request (ζ=1891).

    Returns a ``(wall_clock, request_id)`` tuple:

    * **wall_clock** — ``merge_first_enqueued_at`` (persisted epoch of the
      *first* merge submission, survives restart) with ``enqueued_at`` as
      the legacy fallback for requests created before α=1886 was deployed
      (field is ``None``).  Smaller = older = higher priority.

    * **request_id** — lexical tie-break for equal timestamps (PRD §5.4 /
      §11.3).  Lexically smaller wins.

    Used by :func:`pick_next` under ``'arrival'`` to identify the
    clique-minimal item within a footprint clique — the buffered item whose
    footprint-clique peers all have an equal-or-larger aging key — and by the
    intake to place a relaned request in its new lane's buffer.
    """
    return (req.first_enqueued_at, req.request_id)


def _clique_minimal(visible: list[PoolEntry], graph: SuffixConflictGraph) -> PoolEntry | None:
    """The FIFO-earliest of one lane's *visible* entries that no visible
    footprint-neighbour out-ages; None when nothing is visible.

    Items with no visible footprint-neighbour are vacuously minimal, so
    disjoint items pick in pure FIFO, and the pick degrades to FIFO when the
    graph is empty or a request is absent from it. The aging-minimal
    visible item always qualifies, so the FIFO head is only a defensive
    fallback.
    """
    if not visible:
        return None
    by_rid = {entry.request.request_id: entry.request for entry in visible}
    for x in visible:
        neighbours = graph.footprint_neighbors(x.request.request_id) & by_rid.keys()
        key_x = aging_key(x.request)
        if not any(aging_key(by_rid[rid]) < key_x for rid in neighbours):
            return x
    return visible[0]
