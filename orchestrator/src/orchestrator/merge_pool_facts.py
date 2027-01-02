"""The facts the merge lane records for calibrating a priority-ordered merge pool offline.

Each is an additive key on an existing event: who was queued at which tier
(``merge_queued``), what was waiting at each pick and which of those pairs the
suffix conflict graph held as conflicting (``merge_dequeued``), and which
requests one verify covered and where its chain build stopped short
(``merge_verify``). Each request at a pick also
carries its standing in the pool (``rank``, ``age_secs`` and, when promotion
moved it, ``base_rank``), from the ranker the pick itself used (task 9935).
The graph may predate the pick,
so each request also says whether it was in the suffix at the graph's last
recompute (``in_graph``), though its pairs may still be unassessed; pairs are
counted only among the listed requests. Nothing here
decides anything; a would-be pick order is computed offline from these rows,
never in-process.
"""
from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime
from typing import TYPE_CHECKING, Protocol

from orchestrator.merge_verify_facts import ChainMembers, ChainTruncation, MergeVerifyDispatchFacts
from orchestrator.task_priority import (
    TaskPriority,
    TaskPriorityLookup,
    anchor_from_epoch,
    read_task_priority,
    task_age,
)

if TYPE_CHECKING:
    from orchestrator.merge_lane.pipeline_items import ChainResult
    from orchestrator.merge_lane.types import MergeRequest
    from orchestrator.suffix_graph import SuffixConflictGraph

logger = logging.getLogger('orchestrator.merge_lane')

WAITING_CAP = 200
"""Most waiting requests one ``merge_dequeued`` row lists; the rest are counted."""

PICK_RECORD_CAP = 16
"""Most pick records held for an emit that never comes (an abandoned pick)."""


class QueuedRequest(Protocol):
    """What :func:`queued_request_fields` reads of a merge request."""

    @property
    def request_id(self) -> str: ...

    @property
    def lane(self) -> str: ...

    @property
    def snapshot_tip(self) -> str | None: ...

    @property
    def first_enqueued_at(self) -> float: ...


def queued_request_fields(
    req: QueuedRequest, priority: TaskPriority, *, now: datetime,
) -> dict[str, object]:
    """The keys ``merge_queued`` adds for *req*: its identity, lane, tiers, pin, and age at *now*."""
    age = task_age(
        priority, now=now, fallback_anchor=anchor_from_epoch(req.first_enqueued_at),
    )
    return {
        'request_id': req.request_id,
        'lane': req.lane,
        'tier': priority.tier,
        'base_tier': priority.base_tier,
        'pinned': priority.pinned,
        'head_sha': req.snapshot_tip,
        'first_enqueued_at': req.first_enqueued_at,
        'age_secs': round(age.secs, 3),
        'age_from': 'anchor' if age.from_anchor else 'enqueue',
    }


def _no_rank_fields(req: MergeRequest) -> Mapping[str, object]:
    return {}


class PickRecords:
    """What the lane buffers held at each pick, kept until the pick's
    ``merge_dequeued`` row takes it.

    Recording only reads: it never touches a buffer, a request or the graph,
    and a failure is logged and leaves no record rather than reaching the pick.
    """

    def __init__(
        self,
        *,
        lanes: tuple[str, ...],
        is_chain_reserved: Callable[[str], bool],
        is_in_scan: Callable[[str], bool],
        is_lane_halted: Callable[[str], bool],
        task_priority: TaskPriorityLookup | None,
    ) -> None:
        self._lanes = lanes
        self._is_chain_reserved = is_chain_reserved
        self._is_in_scan = is_in_scan
        self._is_lane_halted = is_lane_halted
        self._task_priority = task_priority
        self._records: dict[str, dict[str, object]] = {}

    def record(
        self,
        picked: MergeRequest,
        lane: str,
        buffers: Mapping[str, Iterable[MergeRequest]],
        graph: SuffixConflictGraph,
        *,
        rank_fields: Callable[[MergeRequest], Mapping[str, object]] = _no_rank_fields,
    ) -> None:
        """Note that *picked* left *lane* while *buffers* held the rest.

        *rank_fields* names each request's standing at the pick; its keys are
        added to the picked request's and to each waiting entry's.
        """
        try:
            snapshot = self._snapshot(picked, lane, buffers, graph, rank_fields)
        except Exception:
            logger.warning(
                'merge pool facts: no pick record for %s', picked.request_id, exc_info=True,
            )
            return
        self._records.pop(picked.request_id, None)
        self._records[picked.request_id] = snapshot
        while len(self._records) > PICK_RECORD_CAP:
            del self._records[next(iter(self._records))]

    def take(self, request_id: str) -> dict[str, object]:
        """The record for *request_id*'s latest pick, removed; empty when there is none."""
        return self._records.pop(request_id, {})

    def _snapshot(
        self,
        picked: MergeRequest,
        lane: str,
        buffers: Mapping[str, Iterable[MergeRequest]],
        graph: SuffixConflictGraph,
        rank_fields: Callable[[MergeRequest], Mapping[str, object]],
    ) -> dict[str, object]:
        waiting = [(ln, req) for ln in self._lanes for req in buffers[ln]]
        listed = waiting[:WAITING_CAP]
        members = frozenset({picked.request_id, *(req.request_id for _, req in listed)})
        priority = self._priority(picked)
        in_graph = frozenset(graph.nodes)
        return {
            'request_id': picked.request_id,
            'lane': lane,
            'tier': priority.tier,
            'pinned': priority.pinned,
            'in_graph': picked.request_id in in_graph,
            'waiting': [
                {**self._waiting_entry(ln, req, in_graph), **rank_fields(req)} for ln, req in listed
            ],
            'waiting_dropped': len(waiting) - len(listed),
            'halted_lanes': [ln for ln in self._lanes if self._is_lane_halted(ln)],
            'textual_conflict_pairs': _pairs_within(graph.textual_edges, members),
            'footprint_pair_count': sum(1 for pair in graph.footprint_edges if pair <= members),
            **rank_fields(picked),
        }

    def _waiting_entry(
        self, lane: str, req: MergeRequest, in_graph: frozenset[str],
    ) -> dict[str, object]:
        priority = self._priority(req)
        return {
            'request_id': req.request_id,
            'task_id': req.task_id,
            'lane': lane,
            'tier': priority.tier,
            'pinned': priority.pinned,
            'first_enqueued_at': req.first_enqueued_at,
            'reserved': self._is_chain_reserved(req.request_id),
            'in_scan': self._is_in_scan(req.request_id),
            'in_graph': req.request_id in in_graph,
        }

    def _priority(self, req: MergeRequest) -> TaskPriority:
        return read_task_priority(self._task_priority, req.task_id)


def _pairs_within(edges: frozenset[frozenset[str]], members: frozenset[str]) -> list[list[str]]:
    return sorted(sorted(pair) for pair in edges if pair <= members)


def with_chain_as_built(
    facts: MergeVerifyDispatchFacts | None, req: MergeRequest, chain: ChainResult | None,
) -> MergeVerifyDispatchFacts:
    """*facts* also recording what the chain a verify of *req* runs on built.

    Its members: *req* alone when nothing chained; *req* then each link when
    *chain* did. Its truncation: where *chain* stopped short of the links it
    was handed, and why; none when it did not. Both are read off the one
    *chain*, and each is left unrecorded, with a WARNING, when it cannot be
    read, so this never raises.
    """
    base = facts if facts is not None else MergeVerifyDispatchFacts()
    members = _members_or_none(req, chain)
    covered = base if members is None else base.covering(members)
    return covered.truncated_by(_truncation_or_none(req, chain))


def _members_or_none(req: MergeRequest, chain: ChainResult | None) -> ChainMembers | None:
    try:
        return _chain_members(req, chain)
    except Exception:
        logger.warning('merge pool facts: no chain members for %s', req.request_id, exc_info=True)
        return None


def _truncation_or_none(req: MergeRequest, chain: ChainResult | None) -> ChainTruncation | None:
    if chain is None:
        return None
    try:
        return ChainTruncation.of(chain.truncated_reason, chain.truncated_at)
    except Exception:
        logger.warning('merge pool facts: no chain truncation for %s', req.request_id, exc_info=True)
        return None


def _chain_members(req: MergeRequest, chain: ChainResult | None) -> ChainMembers | None:
    if chain is None:
        return ChainMembers((req.request_id,), (req.task_id,))
    if len(chain.link_request_ids) != len(chain.links):
        return None
    return ChainMembers(
        (req.request_id, *chain.link_request_ids),
        (req.task_id, *(task_id for task_id, _ in chain.links)),
    )
