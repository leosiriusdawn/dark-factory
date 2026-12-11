"""The merger applies a culprit scan's pending convictions before it picks (plans/merge-pool-batches-prd.md 6.4).

A culprit waiting in a buffer, unreserved and unresolved, at the tip the scan
ran is resolved blocked with ``conviction_outcome`` and its dry run spawned.
A culprit whose branch shows another tip, or no tip was scanned for, has its
conviction lapse; so does one whose waiter already settled or abandoned it,
which leaves the lane at the next pick. A culprit not waiting (being merged
or verified) is left: its own verify decides (row 31). Nothing is resolved across an await without
re-reading the state after it (S1, S2).
"""
from __future__ import annotations

import dataclasses
from collections.abc import Awaitable, Callable

from orchestrator.merge_lane.batch_state import BatchState
from orchestrator.merge_lane.culprit_scan import FailureEvidence
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_lane.verify_failure_outcome import conviction_outcome

__all__ = ['ConvictionLane', 'apply_pending_convictions']


@dataclasses.dataclass(frozen=True)
class ConvictionLane:
    """What applying a conviction needs from the merger."""

    batch_state: BatchState
    waiting_request: Callable[[str], MergeRequest | None]
    """The request buffered under this id and unreserved, or None; its result may already be done."""
    branch_tip: Callable[[MergeRequest], Awaitable[str | None]]
    resolve: Callable[[MergeRequest, MergeOutcome], None]
    """Remove the request from its buffer and deliver the outcome."""
    spawn_dry_run: Callable[[MergeRequest, MergeOutcome, FailureEvidence], None]


async def apply_pending_convictions(lane: ConvictionLane) -> None:
    """Apply or lapse every pending conviction whose request waits in a buffer."""
    for request_id in list(lane.batch_state.pending_convictions()):
        req = lane.waiting_request(request_id)
        if req is None:
            continue
        if req.result.done():
            lane.batch_state.lapse_conviction(request_id)
            continue
        tip = await lane.branch_tip(req)
        _settle(lane, request_id, req, tip)


def _settle(lane: ConvictionLane, request_id: str, req: MergeRequest, tip: str | None) -> None:
    """With no await: re-read the conviction and the buffer, then convict or lapse."""
    conviction = lane.batch_state.pending_convictions().get(request_id)
    if conviction is None or lane.waiting_request(request_id) is not req:
        return
    if req.result.done() or conviction.tip is None or tip != conviction.tip:
        lane.batch_state.lapse_conviction(request_id)
        return
    outcome = conviction_outcome(conviction.evidence, conviction.checks)
    lane.batch_state.conviction_applied(request_id)
    lane.resolve(req, outcome)
    lane.spawn_dry_run(req, outcome, conviction.evidence)
