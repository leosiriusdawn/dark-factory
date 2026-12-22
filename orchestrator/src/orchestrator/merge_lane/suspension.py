"""The merge worker's shutdown outcome (task 6310).

A request resolved with it is suspended, not settled: the journal keeps it, and
the next start re-enqueues it under the same request_id.
"""
from __future__ import annotations

import asyncio

from orchestrator.merge_lane.types import MergeOutcome

MERGE_WORKER_SHUTDOWN_REASON = 'Merge worker shutting down'
"""The reason :func:`is_merge_worker_shutdown` matches."""


def is_merge_worker_shutdown(outcome: MergeOutcome) -> bool:
    """Whether *outcome* is the merge worker's graceful-stop / crash outcome.

    stop() and the _merger_loop finally block resolve a still-live request with
    it. Such a request comes back on the next start; see
    ``orchestrator/src/orchestrator/merge_lane/queue_store.py::survives_restart``.
    """
    return outcome.status == 'blocked' and outcome.reason == MERGE_WORKER_SHUTDOWN_REASON


def resolved_with_shutdown(result: asyncio.Future[MergeOutcome]) -> bool:
    """Whether *result* was resolved with :func:`is_merge_worker_shutdown`'s outcome.

    A pending, cancelled or exception-set Future was not.
    """
    if not result.done() or result.cancelled() or result.exception() is not None:
        return False
    return is_merge_worker_shutdown(result.result())
