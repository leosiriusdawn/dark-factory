"""The ways a merge request's future can settle, and whether each is the shutdown outcome.

One table for both sides of task 6310's invariant: a request gets no
merge_finalized row exactly when the journal keeps it. The journal side is
``orchestrator/src/orchestrator/merge_lane/queue_store.py::survives_restart``;
the event side is intake's ``resolved_with_shutdown`` branch
(``orchestrator/src/orchestrator/merge_lane/suspension.py::resolved_with_shutdown``).
``orchestrator/tests/test_merge_lane_suspension.py`` pins that the two agree
on every case here.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable

import pytest

from orchestrator.merge_lane.suspension import MERGE_WORKER_SHUTDOWN_REASON
from orchestrator.merge_lane.types import MergeOutcome, OperatorMergeCancel

SettleFuture = Callable[[asyncio.Future[MergeOutcome]], object]

SETTLE_CASES = [
    pytest.param(lambda fut: None, False, id='still-pending'),
    pytest.param(lambda fut: fut.cancel(), False, id='bare-cancel'),
    pytest.param(
        lambda fut: fut.cancel(OperatorMergeCancel('mr-x')), False,
        id='operator-cancelled',
    ),
    pytest.param(
        lambda fut: fut.set_result(MergeOutcome('blocked', reason=MERGE_WORKER_SHUTDOWN_REASON)),
        True, id='shutdown-outcome',
    ),
    pytest.param(
        lambda fut: fut.set_result(MergeOutcome('blocked', reason='merge conflict')),
        False, id='other-blocked-outcome',
    ),
    pytest.param(lambda fut: fut.set_result(MergeOutcome('done')), False, id='done-outcome'),
    pytest.param(
        lambda fut: fut.set_exception(RuntimeError('merger error')), False,
        id='exception-set',
    ),
]
"""``(settle, is_shutdown)`` pairs: *settle* puts a fresh future in one end state."""
