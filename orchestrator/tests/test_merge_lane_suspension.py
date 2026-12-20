"""The merge worker's shutdown outcome: which settled requests are suspended, not finalized."""
from __future__ import annotations

import asyncio
from collections.abc import Callable

import pytest

from orchestrator.merge_lane.suspension import (
    MERGE_WORKER_SHUTDOWN_REASON,
    resolved_with_shutdown,
)
from orchestrator.merge_lane.types import MergeOutcome, OperatorMergeCancel

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

SettleFuture = Callable[[asyncio.Future[MergeOutcome]], object]


@pytest.mark.parametrize(('settle', 'suspended'), [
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
])
async def test_only_the_shutdown_outcome_suspends_a_request(
    settle: SettleFuture, suspended: bool,
) -> None:
    result: asyncio.Future[MergeOutcome] = asyncio.get_running_loop().create_future()
    settle(result)

    assert resolved_with_shutdown(result) is suspended
