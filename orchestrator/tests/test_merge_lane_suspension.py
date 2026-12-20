"""The merge worker's shutdown outcome: which settled requests are suspended, not finalized."""
from __future__ import annotations

import asyncio

import pytest
from _merge_settle_cases import SETTLE_CASES, SettleFuture

from orchestrator.merge_lane.queue_store import survives_restart
from orchestrator.merge_lane.suspension import resolved_with_shutdown
from orchestrator.merge_lane.types import MergeOutcome

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


@pytest.mark.parametrize(('settle', 'suspended'), SETTLE_CASES)
async def test_only_the_shutdown_outcome_suspends_a_request(
    settle: SettleFuture, suspended: bool,
) -> None:
    result: asyncio.Future[MergeOutcome] = asyncio.get_running_loop().create_future()
    settle(result)

    assert resolved_with_shutdown(result) is suspended


@pytest.mark.parametrize(('settle', '_suspended'), SETTLE_CASES)
async def test_a_request_is_suspended_exactly_when_the_journal_keeps_it(
    settle: SettleFuture, _suspended: bool,
) -> None:
    """No merge_finalized row exactly when the next start re-enqueues it (task 6310).

    Were survives_restart widened without the intake classification, a kept
    request would finalize on stop and again after recovery.
    """
    result: asyncio.Future[MergeOutcome] = asyncio.get_running_loop().create_future()
    settle(result)

    assert survives_restart(result) is resolved_with_shutdown(result)
