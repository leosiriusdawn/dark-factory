"""The harness hands the recovered-merge owner its OWN in-flight registry (task 10684).

``Harness._recover_pending_merges`` acquires each recovered request's slot in
``_merge_inflight_registry``, and a TaskWorkflow attaches to that same slot.
The owner reads attachment from the entry it finds there at adopt, so a halt
outcome is filed by exactly one of them: the attached workflow, or else the
owner. Handing the owner any other registry still type-checks, but the owner
then never sees the workflow, and both file.

This file imports no ``orchestrator.merge_lane`` module: it reads harness
privates, which the merge-lane ratchet (``scripts/merge_lane_metrics.py``)
would count against a lane-importing file. ``_workflow_waiter`` builds the
workflow's ``WaiterRecord``.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from _orch_helpers import (
    wire_clear_claim_then_set_status,
    wire_live_status_from_get_task,
    wire_scheduler_liveness_mock,
)
from _startup_harness import (
    drain_background_tasks,
    harness_with_real_merge_worker,
    merge_lane_harness_factory,
    recover_requests,
    recovered_request,
)
from _workflow_waiter import attach_workflow_waiter

from orchestrator.harness import Harness

pytestmark = pytest.mark.medium

_TID = '40'


@pytest.fixture
def scheduler_double() -> MagicMock:
    scheduler = MagicMock()
    wire_scheduler_liveness_mock(scheduler)
    wire_clear_claim_then_set_status(scheduler)
    wire_live_status_from_get_task(scheduler)
    scheduler.get_statuses = AsyncMock(return_value=({_TID: 'in-progress'}, None))
    scheduler.get_task = AsyncMock(return_value={'status': 'in-progress', 'metadata': {}})
    scheduler.set_task_status = AsyncMock()
    return scheduler


def _acquire_recovery_slot(h: Harness, request: SimpleNamespace) -> None:
    """Hold *request*'s slot as ``recover_pending_merges`` does for a recovered winner."""
    assert h._merge_inflight_registry.acquire(
        request.branch.bare_id, request.task_id, request.result,
        request_id=request.request_id, source='recovery',
    )


@pytest.mark.asyncio
@pytest.mark.parametrize('attached', [True, False], ids=['attached', 'not_attached'])
async def test_a_halt_is_filed_by_the_attached_workflow_or_else_by_the_owner(
    attached: bool, tmp_path: Path, scheduler_double: MagicMock,
) -> None:
    make = merge_lane_harness_factory(tmp_path)
    harness = await harness_with_real_merge_worker(make, scheduler_double)
    worker = harness._merge_worker
    assert worker is not None
    scheduler_double._dispatched.add(_TID)
    request = recovered_request(_TID)
    _acquire_recovery_slot(harness, request)
    await recover_requests(harness, request)
    workflow_result = attach_workflow_waiter(
        harness._merge_inflight_registry, request.branch.bare_id, f'mr-workflow-{_TID}',
    ) if attached else None

    worker.halt_for_wip('park of the main checkout failed')
    outcome = SimpleNamespace(
        status='stash_failed', reason='park failed', dirty_files=['README.md'],
        recovery_branch=None, overlap_files=None, merge_sha=None,
    )
    request.result.set_result(outcome)
    await drain_background_tasks(harness)

    assert harness._escalation_queue is not None
    filed = harness._escalation_queue.get_by_task(_TID, status='pending', level=1)
    scheduler_double.set_task_status.assert_not_awaited()
    if attached:
        assert workflow_result is not None and workflow_result.result() is outcome
        assert filed == []
        assert worker.halt_owner_esc_id is None
    else:
        [esc] = filed
        assert esc.category == 'stash_failed'
        assert worker.is_halt_owner(esc.id)
