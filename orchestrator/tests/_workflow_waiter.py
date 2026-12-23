"""A TaskWorkflow's peer waiter on an in-flight merge slot, attached as its merge phase does.

Imported by bare module name (``from _workflow_waiter import ...``), matching
the flat-test-helper convention of ``_orch_helpers.py``. The lane import lives
here so a test that reads harness privates can attach a workflow without
itself importing a merge-lane module.
"""

from __future__ import annotations

import asyncio

from orchestrator.merge_lane import InFlightMergeRegistry, MergeOutcome, WaiterRecord


def attach_workflow_waiter(
    registry: InFlightMergeRegistry, branch: str, request_id: str,
) -> asyncio.Future[MergeOutcome]:
    """Attach a workflow waiter to *branch*'s live slot in *registry*; the future it waits on."""
    future: asyncio.Future[MergeOutcome] = asyncio.get_running_loop().create_future()
    waiter = WaiterRecord(request_id=request_id, future=future, source='workflow')
    if not registry.attach(branch, waiter):
        raise AssertionError(f'branch {branch!r} has no in-flight slot to attach to')
    return future
