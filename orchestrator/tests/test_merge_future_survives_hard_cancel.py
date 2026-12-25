"""A hard cancel of a workflow never cancels the merge future it awaits (task 6267).

orchestrator/src/orchestrator/merge_lane/queue_store.py::survives_restart
drops every cancelled request from the durable merge journal. That is right
only while no shutdown cancels a merge future: at a graceful stop the harness
HARD-cancels each workflow task, the future must stay pending, and the merge
worker's stop() then resolves it with the shutdown outcome the journal keeps.
These tests pin the workflow half of that claim: both of the workflow's merge
awaits (a single request's, with its soft-cancel detach hook, and a train's,
without one) leave the future pending when the awaiting task is hard-cancelled.

If one fails, a graceful restart would drop every workflow-owned journal
record. Do not change survives_restart's keep rule to make it pass: restore
the guarantee instead.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.scheduler import TaskAssignment
from orchestrator.workflow import TaskWorkflow

pytestmark = pytest.mark.asyncio


def workflow_for(tmp_path: Path) -> TaskWorkflow:
    return TaskWorkflow(
        assignment=TaskAssignment(task_id='6267', task={'id': '6267'}, modules=[]),
        config=OrchestratorConfig(project_root=tmp_path),
        git_ops=MagicMock(),
        scheduler=MagicMock(),
        briefing=MagicMock(),
        mcp=None,
        cancel_event=asyncio.Event(),
    )


@pytest.mark.parametrize('with_detach_hook', [
    pytest.param(True, id='single-request-await'),
    pytest.param(False, id='train-await'),
])
async def test_a_hard_cancelled_workflow_leaves_its_merge_future_pending(
    tmp_path: Path, with_detach_hook: bool,
) -> None:
    merge_future: asyncio.Future[object] = asyncio.get_running_loop().create_future()
    detaches: list[str] = []
    on_soft_cancel: Callable[[], None] | None = (
        (lambda: detaches.append('detach')) if with_detach_hook else None
    )
    awaiting = asyncio.create_task(
        workflow_for(tmp_path)._await_cancellable(
            merge_future, on_soft_cancel=on_soft_cancel,
        ),
    )
    await asyncio.sleep(0)

    awaiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await awaiting

    assert not merge_future.done(), (
        'a hard cancel must leave the merge future pending, so the worker '
        'resolves it with the shutdown outcome the journal keeps'
    )
    assert detaches == [], 'a hard cancel must not run the soft-cancel detach'
