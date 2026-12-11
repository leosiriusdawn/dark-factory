"""The merge-phase strand sweep is the last step of the harness's stranded-reconcile pass (task 4589).

The sweep's own behaviour is pinned in test_merge_phase_strand.py; these tests
pin what the harness hands it: the scheduler's pre-enqueue stamps, its live
workflow slots, the shared in-flight merge registry and its escalation queue,
and that recovery runs through the status-precedes-kill teardown.  The
scheduler is real, on an injected clock, with its task-store calls spied so no
pass leaves the process.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from escalation.queue import EscalationQueue

from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness
from orchestrator.merge_lane import InFlightMergeRegistry
from orchestrator.scheduler import Scheduler

pytestmark = pytest.mark.medium

TID = '42'


@pytest.fixture
def clock() -> dict[str, float]:
    return {'t': 1000.0}


@pytest.fixture
def scheduler(tmp_path: Path, clock: dict[str, float], monkeypatch: pytest.MonkeyPatch) -> Scheduler:
    sched = Scheduler(OrchestratorConfig(project_root=tmp_path), time_source=lambda: clock['t'])
    monkeypatch.setattr(sched, 'get_status', AsyncMock(return_value='in-progress'))
    monkeypatch.setattr(sched, 'set_task_status', AsyncMock())
    monkeypatch.setattr(sched, 'get_task', AsyncMock(return_value=None))
    monkeypatch.setattr(sched, 'update_task', AsyncMock())
    monkeypatch.setattr(sched, 'get_statuses', AsyncMock(return_value=({}, None)))
    monkeypatch.setattr(sched, 'set_task_claimant', AsyncMock(return_value=True))
    return sched


@pytest.fixture
def harness(tmp_path: Path, scheduler: Scheduler) -> Harness:
    h = Harness(OrchestratorConfig(project_root=tmp_path))
    h.scheduler = scheduler
    h.usage_gate = None
    return h


@pytest_asyncio.fixture
async def live_slot(harness: Harness) -> AsyncIterator[Callable[[str], asyncio.Task]]:
    """Holds a workflow slot for a task with a coroutine that waits forever."""
    started: list[asyncio.Task] = []

    def hold(task_id: str) -> asyncio.Task:
        task = asyncio.create_task(asyncio.Event().wait(), name=f'slot-{task_id}')
        started.append(task)
        _register_slot(harness, task_id, task)
        return task

    yield hold
    for task in started:
        task.cancel()
    for task in started:
        with contextlib.suppress(asyncio.CancelledError):
            await task


def _register_slot(harness: Harness, task_id: str, task: asyncio.Task) -> None:
    """The suite's one write of the harness's workflow-slot registries."""
    harness._workflow_slot_tasks[task_id] = task
    harness._workflow_cancel_events[task_id] = asyncio.Event()


def _bind_queue(harness: Harness, path: Path) -> EscalationQueue:
    """The suite's one write of the harness's escalation queue."""
    queue = EscalationQueue(path)
    harness._escalation_queue = queue
    return queue


def _shared_registry(harness: Harness) -> InFlightMergeRegistry:
    """The suite's one read of the harness's shared in-flight merge registry."""
    return harness._merge_inflight_registry


async def _stranded_reconcile_pass(harness: Harness) -> None:
    """The suite's one call of the stranded-reconcile BackgroundService pass."""
    await harness._run_stranded_reconcile_pass()


def _spy(method: Any) -> AsyncMock:
    return cast(AsyncMock, method)


def _strand(harness: Harness, clock: dict[str, float]) -> None:
    harness.scheduler.note_merge_phase_entered(TID)
    clock['t'] += harness.config.merge_phase_strand.threshold_secs + 1


@pytest.mark.asyncio
class TestStrandedReconcilePassWiring:
    async def test_a_strand_is_restarted_through_the_teardown(
        self, harness: Harness, scheduler: Scheduler, clock: dict[str, float],
        live_slot: Callable[[str], asyncio.Task], tmp_path: Path,
    ) -> None:
        queue = _bind_queue(harness, tmp_path / 'esc')
        slot = live_slot(TID)
        _strand(harness, clock)

        await _stranded_reconcile_pass(harness)

        records = queue.get_by_task(TID, status='pending')
        assert [(r.category, r.level, r.severity) for r in records] == [('merge_phase_stranded', 0, 'info')]
        assert [c.args for c in _spy(scheduler.set_task_status).await_args_list] == [(TID, 'pending')]
        with contextlib.suppress(asyncio.CancelledError):
            await slot
        assert slot.cancelled()

    async def test_a_merge_request_in_the_shared_registry_holds_the_task(
        self, harness: Harness, scheduler: Scheduler, clock: dict[str, float],
        live_slot: Callable[[str], asyncio.Task], tmp_path: Path,
    ) -> None:
        queue = _bind_queue(harness, tmp_path / 'esc')
        live_slot(TID)
        assert _shared_registry(harness).acquire(f'task/{TID}', TID, asyncio.get_running_loop().create_future())
        _strand(harness, clock)

        await _stranded_reconcile_pass(harness)

        assert queue.get_by_task(TID) == []
        _spy(scheduler.set_task_status).assert_not_awaited()

    async def test_a_sweep_fault_is_logged_and_never_raised(
        self, harness: Harness, scheduler: Scheduler, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture, tmp_path: Path,
    ) -> None:
        _bind_queue(harness, tmp_path / 'esc')
        monkeypatch.setattr(scheduler, 'merge_phase_ages', MagicMock(side_effect=RuntimeError('stamps unreadable')))

        with caplog.at_level(logging.WARNING, logger='orchestrator.harness'):
            await _stranded_reconcile_pass(harness)

        assert any(
            record.levelno == logging.WARNING and record.exc_info is not None
            and 'Merge-phase strand sweep' in record.getMessage()
            for record in caplog.records
        )
