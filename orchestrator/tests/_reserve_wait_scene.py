"""The allowance-reserve wait scene shared by the harness's stall and eviction tests (task 13343).

A real UsageGate in state B2 (every account but the reserve capped, on the
``shared.testing_reserve`` PROTECTED calendar), a low-tier agent call left
waiting on it, and workflow slots held in the harness. Both
``test_harness_progress_age.py`` and ``test_harness_idle_workflow_eviction.py``
build this scene, so it lives here once. The builders are async context
managers rather than pytest fixtures, so a test file wraps them in its own
fixture or enters them with ``async with``.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from datetime import datetime
from pathlib import Path

from _run_loop_board import until
from shared.account_reserve import WorkClass, WorkKind
from shared.testing_reserve import ReserveClock, cap_all_but_reserve, reserve_gate
from shared.usage_gate import UsageGate

from orchestrator.harness import Harness
from orchestrator.slot_lease import SlotLease


@contextlib.asynccontextmanager
async def forever_tasks() -> AsyncIterator[Callable[[str], asyncio.Task]]:
    """Starts named tasks that wait forever, standing in for workflow slot coroutines; cancels them on exit."""
    started: list[asyncio.Task] = []

    def start(name: str) -> asyncio.Task:
        task = asyncio.create_task(asyncio.Event().wait(), name=name)
        started.append(task)
        return task

    try:
        yield start
    finally:
        for task in started:
            task.cancel()
        for task in started:
            with contextlib.suppress(asyncio.CancelledError):
                await task


@contextlib.asynccontextmanager
async def b2_reserve_gate(tmp_path: Path) -> AsyncIterator[UsageGate]:
    """A real gate in state B2 on the PROTECTED calendar: every account but the reserve capped."""
    accounts = tmp_path / 'accounts'
    accounts.mkdir()
    gate = reserve_gate(accounts, clock=ReserveClock())
    cap_all_but_reserve(gate)
    try:
        yield gate
    finally:
        await gate.shutdown()


def hold_slot(h: Harness, task_id: str, task: asyncio.Task, granted_at: datetime) -> None:
    """Make *task* the live workflow slot of *task_id*, leased since *granted_at*."""
    h._slot_lease_registry()[task_id] = SlotLease(task_id, h.scheduler, asyncio.Semaphore(1), granted_at=granted_at)
    h._workflow_slot_tasks[task_id] = task


@contextlib.asynccontextmanager
async def waiting_low_call(gate: UsageGate, *, project_id: str, task_id: str) -> AsyncIterator[None]:
    """A low-tier agent call of *task_id* in *project_id*, waiting on the reserve while the block runs."""
    before = gate.reserve_waiters
    waiter = asyncio.create_task(gate.before_invoke(work_class=WorkClass(
        kind=WorkKind.TASK, project_id=project_id, tier='low', task_id=task_id, role='planner',
    )))
    try:
        await until(lambda: gate.reserve_waiters == before + 1, f'task {task_id} waits on the reserve')
        yield
    finally:
        waiter.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await waiter
