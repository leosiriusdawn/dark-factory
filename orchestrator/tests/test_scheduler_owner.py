"""The test-side Scheduler owner closes every Scheduler a test builds (task 14084)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _call_recorder import BlockingCall
from _scheduler_owner import Schedulers

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.scheduler import Scheduler

pytestmark = pytest.mark.medium


def _pending_task(task_id: str) -> dict:
    return {'id': task_id, 'title': f'Task {task_id}', 'status': 'pending', 'priority': 'medium',
            'dependencies': [], 'metadata': {'files': [f'mod{task_id}']}}


@pytest.mark.asyncio
async def test_closing_the_owner_ends_the_refresh_each_owned_scheduler_started(tmp_path: Path) -> None:
    before = asyncio.all_tasks()
    reader = BlockingCall({})
    owner = Schedulers()
    try:
        for n in range(2):
            built = Scheduler(
                OrchestratorConfig(project_root=tmp_path, max_per_module=1),
                event_store=EventStore(tmp_path / f'runs-{n}.db', f'run-{n}'),
                branch_work_reader=reader,
            )
            scheduler = owner.own(built)
            assert scheduler is built
            scheduler.finish_startup()
            scheduler.get_tasks = AsyncMock(return_value=[_pending_task(str(n + 1))])
            await scheduler.acquire_next()

        await reader.entered()
        started = asyncio.all_tasks() - before - {asyncio.current_task()}
        assert len([task for task in started if not task.done()]) >= 2

        await owner.aclose()

        left = asyncio.all_tasks() - before - {asyncio.current_task()}
        assert [task for task in left if not task.done()] == []
    finally:
        reader.release()


@pytest.mark.asyncio
async def test_a_failing_close_does_not_leave_later_owned_schedulers_open(tmp_path: Path) -> None:
    owner = Schedulers()
    first = owner.own(Scheduler(OrchestratorConfig(project_root=tmp_path, max_per_module=1)))
    second = owner.own(Scheduler(OrchestratorConfig(project_root=tmp_path, max_per_module=1)))
    first.aclose = AsyncMock(side_effect=RuntimeError('first close failed'))
    second.aclose = AsyncMock(return_value=None)

    with pytest.raises(ExceptionGroup) as raised:
        await owner.aclose()

    second.aclose.assert_awaited_once()
    assert [str(exc) for exc in raised.value.exceptions] == ['first close failed']
