"""No agent task is dispatched beside an unresolved remote attempt (remote-agent-workers-prd.md §2, task 15641)."""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from shared.scheduler_overrides import OverrideStore

from orchestrator.agent_attempt_decision import Decision, RecoveryStep, TaskFences
from orchestrator.config import OrchestratorConfig
from orchestrator.scheduler import Scheduler, SchedulerCallbacks

pytestmark = pytest.mark.asyncio

_ROOT = '/proj'


def _pending(task_id: str, **metadata: Any) -> dict[str, Any]:
    return {
        'id': task_id, 'title': f'Task {task_id}', 'status': 'pending', 'dependencies': [],
        'metadata': {'files': [f'mod_{task_id}'], **metadata}, 'priority': 'medium',
    }


class _Journal:
    """What the scheduler is told about the remote attempts, which a test changes between ticks."""

    def __init__(self, *fenced: str) -> None:
        self.fences = self._holding(*fenced)
        self.breaks = False
        self.reads = 0

    def hold(self, *fenced: str) -> None:
        self.fences = self._holding(*fenced)

    def fault(self) -> None:
        self.fences = TaskFences({}, journal_fault='the journal is damaged')

    async def __call__(self) -> TaskFences:
        self.reads += 1
        if self.breaks:
            raise RuntimeError('a bug in the consult')
        return self.fences

    def _holding(self, *fenced: str) -> TaskFences:
        return TaskFences({
            task: Decision(step=RecoveryStep.PROBE, detail=f'the worker of {task} is silent') for task in fenced})


@pytest.fixture
def overrides(tmp_path: Path) -> OverrideStore:
    return OverrideStore(tmp_path / 'o.db')


@pytest.fixture
def scheduling(overrides: OverrideStore) -> Callable[..., Scheduler]:
    def build(journal: _Journal | None, *tasks: dict[str, Any]) -> Scheduler:
        scheduler = Scheduler(
            OrchestratorConfig(max_per_module=1), override_store=overrides,
            callbacks=SchedulerCallbacks(remote_attempt_fences=journal))
        scheduler._project_root = _ROOT
        scheduler.finish_startup()
        scheduler.get_tasks = AsyncMock(return_value=list(tasks))
        return scheduler

    return build


async def _dispatched(scheduler: Scheduler) -> str | None:
    assignment = await scheduler.acquire_next()
    return None if assignment is None else assignment.task_id


async def test_a_fenced_task_waits_and_the_one_beside_it_does_not(scheduling: Callable[..., Scheduler]) -> None:
    journal = _Journal('1')
    scheduler = scheduling(journal, _pending('1'), _pending('2'))
    assert await _dispatched(scheduler) == '2'
    assert await _dispatched(scheduler) is None
    assert not scheduler.lock_table.is_held('1')
    assert journal.reads == 2

    journal.hold()

    assert await _dispatched(scheduler) == '1'


@pytest.mark.parametrize('pin', ['operator', 'main health fix'])
async def test_a_pin_does_not_pass_the_fence(
    scheduling: Callable[..., Scheduler], overrides: OverrideStore, pin: str,
) -> None:
    if pin == 'operator':
        overrides.set_override(_ROOT, '1', pinned=True, pin_order=0)
    else:
        overrides.pin_main_health_fix(_ROOT, '1')
    journal = _Journal('1')
    scheduler = scheduling(journal, _pending('1'), _pending('2'))
    assert await _dispatched(scheduler) == '2'
    journal.hold()
    assert await _dispatched(scheduler) == '1'


@pytest.mark.parametrize('breaks', [False, True], ids=['a damaged journal', 'a consult that raises'])
async def test_without_an_answer_only_a_deterministic_task_runs(
    scheduling: Callable[..., Scheduler], caplog: pytest.LogCaptureFixture, breaks: bool,
) -> None:
    journal = _Journal()
    journal.fault()
    journal.breaks = breaks
    scheduler = scheduling(journal, _pending('1'), _pending('2'), _pending('3', task_kind='deterministic'))
    with caplog.at_level(logging.WARNING, logger='orchestrator.scheduler'):
        assert await _dispatched(scheduler) == '3'
        assert await _dispatched(scheduler) is None
    assert ('a bug in the consult' if breaks else 'the journal is damaged') in caplog.text
    journal.breaks = False
    journal.hold()
    assert await _dispatched(scheduler) == '1'


async def test_the_reason_is_logged_when_it_changes(
    scheduling: Callable[..., Scheduler], caplog: pytest.LogCaptureFixture,
) -> None:
    journal = _Journal('1')
    scheduler = scheduling(journal, _pending('1'))

    def about_the_fence() -> list[str]:
        said = [record.getMessage() for record in caplog.records if 'remote attempt' in record.getMessage()]
        caplog.clear()
        return said

    with caplog.at_level(logging.INFO, logger='orchestrator.scheduler'):
        await _dispatched(scheduler)
        [withheld] = about_the_fence()
        assert 'the worker of 1 is silent' in withheld
        await _dispatched(scheduler)
        assert about_the_fence() == []
        journal.hold()
        assert await _dispatched(scheduler) == '1'
        [freed] = about_the_fence()
        assert '1' in freed


async def test_without_the_consult_nothing_changes(scheduling: Callable[..., Scheduler]) -> None:
    assert await _dispatched(scheduling(None, _pending('1'))) == '1'
