"""The two SchedulerFacade reads the rider offers use: ``read_tasks`` and ``lock_keys_for``.

``read_tasks`` raises ``TaskStoreUnreadable`` where ``get_tasks`` would answer ``[]``, so an
unreadable store never stands in for an empty pool (plans/followup-riders-prd.md sketch row 21).
``lock_keys_for`` is the public, cache-first face of the scheduler's lock-key derivation. A real
``Scheduler`` is driven through its ``mcp_session=`` seam with ``HermeticMcpSession``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from _orch_helpers import HermeticMcpSession
from _workflow_helpers import FakeScheduler

from orchestrator.config import OrchestratorConfig
from orchestrator.module_charter import derive_modules
from orchestrator.scheduler import Scheduler, SchedulerFacade, TaskStoreUnreadable

LOCK_DEPTH = 12
A = 'pkg/src/pkg/a.py'
B = 'pkg/src/pkg/b.py'


def _row(task_id: str, status: str = 'pending', **metadata: Any) -> dict[str, Any]:
    return {'id': task_id, 'title': f'task {task_id}', 'status': status, 'metadata': metadata}


def _scheduler(tmp_path: Path, session: HermeticMcpSession | None = None) -> Scheduler:
    config = OrchestratorConfig(project_root=tmp_path, lock_depth=LOCK_DEPTH)
    return Scheduler(config, mcp_session=session or HermeticMcpSession())


class _RaisingSession(HermeticMcpSession):
    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        if name == 'get_tasks':
            raise ConnectionError('fused-memory is down')
        return await super().call_tool(name, arguments, timeout=timeout)


class _UnparseableSession(HermeticMcpSession):
    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        if name == 'get_tasks':
            return self._envelope(json.dumps({'tasks': 'not a list'}))
        return await super().call_tool(name, arguments, timeout=timeout)


class TestReadTasks:
    @pytest.mark.asyncio
    async def test_it_answers_the_parsed_rows(self, tmp_path: Path) -> None:
        rows = [_row('1', files=[A]), _row('2', files=[B])]

        got = await _scheduler(tmp_path, HermeticMcpSession(tasks=rows)).read_tasks(statuses=['pending'])

        assert [row['id'] for row in got] == ['1', '2']
        assert got[0]['metadata']['files'] == [A]

    @pytest.mark.asyncio
    async def test_an_empty_store_is_an_empty_list(self, tmp_path: Path) -> None:
        assert await _scheduler(tmp_path).read_tasks(statuses=['pending']) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('session_cls', [_RaisingSession, _UnparseableSession], ids=['raises', 'unparseable'])
    async def test_a_failed_read_raises_rather_than_answering_empty(
        self, tmp_path: Path, session_cls: type[HermeticMcpSession],
    ) -> None:
        scheduler = _scheduler(tmp_path, session_cls())

        with pytest.raises(TaskStoreUnreadable, match='pending'):
            await scheduler.read_tasks(statuses=['pending'])


class TestLockKeysFor:
    def test_an_uncached_row_derives_its_declared_files(self, tmp_path: Path) -> None:
        row = _row('7', files=[A, B])

        assert _scheduler(tmp_path).lock_keys_for(row) == derive_modules([A, B], LOCK_DEPTH)

    def test_a_repeat_read_answers_the_same_keys(self, tmp_path: Path) -> None:
        scheduler = _scheduler(tmp_path)
        row = _row('7', files=[A])

        first = scheduler.lock_keys_for(row)

        assert scheduler.lock_keys_for(row) == first == [A]

    @pytest.mark.asyncio
    async def test_keys_the_scheduler_cached_for_a_widened_task_win(self, tmp_path: Path) -> None:
        scheduler = _scheduler(tmp_path)
        row = _row('7', files=[A])

        result = await scheduler.handle_blast_radius_expansion('7', [A], [A, B], persist_files=[A, B])

        assert result.applied is True
        assert scheduler.lock_keys_for(row) == sorted([A, B])

    def test_a_deterministic_row_holds_no_key(self, tmp_path: Path) -> None:
        row = _row('7', files=[A], task_kind='deterministic')

        assert _scheduler(tmp_path).lock_keys_for(row) == []

    def test_a_row_with_no_derivable_files_takes_the_fallback_key(self, tmp_path: Path) -> None:
        assert _scheduler(tmp_path).lock_keys_for(_row('7')) == ['task-7']


class TestFacade:
    def test_the_real_scheduler_still_conforms(self) -> None:
        assert isinstance(Scheduler(OrchestratorConfig()), SchedulerFacade)

    def test_the_fake_scheduler_still_conforms(self) -> None:
        assert isinstance(FakeScheduler(), SchedulerFacade)


class TestFakeScheduler:
    @pytest.mark.asyncio
    async def test_read_tasks_filters_by_status(self) -> None:
        fake = FakeScheduler()
        fake.task_data = {'1': _row('1'), '2': _row('2', status='in-progress'), '3': _row('3')}

        got = await fake.read_tasks(statuses=['pending'])

        assert [row['id'] for row in got] == ['1', '3']

    @pytest.mark.asyncio
    async def test_read_tasks_raises_its_configured_error(self) -> None:
        fake = FakeScheduler()
        fake.read_tasks_error = TaskStoreUnreadable(['pending'])

        with pytest.raises(TaskStoreUnreadable):
            await fake.read_tasks(statuses=['pending'])

    def test_lock_keys_for_derives_at_its_lock_depth(self) -> None:
        fake = FakeScheduler()

        assert fake.lock_depth == 12
        assert fake.lock_keys_for(_row('7', files=[A, B])) == derive_modules([A, B], 12)
        fake.lock_depth = 2
        assert fake.lock_keys_for(_row('7', files=[A])) == ['pkg/src']

    def test_lock_keys_for_falls_back_to_the_task_key(self) -> None:
        assert FakeScheduler().lock_keys_for(_row('7')) == ['task-7']
