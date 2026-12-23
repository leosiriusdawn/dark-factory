"""The scheduler's auto-eval pair seams: the dispatch hold and the stranded-blocked sweep.

The rule itself is ``orchestrator.auto_eval_pair.AutoEvalPair.partner_blocks``;
these tests check that the scheduler applies it wherever a paired task could
be dispatched or re-pended.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from escalation.queue import EscalationQueue
from shared.scheduler_overrides import OverrideStore

from orchestrator.config import OrchestratorConfig
from orchestrator.scheduler import _CONTINUE, Scheduler, SchedulerCallbacks, TickContext

FIXED_DT = datetime(2026, 7, 10, 12, 0, 0, tzinfo=UTC)


def _pending(task_id: str, metadata: dict[str, Any]) -> dict[str, Any]:
    return {
        'id': task_id, 'title': f'Task {task_id}', 'status': 'pending', 'dependencies': [],
        'metadata': {'files': [f'mod_{task_id}'], **metadata}, 'priority': 'medium',
    }


def _with_status(task: dict[str, Any], status: str) -> dict[str, Any]:
    return {**task, 'status': status}


_ORIGINAL = _pending('7', {'auto_eval_pair': '9'})
_REDO = _pending('9', {'auto_eval_redo': True, 'auto_eval_pair': '7'})


def _dispatching_scheduler(tasks: list[dict[str, Any]]) -> Scheduler:
    scheduler = Scheduler(OrchestratorConfig(max_per_module=1))
    scheduler.finish_startup()
    scheduler.get_tasks = AsyncMock(return_value=tasks)
    return scheduler


@pytest.mark.asyncio
class TestDispatchHold:
    async def test_pending_redo_dispatches_before_the_original_and_then_holds_it(self) -> None:
        scheduler = _dispatching_scheduler([_ORIGINAL, _REDO])

        first = await scheduler.acquire_next()

        assert first is not None
        assert first.task_id == '9'
        scheduler.get_tasks = AsyncMock(return_value=[_ORIGINAL, _with_status(_REDO, 'in-progress')])
        second = await scheduler.acquire_next()
        assert second is None or second.task_id != '7'

    async def test_original_is_held_while_its_redo_runs(self) -> None:
        scheduler = _dispatching_scheduler([_ORIGINAL, _with_status(_REDO, 'in-progress')])

        result = await scheduler.acquire_next()

        assert result is None or result.task_id != '7'

    async def test_redo_dispatches_while_its_original_is_blocked(self) -> None:
        scheduler = _dispatching_scheduler([_with_status(_ORIGINAL, 'blocked'), _REDO])

        result = await scheduler.acquire_next()

        assert result is not None
        assert result.task_id == '9'

    async def test_original_whose_partner_is_not_active_dispatches(self) -> None:
        scheduler = _dispatching_scheduler([_ORIGINAL])

        result = await scheduler.acquire_next()

        assert result is not None
        assert result.task_id == '7'


def _blocked(task_id: str, metadata: dict[str, Any]) -> dict[str, Any]:
    return {
        'id': task_id, 'status': 'blocked', 'dependencies': [], 'metadata': metadata,
        'claimant_run_id': None, 'heartbeat_at': None,
    }


class _SweepRig:
    """A scheduler whose stranded-blocked sweep writes land on recording mocks."""

    def __init__(self, queue_dir: Path) -> None:
        self.scheduler = Scheduler(OrchestratorConfig(max_per_module=1), wall_time_source=lambda: FIXED_DT)
        self.set_task_status = AsyncMock()
        self.set_task_claimant = AsyncMock()
        self.scheduler.set_task_status = self.set_task_status
        self.scheduler.set_task_claimant = self.set_task_claimant
        self.scheduler.escalation_queue = EscalationQueue(queue_dir)

    async def sweep(self, task: dict[str, Any], partner_statuses: dict[str, str]) -> None:
        partners = [{'id': tid, 'status': status} for tid, status in partner_statuses.items()]
        ctx = TickContext(
            tasks=[task, *partners],
            status_map={str(task['id']): str(task['status']), **partner_statuses},
            tasks_by_id={str(t['id']): t for t in (task, *partners)},
        )
        assert await self.scheduler._phase_redispatch_stranded_blocked(ctx) is _CONTINUE


@pytest.fixture
def rig(tmp_path: Path) -> _SweepRig:
    return _SweepRig(tmp_path / 'queue')


_BLOCKED_ORIGINAL = _blocked('7', {'auto_eval_pair': '9'})


@pytest.mark.asyncio
class TestStrandedBlockedSweep:
    @pytest.mark.parametrize('partner_status', ['in-progress', 'pending'])
    async def test_original_held_by_its_redo_is_not_repended(
        self, rig: _SweepRig, partner_status: str
    ) -> None:
        await rig.sweep(_BLOCKED_ORIGINAL, {'9': partner_status})

        rig.set_task_status.assert_not_awaited()
        rig.set_task_claimant.assert_not_awaited()

    async def test_original_whose_partner_left_flight_is_repended(self, rig: _SweepRig) -> None:
        await rig.sweep(_BLOCKED_ORIGINAL, {})

        rig.set_task_status.assert_awaited_once_with('7', 'pending')


def _holding_7(task: dict[str, Any], _status_map: dict[str, str]) -> bool:
    return str(task['id']) == '7'


def _consulting_scheduler(
    tasks: list[dict[str, Any]], hook: AsyncMock, *, override_store: OverrideStore | None = None
) -> Scheduler:
    scheduler = Scheduler(
        OrchestratorConfig(max_per_module=1),
        callbacks=SchedulerCallbacks(auto_eval_pair_gate=hook),
        override_store=override_store,
    )
    scheduler.finish_startup()
    scheduler.get_tasks = AsyncMock(return_value=tasks)
    return scheduler


_UNPAIRED = _pending('A', {})


@pytest.mark.asyncio
class TestPairGateConsult:
    async def test_only_paired_candidates_are_consulted_and_a_withheld_one_is_skipped(self) -> None:
        hook = AsyncMock(side_effect=_holding_7)
        scheduler = _consulting_scheduler([_ORIGINAL, _UNPAIRED], hook)

        result = await scheduler.acquire_next()

        assert result is not None
        assert result.task_id == 'A'
        assert not scheduler.lock_table.is_held('7')
        consulted = [call.args for call in hook.await_args_list]
        assert [str(task['id']) for task, _ in consulted] == ['7']
        status_map = consulted[0][1]
        assert status_map['7'] == 'pending'
        assert status_map['A'] == 'pending'

    async def test_withheld_lone_candidate_dispatches_nothing(self) -> None:
        scheduler = _consulting_scheduler([_ORIGINAL], AsyncMock(side_effect=_holding_7))

        assert await scheduler.acquire_next() is None

    async def test_raising_consult_fails_open_with_a_warning(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        scheduler = _consulting_scheduler([_ORIGINAL], AsyncMock(side_effect=RuntimeError('boom')))

        with caplog.at_level(logging.WARNING, logger='orchestrator.scheduler'):
            result = await scheduler.acquire_next()

        assert result is not None
        assert result.task_id == '7'
        assert any(
            record.levelno == logging.WARNING and '7' in record.getMessage()
            for record in caplog.records
        )

    async def test_withheld_pinned_task_is_not_dispatched_by_the_pin_loop(self, tmp_path: Path) -> None:
        store = OverrideStore(tmp_path / 'o.db')
        store.set_override('/proj', '7', pinned=True, pin_order=0)
        scheduler = _consulting_scheduler(
            [_ORIGINAL], AsyncMock(side_effect=_holding_7), override_store=store,
        )
        scheduler._project_root = '/proj'

        result = await scheduler.acquire_next()

        assert result is None or result.task_id != '7'
        assert not scheduler.lock_table.is_held('7')
