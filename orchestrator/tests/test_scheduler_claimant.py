"""Tests for Scheduler claimant_run_id/heartbeat_at plumbing (task 2188).

PRD plans/task-status-authority-prd.md contract C4/D4 — omega1 threads the
first-class claimant fields through the orchestrator's only path to
tasks.db: Scheduler.dispatch_tool.

Covers:
  - step-9/10: set_task_status forwards claimant_run_id/heartbeat_at into the
    dispatch_tool arguments dict only when supplied (legacy calls unaffected).
  - step-11/12: new Scheduler.set_task_claimant dispatches the dedicated
    'set_task_claimant' tool, preserving the omitted-vs-explicit-None
    distinction, and is best-effort (never raises).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _park_test_helpers import make_task
from shared.task_read import TaskAbsent, TaskFound, TaskRead
from shared.task_statuses import TaskStatus

from orchestrator.claimant_lease import ClaimantLease, Ownership
from orchestrator.config import OrchestratorConfig
from orchestrator.eligibility_clock import EligibilityClockStore
from orchestrator.scheduler import Scheduler

pytestmark = pytest.mark.medium


def _arguments_from(call_args) -> dict:
    """Extract the 'arguments' dict from a dispatch_tool(name, arguments, ...) call."""
    if call_args.args and len(call_args.args) > 1:
        return call_args.args[1]
    return call_args.kwargs.get('arguments', {})


@pytest.fixture
def scheduler() -> Scheduler:
    config = OrchestratorConfig(max_per_module=1)
    return Scheduler(config)


# ---------------------------------------------------------------------------
# step-9/10: set_task_status forwards claimant kwargs
# ---------------------------------------------------------------------------


class TestSetTaskStatusClaimantForwarding:
    @pytest.mark.asyncio
    async def test_supplied_claimant_kwargs_forwarded(self, scheduler: Scheduler):
        """claimant_run_id/heartbeat_at land in the dispatch_tool arguments dict."""
        scheduler.dispatch_tool = AsyncMock(return_value={})  # empty dict -> success
        tid = 'task-claimant-1'

        await scheduler.set_task_status(
            tid, TaskStatus.IN_PROGRESS,
            claimant_run_id='X', heartbeat_at='Y',
        )

        scheduler.dispatch_tool.assert_called_once()
        arguments = _arguments_from(scheduler.dispatch_tool.call_args)
        assert arguments.get('id') == tid
        assert arguments.get('status') == 'in-progress'
        assert arguments.get('project_root') == scheduler._project_root
        assert arguments.get('claimant_run_id') == 'X'
        assert arguments.get('heartbeat_at') == 'Y'

    @pytest.mark.asyncio
    async def test_omitted_claimant_kwargs_absent_from_arguments(self, scheduler: Scheduler):
        """Legacy call (no claimant kwargs) must not carry those keys at all."""
        scheduler.dispatch_tool = AsyncMock(return_value={})
        tid = 'task-claimant-2'

        await scheduler.set_task_status(tid, TaskStatus.IN_PROGRESS)

        scheduler.dispatch_tool.assert_called_once()
        arguments = _arguments_from(scheduler.dispatch_tool.call_args)
        assert 'claimant_run_id' not in arguments
        assert 'heartbeat_at' not in arguments

    @pytest.mark.asyncio
    async def test_claimant_kwargs_resent_on_transient_retry(self, scheduler: Scheduler):
        """Injected before the retry loop -> every retry attempt resends them."""
        import json as _json
        transient = {
            'result': {
                'content': [{
                    'type': 'text',
                    'text': _json.dumps({'error': 'TimeoutError(mcp down)', 'error_type': 'TimeoutError'}),
                }],
            },
        }
        scheduler.dispatch_tool = AsyncMock(side_effect=[transient, {}])
        tid = 'task-claimant-retry'

        await scheduler.set_task_status(
            tid, TaskStatus.IN_PROGRESS,
            claimant_run_id='X', heartbeat_at='Y',
        )

        assert scheduler.dispatch_tool.call_count == 2
        for call in scheduler.dispatch_tool.call_args_list:
            arguments = _arguments_from(call)
            assert arguments.get('claimant_run_id') == 'X'
            assert arguments.get('heartbeat_at') == 'Y'


# ---------------------------------------------------------------------------
# step-11/12: new Scheduler.set_task_claimant
# ---------------------------------------------------------------------------


class TestSchedulerSetTaskClaimant:
    @pytest.mark.asyncio
    async def test_string_kwargs_dispatch_set_task_claimant_tool(self, scheduler: Scheduler):
        scheduler.dispatch_tool = AsyncMock(return_value={})
        tid = 'task-9'

        landed = await scheduler.set_task_claimant(
            tid, claimant_run_id='run-x/session-y/pid=1', heartbeat_at='2026-07-08T00:00:00+00:00',
        )

        assert landed is True
        scheduler.dispatch_tool.assert_called_once()
        name = scheduler.dispatch_tool.call_args.args[0]
        assert name == 'set_task_claimant'
        arguments = _arguments_from(scheduler.dispatch_tool.call_args)
        assert arguments.get('id') == tid
        assert arguments.get('project_root') == scheduler._project_root
        assert arguments.get('claimant_run_id') == 'run-x/session-y/pid=1'
        assert arguments.get('heartbeat_at') == '2026-07-08T00:00:00+00:00'

    @pytest.mark.asyncio
    async def test_heartbeat_only_refresh_omits_claimant_run_id(self, scheduler: Scheduler):
        """A heartbeat-only refresh must not send claimant_run_id at all."""
        scheduler.dispatch_tool = AsyncMock(return_value={})
        tid = 'task-10'

        await scheduler.set_task_claimant(tid, heartbeat_at='2026-07-08T00:00:00+00:00')

        arguments = _arguments_from(scheduler.dispatch_tool.call_args)
        assert 'claimant_run_id' not in arguments
        assert arguments.get('heartbeat_at') == '2026-07-08T00:00:00+00:00'

    @pytest.mark.asyncio
    async def test_clear_forwards_explicit_none_for_both(self, scheduler: Scheduler):
        """Release clear: explicit None for both fields must be SENT, not omitted."""
        scheduler.dispatch_tool = AsyncMock(return_value={})
        tid = 'task-11'

        await scheduler.set_task_claimant(tid, claimant_run_id=None, heartbeat_at=None)

        arguments = _arguments_from(scheduler.dispatch_tool.call_args)
        assert 'claimant_run_id' in arguments
        assert arguments['claimant_run_id'] is None
        assert 'heartbeat_at' in arguments
        assert arguments['heartbeat_at'] is None

    @pytest.mark.asyncio
    async def test_no_kwargs_supplied_omits_both(self, scheduler: Scheduler):
        scheduler.dispatch_tool = AsyncMock(return_value={})
        tid = 'task-12'

        await scheduler.set_task_claimant(tid)

        arguments = _arguments_from(scheduler.dispatch_tool.call_args)
        assert 'claimant_run_id' not in arguments
        assert 'heartbeat_at' not in arguments

    @pytest.mark.asyncio
    @pytest.mark.parametrize('error', [RuntimeError('mcp down'), TimeoutError()], ids=['runtime', 'timeout'])
    async def test_best_effort_swallows_dispatch_tool_exception(self, scheduler: Scheduler, error: Exception):
        """A raised dispatch_tool error must NOT propagate; the call reports that the write did not land."""
        scheduler.dispatch_tool = AsyncMock(side_effect=error)
        tid = 'task-13'

        landed = await scheduler.set_task_claimant(tid, claimant_run_id=None, heartbeat_at=None)

        assert landed is False
        scheduler.dispatch_tool.assert_called_once()

    @pytest.mark.asyncio
    async def test_best_effort_swallows_rejection_response(self, scheduler: Scheduler):
        """An error-shaped dispatch_tool response must also not raise."""
        scheduler.dispatch_tool = AsyncMock(
            return_value={'error': 'boom', 'error_type': 'RuntimeError'},
        )
        tid = 'task-14'

        await scheduler.set_task_claimant(tid, heartbeat_at='2026-07-08T00:00:00+00:00')

        scheduler.dispatch_tool.assert_called_once()


# ---------------------------------------------------------------------------
# Task 10941 review: a claimant lease reconcile between a claim and its
# confirmation must not stamp the claim, or the confirmation refuses it.
# ---------------------------------------------------------------------------


class _Board:
    """One task store the scheduler reads and the claimant lease writes; a hook runs inside the confirmation read."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, scheduler: Scheduler, *rows: dict) -> None:
        self.rows = {str(row['id']): dict(row) for row in rows}
        self.claimant_writes: list[tuple[str, dict]] = []
        self.during_confirmation: Callable[[], Awaitable[None]] | None = None
        monkeypatch.setattr(scheduler, 'get_tasks', self._get_tasks)
        monkeypatch.setattr(scheduler, 'get_statuses', self._get_statuses)
        monkeypatch.setattr(scheduler, 'read_task', self._read_task)
        monkeypatch.setattr(scheduler, 'get_status', self._get_status)
        monkeypatch.setattr(scheduler, 'set_task_claimant', self._set_task_claimant)

    async def _get_tasks(self, **_: object) -> list[dict]:
        return [dict(row) for row in self.rows.values()]

    async def _get_statuses(self, ids: list[str] | None = None) -> tuple[dict[str, str], None]:
        return {tid: row['status'] for tid, row in self.rows.items() if ids is None or tid in ids}, None

    async def _read_task(self, task_id: str) -> TaskRead:
        if self.during_confirmation is not None:
            hook, self.during_confirmation = self.during_confirmation, None
            await hook()
        row = self.rows.get(task_id)
        return TaskAbsent() if row is None else TaskFound(dict(row))

    async def _get_status(self, task_id: str) -> str | None:
        row = self.rows.get(task_id)
        return None if row is None else row['status']

    async def _set_task_claimant(self, task_id: str, **fields: str | None) -> bool:
        self.claimant_writes.append((task_id, dict(fields)))
        self.rows[task_id].update(fields)
        return True


def _dispatching_scheduler(tmp_path: Path) -> Scheduler:
    scheduler = Scheduler(
        OrchestratorConfig(max_per_module=1),
        state_snapshot_path=tmp_path / 'scheduler_state.json',
        branch_work_reader=dict,
        eligibility_clock_store=EligibilityClockStore(tmp_path / 'scheduler_eligibility.db'),
    )
    scheduler.finish_startup()
    return scheduler


@pytest.mark.real_dispatch_row_refresh
@pytest.mark.asyncio
async def test_a_lease_reconcile_between_claim_and_confirmation_leaves_the_claim_dispatchable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    scheduler = _dispatching_scheduler(tmp_path)
    board = _Board(monkeypatch, scheduler, make_task('T', 'high', ['m.py']))
    identity = 'run-1/claimant-lease/pid=1'
    lease = ClaimantLease(
        rows=scheduler,
        ownership=lambda: Ownership(held=scheduler.held_task_ids()),
        identity=lambda: identity,
        workflow_identity=lambda _task_id: None,
        interval_secs=60.0,
    )
    seen_while_confirming: list[frozenset[str]] = []

    async def reconcile_while_confirming() -> None:
        seen_while_confirming.append(scheduler.held_task_ids())
        await lease.reconcile()

    board.during_confirmation = reconcile_while_confirming

    assignment = await scheduler.acquire_next()

    assert len(seen_while_confirming) == 1, 'premise: the reconcile ran inside the confirmation read'
    assert assignment is not None and assignment.task_id == 'T'
    assert board.claimant_writes == []
    assert seen_while_confirming == [frozenset()]
    assert scheduler.is_actively_held('T')

    await lease.reconcile()
    assert board.rows['T']['claimant_run_id'] == identity


@pytest.mark.real_dispatch_row_refresh
@pytest.mark.asyncio
async def test_a_keyless_dispatch_is_held_in_both_forms(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    scheduler = _dispatching_scheduler(tmp_path)
    gate = make_task('G', 'high', [])
    gate['metadata']['task_kind'] = 'deterministic'
    _Board(monkeypatch, scheduler, gate)

    assignment = await scheduler.acquire_next()

    assert assignment is not None and assignment.task_id == 'G'
    assert assignment.modules == []
    assert 'G' in scheduler.held_task_ids()
    assert scheduler.is_actively_held('G')
