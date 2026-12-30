"""The harness wiring of the progress-age detector (task 3171).

The detector's own behaviour is pinned in test_progress_age.py; these tests
pin what the harness hands it: its held workflow slots, its event store and
escalation queue as bound when a pass runs, its live config and its usage gate.
TestARulingOnAStallRecord drives a human ruling on a filed stall record through
resolve_issue into the harness, which acts on the record's real task (task 14098).
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _orch_helpers import make_mock_gate
from _reserve_wait_scene import b2_reserve_gate, forever_tasks, hold_slot, waiting_low_call
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from escalation.server import create_server
from fastmcp.tools.function_tool import FunctionTool
from shared.task_claimant import is_stranded
from shared.testing_reserve import PROTECTED
from shared.usage_gate import UsageGate

from orchestrator.background_service import BackgroundService, BackoffPolicy
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.harness import Harness
from orchestrator.progress_age import PROGRESS_STALL_SENTINEL_PREFIX, HeldSlot
from orchestrator.slot_lease import SlotLease

RUN = 'run-a'
TID = '42'
STALL_SENTINEL = f'{PROGRESS_STALL_SENTINEL_PREFIX}{TID}'


@pytest_asyncio.fixture
async def live_tasks() -> AsyncIterator[Callable[[str], asyncio.Task]]:
    async with forever_tasks() as start:
        yield start


@pytest.fixture
def harness(tmp_path: Path) -> Harness:
    h = Harness(OrchestratorConfig(project_root=tmp_path))
    h.event_store = EventStore(tmp_path / 'runs.db', run_id=RUN)
    h._escalation_queue = EscalationQueue(tmp_path / 'esc')
    h.usage_gate = None
    return h


def _stall_in_escalated(h: Harness) -> None:
    assert h.event_store is not None
    h.event_store.emit(EventType.phase_enter, task_id=TID, phase='escalated', data={})
    h.event_store.emit(EventType.invocation_end, task_id=TID, phase='escalated', role='steward', data={})


def _an_hour_past_the_escalated_threshold(h: Harness) -> Callable[[], datetime]:
    later = datetime.now(UTC) + timedelta(seconds=h.config.progress_age.escalated_threshold_secs + 3600)
    return lambda: later


def _pending_stalls(h: Harness) -> list:
    assert h._escalation_queue is not None
    return h._escalation_queue.get_by_task(STALL_SENTINEL, status='pending')


@pytest.mark.asyncio
class TestHeldWorkflowSlots:
    async def test_a_leased_live_workflow_slot_is_held_from_its_grant(self, harness, live_tasks):
        t0 = datetime(2026, 12, 7, 9, 0, tzinfo=UTC)
        slot = live_tasks('slot-42')
        hold_slot(harness, TID, slot, t0)

        assert harness._held_workflow_slots() == {TID: HeldSlot(started_at=t0, task=slot)}

    async def test_a_lease_without_a_workflow_slot_task_is_not_held(self, harness):
        harness._slot_lease_registry()['50'] = SlotLease('50', harness.scheduler, asyncio.Semaphore(1))

        assert harness._held_workflow_slots() == {}

    async def test_a_done_slot_task_is_not_held(self, harness):
        done = asyncio.create_task(asyncio.sleep(0), name='slot-51')
        await done
        hold_slot(harness, '51', done, datetime.now(UTC))

        assert harness._held_workflow_slots() == {}


@pytest.mark.asyncio
class TestProgressAgePass:
    async def test_a_stalled_slot_with_a_fresh_claimant_is_filed_on_the_harness_queue(self, harness, live_tasks):
        hold_slot(harness, TID, live_tasks('slot-42'), datetime.now(UTC))
        _stall_in_escalated(harness)
        clock = _an_hour_past_the_escalated_threshold(harness)
        row = {'status': 'in-progress', 'claimant_run_id': f'{RUN}/{TID}/pid=1', 'heartbeat_at': clock().isoformat()}
        ttl = timedelta(seconds=harness.config.claimant_liveness_ttl_secs)
        assert is_stranded(row, clock(), ttl) is False

        await harness._progress_age_service(BackoffPolicy(), clock=clock).pass_fn()

        [l1] = _pending_stalls(harness)
        assert l1.level == 1
        assert TID in l1.summary
        assert 'escalated' in l1.summary
        assert f'{(harness.config.progress_age.escalated_threshold_secs + 3600) / 3600:.1f}h' in l1.summary

    async def test_the_kill_switch_is_read_when_the_pass_runs(self, harness, live_tasks):
        hold_slot(harness, TID, live_tasks('slot-42'), datetime.now(UTC))
        _stall_in_escalated(harness)
        service = harness._progress_age_service(BackoffPolicy(), clock=_an_hour_past_the_escalated_threshold(harness))

        harness.config.progress_age.enabled = False
        await service.pass_fn()

        assert _pending_stalls(harness) == []

    async def test_a_paused_usage_gate_files_nothing(self, harness, live_tasks):
        hold_slot(harness, TID, live_tasks('slot-42'), datetime.now(UTC))
        _stall_in_escalated(harness)
        harness.usage_gate = make_mock_gate(is_paused=True)

        await harness._progress_age_service(BackoffPolicy(), clock=_an_hour_past_the_escalated_threshold(harness)).pass_fn()

        assert _pending_stalls(harness) == []


def _stall_task_in_escalated(h: Harness, task_id: str) -> None:
    assert h.event_store is not None
    h.event_store.emit(EventType.phase_enter, task_id=task_id, phase='escalated', data={})
    h.event_store.emit(EventType.invocation_end, task_id=task_id, phase='escalated', role='steward', data={})


class _StatusCalls(NamedTuple):
    """The recording mocks :func:`_record_status_calls` installs on the scheduler."""

    get_status: AsyncMock
    set_task_status: AsyncMock
    note_workflow_cancelled: MagicMock

    def task_ids(self) -> list[str]:
        """Every task id the status surface was asked about or written for."""
        calls = [*self.get_status.await_args_list, *self.set_task_status.await_args_list]
        return [call.args[0] for call in calls]


def _record_status_calls(h: Harness) -> _StatusCalls:
    """Replace the scheduler's status surface with recording mocks of a live in-progress task."""
    calls = _StatusCalls(
        get_status=AsyncMock(return_value='in-progress'),
        set_task_status=AsyncMock(),
        note_workflow_cancelled=MagicMock(),
    )
    h.scheduler.get_status = calls.get_status
    h.scheduler.set_task_status = calls.set_task_status
    h.scheduler.get_task = AsyncMock(return_value={'id': TID, 'status': 'in-progress', 'metadata': {}})
    h.scheduler.update_task = AsyncMock(return_value=True)
    h.scheduler.note_workflow_cancelled = calls.note_workflow_cancelled
    return calls


@pytest_asyncio.fixture
async def live_workflow(harness) -> AsyncIterator[Callable[[str], asyncio.Event]]:
    """Registers a live workflow for a task whose slot clears once it is soft-cancelled."""
    started: list[tuple[asyncio.Event, asyncio.Task]] = []

    def start(task_id: str) -> asyncio.Event:
        event = asyncio.Event()
        harness._workflow_cancel_events[task_id] = event

        async def _run() -> None:
            await event.wait()
            harness._workflow_cancel_events.pop(task_id, None)

        started.append((event, asyncio.create_task(_run(), name=f'workflow-{task_id}')))
        return event

    yield start
    for event, _ in started:
        event.set()
    await asyncio.gather(*(task for _, task in started))


async def _call(h: Harness, name: str, **kwargs) -> dict:
    assert h._escalation_queue is not None
    server = create_server(h._escalation_queue, harness=h, startup_sweep=False)
    tool = await server.get_tool(name)
    assert isinstance(tool, FunctionTool)
    result = tool.fn(**kwargs)
    return await result if inspect.isawaitable(result) else result


async def _file_stalls(h: Harness, live_tasks, *task_ids: str) -> list[Escalation]:
    assert h._escalation_queue is not None
    for task_id in task_ids:
        hold_slot(h, task_id, live_tasks(f'slot-{task_id}'), datetime.now(UTC))
        _stall_task_in_escalated(h, task_id)
    await h._progress_age_service(BackoffPolicy(), clock=_an_hour_past_the_escalated_threshold(h)).pass_fn()
    return [
        l1 for task_id in task_ids
        for l1 in h._escalation_queue.get_by_task(f'{PROGRESS_STALL_SENTINEL_PREFIX}{task_id}', status='pending')
    ]


@pytest.mark.asyncio
@pytest.mark.medium  # the teardown's real slot-clear poll sleeps 0.05s
class TestARulingOnAStallRecord:
    async def test_a_restart_acts_on_the_real_task(self, harness, live_tasks, live_workflow):
        [l1] = await _file_stalls(harness, live_tasks, TID)
        status = _record_status_calls(harness)
        cancel = live_workflow(TID)
        harness._escalation_queue.set_resolve_callback(harness._on_escalation_resolved)

        result = await _call(
            harness, 'resolve_issue',
            escalation_id=l1.id, resolution='restart it', action='restart', ruled_by_human=True,
        )
        await asyncio.gather(*harness._background_tasks)

        assert 'code' not in result, result
        assert cancel.is_set()
        status.set_task_status.assert_any_await(TID, 'pending')
        assert status.task_ids()
        assert set(status.task_ids()) == {TID}
        archived = harness._escalation_queue.get(l1.id)
        assert archived is not None
        assert archived.resolution_action == 'restart'

    async def test_a_restart_of_an_l2_over_two_stalls_acts_on_each_real_task(
        self, harness, live_tasks, live_workflow,
    ):
        first, second = await _file_stalls(harness, live_tasks, TID, '43')
        status = _record_status_calls(harness)
        cancels = [live_workflow(TID), live_workflow('43')]
        harness._escalation_queue.set_resolve_callback(harness._on_escalation_resolved)
        promoted = await _call(
            harness, 'promote_to_l2', task_id=first.task_id, agent_role='escalation-watcher-auto',
            member_ids=[first.id, second.id], root_cause='progress-stall:42+43',
            evidence='two stalled slots', options=['restart'], summary='two stalls',
        )

        result = await _call(
            harness, 'resolve_issue', escalation_id=promoted['id'], resolution='restart both', action='restart',
            resolution_class='actionable', ruled_by_human=True,
        )
        await asyncio.gather(*harness._background_tasks)

        assert 'code' not in result, result
        written = [call.args[0] for call in status.set_task_status.await_args_list]
        assert sorted(written) == [TID, '43']
        assert [cancel.is_set() for cancel in cancels] == [True, True]

    async def test_an_untargeted_record_resolved_in_process_acts_on_nothing(self, harness, live_workflow):
        queue = harness._escalation_queue
        legacy = Escalation(
            id=queue.make_id(STALL_SENTINEL), task_id=STALL_SENTINEL,
            agent_role='orchestrator-progress-age', severity='blocking',
            category='workflow_progress_stalled', summary=f'Task {TID} recorded no event', level=1,
        )
        queue.submit(legacy)
        status = _record_status_calls(harness)
        cancel = live_workflow(TID)
        queue.set_resolve_callback(harness._on_escalation_resolved)

        queue.resolve(legacy.id, 'restart it', resolution_action='restart')
        await asyncio.gather(*harness._background_tasks)

        assert not cancel.is_set()
        status.get_status.assert_not_awaited()
        status.set_task_status.assert_not_awaited()
        status.note_workflow_cancelled.assert_not_called()


@pytest_asyncio.fixture
async def b2_gate(tmp_path: Path) -> AsyncIterator[UsageGate]:
    async with b2_reserve_gate(tmp_path) as gate:
        yield gate


@pytest.mark.asyncio
class TestReserveWaitIsNotAStall:
    """A task whose agent call waits on the allowance reserve, before its release, files no stall (task 13343)."""

    @staticmethod
    def _after_the_threshold(h: Harness) -> Callable[[], datetime]:
        later = PROTECTED + timedelta(seconds=h.config.progress_age.threshold_secs + 3600)
        return lambda: later

    async def _run_with_waiter(self, h: Harness, gate: UsageGate, live_tasks, *, project_id: str) -> None:
        h.usage_gate = gate
        hold_slot(h, '42', live_tasks('slot-42'), PROTECTED)
        hold_slot(h, '43', live_tasks('slot-43'), PROTECTED)
        async with waiting_low_call(gate, project_id=project_id, task_id='42'):
            await h._progress_age_service(BackoffPolicy(), clock=self._after_the_threshold(h)).pass_fn()

    @staticmethod
    def _pending(h: Harness, task_id: str) -> list:
        assert h._escalation_queue is not None
        return h._escalation_queue.get_by_task(f'{PROGRESS_STALL_SENTINEL_PREFIX}{task_id}', status='pending')

    async def test_a_task_waiting_on_the_reserve_is_not_filed(self, harness, b2_gate, live_tasks):
        await self._run_with_waiter(
            harness, b2_gate, live_tasks, project_id=harness.config.fused_memory.project_id,
        )

        assert self._pending(harness, '42') == []
        assert len(self._pending(harness, '43')) == 1

    async def test_a_wait_of_another_project_does_not_excuse_the_task(self, harness, b2_gate, live_tasks):
        other = f'{harness.config.fused_memory.project_id}-other'

        await self._run_with_waiter(harness, b2_gate, live_tasks, project_id=other)

        assert len(self._pending(harness, '42')) == 1
        assert len(self._pending(harness, '43')) == 1


@pytest.mark.usefixtures('code_default_config')
class TestRegisteredService:
    def test_the_registry_carries_the_progress_age_service_on_its_interval(self, tmp_path):
        config = OrchestratorConfig(project_root=tmp_path)
        h = Harness(config)

        h._build_lifecycle_registry()

        assert h._lifecycle is not None
        [service] = [s for s in h._lifecycle.services if s.name == 'progress-age']
        assert isinstance(service, BackgroundService)
        assert service.interval_secs == config.progress_age.interval_secs
