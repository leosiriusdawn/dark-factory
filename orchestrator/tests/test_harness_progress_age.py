"""The harness wiring of the progress-age detector (task 3171).

The detector's own behaviour is pinned in test_progress_age.py; these tests
pin what the harness hands it: its held workflow slots, its event store and
escalation queue as bound when a pass runs, its live config and its usage gate.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from _orch_helpers import make_mock_gate
from escalation.queue import EscalationQueue
from shared.task_claimant import is_stranded

from orchestrator.background_service import BackgroundService, BackoffPolicy
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.harness import Harness
from orchestrator.progress_age import PROGRESS_STALL_SENTINEL_PREFIX, HeldSlot
from orchestrator.slot_lease import SlotLease

RUN = 'run-a'
TID = '42'
STALL_SENTINEL = f'{PROGRESS_STALL_SENTINEL_PREFIX}{TID}'


async def _workflow_body(gate: asyncio.Event) -> None:
    await gate.wait()


@pytest_asyncio.fixture
async def live_tasks() -> AsyncIterator[Callable[[str], asyncio.Task]]:
    """Starts named tasks that wait forever, standing in for workflow slot coroutines."""
    started: list[asyncio.Task] = []

    def start(name: str) -> asyncio.Task:
        task = asyncio.create_task(_workflow_body(asyncio.Event()), name=name)
        started.append(task)
        return task

    yield start
    for task in started:
        task.cancel()
    for task in started:
        with contextlib.suppress(asyncio.CancelledError):
            await task


@pytest.fixture
def harness(tmp_path: Path) -> Harness:
    h = Harness(OrchestratorConfig(project_root=tmp_path))
    h.event_store = EventStore(tmp_path / 'runs.db', run_id=RUN)
    h._escalation_queue = EscalationQueue(tmp_path / 'esc')
    h.usage_gate = None
    return h


def _hold_slot(h: Harness, task_id: str, task: asyncio.Task, granted_at: datetime) -> None:
    h._slot_lease_registry()[task_id] = SlotLease(task_id, h.scheduler, asyncio.Semaphore(1), granted_at=granted_at)
    h._workflow_slot_tasks[task_id] = task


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
        _hold_slot(harness, TID, slot, t0)

        assert harness._held_workflow_slots() == {TID: HeldSlot(started_at=t0, task=slot)}

    async def test_a_lease_without_a_workflow_slot_task_is_not_held(self, harness):
        harness._slot_lease_registry()['50'] = SlotLease('50', harness.scheduler, asyncio.Semaphore(1))

        assert harness._held_workflow_slots() == {}

    async def test_a_done_slot_task_is_not_held(self, harness):
        done = asyncio.create_task(asyncio.sleep(0), name='slot-51')
        await done
        _hold_slot(harness, '51', done, datetime.now(UTC))

        assert harness._held_workflow_slots() == {}


@pytest.mark.asyncio
class TestProgressAgePass:
    async def test_a_stalled_slot_with_a_fresh_claimant_is_filed_on_the_harness_queue(self, harness, live_tasks):
        _hold_slot(harness, TID, live_tasks('slot-42'), datetime.now(UTC))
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
        _hold_slot(harness, TID, live_tasks('slot-42'), datetime.now(UTC))
        _stall_in_escalated(harness)
        service = harness._progress_age_service(BackoffPolicy(), clock=_an_hour_past_the_escalated_threshold(harness))

        harness.config.progress_age.enabled = False
        await service.pass_fn()

        assert _pending_stalls(harness) == []

    async def test_a_paused_usage_gate_files_nothing(self, harness, live_tasks):
        _hold_slot(harness, TID, live_tasks('slot-42'), datetime.now(UTC))
        _stall_in_escalated(harness)
        harness.usage_gate = make_mock_gate(is_paused=True)

        await harness._progress_age_service(BackoffPolicy(), clock=_an_hour_past_the_escalated_threshold(harness)).pass_fn()

        assert _pending_stalls(harness) == []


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
