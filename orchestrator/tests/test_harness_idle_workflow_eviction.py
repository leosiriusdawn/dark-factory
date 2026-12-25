"""``Harness.evict_workflow``: release-and-retry of a live workflow without a restart (task 5153).

An eviction writes a non-terminal target status first, then clears the slot
by a soft cancel, a hard cancel, or a force-release, in that order, each
after its grace. The slots here run real ``_launch_slot``/``_run_slot`` code
over a real Scheduler lock table and a real EscalationQueue; only the
workflow ``run()`` is a stand-in, one per way a slot can answer a cancel.

The eviction scenarios run on ``shared.testing_virtual_clock``'s virtual
clock, because the soft and hard graces are the behaviour under test.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _cancel_immune import ignore_cancels_until
from _orch_helpers import wait_responsive
from _reserve_wait_scene import b2_reserve_gate, forever_tasks, hold_slot, waiting_low_call
from _workflow_helpers import _build_harness
from escalation.categories import EscalationCategory
from escalation.queue import EscalationQueue
from shared.testing_reserve import PROTECTED
from shared.testing_virtual_clock import virtual_clock_test

from orchestrator.attempt_register import AttemptOrigin
from orchestrator.background_service import BackgroundService, BackoffPolicy
from orchestrator.config import IdleWorkflowReaperConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.harness import Harness
from orchestrator.run_reports import TaskReport
from orchestrator.scheduler import (
    Scheduler,
    SchedulerCallbacks,
    SetTaskStatusRejected,
    TaskAssignment,
)
from orchestrator.slot_lease import SlotLease
from orchestrator.workflow_eviction import (
    EvictionCause,
    EvictionRefusal,
    EvictionResult,
    EvictionStage,
    EvictionTarget,
)
from orchestrator.workflow_types import CancellationScope, WorkflowCancelled

TID = '42'
GRACE = 0.2
BARRIER = 5.0
IDLE_SECS = 64800.0


class _Workflow:
    """A stand-in workflow: ``run()`` parks in *body*, and announces when it is parked.

    Every exit is surfaced as the slot's CancelledError, as a hard-cancelled
    run() would be, so ``_run_slot`` builds its synthetic CANCELLED report.
    """

    def __init__(self, body: Callable[[_Workflow], Any]) -> None:
        self._body = body
        self._steward = None
        self.cancel_event: asyncio.Event | None = None
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled_seen: list[str] = []
        self.suppressed_in_kill_window: bool | None = None

    async def run(self) -> None:
        self.entered.set()
        await self._body(self)
        raise asyncio.CancelledError()


def _honours_soft_cancel(rig: _Rig) -> Callable[[_Workflow], Any]:
    async def body(wf: _Workflow) -> None:
        assert wf.cancel_event is not None
        scope = CancellationScope(wf.cancel_event, [], cancel_grace_secs=GRACE)
        with contextlib.suppress(WorkflowCancelled):
            await scope.supervise(asyncio.Event().wait())
        rig.order.append('cancelled')
        wf.suppressed_in_kill_window = rig.scheduler.blocked_writes_suppressed(TID)

    return body


async def _ignores_soft_cancel(wf: _Workflow) -> None:
    await asyncio.Event().wait()


async def _ignores_every_cancel(wf: _Workflow) -> None:
    await ignore_cancels_until(wf.release)


class _Rig:
    def __init__(self, harness: Harness, scheduler: Scheduler, queue: EscalationQueue, events: MagicMock) -> None:
        self.harness = harness
        self.scheduler = scheduler
        self.queue = queue
        self.events = events
        self.reports: list[TaskReport] = []
        self.workflows: list[_Workflow] = []
        self.slots: list[asyncio.Task] = []
        self.order: list[str] = []
        self.status_writes: list[str] = []
        self.release_lane = AsyncMock(return_value=True)

    async def launch(self, body: Callable[[_Workflow], Any]) -> tuple[asyncio.Task, asyncio.Semaphore, _Workflow]:
        """Dispatch a slot for TID holding module 'lib', and return once its workflow is parked."""
        workflow = _Workflow(body)
        self.workflows.append(workflow)

        def _build(**kwargs: Any) -> _Workflow:
            workflow.cancel_event = kwargs['cancel_event']
            return workflow

        assert self.scheduler.lock_table.try_acquire(TID, ['lib'])
        sem = asyncio.Semaphore(0)
        assignment = TaskAssignment(task_id=TID, task={'id': TID, 'title': 'idle'}, modules=['lib'])
        with patch('orchestrator.harness.build_workflow', side_effect=_build):
            slot = self.harness._launch_slot(assignment, SlotLease(TID, self.scheduler, sem), self.reports)
            self.slots.append(slot)
            await wait_responsive(workflow.entered.wait(), timeout=BARRIER, label='the workflow never parked')
        assert workflow.entered.is_set(), 'the workflow never parked'
        assert self.harness.is_workflow_active(TID)
        return slot, sem, workflow

    async def evict(self, target: EvictionTarget = EvictionTarget.RETRY, cause: EvictionCause = EvictionCause.IDLE):
        return await self.harness.evict_workflow(TID, target=target, cause=cause, idle_secs=IDLE_SECS)

    async def retire(self) -> None:
        for workflow in self.workflows:
            workflow.release.set()
        live = [s for s in self.slots if not s.done()]
        for slot in live:
            slot.cancel()
        if live:
            await asyncio.wait(live, timeout=BARRIER)

    def emitted(self, event_type: EventType) -> list:
        return [c for c in self.events.emit.call_args_list if c.args and c.args[0] == event_type]

    def wedged_l1s(self) -> list:
        return [
            e for e in self.queue.get_by_task(TID, status='pending')
            if e.category == EscalationCategory.WORKFLOW_SLOT_WEDGED
        ]


def _make_rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Rig:
    config = OrchestratorConfig(
        project_root=tmp_path,
        idle_workflow_reaper=IdleWorkflowReaperConfig(soft_cancel_grace_secs=GRACE, hard_cancel_grace_secs=GRACE),
    )
    harness = _build_harness(config)
    scheduler = Scheduler(config, callbacks=SchedulerCallbacks(suppress_blocked_write=harness._is_action_teardown_task))
    monkeypatch.setattr(scheduler, 'dispatch_tool', AsyncMock(return_value={}))
    harness.scheduler = scheduler
    events = MagicMock()
    harness.event_store = events
    queue = EscalationQueue(tmp_path / 'escalations')
    monkeypatch.setattr(harness, '_escalation_queue', queue)
    rig = _Rig(harness, scheduler, queue, events)

    async def _set_task_status(task_id: str, status: str, **_kwargs: Any) -> None:
        rig.order.append(f'status:{status}')
        rig.status_writes.append(status)

    monkeypatch.setattr(scheduler, 'get_status', AsyncMock(return_value='in-progress'))
    monkeypatch.setattr(scheduler, 'set_task_status', AsyncMock(side_effect=_set_task_status))
    monkeypatch.setattr(harness.git_ops, 'release_lane_for_terminal_task', rig.release_lane)
    return rig


@pytest.fixture
def rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Rig:
    return _make_rig(tmp_path, monkeypatch)


@contextmanager
def _no_terminal_write(rig: _Rig) -> Iterator[None]:
    yield
    assert not {'done', 'cancelled'} & set(rig.status_writes), rig.status_writes


async def _value_is_exactly_one(sem: asyncio.Semaphore) -> bool:
    if sem.locked():
        return False
    await sem.acquire()
    try:
        return sem.locked()
    finally:
        sem.release()


@virtual_clock_test
async def test_a_soft_cancel_clears_the_slot_after_the_retry_status_is_written(rig: _Rig):
    try:
        with _no_terminal_write(rig):
            slot, sem, _ = await rig.launch(_honours_soft_cancel(rig))

            result = await rig.evict()

            assert result.evicted is True
            assert result.target is EvictionTarget.RETRY
            assert result.cleared_by is EvictionStage.SOFT
            assert rig.order[:2] == ['status:pending', 'cancelled']
            assert slot.done()
            assert not rig.scheduler.lock_table.is_held(TID)
            assert await _value_is_exactly_one(sem)
            assert not rig.harness.is_workflow_active(TID)
            [event] = rig.emitted(EventType.workflow_evicted)
            assert event.kwargs['task_id'] == TID
            data = event.kwargs['data']
            assert data['cause'] == 'idle_eviction'
            assert data['target'] == 'pending'
            assert data['cleared_by'] == 'soft'
            assert data['modules'] == ['lib']
            assert data['culprit']
            assert data['idle_secs'] == IDLE_SECS
            assert rig.queue.get_by_task(TID, status='pending') == []
    finally:
        await rig.retire()


@virtual_clock_test
async def test_a_slot_ignoring_the_soft_cancel_is_hard_cancelled_with_the_eviction_cause(rig: _Rig):
    try:
        with _no_terminal_write(rig):
            slot, sem, _ = await rig.launch(_ignores_soft_cancel)

            result = await rig.evict()

            assert result.cleared_by is EvictionStage.HARD
            assert slot.done()
            assert await _value_is_exactly_one(sem)
            assert [(r.task_id, r.block_reason) for r in rig.reports] == [(TID, 'idle_eviction')]
            assert rig.wedged_l1s() == []
    finally:
        await rig.retire()


@pytest.mark.defect('review:5153:9385ee5b5fd2')
@virtual_clock_test
async def test_a_slot_ignoring_every_cancel_is_force_released_with_one_wedged_l1(rig: _Rig):
    try:
        with _no_terminal_write(rig):
            slot, sem, workflow = await rig.launch(_ignores_every_cancel)

            result = await rig.evict()

            assert result.cleared_by is EvictionStage.FORCED
            assert not slot.done(), 'the slot is still wedged: the eviction released it'
            assert not rig.scheduler.lock_table.is_held(TID)
            assert await _value_is_exactly_one(sem)
            assert not rig.harness.is_workflow_active(TID)
            rig.release_lane.assert_awaited_once_with(TID)
            [l1] = rig.wedged_l1s()
            assert l1.level == 1
            assert l1.detail.startswith('Culprit: ')

            workflow.release.set()
            await asyncio.wait({slot}, timeout=BARRIER)
            assert slot.done()
            assert await _value_is_exactly_one(sem), 'the zombie released the slot a second time'
            assert rig.reports == [], 'a force-released slot records no report'
            completed = rig.emitted(EventType.task_completed)
            assert [(c.kwargs['task_id'], c.kwargs['data']['reason']) for c in completed] == [
                (TID, 'idle_eviction'),
            ], 'the late cancel is attributed to the eviction, not to a terminal-status cancel'
    finally:
        await rig.retire()


@virtual_clock_test
async def test_an_idle_hold_writes_infra_hold_and_files_one_deduped_l1(rig: _Rig):
    try:
        with _no_terminal_write(rig):
            await rig.launch(_honours_soft_cancel(rig))
            result = await rig.evict(EvictionTarget.HOLD)

            assert result.cleared_by is EvictionStage.SOFT
            assert rig.status_writes == ['infra-hold']
            assert len(rig.wedged_l1s()) == 1

            await rig.launch(_honours_soft_cancel(rig))
            again = await rig.evict(EvictionTarget.HOLD)

            assert again.evicted is True
            assert len(rig.wedged_l1s()) == 1
    finally:
        await rig.retire()


@virtual_clock_test
async def test_a_stop_mid_grace_leaves_an_idle_hold_with_its_wedged_l1(rig: _Rig):
    """A HOLD's L1 is filed before the graces, so cancelling the eviction mid-clear strands nothing."""
    try:
        _, _, workflow = await rig.launch(_ignores_soft_cancel)
        eviction = asyncio.create_task(rig.evict(EvictionTarget.HOLD))
        assert workflow.cancel_event is not None
        await wait_responsive(workflow.cancel_event.wait(), timeout=BARRIER, label='the soft cancel never came')

        eviction.cancel()
        await asyncio.wait({eviction}, timeout=BARRIER)

        assert eviction.cancelled()
        assert rig.status_writes == ['infra-hold']
        [l1] = rig.wedged_l1s()
        assert l1.level == 1
        assert 'filed before the slot was cleared' in l1.detail
    finally:
        await rig.retire()


@virtual_clock_test
async def test_a_forced_eviction_releases_the_lane_while_the_permit_is_still_held(rig: _Rig):
    """No re-dispatch of the 'pending' row can hold the lane yet, whatever requeue_cooldown_secs is."""
    try:
        _, sem, _ = await rig.launch(_ignores_every_cancel)
        permit_held_at_lane_release: list[bool] = []

        async def _release_lane(task_id: str, **_kwargs: Any) -> bool:
            permit_held_at_lane_release.append(sem.locked())
            return True

        rig.release_lane.side_effect = _release_lane

        result = await rig.evict()

        assert result.cleared_by is EvictionStage.FORCED
        assert permit_held_at_lane_release == [True]
        assert await _value_is_exactly_one(sem)
    finally:
        await rig.retire()


@virtual_clock_test
async def test_a_slot_ending_during_the_status_write_leaves_its_re_dispatch_uncancelled(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
):
    """The cancels are keyed by task id, so they must not reach a re-dispatch that replaced the evicted slot."""
    try:
        first, _, _ = await rig.launch(_honours_soft_cancel(rig))
        redispatched: list[_Workflow] = []

        async def _status_write_racing_a_re_dispatch(task_id: str, status: str, **_kwargs: Any) -> None:
            rig.status_writes.append(status)
            first.cancel()
            await asyncio.wait({first}, timeout=BARRIER)
            _, _, again = await rig.launch(_honours_soft_cancel(rig))
            redispatched.append(again)

        monkeypatch.setattr(
            rig.scheduler, 'set_task_status', AsyncMock(side_effect=_status_write_racing_a_re_dispatch),
        )

        result = await rig.evict()

        assert result.cleared_by is EvictionStage.SOFT
        [again] = redispatched
        assert again.cancel_event is not None and not again.cancel_event.is_set()
        assert rig.harness.is_workflow_active(TID)
    finally:
        await rig.retire()


@virtual_clock_test
async def test_no_live_workflow_is_refused(rig: _Rig):
    result = await rig.evict()

    assert result.evicted is False
    assert result.refusal is EvictionRefusal.NO_LIVE_WORKFLOW
    assert rig.status_writes == []
    assert rig.emitted(EventType.workflow_evicted) == []


@virtual_clock_test
async def test_a_row_not_in_progress_is_refused_untouched(rig: _Rig, monkeypatch: pytest.MonkeyPatch):
    try:
        _, _, workflow = await rig.launch(_honours_soft_cancel(rig))
        monkeypatch.setattr(rig.scheduler, 'get_status', AsyncMock(return_value='merge-deferred'))

        result = await rig.evict()

        assert result.refusal is EvictionRefusal.STATUS_NOT_IN_PROGRESS
        assert result.observed_status == 'merge-deferred'
        assert rig.status_writes == []
        assert workflow.cancel_event is not None and not workflow.cancel_event.is_set()
        assert rig.harness.is_workflow_active(TID)
        assert rig.emitted(EventType.workflow_evicted) == []
    finally:
        await rig.retire()


@virtual_clock_test
async def test_a_rejected_status_write_cancels_nothing(rig: _Rig, monkeypatch: pytest.MonkeyPatch):
    try:
        _, _, workflow = await rig.launch(_honours_soft_cancel(rig))
        monkeypatch.setattr(
            rig.scheduler, 'set_task_status',
            AsyncMock(side_effect=SetTaskStatusRejected(TID, 'terminal_exit', 'raw')),
        )

        result = await rig.evict()

        assert result.refusal is EvictionRefusal.STATUS_WRITE_REJECTED
        assert workflow.cancel_event is not None and not workflow.cancel_event.is_set()
        assert rig.harness.is_workflow_active(TID)
        assert rig.emitted(EventType.workflow_evicted) == []
        assert not rig.scheduler.blocked_writes_suppressed(TID)
    finally:
        await rig.retire()


@virtual_clock_test
async def test_blocked_writes_are_suppressed_only_while_the_kill_window_is_open(rig: _Rig):
    try:
        _, _, workflow = await rig.launch(_honours_soft_cancel(rig))
        assert not rig.scheduler.blocked_writes_suppressed(TID)

        await rig.evict()

        assert workflow.suppressed_in_kill_window is True
        assert not rig.scheduler.blocked_writes_suppressed(TID)
    finally:
        await rig.retire()


class _Clock:
    """The reaper service's clock, settable by the test."""

    def __init__(self) -> None:
        self.now = datetime.now(UTC)

    def __call__(self) -> datetime:
        return self.now


class TestIdleWorkflowReaperService:
    """The 'idle-workflow-reaper' service the harness builds, its pass run directly over a real runs.db."""

    @pytest.fixture
    def service_rig(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[_Rig, BackgroundService, _Clock]:
        rig = _make_rig(tmp_path, monkeypatch)
        rig.harness.event_store = EventStore(tmp_path / 'runs.db', run_id='run-5153')
        rig.harness.usage_gate = None
        clock = _Clock()
        return rig, rig.harness._idle_workflow_reaper_service(BackoffPolicy(), clock=clock), clock

    @staticmethod
    def _boundary(rig: _Rig) -> datetime:
        """The silence at which the held slot, with no task event, is evicted."""
        lease = rig.harness._slot_lease_registry()[TID]
        config = rig.harness.config
        return lease.granted_at + timedelta(
            seconds=config.progress_age.threshold_secs + config.idle_workflow_reaper.evict_grace_secs,
        )

    @pytest.mark.asyncio
    async def test_an_idle_workflow_is_re_pended_and_its_slot_freed_without_a_restart(self, service_rig):
        rig, service, clock = service_rig
        try:
            with _no_terminal_write(rig):
                slot, sem, _ = await rig.launch(_honours_soft_cancel(rig))
                boundary = self._boundary(rig)

                clock.now = boundary - timedelta(seconds=1)
                await service.pass_fn()
                assert rig.status_writes == []
                assert rig.harness.is_workflow_active(TID)

                clock.now = boundary + timedelta(seconds=1)
                await service.pass_fn()

                assert rig.status_writes == ['pending']
                assert not rig.scheduler.lock_table.is_held(TID)
                assert await _value_is_exactly_one(sem)
                assert not rig.harness.is_workflow_active(TID)
                assert slot.done()
        finally:
            await rig.retire()

    @pytest.mark.asyncio
    async def test_a_second_idle_eviction_parks_the_task_with_one_wedged_l1(self, service_rig):
        rig, service, clock = service_rig
        try:
            with _no_terminal_write(rig):
                await rig.launch(_honours_soft_cancel(rig))
                clock.now = self._boundary(rig) + timedelta(seconds=1)
                await service.pass_fn()

                await rig.launch(_honours_soft_cancel(rig))
                clock.now = self._boundary(rig) + timedelta(seconds=1)
                await service.pass_fn()

                assert rig.status_writes == ['pending', 'infra-hold']
                [l1] = rig.wedged_l1s()
                assert l1.level == 1
        finally:
            await rig.retire()

    @pytest.mark.asyncio
    async def test_a_sealed_attempt_is_left_alone(self, service_rig):
        rig, service, clock = service_rig
        try:
            await rig.launch(_honours_soft_cancel(rig))
            attempts = rig.scheduler.attempts
            attempts.seal(attempts.create(TID, AttemptOrigin.CLAIM))
            clock.now = self._boundary(rig) + timedelta(seconds=1)

            await service.pass_fn()

            assert rig.status_writes == []
            assert rig.harness.is_workflow_active(TID)
        finally:
            await rig.retire()


@pytest.mark.defect('review:5153:156809de2be3')
@virtual_clock_test
async def test_an_operator_eviction_is_attributed_to_the_operator(rig: _Rig):
    try:
        with _no_terminal_write(rig):
            await rig.launch(_ignores_soft_cancel)

            result = await rig.harness.operator_evict_workflow(TID, target='pending', reason='unwedge fleet')

            assert result['evicted'] is True
            assert result['target'] == 'pending'
            assert result['cleared_by'] == 'hard'
            assert [(r.task_id, r.block_reason) for r in rig.reports] == [(TID, 'operator_eviction')]
            [event] = rig.emitted(EventType.workflow_evicted)
            assert event.kwargs['data']['reason'] == 'unwedge fleet'
            assert event.kwargs['data']['cause'] == 'operator_eviction'
            assert [
                c.args[0] for c in rig.events.emit.call_args_list
                if c.args and 'evict' in str(c.args[0])
            ] == [EventType.workflow_evicted]
    finally:
        await rig.retire()


@virtual_clock_test
async def test_an_operator_hold_cleared_by_the_soft_cancel_files_nothing(rig: _Rig):
    try:
        with _no_terminal_write(rig):
            await rig.launch(_honours_soft_cancel(rig))

            result = await rig.harness.operator_evict_workflow(TID, target='infra-hold', reason='park it')

            assert result['evicted'] is True
            assert result['cleared_by'] == 'soft'
            assert rig.status_writes == ['infra-hold']
            assert rig.queue.get_by_task(TID, status='pending') == []
    finally:
        await rig.retire()


@pytest.mark.parametrize('target', ['done', 'cancelled', 'bogus'])
@virtual_clock_test
async def test_an_operator_target_outside_the_eviction_targets_is_refused(rig: _Rig, target: str):
    try:
        _, _, workflow = await rig.launch(_honours_soft_cancel(rig))

        result = await rig.harness.operator_evict_workflow(TID, target=target, reason='finish it')

        assert result['evicted'] is False
        assert result['refusal'] == 'invalid_target'
        assert rig.status_writes == []
        assert workflow.cancel_event is not None and not workflow.cancel_event.is_set()
        assert rig.harness.is_workflow_active(TID)
    finally:
        await rig.retire()


class TestReserveWaitIsNotEvicted:
    """A task waiting on the allowance reserve keeps its slot until the release (task 13343)."""

    @staticmethod
    def _evicted(task_id: str, *, target: EvictionTarget, **_kwargs: Any) -> EvictionResult:
        return EvictionResult(
            task_id=task_id, evicted=True, target=target, cause=EvictionCause.IDLE,
            cleared_by=EvictionStage.SOFT, modules=(), refusal=None, observed_status='in-progress', stuck=(),
        )

    @pytest.mark.asyncio
    async def test_only_the_task_not_waiting_on_the_reserve_is_evicted(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path))
        harness.event_store = EventStore(tmp_path / 'runs.db', run_id='run-13343')
        harness._escalation_queue = EscalationQueue(tmp_path / 'esc')
        evict = AsyncMock(side_effect=self._evicted)
        monkeypatch.setattr(harness, 'evict_workflow', evict)
        config = harness.config
        later = PROTECTED + timedelta(
            seconds=config.progress_age.threshold_secs + config.idle_workflow_reaper.evict_grace_secs + 3600,
        )
        async with b2_reserve_gate(tmp_path) as gate, forever_tasks() as live_tasks:
            harness.usage_gate = gate
            hold_slot(harness, '42', live_tasks('slot-42'), PROTECTED)
            hold_slot(harness, '43', live_tasks('slot-43'), PROTECTED)
            async with waiting_low_call(gate, project_id=config.fused_memory.project_id, task_id='42'):
                await harness._idle_workflow_reaper_service(BackoffPolicy(), clock=lambda: later).pass_fn()

        assert [c.args[0] for c in evict.await_args_list] == ['43']
