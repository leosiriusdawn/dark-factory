"""progress_age: a held workflow slot whose task records no runs.db event for too long (task 3171)."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio

from orchestrator.config import ProgressAgeConfig
from orchestrator.progress_age import HeldSlot, SlotEvents, measure, threshold_secs_for
from orchestrator.strict_event_reads import TaskEvent
from orchestrator.workflow_types import WorkflowState

T0 = datetime(2026, 12, 7, 9, 0, tzinfo=UTC)
CFG = ProgressAgeConfig(threshold_secs=1000.0, escalated_threshold_secs=100.0, queue_wait_threshold_secs=5000.0)


@pytest_asyncio.fixture
async def slot_task() -> AsyncIterator[asyncio.Task]:
    """A live task standing in for a workflow slot's coroutine."""
    task = asyncio.create_task(asyncio.Event().wait(), name='slot-42')
    yield task
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


def _event(at: datetime, *, event_type: str = 'invocation_end', phase: str | None = None) -> TaskEvent:
    return TaskEvent(event_type=event_type, timestamp=at, phase=phase, role=None)


def _phase_enter(at: datetime, phase: str) -> TaskEvent:
    return _event(at, event_type='phase_enter', phase=phase)


class TestThresholdForPhase:
    def test_escalated_has_its_own_threshold(self):
        assert threshold_secs_for(WorkflowState.ESCALATED, CFG) == CFG.escalated_threshold_secs

    @pytest.mark.parametrize('phase', [WorkflowState.VERIFY, WorkflowState.MERGE, WorkflowState.MERGE_DEFERRED])
    def test_queue_waits_share_one_threshold(self, phase):
        assert threshold_secs_for(phase, CFG) == CFG.queue_wait_threshold_secs

    @pytest.mark.parametrize(
        'phase',
        [
            WorkflowState.PLAN,
            WorkflowState.EXECUTE,
            WorkflowState.REVIEW,
            WorkflowState.BLOCKED,
            WorkflowState.DONE,
            WorkflowState.CANCELLED,
            None,
        ],
    )
    def test_every_other_phase_and_no_phase_take_the_general_threshold(self, phase):
        assert threshold_secs_for(phase, CFG) == CFG.threshold_secs


@pytest.mark.asyncio
class TestMeasure:
    async def test_age_counts_from_the_newest_event(self, slot_task):
        last = _event(T0 + timedelta(seconds=50))
        now = T0 + timedelta(seconds=350)

        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(last, _phase_enter(T0, 'execute')),
            resumed_at=None, now=now, cfg=CFG,
        )

        assert age.task_id == '42'
        assert age.last == last
        assert age.measured_from == last.timestamp
        assert age.age_secs == 300.0
        assert age.phase is WorkflowState.EXECUTE
        assert age.threshold_secs == CFG.threshold_secs

    async def test_without_an_event_age_counts_from_the_slot_start(self, slot_task):
        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(None, None),
            resumed_at=None, now=T0 + timedelta(seconds=40), cfg=CFG,
        )

        assert age.last is None
        assert age.measured_from == T0
        assert age.age_secs == 40.0
        assert age.phase is None

    async def test_an_event_older_than_the_slot_counts_from_the_slot_start(self, slot_task):
        earlier = _event(T0 - timedelta(hours=3))

        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(earlier, None),
            resumed_at=None, now=T0 + timedelta(seconds=40), cfg=CFG,
        )

        assert age.measured_from == T0
        assert age.age_secs == 40.0

    async def test_a_resume_after_the_newest_event_counts_from_the_resume(self, slot_task):
        resumed = T0 + timedelta(seconds=500)

        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(_event(T0 + timedelta(seconds=10)), None),
            resumed_at=resumed, now=T0 + timedelta(seconds=560), cfg=CFG,
        )

        assert age.measured_from == resumed
        assert age.age_secs == 60.0

    async def test_a_phase_entered_before_the_slot_is_no_phase(self, slot_task):
        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(None, _phase_enter(T0 - timedelta(seconds=1), 'escalated')),
            resumed_at=None, now=T0 + timedelta(seconds=150), cfg=CFG,
        )

        assert age.phase is None
        assert age.threshold_secs == CFG.threshold_secs

    async def test_a_phase_entered_at_the_slot_start_counts(self, slot_task):
        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(None, _phase_enter(T0, 'escalated')),
            resumed_at=None, now=T0 + timedelta(seconds=150), cfg=CFG,
        )

        assert age.phase is WorkflowState.ESCALATED
        assert age.threshold_secs == CFG.escalated_threshold_secs

    async def test_an_unknown_phase_raises_naming_the_task_and_the_phase(self, slot_task):
        with pytest.raises(ValueError, match=r"'42'.*'warp-drive'"):
            measure(
                '42', HeldSlot(T0, slot_task), SlotEvents(None, _phase_enter(T0, 'warp-drive')),
                resumed_at=None, now=T0 + timedelta(seconds=1), cfg=CFG,
            )

    @pytest.mark.parametrize(('elapsed', 'breached'), [(99.0, False), (100.0, True), (101.0, True)])
    async def test_breached_at_or_past_the_phase_threshold(self, slot_task, elapsed, breached):
        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(_phase_enter(T0, 'escalated'), _phase_enter(T0, 'escalated')),
            resumed_at=None, now=T0 + timedelta(seconds=elapsed), cfg=CFG,
        )

        assert age.breached is breached
