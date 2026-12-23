"""idle_workflow_reaper: evicting a held slot whose silence passed its progress-age threshold plus a grace (task 5153).

No harness: the reaper's ports are plain callables over a real EventStore, a
real EscalationQueue and a real AttemptRegister; the eviction itself is a mock.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.account_reserve import ReserveRefusal
from shared.built_on_edge import EdgeKind

from orchestrator.attempt_register import AttemptOrigin, AttemptRegister
from orchestrator.config import IdleWorkflowReaperConfig, ProgressAgeConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.idle_workflow_reaper import (
    IdleEvictionLedger,
    IdleWorkflowReaper,
    overdue,
    owned_wait,
)
from orchestrator.lock_table import Edge
from orchestrator.progress_age import HeldSlot, SlotEvents, measure, read_slot_events
from orchestrator.workflow_eviction import (
    EvictionCause,
    EvictionRefusal,
    EvictionResult,
    EvictionStage,
    EvictionTarget,
)
from orchestrator.workflow_types import WorkflowState

T0 = datetime(2026, 12, 7, 9, 0, tzinfo=UTC)
CFG = ProgressAgeConfig(threshold_secs=1000.0, escalated_threshold_secs=100.0, queue_wait_threshold_secs=5000.0)
GRACE = 500.0
SETTINGS = IdleWorkflowReaperConfig(evict_grace_secs=GRACE)
RUN = 'run-5153'
TID = '42'
OTHER = '43'
DEP = '41'


@pytest_asyncio.fixture
async def slot_task() -> AsyncIterator[asyncio.Task]:
    """A live task standing in for a workflow slot's coroutine."""
    task = asyncio.create_task(asyncio.Event().wait(), name='slot-42')
    yield task
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


def _age(slot: HeldSlot, now: datetime):
    return measure(TID, slot, SlotEvents(None, None), resumed_at=None, now=now, cfg=CFG)


@pytest.mark.asyncio
class TestOverdue:
    async def test_the_exact_boundary_is_overdue(self, slot_task):
        slot = HeldSlot(T0, slot_task)
        assert overdue(_age(slot, T0 + timedelta(seconds=CFG.threshold_secs + GRACE)), GRACE)

    async def test_one_second_short_is_not(self, slot_task):
        slot = HeldSlot(T0, slot_task)
        assert not overdue(_age(slot, T0 + timedelta(seconds=CFG.threshold_secs + GRACE - 1)), GRACE)

    async def test_a_breached_alarm_inside_the_grace_is_not_overdue(self, slot_task):
        age = _age(HeldSlot(T0, slot_task), T0 + timedelta(seconds=CFG.threshold_secs))
        assert age.breached
        assert not overdue(age, GRACE)


def _built_on(register: AttemptRegister, *, dep_state: str = 'working') -> tuple[Edge, ...]:
    dep = register.create(DEP, AttemptOrigin.CLAIM)
    attempt = register.create(TID, AttemptOrigin.CLAIM)
    if dep_state == 'sealed':
        register.seal(dep)
    elif dep_state == 'ended':
        register.end(dep)
    return (Edge(attempt=attempt, built_on=dep, kind=EdgeKind.LOCK),)


class TestOwnedWait:
    @pytest.mark.parametrize('phase', [None, WorkflowState.EXECUTE, WorkflowState.MERGE])
    def test_a_sealed_current_attempt_is_owned_in_any_phase(self, phase):
        register = AttemptRegister()
        register.seal(register.create(TID, AttemptOrigin.CLAIM))
        assert owned_wait(TID, phase, register, ()) is not None

    @pytest.mark.parametrize('dep_state', ['working', 'sealed'])
    def test_a_merge_phase_wait_on_a_live_built_on_attempt_is_owned(self, dep_state):
        register = AttemptRegister()
        edges = _built_on(register, dep_state=dep_state)
        assert owned_wait(TID, WorkflowState.MERGE, register, edges) is not None

    def test_an_edge_to_an_ended_attempt_is_not_owned(self):
        register = AttemptRegister()
        edges = _built_on(register, dep_state='ended')
        assert owned_wait(TID, WorkflowState.MERGE, register, edges) is None

    def test_an_edge_outside_the_merge_phase_is_not_owned(self):
        register = AttemptRegister()
        edges = _built_on(register)
        assert owned_wait(TID, WorkflowState.EXECUTE, register, edges) is None

    def test_a_working_attempt_with_no_edges_is_not_owned(self):
        register = AttemptRegister()
        register.create(TID, AttemptOrigin.CLAIM)
        assert owned_wait(TID, WorkflowState.MERGE, register, ()) is None

    def test_no_attempt_at_all_is_not_owned(self):
        assert owned_wait(TID, WorkflowState.MERGE, AttemptRegister(), ()) is None


class TestLedger:
    def test_retry_until_one_eviction_is_recorded_then_hold(self):
        ledger = IdleEvictionLedger()
        assert ledger.target_for(TID, retries_before_hold=1) is EvictionTarget.RETRY
        assert ledger.record(TID) == 1
        assert ledger.target_for(TID, retries_before_hold=1) is EvictionTarget.HOLD

    def test_zero_retries_holds_at_once(self):
        assert IdleEvictionLedger().target_for(TID, retries_before_hold=0) is EvictionTarget.HOLD

    def test_counts_are_per_task(self):
        ledger = IdleEvictionLedger()
        ledger.record(TID)
        assert ledger.target_for(OTHER, retries_before_hold=1) is EvictionTarget.RETRY


def _evicted(task_id: str, target: EvictionTarget, idle_secs: float) -> EvictionResult:
    return EvictionResult(
        task_id=task_id,
        evicted=True,
        target=target,
        cause=EvictionCause.IDLE,
        cleared_by=EvictionStage.SOFT,
        modules=('lib',),
        refusal=None,
        observed_status='in-progress',
        stuck=(),
    )


class _Clock:
    """The reaper's clock, set relative to the wall clock EventStore stamps rows with."""

    def __init__(self) -> None:
        self.now = datetime.now(UTC)

    def __call__(self) -> datetime:
        return self.now

    def at(self, secs_after_wall_now: float) -> datetime:
        self.now = datetime.now(UTC) + timedelta(seconds=secs_after_wall_now)
        return self.now


class _Rig:
    def __init__(self, tmp_path: Path, slot: asyncio.Task, other: asyncio.Task) -> None:
        self.store: EventStore | None = EventStore(tmp_path / 'runs.db', run_id=RUN)
        self.queue: EscalationQueue | None = EscalationQueue(tmp_path / 'esc')
        self.clock = _Clock()
        # The slots were granted 100s before the wall clock, so an event written now is later than the grant.
        self.started_at = self.clock.now - timedelta(seconds=100)
        self.slots: dict[str, HeldSlot] = {
            TID: HeldSlot(self.started_at, slot),
            OTHER: HeldSlot(self.started_at, other),
        }
        self.attempts = AttemptRegister()
        self.edges: dict[str, tuple[Edge, ...]] = {}
        self.paused = False
        self.settings = SETTINGS
        self.evict = AsyncMock(side_effect=_evicted)
        self.reserve_waits: dict[str, ReserveRefusal] = {}
        self.reaper = IdleWorkflowReaper(
            slots=lambda: self.slots,
            event_store=lambda: self.store,
            queue=lambda: self.queue,
            attempts=lambda: self.attempts,
            edges=self._edges_of,
            fleet_paused=lambda: self.paused,
            reserve_waits=lambda: self.reserve_waits,
            thresholds=lambda: CFG,
            settings=lambda: self.settings,
            clock=self.clock,
            evict=self.evict,
        )

    def _edges_of(self, task_id: str) -> Sequence[Edge]:
        return self.edges.get(task_id, ())

    def emit(self, event_type: EventType, *, task_id: str = TID, phase: str | None = None) -> None:
        assert self.store is not None
        self.store.emit(event_type, task_id=task_id, phase=phase, data={})

    def at_boundary(self, offset: float = 0.0, *, threshold: float = CFG.threshold_secs) -> datetime:
        self.clock.now = self.started_at + timedelta(seconds=threshold + GRACE + offset)
        return self.clock.now

    def evicted(self) -> list[tuple[str, EvictionTarget]]:
        return [(c.args[0], c.args[1]) for c in self.evict.await_args_list]

    def evicted_ids(self) -> set[str]:
        return {tid for tid, _ in self.evicted()}

    def submit(self, *, level: int, severity: str, task_id: str = TID) -> None:
        assert self.queue is not None
        n = len(self.queue.get_by_task(task_id))
        self.queue.submit(
            Escalation(
                id=f'esc-{task_id}-{n + 1}',
                task_id=task_id,
                agent_role='orchestrator',
                severity=severity,
                category='infra_issue',
                summary=f'level {level} {severity}',
                level=level,
            )
        )


@pytest_asyncio.fixture
async def rig(tmp_path: Path) -> AsyncIterator[_Rig]:
    tasks = [asyncio.create_task(asyncio.Event().wait(), name=f'slot-{t}') for t in (TID, OTHER)]
    await asyncio.sleep(0)
    yield _Rig(tmp_path, *tasks)
    for task in tasks:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
class TestEviction:
    async def test_an_overdue_slot_is_evicted_to_retry_at_the_boundary(self, rig):
        del rig.slots[OTHER]
        rig.at_boundary(-1)
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()

        rig.at_boundary()
        await rig.reaper.run_pass()

        rig.evict.assert_awaited_once()
        tid, target, idle_secs = rig.evict.await_args.args
        assert (tid, target) == (TID, EvictionTarget.RETRY)
        assert idle_secs == pytest.approx(CFG.threshold_secs + GRACE)

    async def test_an_event_of_the_task_moves_its_clock(self, rig):
        del rig.slots[OTHER]
        rig.emit(EventType.phase_enter, phase='execute')
        assert rig.store is not None
        last = read_slot_events(rig.store.db_path, RUN, [TID])[TID].last
        assert last is not None
        # Anchored on the stored row's own stamp, so no wall time elapses into the margin.
        rig.clock.now = last.timestamp + timedelta(seconds=CFG.threshold_secs + GRACE - 1)
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()

    async def test_an_event_of_another_task_does_not_keep_it_alive(self, rig):
        del rig.slots[OTHER]
        rig.emit(EventType.phase_enter, task_id=OTHER, phase='execute')
        rig.clock.at(CFG.threshold_secs + GRACE - 50)
        await rig.reaper.run_pass()
        assert rig.evicted() == [(TID, EvictionTarget.RETRY)]


@pytest.mark.asyncio
class TestRetryThenHold:
    async def test_the_second_overdue_pass_holds(self, rig):
        del rig.slots[OTHER]
        rig.at_boundary()
        await rig.reaper.run_pass()
        await rig.reaper.run_pass()
        assert rig.evicted() == [(TID, EvictionTarget.RETRY), (TID, EvictionTarget.HOLD)]

    async def test_a_refused_eviction_is_not_counted(self, rig):
        del rig.slots[OTHER]
        rig.evict.side_effect = lambda tid, target, idle: EvictionResult.refused(
            tid, EvictionRefusal.STATUS_NOT_IN_PROGRESS, observed_status='merge-deferred'
        )
        rig.at_boundary()
        await rig.reaper.run_pass()
        await rig.reaper.run_pass()
        assert rig.evicted() == [(TID, EvictionTarget.RETRY), (TID, EvictionTarget.RETRY)]


@pytest.mark.asyncio
class TestNothingIsEvicted:
    async def test_when_disabled(self, rig):
        rig.settings = IdleWorkflowReaperConfig(enabled=False, evict_grace_secs=GRACE)
        rig.at_boundary()
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()

    async def test_while_the_fleet_is_paused(self, rig):
        rig.paused = True
        rig.at_boundary()
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()

    async def test_until_the_age_after_a_pause_passes_the_boundary(self, rig):
        del rig.slots[OTHER]
        rig.paused = True
        rig.at_boundary()
        await rig.reaper.run_pass()
        rig.paused = False
        resumed = rig.at_boundary(10)
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()

        rig.clock.now = resumed + timedelta(seconds=CFG.threshold_secs + GRACE - 1)
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()

        rig.clock.now = resumed + timedelta(seconds=CFG.threshold_secs + GRACE)
        await rig.reaper.run_pass()
        assert rig.evicted() == [(TID, EvictionTarget.RETRY)]

    async def test_without_an_event_store(self, rig):
        rig.store = None
        rig.at_boundary()
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()

    async def test_without_an_escalation_queue(self, rig):
        rig.queue = None
        rig.at_boundary()
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()

    async def test_when_runs_db_is_unreadable(self, rig):
        assert rig.store is not None
        rig.store.db_path.write_bytes(b'not a database ' * 64)
        rig.at_boundary()
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()


@pytest.mark.asyncio
class TestExemptions:
    async def test_a_sealed_attempt(self, rig):
        rig.attempts.seal(rig.attempts.create(TID, AttemptOrigin.CLAIM))
        rig.at_boundary()
        await rig.reaper.run_pass()
        assert rig.evicted_ids() == {OTHER}

    async def test_a_merge_entry_wait_on_a_live_built_on_attempt(self, rig):
        rig.edges[TID] = _built_on(rig.attempts)
        rig.emit(EventType.phase_enter, phase='merge')
        rig.clock.at(CFG.queue_wait_threshold_secs + GRACE + 5)
        await rig.reaper.run_pass()
        assert rig.evicted_ids() == {OTHER}

    async def test_a_merge_phase_wait_on_an_ended_attempt_is_evicted(self, rig):
        rig.edges[TID] = _built_on(rig.attempts, dep_state='ended')
        rig.emit(EventType.phase_enter, phase='merge')
        rig.clock.at(CFG.queue_wait_threshold_secs + GRACE + 5)
        await rig.reaper.run_pass()
        assert rig.evicted_ids() == {TID, OTHER}

    @pytest.mark.parametrize(('level', 'severity'), [(2, 'blocking'), (1, 'critical')])
    async def test_a_pending_escalation_only_a_human_can_dispose_of(self, rig, level, severity):
        rig.submit(level=level, severity=severity)
        rig.at_boundary()
        await rig.reaper.run_pass()
        assert rig.evicted_ids() == {OTHER}

    @pytest.mark.parametrize(('level', 'severity'), [(0, 'blocking'), (1, 'blocking'), (2, 'info')])
    async def test_an_escalation_a_steward_or_nobody_handles_does_not_exempt(self, rig, level, severity):
        rig.submit(level=level, severity=severity)
        rig.at_boundary()
        await rig.reaper.run_pass()
        assert rig.evicted_ids() == {TID, OTHER}

    async def test_an_unreadable_escalation_list_skips_only_that_candidate(self, rig, monkeypatch):
        assert rig.queue is not None
        real = rig.queue.get_by_task

        def get_by_task(task_id, *args, **kwargs):
            if task_id == TID:
                raise OSError('escalation dir unreadable')
            return real(task_id, *args, **kwargs)

        monkeypatch.setattr(rig.queue, 'get_by_task', get_by_task)
        rig.at_boundary()
        await rig.reaper.run_pass()
        assert rig.evicted_ids() == {OTHER}


@pytest.mark.asyncio
class TestReserveWait:
    async def test_a_task_waiting_on_the_reserve_before_its_release_is_not_evicted(self, rig):
        boundary = rig.started_at + timedelta(seconds=CFG.threshold_secs + GRACE)
        rig.reserve_waits[TID] = ReserveRefusal(
            'max-h', boundary + timedelta(seconds=10 * CFG.threshold_secs)
        )
        rig.at_boundary(60)

        await rig.reaper.run_pass()

        assert rig.evicted_ids() == {OTHER}

    async def test_after_the_wait_ends_the_age_counts_from_the_last_pass_that_saw_it(self, rig):
        del rig.slots[OTHER]
        seen = rig.at_boundary(60)
        rig.reserve_waits[TID] = ReserveRefusal(
            'max-h', seen + timedelta(seconds=10 * CFG.threshold_secs)
        )
        await rig.reaper.run_pass()
        rig.reserve_waits.clear()

        rig.clock.now = seen + timedelta(seconds=CFG.threshold_secs + GRACE - 1)
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()

        rig.clock.now = seen + timedelta(seconds=CFG.threshold_secs + GRACE)
        await rig.reaper.run_pass()

        tid, target, idle_secs = rig.evict.await_args.args
        assert (tid, target) == (TID, EvictionTarget.RETRY)
        assert idle_secs == pytest.approx(CFG.threshold_secs + GRACE)

    async def test_a_wait_overrunning_its_release_is_evicted_after_the_threshold_and_grace(
        self, rig
    ):
        del rig.slots[OTHER]
        release_at = rig.started_at + timedelta(seconds=CFG.threshold_secs)
        rig.reserve_waits[TID] = ReserveRefusal('max-h', release_at)

        rig.clock.now = release_at + timedelta(seconds=CFG.threshold_secs + GRACE - 1)
        await rig.reaper.run_pass()
        rig.evict.assert_not_awaited()

        rig.clock.now = release_at + timedelta(seconds=CFG.threshold_secs + GRACE)
        await rig.reaper.run_pass()

        assert rig.evicted() == [(TID, EvictionTarget.RETRY)]
