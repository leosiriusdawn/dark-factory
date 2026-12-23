"""progress_age: a held workflow slot whose task records no runs.db event for too long (task 3171)."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.account_reserve import ReserveRefusal
from shared.task_claimant import is_stranded

from orchestrator.config import OrchestratorConfig, ProgressAgeConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.progress_age import (
    PROGRESS_AGE_ROLE,
    PROGRESS_AGE_UNREADABLE_SENTINEL,
    PROGRESS_STALL_SENTINEL_PREFIX,
    UNREADABLE_PASSES_TO_ESCALATE,
    HeldSlot,
    ProgressAgeDetector,
    SlotEvents,
    measure,
    threshold_secs_for,
)
from orchestrator.reserve_wait_floor import ReserveExcuse
from orchestrator.strict_event_reads import TaskEvent, latest_task_event
from orchestrator.workflow_types import WorkflowState

T0 = datetime(2026, 12, 7, 9, 0, tzinfo=UTC)
RESERVED = ReserveRefusal('max-h', T0 + timedelta(days=3))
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
        assert age.silent_secs == 550.0
        assert age.within_threshold is True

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

    async def test_an_excuse_at_now_measures_no_silence(self, slot_task):
        now = T0 + timedelta(seconds=5000)

        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(_event(T0 + timedelta(seconds=10)), None),
            resumed_at=None, now=now, cfg=CFG,
            reserve=ReserveExcuse(refused=RESERVED, excused_until=now),
        )

        assert age.age_secs == age.silent_secs == 0.0
        assert age.measured_from == now
        assert age.breached is False

    async def test_an_excuse_after_the_newest_event_counts_silence_from_the_excuse(self, slot_task):
        excused = T0 + timedelta(seconds=300)

        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(_event(T0 + timedelta(seconds=10)), None),
            resumed_at=None, now=T0 + timedelta(seconds=500), cfg=CFG,
            reserve=ReserveExcuse(refused=None, excused_until=excused),
        )

        assert age.measured_from == excused
        assert age.silent_secs == age.age_secs == 200.0

    async def test_an_excuse_before_the_newest_event_leaves_the_event_in_charge(self, slot_task):
        last = _event(T0 + timedelta(seconds=300))

        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(last, None),
            resumed_at=None, now=T0 + timedelta(seconds=500), cfg=CFG,
            reserve=ReserveExcuse(refused=None, excused_until=T0 + timedelta(seconds=100)),
        )

        assert age.measured_from == last.timestamp
        assert age.silent_secs == 200.0

    async def test_a_resume_after_the_excuse_floors_the_age_but_not_the_silence(self, slot_task):
        resumed = T0 + timedelta(seconds=400)

        age = measure(
            '42', HeldSlot(T0, slot_task), SlotEvents(None, None),
            resumed_at=resumed, now=T0 + timedelta(seconds=500), cfg=CFG,
            reserve=ReserveExcuse(refused=None, excused_until=T0 + timedelta(seconds=200)),
        )

        assert age.measured_from == resumed
        assert age.age_secs == 100.0
        assert age.silent_secs == 300.0


RUN = 'run-a'
TID = '42'
STALL_SENTINEL = f'{PROGRESS_STALL_SENTINEL_PREFIX}{TID}'
DEFAULTS = ProgressAgeConfig()


class _Clock:
    """The detector's clock, set relative to the wall clock EventStore stamps rows with."""

    def __init__(self) -> None:
        self.now = datetime.now(UTC)

    def __call__(self) -> datetime:
        return self.now

    def at(self, secs_after_wall_now: float) -> datetime:
        self.now = datetime.now(UTC) + timedelta(seconds=secs_after_wall_now)
        return self.now


async def _workflow_body(gate: asyncio.Event) -> None:
    await gate.wait()


class _Rig:
    def __init__(self, tmp_path: Path, slot: asyncio.Task) -> None:
        self.tmp_path = tmp_path
        self.store: EventStore | None = EventStore(tmp_path / 'runs.db', run_id=RUN)
        self.queue: EscalationQueue | None = EscalationQueue(tmp_path / 'esc')
        self.clock = _Clock()
        self.started_at = self.clock.now
        self.slot_task = slot
        self.slots: dict[str, HeldSlot] = {TID: HeldSlot(self.started_at, slot)}
        self.paused = False
        self.settings = DEFAULTS
        self.reserve_waits: dict[str, ReserveRefusal] = {}
        self.detector = ProgressAgeDetector(
            slots=lambda: self.slots,
            event_store=lambda: self.store,
            queue=lambda: self.queue,
            fleet_paused=lambda: self.paused,
            reserve_waits=lambda: self.reserve_waits,
            settings=lambda: self.settings,
            clock=self.clock,
        )

    @property
    def db(self) -> Path:
        assert self.store is not None
        return self.store.db_path

    def emit(self, event_type: EventType, *, phase: str | None = None, role: str | None = None) -> None:
        assert self.store is not None
        self.store.emit(event_type, task_id=TID, phase=phase, role=role, data={})

    def enter_escalated(self) -> None:
        self.emit(EventType.phase_enter, phase='escalated')
        self.emit(EventType.invocation_end, phase='escalated', role='steward')

    def pending(self, sentinel: str = STALL_SENTINEL) -> list[Escalation]:
        assert self.queue is not None
        return self.queue.get_by_task(sentinel, status='pending')

    def stalled_events(self) -> list[dict]:
        assert self.store is not None
        return [e for e in self.store.fetch_events_by_type(EventType.workflow_progress_stalled) if e['task_id'] == TID]


@pytest_asyncio.fixture
async def rig(tmp_path: Path) -> AsyncIterator[_Rig]:
    gate = asyncio.Event()
    slot = asyncio.create_task(_workflow_body(gate), name='slot-42')
    await asyncio.sleep(0)
    yield _Rig(tmp_path, slot)
    slot.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await slot


def _past(threshold_secs: float) -> float:
    return threshold_secs + 60.0


@pytest.mark.asyncio
class TestAStalledSlotWithALiveClaimant:
    async def test_the_filed_stall_names_its_real_task(self, rig):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))

        await rig.detector.run_pass()

        [l1] = rig.pending()
        assert l1.task_id == STALL_SENTINEL
        assert l1.target_task_id == TID

    async def test_the_claimant_is_live_and_the_stall_is_still_filed(self, rig):
        rig.enter_escalated()
        now = rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        row = {'status': 'in-progress', 'claimant_run_id': f'{RUN}/{TID}/pid=1', 'heartbeat_at': now.isoformat()}
        ttl = timedelta(seconds=OrchestratorConfig.model_fields['claimant_liveness_ttl_secs'].default)
        assert is_stranded(row, now, ttl) is False
        last = latest_task_event(rig.db, RUN, TID)
        assert last is not None

        await rig.detector.run_pass()

        [l1] = rig.pending()
        assert l1.level == 1
        assert l1.severity == 'blocking'
        assert l1.category == 'workflow_progress_stalled'
        assert l1.agent_role == PROGRESS_AGE_ROLE
        assert l1.workflow_state == 'escalated'
        hours = (now - last.timestamp).total_seconds() / 3600
        for fragment in (TID, 'escalated', f'{hours:.1f}h', 'invocation_end (steward)'):
            assert fragment in l1.summary
        silence, newest = l1.evidence
        assert silence['ref'] == newest['ref'] == f'run_id={RUN}'
        assert silence['measured_at'] == now.isoformat()
        assert f'{hours:.1f}h' in silence['observation']
        assert newest['measured_at'] == last.timestamp.isoformat()
        assert 'invocation_end (steward)' in newest['observation']
        culprit_line = l1.detail.splitlines()[0]
        assert culprit_line.startswith('Culprit: slot-42 at ')
        assert culprit_line.endswith(' in _workflow_body')

    async def test_a_task_with_no_event_in_the_run_carries_no_newest_event_evidence(self, rig):
        now = rig.clock.at(_past(DEFAULTS.threshold_secs))

        await rig.detector.run_pass()

        [l1] = rig.pending()
        [silence] = l1.evidence
        assert silence['measured_at'] == now.isoformat()
        assert 'none in this run' in silence['observation']

    async def test_each_filing_writes_one_stalled_event_and_its_own_event_keeps_the_alarm_open(self, rig):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()
        [stalled] = rig.stalled_events()
        assert stalled['phase'] == 'escalated'
        assert latest_task_event(rig.db, RUN, TID, only=EventType.workflow_progress_stalled) is not None

        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs) + 900)
        await rig.detector.run_pass()

        assert len(rig.stalled_events()) == 1
        assert len(rig.pending()) == 1


@pytest.mark.asyncio
class TestResolution:
    async def test_below_the_threshold_nothing_is_filed(self, rig):
        rig.enter_escalated()
        rig.clock.at(DEFAULTS.escalated_threshold_secs - 60)

        await rig.detector.run_pass()

        assert rig.pending() == []
        assert rig.stalled_events() == []

    async def test_a_new_event_resolves_the_alarm_naming_it(self, rig):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()
        [l1] = rig.pending()

        rig.emit(EventType.phase_enter, phase='execute')
        rig.clock.at(1)
        await rig.detector.run_pass()

        assert rig.pending() == []
        resolved = rig.queue.get(l1.id)
        assert resolved.status == 'resolved'
        assert 'phase_enter' in resolved.resolution
        assert resolved.resolved_by == PROGRESS_AGE_ROLE

    async def test_a_slot_no_longer_held_resolves_its_alarm(self, rig):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()
        [l1] = rig.pending()

        del rig.slots[TID]
        await rig.detector.run_pass()

        resolved = rig.queue.get(l1.id)
        assert resolved.status == 'resolved'
        assert 'slot no longer held' in resolved.resolution

    async def test_a_raised_threshold_resolves_the_alarm_without_claiming_progress(self, rig):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()
        [l1] = rig.pending()

        raised = DEFAULTS.escalated_threshold_secs * 2
        rig.settings = ProgressAgeConfig(escalated_threshold_secs=raised)
        await rig.detector.run_pass()

        resolution = rig.queue.get(l1.id).resolution
        assert 'invocation_end (steward)' in resolution
        assert f'under its {raised / 3600:.1f}h threshold in phase escalated' in resolution
        assert 'resumed' not in resolution


def _wrap(queue: EscalationQueue, esc_id: str, *members: Escalation) -> Escalation:
    """Submit a real level-2 record wrapping *members*, the shape a watcher promotion leaves under the first's sentinel."""
    wrapper = Escalation(
        id=esc_id, task_id=members[0].task_id, agent_role='escalation-watcher-auto', severity='blocking',
        category=members[0].category, summary=f'{esc_id} wraps {len(members)} progress-age alarms',
        level=2, members=[m.id for m in members],
    )
    queue.submit(wrapper)
    return wrapper


def _record_progress(rig: _Rig) -> None:
    rig.emit(EventType.phase_enter, phase='execute')
    rig.clock.at(1)


def _release_slot(rig: _Rig) -> None:
    del rig.slots[TID]


@pytest.mark.asyncio
class TestL2Wrappers:
    @pytest.mark.parametrize('clear', [_record_progress, _release_slot], ids=['new-event', 'slot-released'])
    async def test_a_cleared_alarm_discharges_its_wrapper_after_resolving_itself(self, rig, clear):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()
        [l1] = rig.pending()
        wrapper = _wrap(rig.queue, 'esc-wrap-1', l1)

        clear(rig)
        await rig.detector.run_pass()

        discharged = rig.queue.get(wrapper.id)
        assert discharged.status == 'resolved'
        assert discharged.resolved_by == PROGRESS_AGE_ROLE
        resolved = rig.queue.get(l1.id)
        assert resolved.status == 'resolved'
        assert resolved.resolved_by == PROGRESS_AGE_ROLE

    async def test_a_shared_wrapper_waits_for_its_last_member_to_clear(self, rig):
        other = '43'
        rig.slots[other] = HeldSlot(rig.started_at, rig.slot_task)
        rig.enter_escalated()
        assert rig.store is not None
        rig.store.emit(EventType.phase_enter, task_id=other, phase='escalated', data={})
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()
        [l1] = rig.pending()
        [other_l1] = rig.pending(f'{PROGRESS_STALL_SENTINEL_PREFIX}{other}')
        wrapper = _wrap(rig.queue, 'esc-wrap-1', l1, other_l1)

        rig.emit(EventType.phase_enter, phase='execute')
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()

        assert rig.queue.get(l1.id).status == 'resolved'
        assert rig.queue.get(other_l1.id).status == 'pending'
        assert rig.queue.get(wrapper.id).status == 'pending'

        del rig.slots[other]
        await rig.detector.run_pass()

        assert rig.queue.get(wrapper.id).status == 'resolved'


@pytest.mark.asyncio
class TestFleetPause:
    async def test_nothing_is_filed_during_a_pause_or_until_the_threshold_elapses_after_it(self, rig):
        rig.enter_escalated()
        rig.paused = True
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()
        assert rig.pending() == []

        rig.paused = False
        resumed = rig.clock.at(_past(DEFAULTS.escalated_threshold_secs) + 30)
        await rig.detector.run_pass()
        assert rig.pending() == []

        rig.clock.now = resumed + timedelta(seconds=DEFAULTS.escalated_threshold_secs - 1)
        await rig.detector.run_pass()
        assert rig.pending() == []

        rig.clock.now = resumed + timedelta(seconds=DEFAULTS.escalated_threshold_secs)
        await rig.detector.run_pass()
        assert len(rig.pending()) == 1

    async def test_a_pause_does_not_clear_an_open_alarm_but_a_later_event_does(self, rig):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()
        [l1] = rig.pending()
        wrapper = _wrap(rig.queue, 'esc-wrap-1', l1)

        rig.paused = True
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs) + 900)
        await rig.detector.run_pass()
        rig.paused = False
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs) + 1800)
        await rig.detector.run_pass()

        assert rig.queue.get(l1.id).status == 'pending'
        assert rig.queue.get(wrapper.id).status == 'pending'
        assert len(rig.stalled_events()) == 1

        _record_progress(rig)
        await rig.detector.run_pass()

        resolved = rig.queue.get(l1.id)
        assert resolved.status == 'resolved'
        assert 'phase_enter' in resolved.resolution
        assert rig.queue.get(wrapper.id).status == 'resolved'


def _waits_on_reserve(rig: _Rig, release_at: datetime) -> ReserveRefusal:
    refused = ReserveRefusal('max-h', release_at)
    rig.reserve_waits[TID] = refused
    return refused


@pytest.mark.asyncio
class TestReserveWait:
    async def test_a_task_waiting_on_the_reserve_before_its_release_is_not_filed(self, rig):
        now = rig.clock.at(_past(DEFAULTS.threshold_secs))
        _waits_on_reserve(rig, now + timedelta(seconds=10 * DEFAULTS.threshold_secs))

        await rig.detector.run_pass()

        assert rig.pending() == []
        assert rig.stalled_events() == []

    async def test_seeing_the_wait_resolves_an_open_alarm_naming_the_reserve(self, rig):
        now = rig.clock.at(_past(DEFAULTS.threshold_secs))
        await rig.detector.run_pass()
        [l1] = rig.pending()
        wrapper = _wrap(rig.queue, 'esc-wrap-1', l1)

        refused = _waits_on_reserve(rig, now + timedelta(seconds=10 * DEFAULTS.threshold_secs))
        await rig.detector.run_pass()

        resolved = rig.queue.get(l1.id)
        assert resolved.status == 'resolved'
        assert resolved.resolved_by == PROGRESS_AGE_ROLE
        assert 'max-h' in resolved.resolution
        assert refused.release_at.isoformat() in resolved.resolution
        assert rig.queue.get(wrapper.id).status == 'resolved'

    async def test_after_the_wait_ends_silence_counts_from_the_last_pass_that_saw_it(self, rig):
        seen = rig.clock.at(_past(DEFAULTS.threshold_secs))
        _waits_on_reserve(rig, seen + timedelta(seconds=10 * DEFAULTS.threshold_secs))
        await rig.detector.run_pass()
        rig.reserve_waits.clear()

        rig.clock.now = seen + timedelta(seconds=DEFAULTS.threshold_secs - 60)
        await rig.detector.run_pass()
        assert rig.pending() == []

        rig.clock.now = seen + timedelta(seconds=DEFAULTS.threshold_secs)
        await rig.detector.run_pass()
        assert len(rig.pending()) == 1

    async def test_a_wait_open_a_threshold_past_its_release_is_filed_naming_the_wait(self, rig):
        release_at = rig.started_at + timedelta(seconds=10)
        rig.clock.now = release_at + timedelta(seconds=_past(DEFAULTS.threshold_secs))
        _waits_on_reserve(rig, release_at)

        await rig.detector.run_pass()

        [l1] = rig.pending()
        assert 'allowance reserve' in l1.summary
        assert 'max-h' in l1.summary
        assert release_at.isoformat() in l1.summary
        [stalled] = rig.stalled_events()
        assert stalled['data']['reserve_account'] == 'max-h'
        assert stalled['data']['reserve_release_at'] == release_at.isoformat()

    async def test_an_ordinary_stall_names_no_reserve(self, rig):
        rig.clock.at(_past(DEFAULTS.threshold_secs))

        await rig.detector.run_pass()

        [stalled] = rig.stalled_events()
        assert stalled['data']['reserve_account'] is None
        assert stalled['data']['reserve_release_at'] is None


@pytest.mark.asyncio
class TestKillSwitch:
    async def test_a_disabled_detector_reads_and_files_nothing(self, rig):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        rig.settings = ProgressAgeConfig(enabled=False)
        reads: list[str] = []
        detector = ProgressAgeDetector(
            slots=lambda: reads.append('slots') or rig.slots,
            event_store=lambda: reads.append('event_store') or rig.store,
            queue=lambda: reads.append('queue') or rig.queue,
            fleet_paused=lambda: False,
            reserve_waits=lambda: reads.append('reserve_waits') or rig.reserve_waits,
            settings=lambda: rig.settings,
            clock=rig.clock,
        )

        await detector.run_pass()

        assert reads == []
        assert rig.pending() == []


@pytest.mark.asyncio
class TestUnreadableStore:
    async def test_unreadable_passes_hold_every_alarm_then_escalate_and_recover(self, rig):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()
        [l1] = rig.pending()

        del rig.slots[TID]
        rig.slots['43'] = HeldSlot(rig.started_at, rig.slot_task)
        rig.db.write_bytes(b'not a database ' * 64)
        for _ in range(UNREADABLE_PASSES_TO_ESCALATE - 1):
            await rig.detector.run_pass()
        assert rig.pending(PROGRESS_AGE_UNREADABLE_SENTINEL) == []
        assert rig.queue.get(l1.id).status == 'pending'
        assert rig.pending(f'{PROGRESS_STALL_SENTINEL_PREFIX}43') == []

        await rig.detector.run_pass()
        [unreadable] = rig.pending(PROGRESS_AGE_UNREADABLE_SENTINEL)
        assert unreadable.level == 1
        assert unreadable.category == 'infra_issue'
        assert unreadable.agent_role == PROGRESS_AGE_ROLE

        rig.store = EventStore(rig.tmp_path / 'runs-readable.db', run_id=RUN)
        await rig.detector.run_pass()

        assert rig.queue.get(unreadable.id).status == 'resolved'

    async def test_the_readable_pass_discharges_the_l2_over_the_unreadable_alarm(self, rig):
        rig.db.write_bytes(b'not a database ' * 64)
        for _ in range(UNREADABLE_PASSES_TO_ESCALATE):
            await rig.detector.run_pass()
        [unreadable] = rig.pending(PROGRESS_AGE_UNREADABLE_SENTINEL)
        wrapper = _wrap(rig.queue, 'esc-wrap-1', unreadable)

        rig.store = EventStore(rig.tmp_path / 'runs-readable.db', run_id=RUN)
        await rig.detector.run_pass()

        assert rig.queue.get(unreadable.id).resolved_by == PROGRESS_AGE_ROLE
        discharged = rig.queue.get(wrapper.id)
        assert discharged.status == 'resolved'
        assert discharged.resolved_by == PROGRESS_AGE_ROLE

    async def test_a_pass_with_no_held_slot_says_nothing_about_the_store(self, rig):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        await rig.detector.run_pass()
        [stall] = rig.pending()

        rig.db.write_bytes(b'not a database ' * 64)
        for _ in range(UNREADABLE_PASSES_TO_ESCALATE - 1):
            await rig.detector.run_pass()
        held = rig.slots.pop(TID)
        await rig.detector.run_pass()

        assert rig.queue.get(stall.id).status == 'resolved'
        assert rig.pending(PROGRESS_AGE_UNREADABLE_SENTINEL) == []

        rig.slots['43'] = held
        await rig.detector.run_pass()
        [unreadable] = rig.pending(PROGRESS_AGE_UNREADABLE_SENTINEL)

        del rig.slots['43']
        await rig.detector.run_pass()

        assert rig.queue.get(unreadable.id).status == 'pending'


@pytest.mark.asyncio
class TestMissingCollaborators:
    async def test_without_a_queue_the_pass_returns(self, rig):
        rig.enter_escalated()
        rig.clock.at(_past(DEFAULTS.escalated_threshold_secs))
        rig.queue = None

        await rig.detector.run_pass()

        assert rig.stalled_events() == []

    async def test_without_an_event_store_the_pass_returns(self, rig):
        rig.clock.at(_past(DEFAULTS.threshold_secs))
        rig.store = None

        await rig.detector.run_pass()

        assert EscalationQueue(rig.tmp_path / 'esc').get_pending() == []
