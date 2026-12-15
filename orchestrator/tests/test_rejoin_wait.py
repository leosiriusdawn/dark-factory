"""A rejoining task left undispatched past ``merge_rejoin.max_wait_secs`` gets one L1, and keeps its hold (plans/one-merge-request-per-task-prd.md D19)."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _orch_helpers import HermeticMcpSession
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.merge_rejoin_record import RejoinKind, RejoinStamp

from orchestrator.config import OrchestratorConfig, PsiAdmissionConfig
from orchestrator.event_store import EventStore
from orchestrator.module_charter import derive_modules
from orchestrator.recovered_merge_holds import RecoveredMergeHolds
from orchestrator.rejoin_wait import AGENT_ROLE, CATEGORY, RejoinWaitPass, close_wait_alarms
from orchestrator.scheduler import Scheduler

pytestmark = pytest.mark.medium

_TID = '40'
_FILES = ['a.py', 'b.py']
_REQUEST_ID = 'mr-rejoined'
_STAMPED_AT = datetime(2026, 12, 9, 0, 0, tzinfo=UTC)
_SIX_HOURS = 6 * 3600.0


@dataclass
class _Statuses:
    """The task store's status and row reads, as the pass sees them."""

    statuses: dict[str, str] = field(default_factory=lambda: {_TID: 'pending'})
    error: Exception | None = None
    raises: Exception | None = None
    rows: dict[str, dict] = field(default_factory=lambda: {_TID: {'id': _TID, 'status': 'pending'}})
    row_raises: Exception | None = None

    async def get_statuses(
        self, ids: list[str] | None = None,
    ) -> tuple[dict[str, str], Exception | None]:
        if self.raises is not None:
            raise self.raises
        return {tid: s for tid, s in self.statuses.items() if ids is None or tid in ids}, self.error

    async def get_task(self, task_id: str, /) -> dict | None:
        if self.row_raises is not None:
            raise self.row_raises
        return self.rows.get(task_id)


@dataclass
class _Clock:
    now: datetime

    def __call__(self) -> datetime:
        return self.now


@dataclass
class _Scene:
    scheduler: Scheduler
    holds: RecoveredMergeHolds
    escalations: EscalationQueue
    store: EventStore
    statuses: _Statuses
    clock: _Clock
    max_wait: list[float]
    keys: tuple[str, ...]

    def wait_pass(self) -> RejoinWaitPass:
        return RejoinWaitPass(
            holds=self.holds, tasks=self.statuses, escalations=self.escalations,
            event_store=self.store, max_wait_secs=lambda: self.max_wait[0], clock=self.clock,
        )

    def filed(self) -> list[Escalation]:
        return self.escalations.get_by_task(_TID)

    def held(self) -> tuple[str, ...] | None:
        return self.scheduler.get_state_snapshot().held_by_task.get(_TID)


def _stamp() -> RejoinStamp:
    return RejoinStamp(
        request_id=_REQUEST_ID,
        outcome_kind=RejoinKind.RED_VERIFY,
        reason='merge verify red',
        tip=None,
        stamped_at=_STAMPED_AT.isoformat(),
        files=tuple(_FILES),
    )


@pytest_asyncio.fixture
async def scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Scene:
    config = OrchestratorConfig(project_root=tmp_path)
    config.psi_admission = PsiAdmissionConfig(enabled=False)
    store = EventStore(tmp_path / 'runs.db', 'run-test')
    scheduler = Scheduler(config, event_store=store, mcp_session=HermeticMcpSession())
    monkeypatch.setattr(scheduler, 'get_statuses', AsyncMock(
        side_effect=lambda ids=None: ({tid: 'pending' for tid in ids or []}, None),
    ))
    holds = RecoveredMergeHolds(scheduler, lock_depth=config.lock_depth, event_store=store)
    await holds.restore_from_stamps([(_TID, _stamp())])
    keys = tuple(sorted(derive_modules(_FILES, config.lock_depth, task_id=_TID)))
    assert scheduler.get_state_snapshot().held_by_task[_TID] == keys
    return _Scene(
        scheduler=scheduler, holds=holds,
        escalations=EscalationQueue(tmp_path / 'escalations'), store=store,
        statuses=_Statuses(), clock=_Clock(_STAMPED_AT + timedelta(hours=7)),
        max_wait=[_SIX_HOURS], keys=keys,
    )


@pytest.mark.asyncio
class TestAnOverdueRejoinIsEscalatedOnce:
    async def test_one_l1_names_the_stamp_and_its_age(self, scene: _Scene) -> None:
        await scene.wait_pass().run_pass()

        [esc] = scene.filed()
        assert (esc.agent_role, esc.category, esc.level, esc.severity) == (
            'harness-rejoin-wait', 'merge_request_stuck', 1, 'blocking',
        )
        for fact in (_REQUEST_ID, RejoinKind.RED_VERIFY.value, _STAMPED_AT.isoformat(), '25200'):
            assert fact in esc.detail
        [created] = scene.store.fetch_events_by_type('escalation_created')
        assert created['task_id'] == _TID
        assert created['data']['escalation_id'] == esc.id

    async def test_the_hold_is_kept(self, scene: _Scene) -> None:
        await scene.wait_pass().run_pass()

        assert scene.held() == scene.keys
        assert scene.holds.stamp_owned(_TID) == _stamp()

    async def test_a_second_pass_files_nothing_more(self, scene: _Scene) -> None:
        wait_pass = scene.wait_pass()

        await wait_pass.run_pass()
        await wait_pass.run_pass()

        assert len(scene.filed()) == 1

    async def test_an_open_l1_of_that_category_suppresses_filing(self, scene: _Scene) -> None:
        scene.escalations.submit(Escalation(
            id=scene.escalations.make_id(_TID), task_id=_TID, agent_role='steward',
            severity='blocking', category='merge_request_stuck', summary='already stuck',
            detail='', suggested_action='investigate_and_retry', level=1,
        ))

        await scene.wait_pass().run_pass()

        assert [esc.summary for esc in scene.filed()] == ['already stuck']

    async def test_the_wait_bound_is_read_at_each_pass(self, scene: _Scene) -> None:
        wait_pass = scene.wait_pass()
        scene.max_wait[0] = 8 * 3600.0
        await wait_pass.run_pass()
        assert scene.filed() == []

        scene.max_wait[0] = _SIX_HOURS
        await wait_pass.run_pass()

        assert len(scene.filed()) == 1


@pytest.mark.asyncio
async def test_a_younger_stamp_files_nothing(scene: _Scene) -> None:
    scene.clock.now = _STAMPED_AT + timedelta(hours=5)

    await scene.wait_pass().run_pass()

    assert scene.filed() == []
    assert scene.held() == scene.keys


@pytest.mark.asyncio
@pytest.mark.parametrize('status', ['done', 'cancelled'])
async def test_a_landed_or_cancelled_task_is_released_and_not_escalated(
    scene: _Scene, status: str,
) -> None:
    scene.statuses.statuses = {_TID: status}

    await scene.wait_pass().run_pass()

    assert scene.filed() == []
    assert scene.held() is None
    assert scene.holds.stamp_owned(_TID) is None


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [
    pytest.param({'error': RuntimeError('store down')}, id='read_error'),
    pytest.param({'raises': RuntimeError('store down')}, id='read_raised'),
])
async def test_an_unread_status_files_nothing_and_releases_nothing(
    scene: _Scene, failure: dict,
) -> None:
    scene.statuses = _Statuses(statuses={_TID: 'done'}, **failure)

    await scene.wait_pass().run_pass()

    assert scene.filed() == []
    assert scene.held() == scene.keys


@pytest.mark.asyncio
async def test_a_task_started_while_its_row_is_read_is_left_without_an_alarm(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch,
) -> None:
    read_row = scene.statuses.get_task

    async def _started_meanwhile(task_id: str, /) -> dict | None:
        row = await read_row(task_id)
        assert scene.scheduler.release_restored_hold(task_id)
        close_wait_alarms(scene.escalations, task_id, request_id=_REQUEST_ID)
        return row

    monkeypatch.setattr(scene.statuses, 'get_task', _started_meanwhile)

    await scene.wait_pass().run_pass()

    assert scene.filed() == []
    assert scene.store.fetch_events_by_type('escalation_created') == []


_ROW_FACTS_DEFECT = 'review:10216:3c908316d848'
_BEAT = '2026-12-09T05:00:00+00:00'


@pytest.mark.asyncio
@pytest.mark.defect(_ROW_FACTS_DEFECT)
class TestTheL1StatesTheLiveRow:
    async def test_a_blocked_claimed_row_is_stated_as_it_is(self, scene: _Scene) -> None:
        scene.statuses.statuses = {_TID: 'blocked'}
        scene.statuses.rows = {_TID: {
            'id': _TID, 'status': 'blocked', 'claimant_run_id': 'run-x:lease:1', 'heartbeat_at': _BEAT,
        }}

        await scene.wait_pass().run_pass()

        [esc] = scene.filed()
        assert 'status: blocked' in esc.detail
        assert f'claimant: run-x:lease:1 (heartbeat {_BEAT})' in esc.detail
        assert 'pending' not in esc.detail
        assert 'no dispatch' not in esc.detail

    async def test_a_pending_unclaimed_row_is_stated_as_it_is(self, scene: _Scene) -> None:
        await scene.wait_pass().run_pass()

        [esc] = scene.filed()
        assert 'status: pending' in esc.detail
        assert 'claimant: none' in esc.detail

    @pytest.mark.parametrize('unread', [
        pytest.param({'row_raises': RuntimeError('store down')}, id='read_raised'),
        pytest.param({'rows': {}}, id='row_missing'),
    ])
    async def test_an_unread_row_is_said_to_be_unread(self, scene: _Scene, unread: dict) -> None:
        for name, value in unread.items():
            setattr(scene.statuses, name, value)

        await scene.wait_pass().run_pass()

        [esc] = scene.filed()
        assert 'row unread' in esc.detail
        assert 'status:' not in esc.detail


def _pending_record(
    queue: EscalationQueue, task_id: str, *, agent_role: str = AGENT_ROLE, category: str = CATEGORY,
) -> Escalation:
    esc = Escalation(
        id=queue.make_id(task_id), task_id=task_id, agent_role=agent_role, severity='blocking',
        category=category, summary=f'{agent_role} {category}', detail='',
        suggested_action='investigate_and_retry', level=1,
    )
    queue.submit(esc)
    return esc


@pytest.mark.asyncio
class TestTheWaitAlarmIsClosedWhenTheTaskStarts:
    async def test_the_filed_alarm_is_resolved_naming_the_start_and_the_stamp(
        self, scene: _Scene,
    ) -> None:
        await scene.wait_pass().run_pass()
        [alarm] = scene.filed()

        closed = close_wait_alarms(scene.escalations, _TID, request_id=_REQUEST_ID)

        assert closed == [alarm.id]
        resolved = scene.escalations.get(alarm.id)
        assert resolved is not None
        assert (resolved.status, resolved.resolved_by) == ('resolved', AGENT_ROLE)
        assert resolved.resolution is not None
        assert 'started' in resolved.resolution
        assert _REQUEST_ID in resolved.resolution

    async def test_records_it_did_not_file_are_left_pending(self, scene: _Scene) -> None:
        await scene.wait_pass().run_pass()
        [alarm] = scene.filed()
        left = [
            _pending_record(scene.escalations, _TID, agent_role='steward'),
            _pending_record(scene.escalations, _TID, category='task_failure'),
            _pending_record(scene.escalations, '41'),
        ]

        closed = close_wait_alarms(scene.escalations, _TID, request_id=_REQUEST_ID)

        assert closed == [alarm.id]
        for esc in left:
            record = scene.escalations.get(esc.id)
            assert record is not None and record.status == 'pending'


def test_without_an_escalation_queue_nothing_is_closed() -> None:
    assert close_wait_alarms(None, _TID, request_id=_REQUEST_ID) == []


class TestAFailingQueueNeverStopsTheStart:
    def test_an_alarm_that_fails_to_resolve_is_skipped_and_the_rest_closed(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    ) -> None:
        queue = EscalationQueue(tmp_path / 'escalations')
        stuck, closable = _pending_record(queue, _TID), _pending_record(queue, _TID)
        resolve = queue.resolve

        def _resolve(escalation_id: str, *args, **kwargs):
            if escalation_id == stuck.id:
                raise OSError('queue dir unwritable')
            return resolve(escalation_id, *args, **kwargs)

        monkeypatch.setattr(queue, 'resolve', _resolve)

        with caplog.at_level(logging.WARNING, logger='orchestrator.rejoin_wait'):
            closed = close_wait_alarms(queue, _TID, request_id=_REQUEST_ID)

        assert closed == [closable.id]
        record = queue.get(stuck.id)
        assert record is not None and record.status == 'pending'
        [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert stuck.id in warning.getMessage()

    def test_an_unreadable_queue_closes_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    ) -> None:
        queue = EscalationQueue(tmp_path / 'escalations')
        alarm = _pending_record(queue, _TID)
        monkeypatch.setattr(queue, 'get_by_task', _raises(OSError('queue dir unreadable')))

        with caplog.at_level(logging.WARNING, logger='orchestrator.rejoin_wait'):
            closed = close_wait_alarms(queue, _TID, request_id=_REQUEST_ID)

        assert closed == []
        record = queue.get(alarm.id)
        assert record is not None and record.status == 'pending'
        [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert _TID in warning.getMessage()


def _raises(error: Exception):
    def _raise(*_args, **_kwargs):
        raise error
    return _raise
