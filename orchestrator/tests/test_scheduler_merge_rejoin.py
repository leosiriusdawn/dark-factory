"""The Scheduler writes a restart rejoin's stamp before it pends the task, and clears the record when the task lands (plans/one-merge-request-per-task-prd.md D18)."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _park_test_helpers import make_task
from _queued_work_rig import pin_switch
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _task_store_session import AppliedWritesTaskStoreSession
from shared.merge_carrier_hold import MERGE_CARRIER_HOLD_KEY
from shared.merge_rejoin_record import (
    MERGE_REJOIN_METADATA_KEY,
    MergeRejoinRecord,
    RejoinKind,
    RejoinStamp,
)
from shared.scheduler_overrides import OverrideStore

from orchestrator.attempt_register import AttemptOrigin
from orchestrator.claimant_lease import ClaimantLease, Ownership
from orchestrator.config import OrchestratorConfig, PsiAdmissionConfig
from orchestrator.event_store import EventStore
from orchestrator.merge_rejoin import RejoinStampUnwritten, RejoinWrite
from orchestrator.module_charter import derive_modules
from orchestrator.restored_hold import RestoredHoldKind, WaitStartMismatch
from orchestrator.scheduler import Scheduler, SetTaskStatusRejected

_TID = '77'
_CLAIMANT = {'claimant_run_id': 'run-old', 'heartbeat_at': '2026-12-09T00:00:00+00:00'}


#: The attempt a test's restored hold of each kind is (recovered_merge_holds.py's owners name it).
_ORIGIN_OF_KIND: dict[RestoredHoldKind, AttemptOrigin] = {
    RestoredHoldKind.RECOVERED_REQUEST: AttemptOrigin.RECOVERED_REQUEST,
    RestoredHoldKind.WAITING_FOR_START: AttemptOrigin.REJOIN_STAMP,
}


def _stamp(request_id: str = 'mr-a') -> RejoinStamp:
    return RejoinStamp(
        request_id=request_id,
        outcome_kind=RejoinKind.CONTENT_CONFLICT,
        reason='rebase conflict in a.py',
        tip='c' * 40,
        stamped_at='2026-12-09T10:00:00+00:00',
        files=('a.py',),
    )


def _row(metadata: dict, status: str = 'in-progress') -> dict:
    return {
        'id': _TID, 'title': 'rejoining task', 'status': status, 'priority': 'medium',
        'dependencies': [], 'metadata': {'files': ['a.py'], **_CLAIMANT, **metadata},
    }


def _rig(schedulers: Schedulers, tmp_path: Path, metadata: dict, *, status: str = 'in-progress',
         refuse_metadata_for: tuple[str, ...] = ()) -> tuple[Scheduler, AppliedWritesTaskStoreSession]:
    session = AppliedWritesTaskStoreSession(
        [_row(metadata, status)], refuse_metadata_for=refuse_metadata_for,
    )
    return schedulers.own(Scheduler(OrchestratorConfig(project_root=tmp_path), mcp_session=session)), session


def _metadata_of(arguments: dict) -> dict:
    incoming = arguments['metadata']
    return json.loads(incoming) if isinstance(incoming, str) else incoming


def _record_on(session: AppliedWritesTaskStoreSession) -> MergeRejoinRecord:
    return MergeRejoinRecord.from_metadata(session.row(_TID)['metadata'])


def _rejoin_writes(session: AppliedWritesTaskStoreSession) -> list[tuple[str, dict]]:
    return [
        (name, arguments) for name, arguments in session.writes
        if name != 'update_task' or MERGE_REJOIN_METADATA_KEY in _metadata_of(arguments)
    ]


@pytest.mark.asyncio
class TestStampRejoinThenPend:
    async def test_the_stamp_is_written_in_merge_mode_before_the_claim_clear_and_the_pend(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scheduler, session = _rig(schedulers, tmp_path, {})
        stamp = _stamp()

        assert await scheduler.stamp_rejoin_then_pend(_TID, stamp) is RejoinWrite.PENDED

        names = [name for name, _arguments in _rejoin_writes(session)]
        assert names == ['update_task', 'set_task_claimant', 'set_task_status']
        (_, update), (_, claimant), (_, status) = _rejoin_writes(session)
        assert update['metadata_mode'] == 'merge'
        assert _metadata_of(update) == {
            MERGE_REJOIN_METADATA_KEY: {'count': 1, 'stamp': stamp.model_dump(mode='json')},
        }
        assert claimant.get('claimant_run_id') is None
        assert status['status'] == 'pending'
        assert session.row(_TID)['status'] == 'pending'
        assert _record_on(session) == MergeRejoinRecord(count=1, stamp=stamp)

    async def test_an_existing_count_is_raised_and_other_keys_survive(self, schedulers: Schedulers, tmp_path: Path) -> None:
        earlier = MergeRejoinRecord(count=1, stamp=None).to_metadata()
        scheduler, session = _rig(schedulers, tmp_path, {MERGE_REJOIN_METADATA_KEY: earlier, 'x_note': 'keep'})

        assert await scheduler.stamp_rejoin_then_pend(_TID, _stamp('mr-b')) is RejoinWrite.PENDED

        record = _record_on(session)
        assert record.count == 2
        assert record.stamp is not None and record.stamp.request_id == 'mr-b'
        assert session.row(_TID)['metadata']['x_note'] == 'keep'
        assert session.row(_TID)['metadata']['files'] == ['a.py']

    async def test_at_the_bound_nothing_is_written(self, schedulers: Schedulers, tmp_path: Path) -> None:
        at_bound = MergeRejoinRecord(count=2, stamp=None).to_metadata()
        scheduler, session = _rig(schedulers, tmp_path, {MERGE_REJOIN_METADATA_KEY: at_bound})

        assert await scheduler.stamp_rejoin_then_pend(_TID, _stamp()) is RejoinWrite.BOUND_REACHED

        assert session.writes == []
        assert session.row(_TID)['status'] == 'in-progress'

    async def test_a_failed_stamp_write_raises_and_writes_no_status(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, session = _rig(schedulers, tmp_path, {})
        session.failing = {'update_task'}

        with pytest.raises(RejoinStampUnwritten) as caught:
            await scheduler.stamp_rejoin_then_pend(_TID, _stamp())

        assert _TID in str(caught.value)
        assert session.count('set_task_status') == 0
        assert session.count('set_task_claimant') == 0
        assert session.row(_TID)['status'] == 'in-progress'

    async def test_a_refused_stamp_write_raises_and_writes_no_status(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, session = _rig(schedulers, tmp_path, {}, refuse_metadata_for=(_TID,))

        with pytest.raises(RejoinStampUnwritten):
            await scheduler.stamp_rejoin_then_pend(_TID, _stamp())

        assert session.count('set_task_status') == 0
        assert MERGE_REJOIN_METADATA_KEY not in session.row(_TID)['metadata']

    async def test_a_failed_status_write_raises_with_the_stamp_left_on_the_row(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scheduler, session = _rig(schedulers, tmp_path, {})
        session.failing = {'set_task_status'}
        stamp = _stamp()

        with pytest.raises(SetTaskStatusRejected):
            await scheduler.stamp_rejoin_then_pend(_TID, stamp)

        assert _record_on(session) == MergeRejoinRecord(count=1, stamp=stamp)
        assert session.row(_TID)['status'] == 'in-progress'


@pytest.mark.asyncio
class TestMarkDoneClearsTheRecord:
    async def test_the_record_is_overwritten_with_the_cleared_record_after_the_done_write(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        record = MergeRejoinRecord(count=2, stamp=_stamp()).to_metadata()
        scheduler, session = _rig(schedulers, tmp_path, {MERGE_REJOIN_METADATA_KEY: record})

        await scheduler.mark_done(_TID, kind='merged', sha='d' * 40)

        names = [name for name, _arguments in session.writes]
        assert names[-2:] == ['set_task_status', 'update_task']
        _name, clear = session.writes[-1]
        assert clear['metadata_mode'] == 'merge'
        assert _metadata_of(clear) == {MERGE_REJOIN_METADATA_KEY: {'count': 0, 'stamp': None}}
        assert session.row(_TID)['status'] == 'done'
        assert _record_on(session) == MergeRejoinRecord()

    async def test_a_task_without_the_record_gets_no_extra_write(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, session = _rig(schedulers, tmp_path, {})

        await scheduler.mark_done(_TID, kind='merged', sha='d' * 40)

        assert session.count('update_task') == 0
        assert session.row(_TID)['status'] == 'done'

    async def test_an_already_cleared_record_gets_no_extra_write(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, session = _rig(
            schedulers,
            tmp_path, {MERGE_REJOIN_METADATA_KEY: MergeRejoinRecord().to_metadata()},
        )

        await scheduler.mark_done(_TID, kind='merged', sha='d' * 40)

        assert session.count('update_task') == 0

    async def test_a_failing_clear_does_not_fail_the_done_write(
        self, schedulers: Schedulers, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        record = MergeRejoinRecord(count=1, stamp=None).to_metadata()
        scheduler, session = _rig(schedulers, tmp_path, {MERGE_REJOIN_METADATA_KEY: record})
        session.failing = {'update_task'}

        await scheduler.mark_done(_TID, kind='merged', sha='d' * 40)

        assert session.row(_TID)['status'] == 'done'
        assert _record_on(session).count == 1
        assert any(
            MERGE_REJOIN_METADATA_KEY in rec.getMessage() and rec.levelname == 'WARNING'
            for rec in caplog.records
        )


def _hold_on(session: AppliedWritesTaskStoreSession) -> object:
    return session.row(_TID)['metadata'].get(MERGE_CARRIER_HOLD_KEY)


@pytest.mark.asyncio
class TestMarkDoneReleasesACarrierHold:
    """A landing releases a hand-parked carrier's hold (task 13019)."""

    async def test_the_hold_and_the_record_are_reset_in_one_update_after_the_done_write(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        record = MergeRejoinRecord(count=2, stamp=_stamp()).to_metadata()
        scheduler, session = _rig(
            schedulers, tmp_path,
            {MERGE_REJOIN_METADATA_KEY: record, MERGE_CARRIER_HOLD_KEY: True},
            status='merge-deferred',
        )

        await scheduler.mark_done(_TID, kind='merged', sha='d' * 40)

        names = [name for name, _arguments in session.writes]
        assert names[-2:] == ['set_task_status', 'update_task']
        assert session.count('update_task') == 1
        _name, reset = session.writes[-1]
        assert reset['metadata_mode'] == 'merge'
        assert _metadata_of(reset) == {
            MERGE_REJOIN_METADATA_KEY: {'count': 0, 'stamp': None},
            MERGE_CARRIER_HOLD_KEY: False,
        }
        assert session.row(_TID)['status'] == 'done'
        assert _hold_on(session) is False
        assert _record_on(session) == MergeRejoinRecord()

    @pytest.mark.parametrize('hold', [
        True,
        {'holder': 'prd-session x', 'since': '2026-12-31T09:00:00Z', 'reason': 'lands the x PRD family'},
    ], ids=['legacy-true', 'record'])
    async def test_a_hold_alone_is_reset_alone(
        self, schedulers: Schedulers, tmp_path: Path, hold: object,
    ) -> None:
        scheduler, session = _rig(
            schedulers, tmp_path, {MERGE_CARRIER_HOLD_KEY: hold}, status='merge-deferred',
        )

        await scheduler.mark_done(_TID, kind='merged', sha='d' * 40)

        assert session.count('update_task') == 1
        _name, reset = session.writes[-1]
        assert _metadata_of(reset) == {MERGE_CARRIER_HOLD_KEY: False}
        assert _hold_on(session) is False

    @pytest.mark.parametrize('metadata', [{}, {MERGE_CARRIER_HOLD_KEY: False}, {MERGE_CARRIER_HOLD_KEY: 'yes'}])
    async def test_a_task_neither_held_nor_recorded_gets_no_update(
        self, schedulers: Schedulers, tmp_path: Path, metadata: dict,
    ) -> None:
        scheduler, session = _rig(schedulers, tmp_path, metadata, status='merge-deferred')

        await scheduler.mark_done(_TID, kind='merged', sha='d' * 40)

        assert session.count('update_task') == 0
        assert session.row(_TID)['status'] == 'done'

    async def test_a_failing_reset_is_logged_and_does_not_fail_the_done_write(
        self, schedulers: Schedulers, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scheduler, session = _rig(
            schedulers, tmp_path, {MERGE_CARRIER_HOLD_KEY: True}, status='merge-deferred',
        )
        session.failing = {'update_task'}

        await scheduler.mark_done(_TID, kind='merged', sha='d' * 40)

        assert session.row(_TID)['status'] == 'done'
        assert _hold_on(session) is True
        assert any(
            MERGE_CARRIER_HOLD_KEY in rec.getMessage() and rec.levelname == 'WARNING'
            for rec in caplog.records
        )

    async def test_a_refused_reset_is_logged_and_does_not_fail_the_done_write(
        self, schedulers: Schedulers, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scheduler, session = _rig(
            schedulers, tmp_path, {MERGE_CARRIER_HOLD_KEY: True}, status='merge-deferred',
            refuse_metadata_for=(_TID,),
        )

        await scheduler.mark_done(_TID, kind='merged', sha='d' * 40)

        assert session.row(_TID)['status'] == 'done'
        assert _hold_on(session) is True
        assert any(
            MERGE_CARRIER_HOLD_KEY in rec.getMessage() and rec.levelname == 'WARNING'
            for rec in caplog.records
        )


_REJOINER = '80'
_PINNED = '81'
_RESTORED_FILES = ['a.py']
_TASK_FILES = ['a.py', 'b.py']
_WAIT_START = datetime(2026, 12, 9, 0, 0, tzinfo=UTC)


def _dispatch_rig(
    schedulers: Schedulers,
    tmp_path: Path, rows: list[dict], *, pinned: tuple[str, ...] = (), switch: bool | None = None,
) -> tuple[Scheduler, AppliedWritesTaskStoreSession, EventStore]:
    """*switch* is pinned by :func:`_queued_work_rig.pin_switch`."""
    config = OrchestratorConfig(project_root=tmp_path, max_per_module=1, lock_depth=2)
    config.psi_admission = PsiAdmissionConfig(enabled=False)
    pin_switch(config, switch)
    overrides = OverrideStore(tmp_path / 'overrides.db')
    for tid in pinned:
        overrides.set_override(str(config.project_root), tid, pinned=True)
    session = AppliedWritesTaskStoreSession(rows)
    store = EventStore(tmp_path / 'runs.db', 'run-rejoin')
    scheduler = schedulers.own(Scheduler(
        config, event_store=store, override_store=overrides, mcp_session=session,
    ))
    return scheduler, session, store


def _restore(
    scheduler: Scheduler, kind: RestoredHoldKind = RestoredHoldKind.WAITING_FOR_START,
) -> frozenset[str]:
    keys = derive_modules(_RESTORED_FILES, scheduler.config.lock_depth, task_id=_REJOINER)
    acquisition = scheduler.restore_hold(
        _REJOINER, keys, reason='rejoin_stamp', kind=kind,
        attempt_origin=_ORIGIN_OF_KIND[kind],
        waiting_since=_WAIT_START if kind.waits_for_start else None,
    )
    assert acquisition.contested == ()
    return frozenset(acquisition.acquired)


def _task_keys(scheduler: Scheduler) -> frozenset[str]:
    return frozenset(derive_modules(_TASK_FILES, scheduler.config.lock_depth, task_id=_REJOINER))


def _lock_events(store: EventStore, name: str, task_id: str) -> list[dict]:
    return [event['data'] for event in store.fetch_events_by_type(name) if event['task_id'] == task_id]


@pytest.mark.asyncio
@pytest.mark.real_dispatch_row_refresh
class TestADispatchOverARestoredHoldIsAUnion:
    async def test_the_claim_adds_the_tasks_keys_and_releases_none(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, store = _dispatch_rig(
            schedulers,
            tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)],
        )
        restored = _restore(scheduler)
        scheduler.finish_startup()

        assignment = await scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == _REJOINER
        assert scheduler.lock_table.held_modules(_REJOINER) == restored | _task_keys(scheduler)
        assert _lock_events(store, 'lock_released', _REJOINER) == []
        assert scheduler.restored_hold(_REJOINER) is None

    async def test_a_claim_refused_at_confirmation_leaves_the_restored_hold_as_it_was(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scheduler, session, _store = _dispatch_rig(
            schedulers,
            tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)],
        )
        restored = _restore(scheduler)
        scheduler.finish_startup()
        session.failing = {'get_task'}

        assert await scheduler.acquire_next() is None

        assert scheduler.lock_table.held_modules(_REJOINER) == restored
        assert scheduler.restored_hold(_REJOINER) is not None

    async def test_a_pin_parked_behind_the_restored_hold_does_not_stop_the_rejoiner(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scheduler, session, _store = _dispatch_rig(
            schedulers,
            tmp_path,
            [
                make_task(_REJOINER, 'medium', _TASK_FILES, status='in-progress'),
                make_task(_PINNED, 'high', ['a.py']),
            ],
            pinned=(_PINNED,),
        )
        restored = _restore(scheduler)
        scheduler.finish_startup()
        assert scheduler.lock_table.try_acquire(_PINNED, ['a.py']) is False

        assert await scheduler.acquire_next() is None
        assert _PINNED in scheduler.get_state_snapshot().pin_reservations

        session.row(_REJOINER)['status'] = 'pending'
        assignment = await scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == _REJOINER
        assert scheduler.lock_table.held_modules(_REJOINER) >= restored

        scheduler.release(_REJOINER)
        later = await scheduler.acquire_next()

        assert later is not None and later.task_id == _PINNED
        assert restored <= scheduler.lock_table.held_modules(_PINNED)


_WAITING_HOLD_DEFECT = 'review:10216:8d4800a3ff46'


def _lease(scheduler: Scheduler) -> ClaimantLease:
    return ClaimantLease(
        rows=scheduler,
        ownership=lambda: Ownership(held=scheduler.held_task_ids()),
        identity=lambda: 'run-lease/claimant-lease/pid=1',
        workflow_identity=lambda _task_id: None,
        interval_secs=60,
    )


def _once_claimed(
    scheduler: Scheduler, restored: frozenset[str], action: Callable[[], Awaitable[None]],
) -> Callable[[dict], Awaitable[None]]:
    """A get_task hook running *action* once, at the first re-read after the claim widened the restored hold."""
    ran: list[bool] = []

    async def hook(_arguments: dict) -> None:
        if ran or frozenset(scheduler.lock_table.held_modules(_REJOINER)) <= restored:
            return
        ran.append(True)
        await action()

    return hook


@pytest.mark.defect(_WAITING_HOLD_DEFECT)
class TestAHoldWaitingForStartIsNotOwned:
    def test_a_waiting_hold_keeps_its_keys_and_is_not_held(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])

        restored = _restore(scheduler, RestoredHoldKind.WAITING_FOR_START)

        assert scheduler.lock_table.held_modules(_REJOINER) == restored
        assert _REJOINER not in scheduler.held_task_ids()
        assert not scheduler.is_actively_held(_REJOINER)

    def test_a_recovered_request_hold_is_held(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])

        _restore(scheduler, RestoredHoldKind.RECOVERED_REQUEST)

        assert _REJOINER in scheduler.held_task_ids()
        assert scheduler.is_actively_held(_REJOINER)

    def test_marking_a_recovered_request_hold_waiting_stops_it_counting(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])
        restored = _restore(scheduler, RestoredHoldKind.RECOVERED_REQUEST)

        assert scheduler.mark_restored_hold_waiting(_REJOINER, _WAIT_START) is True

        assert _REJOINER not in scheduler.held_task_ids()
        assert not scheduler.is_actively_held(_REJOINER)
        assert scheduler.lock_table.held_modules(_REJOINER) == restored

    def test_a_task_never_restored_cannot_be_marked(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])

        assert scheduler.mark_restored_hold_waiting(_REJOINER, _WAIT_START) is False
        assert scheduler.restored_hold(_REJOINER) is None

    def test_a_released_hold_cannot_be_marked(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])
        _restore(scheduler, RestoredHoldKind.RECOVERED_REQUEST)
        scheduler.release(_REJOINER)

        assert scheduler.restored_hold(_REJOINER) is None
        assert scheduler.mark_restored_hold_waiting(_REJOINER, _WAIT_START) is False
        assert scheduler.restored_hold(_REJOINER) is None

    def test_release_restored_hold_frees_a_waiting_holds_keys(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])
        _restore(scheduler, RestoredHoldKind.WAITING_FOR_START)

        assert scheduler.release_restored_hold(_REJOINER) is True

        assert scheduler.lock_table.held_modules(_REJOINER) == frozenset()
        assert scheduler.restored_hold(_REJOINER) is None


def _rejoiner_keys(scheduler: Scheduler) -> list[str]:
    return derive_modules(_RESTORED_FILES, scheduler.config.lock_depth, task_id=_REJOINER)


class TestAWaitingHoldRecordsWhenItBeganWaiting:
    def test_a_waiting_hold_carries_its_wait_start(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])

        scheduler.restore_hold(
            _REJOINER, _rejoiner_keys(scheduler), reason='rejoin_stamp',
            kind=RestoredHoldKind.WAITING_FOR_START, attempt_origin=AttemptOrigin.REJOIN_STAMP,
            waiting_since=_WAIT_START,
        )

        record = scheduler.restored_hold(_REJOINER)
        assert record is not None and record.waiting_since == _WAIT_START

    def test_a_waiting_hold_without_a_wait_start_takes_no_key(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])

        with pytest.raises(ValueError, match=RestoredHoldKind.WAITING_FOR_START.value):
            scheduler.restore_hold(
                _REJOINER, _rejoiner_keys(scheduler), reason='rejoin_stamp',
                kind=RestoredHoldKind.WAITING_FOR_START, attempt_origin=AttemptOrigin.REJOIN_STAMP,
            )

        assert scheduler.lock_table.held_modules(_REJOINER) == frozenset()
        assert scheduler.restored_hold(_REJOINER) is None

    def test_a_waiting_hold_with_a_naive_wait_start_takes_no_key(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])

        with pytest.raises(WaitStartMismatch, match=RestoredHoldKind.WAITING_FOR_START.value):
            scheduler.restore_hold(
                _REJOINER, _rejoiner_keys(scheduler), reason='rejoin_stamp',
                kind=RestoredHoldKind.WAITING_FOR_START, attempt_origin=AttemptOrigin.REJOIN_STAMP,
                waiting_since=_WAIT_START.replace(tzinfo=None),
            )

        assert scheduler.lock_table.held_modules(_REJOINER) == frozenset()
        assert scheduler.restored_hold(_REJOINER) is None

    def test_a_hold_that_does_not_wait_carries_no_wait_start(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])

        with pytest.raises(ValueError, match=RestoredHoldKind.RECOVERED_REQUEST.value):
            scheduler.restore_hold(
                _REJOINER, _rejoiner_keys(scheduler), reason='recovered_merge',
                kind=RestoredHoldKind.RECOVERED_REQUEST,
                attempt_origin=AttemptOrigin.RECOVERED_REQUEST, waiting_since=_WAIT_START,
            )

        assert scheduler.lock_table.held_modules(_REJOINER) == frozenset()

    def test_marking_a_hold_waiting_records_its_wait_start(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])
        scheduler.restore_hold(
            _REJOINER, _rejoiner_keys(scheduler), reason='recovered_merge',
            kind=RestoredHoldKind.RECOVERED_REQUEST, attempt_origin=AttemptOrigin.RECOVERED_REQUEST,
        )

        assert scheduler.mark_restored_hold_waiting(_REJOINER, since=_WAIT_START) is True

        record = scheduler.restored_hold(_REJOINER)
        assert record is not None
        assert (record.kind, record.waiting_since) == (RestoredHoldKind.WAITING_FOR_START, _WAIT_START)


@pytest.mark.asyncio
@pytest.mark.real_dispatch_row_refresh
@pytest.mark.defect(_WAITING_HOLD_DEFECT)
class TestAClaimOverAWaitingHold:
    async def test_a_started_task_cannot_be_marked(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(
            schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)], switch=False,
        )
        _restore(scheduler, RestoredHoldKind.RECOVERED_REQUEST)
        scheduler.finish_startup()
        assignment = await scheduler.acquire_next()
        assert assignment is not None and assignment.task_id == _REJOINER

        assert scheduler.mark_restored_hold_waiting(_REJOINER, _WAIT_START) is False
        assert scheduler.restored_hold(_REJOINER) is None
        assert _REJOINER in scheduler.held_task_ids()

    async def test_a_lease_round_during_confirmation_does_not_stamp_the_claimed_task(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scheduler, session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])
        restored = _restore(scheduler, RestoredHoldKind.WAITING_FOR_START)
        lease = _lease(scheduler)
        session.before_reply['get_task'] = _once_claimed(scheduler, restored, lease.reconcile)
        scheduler.finish_startup()

        assignment = await scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == _REJOINER
        assert session.row(_REJOINER).get('claimant_run_id') is None
        assert _REJOINER in scheduler.held_task_ids()
        assert scheduler.restored_hold(_REJOINER) is None

    async def test_a_claim_refused_at_confirmation_leaves_the_hold_waiting(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])
        restored = _restore(scheduler, RestoredHoldKind.WAITING_FOR_START)
        scheduler.finish_startup()
        session.failing = {'get_task'}

        assert await scheduler.acquire_next() is None

        assert scheduler.lock_table.held_modules(_REJOINER) == restored
        record = scheduler.restored_hold(_REJOINER)
        assert record is not None
        assert (record.kind, record.under_claim) == (RestoredHoldKind.WAITING_FOR_START, None)
        assert _REJOINER not in scheduler.held_task_ids()

    async def test_a_mark_set_while_a_claim_is_unconfirmed_survives_its_refusal(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scheduler, session, _store = _dispatch_rig(
            schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)], switch=False,
        )
        restored = _restore(scheduler, RestoredHoldKind.RECOVERED_REQUEST)

        async def mark() -> None:
            scheduler.mark_restored_hold_waiting(_REJOINER, _WAIT_START)

        session.before_reply['get_task'] = _once_claimed(scheduler, restored, mark)
        session.failing = {'get_task'}
        scheduler.finish_startup()

        assert await scheduler.acquire_next() is None

        record = scheduler.restored_hold(_REJOINER)
        assert record is not None
        assert (record.kind, record.under_claim) == (RestoredHoldKind.WAITING_FOR_START, None)
        assert scheduler.lock_table.held_modules(_REJOINER) == restored


@pytest.mark.asyncio
@pytest.mark.real_dispatch_row_refresh
class TestAPutBackUndoesTheDispatch:
    async def test_a_put_back_over_a_waiting_hold_keeps_its_keys_and_waits_again(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scheduler, _session, store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])
        restored = _restore(scheduler)
        scheduler.finish_startup()
        assignment = await scheduler.acquire_next()
        assert assignment is not None and assignment.restored_hold is not None
        assert assignment.restored_hold.under_claim == restored

        scheduler.put_back(_REJOINER, assignment.restored_hold)

        assert scheduler.lock_table.held_modules(_REJOINER) == restored
        record = scheduler.restored_hold(_REJOINER)
        assert record is not None
        assert (record.kind, record.waiting_since, record.under_claim) == (
            RestoredHoldKind.WAITING_FOR_START, _WAIT_START, None,
        )
        assert _REJOINER not in scheduler.held_task_ids()
        assert not scheduler.is_dispatched(_REJOINER)
        assert _lock_events(store, 'lock_released', _REJOINER) == [
            {'modules': sorted(_task_keys(scheduler) - restored), 'reason': 'put_back'},
        ]

        again = await scheduler.acquire_next()

        assert again is not None and again.task_id == _REJOINER
        assert scheduler.lock_table.held_modules(_REJOINER) == restored | _task_keys(scheduler)

    async def test_a_put_back_over_a_recovered_request_hold_restores_it_as_it_was(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scheduler, _session, _store = _dispatch_rig(
            schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)], switch=False,
        )
        restored = _restore(scheduler, RestoredHoldKind.RECOVERED_REQUEST)
        scheduler.finish_startup()
        assignment = await scheduler.acquire_next()
        assert assignment is not None and assignment.restored_hold is not None

        scheduler.put_back(_REJOINER, assignment.restored_hold)

        record = scheduler.restored_hold(_REJOINER)
        assert record is not None
        assert (record.kind, record.under_claim) == (RestoredHoldKind.RECOVERED_REQUEST, None)
        assert scheduler.lock_table.held_modules(_REJOINER) == restored
        assert _REJOINER in scheduler.held_task_ids()

    async def test_a_put_back_after_a_release_restores_no_hold(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, _store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])
        _restore(scheduler)
        scheduler.finish_startup()
        assignment = await scheduler.acquire_next()
        assert assignment is not None and assignment.restored_hold is not None
        scheduler.release(_REJOINER)

        scheduler.put_back(_REJOINER, assignment.restored_hold)

        assert scheduler.restored_hold(_REJOINER) is None
        assert scheduler.lock_table.held_modules(_REJOINER) == frozenset()
        assert not scheduler.is_dispatched(_REJOINER)

    async def test_a_put_back_with_no_restored_hold_releases_every_key(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scheduler, _session, store = _dispatch_rig(schedulers, tmp_path, [make_task(_REJOINER, 'medium', _TASK_FILES)])
        scheduler.finish_startup()
        assignment = await scheduler.acquire_next()
        assert assignment is not None and assignment.restored_hold is None

        scheduler.put_back(_REJOINER, None)

        assert scheduler.lock_table.held_modules(_REJOINER) == frozenset()
        assert [event['modules'] for event in _lock_events(store, 'lock_released', _REJOINER)] == [
            sorted(_task_keys(scheduler)),
        ]
        assert not scheduler.is_dispatched(_REJOINER)

        again = await scheduler.acquire_next()

        assert again is not None and again.task_id == _REJOINER
