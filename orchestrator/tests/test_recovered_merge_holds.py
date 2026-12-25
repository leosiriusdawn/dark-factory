"""A task whose merge request is recovered at startup holds its files again (task 10093).

These tests drive the real step 1c0a, ``Harness._recover_pending_merges``, over a
real Scheduler whose lock table is real and whose task-store reads are stubbed.

This file imports no ``orchestrator.merge_lane`` or ``orchestrator.git_ops``
module: it reads harness privates, which the merge-lane ratchet
(``scripts/merge_lane_metrics.py``) would count against any lane-importing file.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import NamedTuple
from unittest.mock import AsyncMock, MagicMock

import pytest
from _landed_rows import record_landing
from _orch_helpers import HermeticMcpSession
from _park_test_helpers import make_task
from _queued_work_rig import pin_switch
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _startup_harness import (
    MERGE_WORKER_SHUTDOWN_OUTCOME,
    dispatch_all,
    drain_background_tasks,
    event_data,
    held_by_task,
    held_by_task_on_disk,
    journal_merge_request,
    lock_keys,
    merge_lane_harness_factory,
    recover_requests,
    recovered_request,
    start_real_merge_worker,
)
from _task_store_session import AppliedWritesTaskStoreSession
from escalation.queue import EscalationQueue
from shared.merge_rejoin_record import RejoinKind, RejoinStamp

from orchestrator.attempt_register import AttemptState
from orchestrator.config import OrchestratorConfig, PsiAdmissionConfig
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness
from orchestrator.pin_reservation import Blocker, BlockerKind, PinOrder
from orchestrator.recovered_merge_holds import (
    HoldShortfall,
    LockRestoreReason,
    OverdueRejoin,
    RecoveredMergeHolds,
)
from orchestrator.rejoin_wait import RejoinWaitPass
from orchestrator.restored_hold import RestoredHoldKind
from orchestrator.scheduler import Scheduler

pytestmark = pytest.mark.medium

_TID = '40'
# Not .md: this scene's config gives root-level markdown unlimited holders.
_FILES = ['a.py', 'b.py']


class _Scene(NamedTuple):
    harness: Harness
    scheduler: Scheduler
    store: EventStore


def _scheduler(schedulers: Schedulers, config: OrchestratorConfig, store: EventStore, *, status: str) -> Scheduler:
    """A real Scheduler with a real lock table; every task reads as *status*."""
    config.psi_admission = PsiAdmissionConfig(enabled=False)
    scheduler = schedulers.own(Scheduler(config, event_store=store, mcp_session=HermeticMcpSession()))
    scheduler.get_statuses = AsyncMock(
        side_effect=lambda ids=None: ({tid: status for tid in ids or []}, None),
    )
    return scheduler


def _scene(
    schedulers: Schedulers, tmp_path: Path, *, status: str = 'in-progress', switch: bool | None = None,
) -> _Scene:
    """Step 1c0a's harness over a real Scheduler built from the harness's own config, *switch* pinned by :func:`pin_switch`."""
    h = merge_lane_harness_factory(tmp_path)()
    pin_switch(h.config, switch)
    store = EventStore(tmp_path / 'runs.db', 'run-test')
    scheduler = _scheduler(schedulers, h.config, store, status=status)
    h.scheduler = scheduler
    h.event_store = store
    return _Scene(h, scheduler, store)


async def _scene_with_real_merge_worker(schedulers: Schedulers, tmp_path: Path) -> _Scene:
    """Step 1c0a's harness over a real Scheduler, holding a real merge worker."""
    scene = _scene(schedulers, tmp_path)
    await start_real_merge_worker(scene.harness, scene.scheduler)
    return scene


def _restored_kind(scheduler: Scheduler) -> RestoredHoldKind | None:
    restored = scheduler.restored_hold(_TID)
    return restored.kind if restored is not None else None


@pytest.mark.asyncio
class TestRestoreAtStartup:
    async def test_in_progress_task_holds_its_journalled_files_after_recovery(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, store = _scene(schedulers, tmp_path, switch=False)
        await journal_merge_request(h, _TID, task_files=_FILES)

        await h._recover_pending_merges()

        keys = lock_keys(h, _FILES, _TID)
        assert held_by_task(scheduler)[_TID] == keys
        assert tuple(sorted(held_by_task_on_disk(h)[_TID])) == keys
        [acquired] = event_data(store, 'lock_acquired', _TID)
        assert tuple(sorted(acquired['modules'])) == keys
        assert acquired['reason'] == LockRestoreReason.RECOVERED_MERGE

        scheduler.get_tasks = AsyncMock(return_value=[
            make_task('50', 'high', ['a.py']),
            make_task('51', 'high', ['c.py']),
        ])
        scheduler.finish_startup()

        assert await dispatch_all(scheduler) == ['51']
        assert '50' not in held_by_task(scheduler)

    @pytest.mark.parametrize('status', ['deferred', 'blocked', 'cancelled', 'done'])
    async def test_a_task_not_in_progress_at_startup_gains_no_hold(
        self, schedulers: Schedulers, tmp_path: Path, status: str,
    ) -> None:
        h, scheduler, store = _scene(schedulers, tmp_path, status=status)
        await journal_merge_request(h, _TID, task_files=_FILES)

        await h._recover_pending_merges()

        assert _TID not in held_by_task(scheduler)
        assert event_data(store, 'lock_acquired', _TID) == []


@pytest.mark.asyncio
class TestRecordedKeysAreRestoredWhateverTheStatus:
    """A request that journalled the keys it held at intake (task 10214) restores exactly them."""

    @pytest.mark.parametrize('status', ['merge-deferred', 'blocked', 'deferred', 'in-progress'])
    async def test_the_recorded_keys_are_held_again_after_recovery(
        self, schedulers: Schedulers, tmp_path: Path, status: str,
    ) -> None:
        h, scheduler, store = _scene(schedulers, tmp_path, status=status, switch=False)
        keys = lock_keys(h, _FILES, _TID)
        await journal_merge_request(h, _TID, held_lock_keys=keys)

        await h._recover_pending_merges()

        assert held_by_task(scheduler)[_TID] == keys
        assert tuple(sorted(held_by_task_on_disk(h)[_TID])) == keys
        [acquired] = event_data(store, 'lock_acquired', _TID)
        assert acquired['reason'] == LockRestoreReason.RECOVERED_MERGE
        assert _restored_kind(scheduler) is RestoredHoldKind.RECOVERED_REQUEST

    async def test_recorded_keys_win_over_the_journalled_task_files(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, _store = _scene(schedulers, tmp_path, switch=False)
        await journal_merge_request(
            h, _TID, task_files=['a.py', 'c.py'], held_lock_keys=lock_keys(h, ['a.py'], _TID),
        )

        await h._recover_pending_merges()

        assert held_by_task(scheduler)[_TID] == lock_keys(h, ['a.py'], _TID)

    async def test_a_deferred_task_restored_this_way_is_not_started(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, _store = _scene(schedulers, tmp_path, status='deferred', switch=False)
        await journal_merge_request(h, _TID, held_lock_keys=lock_keys(h, _FILES, _TID))
        await h._recover_pending_merges()
        scheduler.get_tasks = AsyncMock(return_value=[
            make_task(_TID, 'high', _FILES, status='deferred'),
            make_task('51', 'high', ['c.py']),
        ])
        scheduler.finish_startup()

        assert await dispatch_all(scheduler) == ['51']
        assert held_by_task(scheduler)[_TID] == lock_keys(h, _FILES, _TID)

    async def test_a_failed_status_read_costs_only_the_unrecorded_requests(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, store = _scene(schedulers, tmp_path, switch=False)
        await journal_merge_request(h, _TID, held_lock_keys=lock_keys(h, _FILES, _TID))
        unrecorded = await journal_merge_request(h, '41', task_files=['c.py'])
        scheduler.get_statuses = AsyncMock(return_value=({}, RuntimeError('store down')))

        await h._recover_pending_merges()

        assert held_by_task(scheduler) == {_TID: lock_keys(h, _FILES, _TID)}
        assert event_data(store, 'recovered_merge_hold_incomplete', _TID) == []
        assert event_data(store, 'recovered_merge_hold_incomplete', '41') == [{
            'request_id': unrecorded,
            'cause': 'status_unread',
            'restored': [],
            'unheld': list(lock_keys(h, ['c.py'], '41')),
            'blockers': [],
            'error': "RuntimeError('store down')",
        }]


def _request() -> SimpleNamespace:
    return recovered_request(_TID, task_files=list(_FILES))


def _stub_routing_writes(scheduler: Scheduler) -> AsyncMock:
    """Stub the reads and the block write settling needs; the block write's mock."""
    scheduler.get_status = AsyncMock(return_value='in-progress')
    block_write = AsyncMock()
    scheduler.clear_claim_then_set_status = block_write
    return block_write


_VERIFY_RED = SimpleNamespace(
    status='blocked', reason='post-merge verify red',
    block_category=SimpleNamespace(value='merge_error'),
    failure_category=None, failure_cause_hint=None,
)
_SUPERSEDED = SimpleNamespace(status='superseded', reason='a newer request replaced it')
# With no merge worker the harness finds no landed-outbox row for the task.
_LANDED_UNRECORDED = SimpleNamespace(status='done', merge_sha='0' * 40, reason='')
_STASH_FAILED = SimpleNamespace(
    status='stash_failed', reason='park failed', dirty_files=['README.md'],
    recovery_branch=None, overlap_files=None, merge_sha=None,
)


@pytest.mark.asyncio
class TestRestoreToleratesWhatItCannotTake:
    async def test_a_key_already_taken_is_left_unheld_and_named(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, store = _scene(schedulers, tmp_path, switch=False)
        files = {'40': ['shared.py', 'a.py'], '41': ['shared.py', 'b.py']}
        for tid, task_files in files.items():
            await journal_merge_request(h, tid, task_files=task_files)

        report = await h._recover_pending_merges()

        request_ids = {r.task_id: r.request_id for r in report['requests']}
        assert sorted(request_ids) == ['40', '41']
        [shared] = lock_keys(h, ['shared.py'], _TID)
        held = held_by_task(scheduler)
        [first] = [tid for tid in files if shared in held.get(tid, ())]
        [other] = [tid for tid in files if tid != first]
        own = {tid: lock_keys(h, task_files[1:], tid) for tid, task_files in files.items()}
        assert held[first] == tuple(sorted((shared, *own[first])))
        assert held[other] == own[other]
        [incomplete] = store.fetch_events_by_type('recovered_merge_hold_incomplete')
        assert incomplete['task_id'] == other
        assert incomplete['data'] == {
            'request_id': request_ids[other],
            'cause': 'contested',
            'restored': list(own[other]),
            'unheld': [shared],
            'blockers': [{'module': shared, 'owner': first, 'kind': 'held'}],
            'error': None,
        }

    async def test_a_request_finalized_before_the_restore_gains_no_hold(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, store = _scene(schedulers, tmp_path)
        _stub_routing_writes(scheduler)
        request = _request()

        def finalize_then_answer(ids=None):
            request.result.set_result(_VERIFY_RED)
            return {_TID: 'in-progress'}, None

        scheduler.get_statuses = AsyncMock(side_effect=finalize_then_answer)

        await recover_requests(h, request)

        assert _TID not in held_by_task(scheduler)
        assert event_data(store, 'lock_acquired', _TID) == []
        await drain_background_tasks(h)

    @pytest.mark.parametrize('failure', ['error_result', 'raises'])
    async def test_an_unreadable_task_store_restores_nothing_and_does_not_raise(
        self, schedulers: Schedulers, tmp_path: Path, failure: str,
    ) -> None:
        h, scheduler, store = _scene(schedulers, tmp_path)
        request_id = await journal_merge_request(h, _TID, task_files=_FILES)
        scheduler.get_statuses = (
            AsyncMock(return_value=({}, RuntimeError('store down')))
            if failure == 'error_result'
            else AsyncMock(side_effect=RuntimeError('store down'))
        )

        report = await h._recover_pending_merges()

        assert [r.task_id for r in report['requests']] == [_TID]
        assert held_by_task(scheduler) == {}
        assert event_data(store, 'recovered_merge_hold_incomplete', _TID) == [{
            'request_id': request_id,
            'cause': 'status_unread',
            'restored': [],
            'unheld': list(lock_keys(h, _FILES, _TID)),
            'blockers': [],
            'error': "RuntimeError('store down')",
        }]

    async def test_a_restore_that_raises_is_named_and_does_not_raise(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, store = _scene(schedulers, tmp_path)
        request_id = await journal_merge_request(h, _TID, task_files=_FILES)
        scheduler.restore_hold = MagicMock(side_effect=RuntimeError('lock table down'))

        await h._recover_pending_merges()

        assert held_by_task(scheduler) == {}
        assert event_data(store, 'recovered_merge_hold_incomplete', _TID) == [{
            'request_id': request_id,
            'cause': 'raised',
            'restored': [],
            'unheld': list(lock_keys(h, _FILES, _TID)),
            'blockers': [],
            'error': "RuntimeError('lock table down')",
        }]


def _recording_hold(scheduler: Scheduler, seen: list) -> AsyncMock:
    """An AsyncMock that records the task's hold at the moment it is awaited."""
    return AsyncMock(side_effect=lambda *_a, **_k: seen.append(held_by_task(scheduler).get(_TID)))


@pytest.mark.asyncio
class TestRestoredHoldEndsWithItsRequest:
    async def test_a_landed_request_releases_its_files_after_the_task_is_marked_done(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, store = await _scene_with_real_merge_worker(schedulers, tmp_path)
        assert h._merge_worker is not None
        outbox = h._merge_worker._landed_outbox
        assert outbox is not None
        main_sha = await h.git_ops.get_main_sha()
        record_landing(outbox, _TID, advanced_sha=main_sha)
        scheduler.get_status = AsyncMock(return_value='in-progress')
        scheduler.get_task = AsyncMock(return_value={'metadata': {}})
        held_at_done: list = []
        scheduler.mark_done = _recording_hold(scheduler, held_at_done)
        request = _request()
        await recover_requests(h, request)
        keys = lock_keys(h, _FILES, _TID)

        request.result.set_result(SimpleNamespace(status='done', merge_sha=main_sha, reason=''))
        await drain_background_tasks(h)

        scheduler.mark_done.assert_awaited_once_with(_TID, kind='merged', sha=main_sha)
        assert held_at_done == [keys]
        assert _TID not in held_by_task(scheduler)
        [released] = event_data(store, 'lock_released', _TID)
        assert tuple(sorted(released['modules'])) == keys

    async def test_a_failed_request_releases_its_files_after_blocking_the_task(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, _store = _scene(schedulers, tmp_path)
        h._escalation_queue = EscalationQueue(tmp_path / 'esc')
        scheduler.get_status = AsyncMock(return_value='in-progress')
        held_at_block: list = []
        scheduler.clear_claim_then_set_status = _recording_hold(scheduler, held_at_block)
        request = _request()
        await recover_requests(h, request)

        request.result.set_exception(RuntimeError('verify host lost'))
        await drain_background_tasks(h)

        scheduler.clear_claim_then_set_status.assert_awaited_once_with(_TID, 'blocked')
        assert held_at_block == [lock_keys(h, _FILES, _TID)]
        assert _TID not in held_by_task(scheduler)
        [esc] = h._escalation_queue.get_by_task(_TID, status='pending', level=1)
        assert esc.category == 'merge_error'

    async def test_a_halting_request_releases_its_files_after_owning_the_halt(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, _store = await _scene_with_real_merge_worker(schedulers, tmp_path)
        worker = h._merge_worker
        assert worker is not None
        worker.halt_for_wip('park of the main checkout failed')
        scheduler.get_status = AsyncMock(return_value='in-progress')
        held_at_block: list = []
        scheduler.clear_claim_then_set_status = _recording_hold(scheduler, held_at_block)
        request = _request()
        await recover_requests(h, request)

        request.result.set_result(_STASH_FAILED)
        await drain_background_tasks(h)

        assert h._escalation_queue is not None
        [esc] = h._escalation_queue.get_by_task(_TID, status='pending', level=1)
        assert worker.is_halt_owner(esc.id)
        assert held_at_block == [lock_keys(h, _FILES, _TID)]
        assert _TID not in held_by_task(scheduler)

    @pytest.mark.parametrize(('outcome', 'store_fails'), [
        pytest.param(_SUPERSEDED, False, id='transient'),
        pytest.param(_LANDED_UNRECORDED, False, id='landing_unrecorded'),
        pytest.param(_VERIFY_RED, True, id='routing_raised'),
    ])
    async def test_every_other_outcome_releases_the_files(
        self, schedulers: Schedulers, tmp_path: Path, outcome: SimpleNamespace, store_fails: bool,
    ) -> None:
        h, scheduler, store = _scene(schedulers, tmp_path)
        block_write = _stub_routing_writes(scheduler)
        if store_fails:
            scheduler.get_status = AsyncMock(side_effect=RuntimeError('store down'))
        request = _request()
        await recover_requests(h, request)

        request.result.set_result(outcome)
        await drain_background_tasks(h)

        assert _TID not in held_by_task(scheduler)
        [released] = event_data(store, 'lock_released', _TID)
        assert tuple(sorted(released['modules'])) == lock_keys(h, _FILES, _TID)
        block_write.assert_not_awaited()

    async def test_an_operator_cancel_releases_the_files(self, schedulers: Schedulers, tmp_path: Path) -> None:
        h, scheduler, _store = _scene(schedulers, tmp_path)
        block_write = _stub_routing_writes(scheduler)
        request = _request()
        await recover_requests(h, request)

        request.result.cancel()
        await drain_background_tasks(h)

        assert _TID not in held_by_task(scheduler)
        block_write.assert_not_awaited()

    async def test_a_worker_shutdown_outcome_while_the_harness_drains_keeps_the_hold(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, store = _scene(schedulers, tmp_path)
        _stub_routing_writes(scheduler)
        request = _request()
        await recover_requests(h, request)
        h._draining = True

        request.result.set_result(MERGE_WORKER_SHUTDOWN_OUTCOME)
        await drain_background_tasks(h)

        assert held_by_task(scheduler)[_TID] == lock_keys(h, _FILES, _TID)
        assert event_data(store, 'lock_released', _TID) == []

    async def test_a_worker_shutdown_outcome_mid_run_releases_the_hold(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, _store = _scene(schedulers, tmp_path)
        block_write = _stub_routing_writes(scheduler)
        request = _request()
        await recover_requests(h, request)

        request.result.set_result(MERGE_WORKER_SHUTDOWN_OUTCOME)
        await drain_background_tasks(h)

        assert _TID not in held_by_task(scheduler)
        assert not scheduler.is_actively_held(_TID)
        block_write.assert_not_awaited()

    async def test_a_task_dispatched_since_the_restore_keeps_its_workflows_locks(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, _store = _scene(schedulers, tmp_path, switch=False)
        block_write = _stub_routing_writes(scheduler)
        request = _request()
        await recover_requests(h, request)
        scheduler.get_tasks = AsyncMock(return_value=[make_task(_TID, 'high', _FILES)])
        scheduler.finish_startup()

        assignment = await scheduler.acquire_next()

        assert assignment is not None
        assert assignment.task_id == _TID
        request.result.set_exception(RuntimeError('verify host lost'))
        await drain_background_tasks(h)
        block_write.assert_not_awaited()
        assert _TID in held_by_task(scheduler)

    async def test_a_dispatch_supersedes_the_restored_hold_for_good(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        h, scheduler, _store = _scene(schedulers, tmp_path, switch=False)
        block_write = _stub_routing_writes(scheduler)
        request = _request()
        await recover_requests(h, request)
        scheduler.get_tasks = AsyncMock(return_value=[make_task(_TID, 'high', _FILES)])
        scheduler.finish_startup()
        assignment = await scheduler.acquire_next()
        assert assignment is not None
        assert assignment.task_id == _TID
        scheduler.note_workflow_cancelled(_TID)
        scheduler.release(_TID)
        scheduler.lock_table.install_parks(_TID, ['pin/mod'], PinOrder(1))

        request.result.set_exception(RuntimeError('verify host lost'))
        await drain_background_tasks(h)

        block_write.assert_not_awaited()
        assert _TID in scheduler.get_state_snapshot().pin_reservations


_STAMPED_AT = datetime(2026, 12, 9, 0, 0, tzinfo=UTC)


def _stamp(request_id: str = 'mr-rejoined', files: list[str] = _FILES) -> RejoinStamp:
    return RejoinStamp(
        request_id=request_id,
        outcome_kind=RejoinKind.CONTENT_CONFLICT,
        reason='rebase conflict',
        tip=None,
        stamped_at=_STAMPED_AT.isoformat(),
        files=tuple(files),
    )


def _holds(scene: _Scene) -> RecoveredMergeHolds:
    return RecoveredMergeHolds(
        scene.scheduler, lock_depth=scene.harness.config.lock_depth, event_store=scene.store,
    )


@dataclass(frozen=True)
class _Restorable:
    result: asyncio.Future
    task_id: str = _TID
    request_id: str = 'mr-recovered'
    task_files: list[str] | None = field(default_factory=lambda: list(_FILES))
    held_lock_keys: tuple[str, ...] = ()


async def _restored(scene: _Scene) -> tuple[RecoveredMergeHolds, _Restorable]:
    holds = _holds(scene)
    request = _Restorable(result=asyncio.get_running_loop().create_future())
    await holds.restore([request])
    assert holds.holds(_TID, request.request_id)
    return holds, request


@pytest.mark.asyncio
class TestARejoinStampOwnsTheHold:
    async def test_hand_to_stamp_keeps_the_keys_and_moves_the_owner(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scene = _scene(schedulers, tmp_path)
        holds, request = await _restored(scene)
        stamp = _stamp(request.request_id)

        holds.hand_to_stamp(_TID, request.request_id, stamp)

        assert held_by_task(scene.scheduler)[_TID] == lock_keys(scene.harness, _FILES, _TID)
        assert not holds.holds(_TID, request.request_id)
        assert _restored_kind(scene.scheduler) is RestoredHoldKind.WAITING_FOR_START
        assert holds.stamp_owned(_TID) == stamp
        restored = scene.scheduler.restored_hold(_TID)
        assert restored is not None
        assert restored.waiting_since == datetime.fromisoformat(stamp.stamped_at)
        holds.release(_TID, request.request_id)
        assert held_by_task(scene.scheduler)[_TID] == lock_keys(scene.harness, _FILES, _TID)
        assert event_data(scene.store, 'lock_released', _TID) == []

    @pytest.mark.parametrize('status', ['pending', 'in-progress'])
    async def test_a_stamp_restores_its_files_at_startup(self, schedulers: Schedulers, tmp_path: Path, status: str) -> None:
        scene = _scene(schedulers, tmp_path, status=status)
        holds = _holds(scene)
        stamp = _stamp()

        await holds.restore_from_stamps([(_TID, stamp)])

        assert held_by_task(scene.scheduler)[_TID] == lock_keys(scene.harness, _FILES, _TID)
        [acquired] = event_data(scene.store, 'lock_acquired', _TID)
        assert acquired['reason'] == LockRestoreReason.REJOIN_STAMP == 'rejoin_stamp'
        assert holds.stamp_owned(_TID) == stamp
        assert _restored_kind(scene.scheduler) is RestoredHoldKind.WAITING_FOR_START
        restored = scene.scheduler.restored_hold(_TID)
        assert restored is not None and restored.waiting_since == _STAMPED_AT

    async def test_a_task_its_journalled_request_restored_is_skipped(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scene = _scene(schedulers, tmp_path)
        holds, request = await _restored(scene)

        await holds.restore_from_stamps([(_TID, _stamp())])

        assert len(event_data(scene.store, 'lock_acquired', _TID)) == 1
        assert holds.holds(_TID, request.request_id)
        assert holds.stamp_owned(_TID) is None

    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    async def test_a_task_not_waiting_for_dispatch_restores_nothing(
        self, schedulers: Schedulers, tmp_path: Path, status: str,
    ) -> None:
        scene = _scene(schedulers, tmp_path, status=status)
        holds = _holds(scene)

        await holds.restore_from_stamps([(_TID, _stamp())])

        assert _TID not in held_by_task(scene.scheduler)
        assert holds.stamp_owned(_TID) is None

    async def test_a_contested_key_is_named(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scene = _scene(schedulers, tmp_path)
        [taken] = lock_keys(scene.harness, ['a.py'], '41')
        assert scene.scheduler.lock_table.try_acquire('41', [taken])
        holds = _holds(scene)
        stamp = _stamp()

        await holds.restore_from_stamps([(_TID, stamp)])

        [incomplete] = event_data(scene.store, 'recovered_merge_hold_incomplete', _TID)
        assert incomplete['cause'] == 'contested'
        assert incomplete['request_id'] == stamp.request_id
        assert incomplete['unheld'] == [taken]

    async def test_an_unread_stamp_lookup_is_named_and_restores_nothing(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene = _scene(schedulers, tmp_path)
        holds = _holds(scene)

        await holds.restore_from_stamps(RuntimeError('metadata lookup down'))

        assert held_by_task(scene.scheduler) == {}
        [incomplete] = scene.store.fetch_events_by_type('recovered_merge_hold_incomplete')
        assert incomplete['data']['cause'] == HoldShortfall.STAMPS_UNREAD == 'stamps_unread'
        assert incomplete['data']['error'] == "RuntimeError('metadata lookup down')"


@pytest.mark.asyncio
class TestAStampOwnedHoldIsBounded:
    async def _stamp_owned(self, schedulers: Schedulers, tmp_path: Path) -> tuple[_Scene, RecoveredMergeHolds, RejoinStamp]:
        scene = _scene(schedulers, tmp_path, status='pending')
        holds = _holds(scene)
        stamp = _stamp()
        await holds.restore_from_stamps([(_TID, stamp)])
        return scene, holds, stamp

    async def test_an_undispatched_stamp_older_than_the_wait_is_overdue(self, schedulers: Schedulers, tmp_path: Path) -> None:
        _scene_, holds, stamp = await self._stamp_owned(schedulers, tmp_path)
        now = _STAMPED_AT + timedelta(hours=7)

        [overdue] = holds.overdue_rejoins(now, 6 * 3600)

        assert overdue == OverdueRejoin(task_id=_TID, stamp=stamp, age_secs=7 * 3600)

    async def test_a_younger_stamp_is_not_overdue(self, schedulers: Schedulers, tmp_path: Path) -> None:
        _scene_, holds, _stamp_ = await self._stamp_owned(schedulers, tmp_path)

        assert holds.overdue_rejoins(_STAMPED_AT + timedelta(hours=5), 6 * 3600) == []

    async def test_a_dispatch_ends_the_stamps_ownership(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scene, holds, _stamp_ = await self._stamp_owned(schedulers, tmp_path)
        scene.scheduler.get_tasks = AsyncMock(return_value=[make_task(_TID, 'high', _FILES)])
        scene.scheduler.finish_startup()
        assignment = await scene.scheduler.acquire_next()
        assert assignment is not None and assignment.task_id == _TID

        assert holds.overdue_rejoins(_STAMPED_AT + timedelta(hours=7), 6 * 3600) == []
        assert holds.stamp_owned(_TID) is None
        assert _TID in held_by_task(scene.scheduler)

    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    async def test_a_landed_or_cancelled_task_releases_the_hold(
        self, schedulers: Schedulers, tmp_path: Path, status: str,
    ) -> None:
        scene, holds, _stamp_ = await self._stamp_owned(schedulers, tmp_path)

        holds.release_void({_TID: status})

        assert _TID not in held_by_task(scene.scheduler)
        assert len(event_data(scene.store, 'lock_released', _TID)) == 1
        assert holds.stamp_owned(_TID) is None

    @pytest.mark.parametrize('status', ['pending', 'blocked', 'deferred'])
    async def test_a_task_still_owed_its_rejoin_keeps_the_hold(
        self, schedulers: Schedulers, tmp_path: Path, status: str,
    ) -> None:
        scene, holds, stamp = await self._stamp_owned(schedulers, tmp_path)

        holds.release_void({_TID: status})

        assert held_by_task(scene.scheduler)[_TID] == lock_keys(scene.harness, _FILES, _TID)
        assert holds.stamp_owned(_TID) == stamp


_VOID_READ_DEFECT = 'review:10216:11e41ff19d98'
_STATUS_RULE_DEFECT = 'review:10216:d4944251cf02'
_SETTLED_UNDER_CLAIM_DEFECT = 'followup:13822:58eac11af7772613'


class _ClaimScene(NamedTuple):
    scene: _Scene
    session: AppliedWritesTaskStoreSession
    holds: RecoveredMergeHolds
    wait: RejoinWaitPass


def _claim_scene(
    schedulers: Schedulers, tmp_path: Path, *,
    status: str, others: list[dict] | None = None, switch: bool | None = None,
) -> _ClaimScene:
    """A real Scheduler over a task store holding task _TID as *status*, and *others*, applying its writes.

    *switch* is pinned by :func:`pin_switch`.
    """
    h = merge_lane_harness_factory(tmp_path)()
    h.config.psi_admission = PsiAdmissionConfig(enabled=False)
    pin_switch(h.config, switch)
    store = EventStore(tmp_path / 'runs.db', 'run-test')
    session = AppliedWritesTaskStoreSession(
        [make_task(_TID, 'medium', _FILES, status=status), *(others or [])],
    )
    scheduler = schedulers.own(Scheduler(h.config, event_store=store, mcp_session=session))
    h.scheduler = scheduler
    h.event_store = store
    scene = _Scene(h, scheduler, store)
    holds = _holds(scene)
    wait = RejoinWaitPass(
        holds=holds, tasks=scheduler, escalations=None, event_store=store,
        max_wait_secs=lambda: 6 * 3600, clock=lambda: _STAMPED_AT,
    )
    return _ClaimScene(scene, session, holds, wait)


def _during_the_claims_confirmation(
    claim: _ClaimScene, action: Callable[[], Awaitable[object]],
) -> None:
    """Run *action* once, from the get_task re-read that confirms a claim over _TID's restored hold."""
    ran: list[bool] = []

    async def hook(_arguments: dict) -> None:
        restored = claim.scene.scheduler.restored_hold(_TID)
        if ran or restored is None or restored.under_claim is None:
            return
        ran.append(True)
        await action()

    claim.session.before_reply['get_task'] = hook


async def _refused_claim(claim: _ClaimScene) -> None:
    claim.scene.scheduler.finish_startup()
    assert await claim.scene.scheduler.acquire_next() is None


async def _stamp_owned_claim_scene(schedulers: Schedulers, tmp_path: Path) -> tuple[_ClaimScene, RejoinStamp]:
    claim = _claim_scene(schedulers, tmp_path, status='pending')
    stamp = _stamp()
    await claim.holds.restore_from_stamps([(_TID, stamp)])
    assert claim.holds.stamp_owned(_TID) == stamp
    return claim, stamp


@pytest.mark.asyncio
@pytest.mark.real_dispatch_row_refresh
@pytest.mark.defect(_VOID_READ_DEFECT)
class TestAStampOwnerOutlivesARefusedClaim:
    async def test_a_wait_pass_during_a_refused_claim_keeps_the_owner(self, schedulers: Schedulers, tmp_path: Path) -> None:
        claim, stamp = await _stamp_owned_claim_scene(schedulers, tmp_path)
        _during_the_claims_confirmation(claim, claim.wait.run_pass)
        claim.session.failing = {'get_task'}

        await _refused_claim(claim)

        assert claim.holds.stamp_owned(_TID) == stamp
        assert _restored_kind(claim.scene.scheduler) is RestoredHoldKind.WAITING_FOR_START
        assert _TID not in claim.scene.scheduler.held_task_ids()
        claim.session.failing = set()
        claim.session.set_status(_TID, 'cancelled')
        await claim.wait.run_pass()
        assert _TID not in held_by_task(claim.scene.scheduler)

    async def test_hand_to_stamp_during_a_refused_claim_moves_the_owner(self, schedulers: Schedulers, tmp_path: Path) -> None:
        claim = _claim_scene(schedulers, tmp_path, status='in-progress', switch=False)
        request = _Restorable(result=asyncio.get_running_loop().create_future())
        await claim.holds.restore([request])
        claim.session.set_status(_TID, 'pending')
        stamp = _stamp(request.request_id)

        async def hand_over() -> None:
            claim.holds.hand_to_stamp(_TID, request.request_id, stamp)

        _during_the_claims_confirmation(claim, hand_over)
        claim.session.failing = {'get_task'}

        await _refused_claim(claim)

        assert claim.holds.stamp_owned(_TID) == stamp
        assert _restored_kind(claim.scene.scheduler) is RestoredHoldKind.WAITING_FOR_START
        assert _TID not in claim.scene.scheduler.held_task_ids()
        claim.session.failing = set()
        claim.session.set_status(_TID, 'cancelled')
        await claim.wait.run_pass()
        assert _TID not in held_by_task(claim.scene.scheduler)

    async def test_a_confirmed_start_ends_the_owner_and_releases_nothing(self, schedulers: Schedulers, tmp_path: Path) -> None:
        claim, _stamp_ = await _stamp_owned_claim_scene(schedulers, tmp_path)
        claim.scene.scheduler.finish_startup()
        assignment = await claim.scene.scheduler.acquire_next()
        assert assignment is not None and assignment.task_id == _TID

        await claim.wait.run_pass()

        assert _TID not in claim.holds.stamp_owned_ids()
        assert held_by_task(claim.scene.scheduler)[_TID] == lock_keys(claim.scene.harness, _FILES, _TID)
        assert event_data(claim.scene.store, 'lock_released', _TID) == []

    async def test_a_void_read_during_an_unconfirmed_claim_is_retried_after_the_refusal(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        claim, stamp = await _stamp_owned_claim_scene(schedulers, tmp_path)
        seen: list[tuple[list[str], tuple[str, ...]]] = []

        async def cancel_then_pass() -> None:
            claim.session.set_status(_TID, 'cancelled')
            await claim.wait.run_pass()
            seen.append((claim.holds.stamp_owned_ids(), held_by_task(claim.scene.scheduler)[_TID]))

        _during_the_claims_confirmation(claim, cancel_then_pass)

        await _refused_claim(claim)

        assert seen == [([_TID], lock_keys(claim.scene.harness, _FILES, _TID))]
        assert claim.holds.stamp_owned(_TID) == stamp
        await claim.wait.run_pass()
        assert _TID not in held_by_task(claim.scene.scheduler)
        assert claim.holds.stamp_owned_ids() == []


async def _request_owned_pending_claim_scene(
    schedulers: Schedulers,
    tmp_path: Path, others: list[dict] | None = None, *, switch: bool | None = None,
) -> tuple[_ClaimScene, _Restorable]:
    """A claim scene whose task, pending again, holds the hold its unfinished request restored."""
    claim = _claim_scene(schedulers, tmp_path, status='in-progress', others=others, switch=switch)
    request = _Restorable(result=asyncio.get_running_loop().create_future())
    await claim.holds.restore([request])
    claim.session.set_status(_TID, 'pending')
    return claim, request


@pytest.mark.asyncio
@pytest.mark.real_dispatch_row_refresh
class TestARequestSettledUnderAClaimEndsItsHold:
    @pytest.mark.defect(_SETTLED_UNDER_CLAIM_DEFECT)
    async def test_a_request_blocked_during_its_tasks_confirmation_is_released_after_the_refusal(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        claim = _claim_scene(schedulers, tmp_path, status='in-progress', switch=False)
        h, scheduler, store = claim.scene
        request = _request()
        await recover_requests(h, request)
        claim.session.set_status(_TID, 'pending')

        async def fail_and_settle() -> None:
            request.result.set_exception(RuntimeError('verify host lost'))
            await drain_background_tasks(h)

        _during_the_claims_confirmation(claim, fail_and_settle)

        await _refused_claim(claim)
        assert _TID in scheduler.held_task_ids()
        await h._run_rejoin_wait_pass()

        assert claim.session.row(_TID)['status'] == 'blocked'
        assert _TID not in held_by_task(scheduler)
        assert _TID not in scheduler.held_task_ids()
        assert not scheduler.is_actively_held(_TID)
        assert scheduler.restored_hold(_TID) is None
        [released] = event_data(store, 'lock_released', _TID)
        assert tuple(sorted(released['modules'])) == lock_keys(h, _FILES, _TID)

    @pytest.mark.defect(_SETTLED_UNDER_CLAIM_DEFECT)
    async def test_a_request_ended_during_a_refused_claim_is_released_by_the_next_pass(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        claim, request = await _request_owned_pending_claim_scene(schedulers, tmp_path, switch=False)

        async def end_request() -> None:
            claim.holds.release(_TID, request.request_id)

        _during_the_claims_confirmation(claim, end_request)
        claim.session.failing = {'get_task'}

        await _refused_claim(claim)
        claim.session.failing = set()
        await claim.wait.run_pass()

        assert _TID not in held_by_task(claim.scene.scheduler)
        assert not claim.holds.holds(_TID, request.request_id)
        assert claim.holds.stamp_owned(_TID) is None
        assert len(event_data(claim.scene.store, 'lock_released', _TID)) == 1

    @pytest.mark.defect(_SETTLED_UNDER_CLAIM_DEFECT)
    async def test_a_pass_whose_status_read_fails_still_releases_the_settled_hold(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        other_tid, other_files = '41', ['c.py']
        claim, request = await _request_owned_pending_claim_scene(
            schedulers,
            tmp_path, others=[make_task(other_tid, 'medium', other_files, status='pending')], switch=False,
        )

        async def end_request() -> None:
            claim.holds.release(_TID, request.request_id)

        _during_the_claims_confirmation(claim, end_request)
        claim.session.failing = {'get_task'}
        await _refused_claim(claim)
        claim.session.failing = set()
        other = _stamp('mr-other', other_files)
        await claim.holds.restore_from_stamps([(other_tid, other)])
        reads = claim.session.count('get_statuses')
        claim.session.failing = {'get_statuses'}

        await claim.wait.run_pass()

        assert claim.session.count('get_statuses') == reads + 1
        assert claim.holds.stamp_owned(other_tid) == other
        assert _TID not in held_by_task(claim.scene.scheduler)
        assert len(event_data(claim.scene.store, 'lock_released', _TID)) == 1

    async def test_a_request_ended_during_a_confirmed_claim_leaves_the_workflow_its_locks(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        claim, request = await _request_owned_pending_claim_scene(schedulers, tmp_path, switch=False)

        async def end_request() -> None:
            claim.holds.release(_TID, request.request_id)

        _during_the_claims_confirmation(claim, end_request)
        claim.scene.scheduler.finish_startup()
        assignment = await claim.scene.scheduler.acquire_next()
        assert assignment is not None and assignment.task_id == _TID

        await claim.wait.run_pass()

        assert held_by_task(claim.scene.scheduler)[_TID] == lock_keys(claim.scene.harness, _FILES, _TID)
        assert event_data(claim.scene.store, 'lock_released', _TID) == []
        assert not claim.holds.holds(_TID, request.request_id)


@pytest.mark.asyncio
@pytest.mark.defect(_STATUS_RULE_DEFECT)
@pytest.mark.parametrize(('status', 'kept'), [
    pytest.param('blocked', True, id='blocked'),
    pytest.param('deferred', True, id='deferred'),
    pytest.param('done', False, id='done'),
    pytest.param('cancelled', False, id='cancelled'),
])
class TestOneStatusRuleForAStampOwnedHold:
    async def test_in_process(self, schedulers: Schedulers, tmp_path: Path, status: str, kept: bool) -> None:
        scene = _scene(schedulers, tmp_path, status='pending')
        holds = _holds(scene)
        await holds.restore_from_stamps([(_TID, _stamp())])

        holds.release_void({_TID: status})

        assert (_TID in held_by_task(scene.scheduler)) is kept
        assert (holds.stamp_owned(_TID) is not None) is kept

    async def test_across_a_restart(self, schedulers: Schedulers, tmp_path: Path, status: str, kept: bool) -> None:
        scene = _scene(schedulers, tmp_path, status=status)
        holds = _holds(scene)

        await holds.restore_from_stamps([(_TID, _stamp())])

        assert (_TID in held_by_task(scene.scheduler)) is kept
        assert (holds.stamp_owned(_TID) is not None) is kept


_ROW35_FILES = ['shared.py']


@pytest.mark.asyncio
class TestRow35TwoRecoveredHoldersOfOneKey:
    """Row 35 and the restore half of row 38 (plans/start-on-queued-work-prd.md 5.8).

    A restored hold is an attempt created before its keys are counted, so a
    recovered request is a SEALED requester: with the switch on, a sealed
    first holder of a one-holder key does not refuse the second; with it off,
    the count reads every holder as a writer and the second is refused as
    before (invariant 12).
    """

    async def _recover_two(self, schedulers: Schedulers, tmp_path: Path, *, switch: bool) -> _Scene:
        scene = _scene(schedulers, tmp_path, switch=switch)
        for tid in ('40', '41'):
            await journal_merge_request(scene.harness, tid, task_files=list(_ROW35_FILES))
        await scene.harness._recover_pending_merges()
        return scene

    async def test_both_sealed_holders_keep_the_key_with_the_switch_on(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene = await self._recover_two(schedulers, tmp_path, switch=True)
        scheduler = scene.scheduler
        [key] = lock_keys(scene.harness, _ROW35_FILES, _TID)

        for tid in ('40', '41'):
            assert key in scheduler.lock_table.held_modules(tid)
            attempt = scheduler.attempts.current(tid)
            assert attempt is not None
            assert scheduler.attempts.state(attempt) is AttemptState.SEALED
        assert scene.store.fetch_events_by_type('recovered_merge_hold_incomplete') == []

        keys = list(lock_keys(scene.harness, _ROW35_FILES, 'P'))
        assert not scheduler.lock_table.admits('P', keys)
        assert scheduler.lock_table.blockers('P', keys) == [
            Blocker(key, '40', BlockerKind.SEALED),
            Blocker(key, '41', BlockerKind.SEALED),
        ]

    async def test_the_second_restore_is_refused_with_the_switch_off(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene = await self._recover_two(schedulers, tmp_path, switch=False)
        scheduler = scene.scheduler
        [key] = lock_keys(scene.harness, _ROW35_FILES, _TID)

        holders = [tid for tid in ('40', '41') if key in scheduler.lock_table.held_modules(tid)]
        [first] = holders
        [other] = [tid for tid in ('40', '41') if tid != first]
        [incomplete] = scene.store.fetch_events_by_type('recovered_merge_hold_incomplete')
        assert incomplete['task_id'] == other
        assert incomplete['data']['cause'] == HoldShortfall.CONTESTED
        assert scheduler.attempts.current(other) is None


def _working(scheduler: Scheduler, tid: str = _TID):
    """*tid*'s live attempt, asserted WORKING."""
    attempt = scheduler.attempts.current(tid)
    assert attempt is not None
    assert scheduler.attempts.state(attempt) is AttemptState.WORKING
    return attempt


@pytest.mark.asyncio
class TestAStampOwnedHoldIsAWorkingAttempt:
    """The 10216 seam (plans/start-on-queued-work-prd.md 5.8): a stamp-owned hold is a WORKING attempt.

    The task is owed a start, not a merge: its rejoin stamp keeps its keys, so
    the count reads it as a writer, whatever the switch says.
    """

    @pytest.mark.parametrize('closed_first', [True, False], ids=['closed-then-handed', 'handed-then-closed'])
    async def test_hand_to_stamp_makes_the_hold_a_working_attempt(
        self, schedulers: Schedulers, tmp_path: Path, closed_first: bool,
    ) -> None:
        scene = _scene(schedulers, tmp_path)
        holds, request = await _restored(scene)
        recovered = scene.scheduler.attempts.current(_TID)
        assert recovered is not None
        assert scene.scheduler.attempts.state(recovered) is AttemptState.SEALED

        if closed_first:
            scene.scheduler.merge_request_closed(_TID)
        holds.hand_to_stamp(_TID, request.request_id, _stamp(request.request_id))
        if not closed_first:
            scene.scheduler.merge_request_closed(_TID)

        stamp_attempt = _working(scene.scheduler)
        assert stamp_attempt != recovered
        assert scene.scheduler.attempts.state(recovered) is AttemptState.ENDED

    async def test_a_stamp_restored_at_startup_is_a_working_attempt(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene = _scene(schedulers, tmp_path, status='pending')

        await _holds(scene).restore_from_stamps([(_TID, _stamp())])

        _working(scene.scheduler)

    @pytest.mark.real_dispatch_row_refresh
    async def test_a_refused_claim_leaves_the_stamp_hold_a_working_attempt(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        claim, stamp = await _stamp_owned_claim_scene(schedulers, tmp_path)
        claim.session.failing = {'get_task'}

        await _refused_claim(claim)

        assert claim.holds.stamp_owned(_TID) == stamp
        assert _restored_kind(claim.scene.scheduler) is RestoredHoldKind.WAITING_FOR_START
        _working(claim.scene.scheduler)

    @pytest.mark.real_dispatch_row_refresh
    async def test_a_confirmed_start_ends_the_stamps_attempt_for_a_claim(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        claim, _stamp_ = await _stamp_owned_claim_scene(schedulers, tmp_path)
        stamp_attempt = _working(claim.scene.scheduler)
        claim.scene.scheduler.finish_startup()

        assignment = await claim.scene.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == _TID
        claimed = _working(claim.scene.scheduler)
        assert claimed != stamp_attempt
        assert claim.scene.scheduler.attempts.state(stamp_attempt) is AttemptState.ENDED

    @pytest.mark.parametrize('switch', [True, False], ids=['switch-on', 'switch-off'])
    async def test_the_stamp_holder_is_a_writer_to_another_requester(
        self, schedulers: Schedulers, tmp_path: Path, switch: bool,
    ) -> None:
        scene = _scene(schedulers, tmp_path, status='pending', switch=switch)
        await _holds(scene).restore_from_stamps([(_TID, _stamp(files=list(_ROW35_FILES)))])
        [key] = lock_keys(scene.harness, _ROW35_FILES, _TID)

        keys = list(lock_keys(scene.harness, _ROW35_FILES, 'P'))
        assert scene.scheduler.lock_table.blockers('P', keys) == [Blocker(key, _TID, BlockerKind.HELD)]


# ---------------------------------------------------------------------------
# task 10214 — a merge submitted for a task no workflow holds takes the free
# keys at submit, as a sealed hand-carry attempt counted by the one count
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Submitted:
    """A merge request submitted through the MCP tool, its outcome unset."""

    request_id: str
    result: asyncio.Future
    task_id: str = _TID
    route: str = 'mcp'


def _submitted(request_id: str = 'mr-submitted') -> _Submitted:
    return _Submitted(request_id, asyncio.get_running_loop().create_future())


async def _submit_scene(
    schedulers: Schedulers, tmp_path: Path, *, switch: bool | None = None,
) -> tuple[_Scene, RecoveredMergeHolds]:
    """The scene after step 1c0a recovered nothing; a holds registry over its scheduler."""
    scene = _scene(schedulers, tmp_path, switch=switch)
    await recover_requests(scene.harness)
    return scene, _holds(scene)


async def _dispatch(scene: _Scene, tid: str, files: list[str]) -> None:
    """Dispatch task *tid* declaring *files*, as a running workflow holds them."""
    scene.scheduler.get_tasks = AsyncMock(return_value=[make_task(tid, 'high', files)])
    scene.scheduler.finish_startup()
    assert await dispatch_all(scene.scheduler) == [tid]


@pytest.mark.asyncio
class TestASubmittedMergeTakesItsFreeKeys:
    async def test_free_keys_are_taken_as_the_submitted_request_s_hold(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene, holds = await _submit_scene(schedulers, tmp_path)
        request = _submitted()

        acquisition = holds.take_for_merge(request, holds.keys_for(_TID, _FILES))

        keys = lock_keys(scene.harness, _FILES, _TID)
        assert tuple(sorted(acquisition.acquired)) == keys
        assert acquisition.contested == ()
        assert held_by_task(scene.scheduler)[_TID] == keys
        [acquired] = event_data(scene.store, 'lock_acquired', _TID)
        assert acquired['reason'] == LockRestoreReason.SUBMITTED_MERGE == 'submitted_merge'
        assert _restored_kind(scene.scheduler) is RestoredHoldKind.SUBMITTED_REQUEST
        assert holds.holds(_TID, request.request_id)

    async def test_the_hold_is_a_sealed_hand_carry_attempt_with_the_switch_on(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene, holds = await _submit_scene(schedulers, tmp_path, switch=True)

        holds.take_for_merge(_submitted(), holds.keys_for(_TID, _FILES))

        attempt = scene.scheduler.attempts.current(_TID)
        assert attempt is not None
        assert scene.scheduler.attempts.state(attempt) is AttemptState.SEALED

    async def test_a_key_a_running_writer_holds_is_named_and_the_rest_taken(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene, holds = await _submit_scene(schedulers, tmp_path)
        await _dispatch(scene, '60', ['a.py'])
        [a_key] = lock_keys(scene.harness, ['a.py'], _TID)
        [b_key] = lock_keys(scene.harness, ['b.py'], _TID)

        acquisition = holds.take_for_merge(_submitted(), holds.keys_for(_TID, _FILES))

        assert list(acquisition.contested) == [Blocker(a_key, '60', BlockerKind.HELD)]
        assert held_by_task(scene.scheduler)[_TID] == (b_key,)
        assert scene.store.fetch_events_by_type('recovered_merge_hold_incomplete') == []

    @pytest.mark.parametrize('switch', [True, False], ids=['switch-on', 'switch-off'])
    async def test_a_key_only_another_recovered_request_holds_is_shared_with_the_switch_on(
        self, schedulers: Schedulers, tmp_path: Path, switch: bool,
    ) -> None:
        scene = _scene(schedulers, tmp_path, switch=switch)
        holds = _holds(scene)
        await holds.restore([_Restorable(
            asyncio.get_running_loop().create_future(), task_id='41',
            request_id='mr-41', task_files=list(_ROW35_FILES),
        )])
        [key] = lock_keys(scene.harness, _ROW35_FILES, _TID)
        assert key in scene.scheduler.lock_table.held_modules('41')

        acquisition = holds.take_for_merge(_submitted(), holds.keys_for(_TID, _ROW35_FILES))

        assert (key in scene.scheduler.lock_table.held_modules(_TID)) is switch
        assert [blocker.owner for blocker in acquisition.contested] == ([] if switch else ['41'])


@pytest.mark.asyncio
class TestASubmittedHoldIsNoWorkflow:
    """``Scheduler.is_workflow_held`` on a real Scheduler: the carrier closer's question."""

    async def test_a_submitted_hold_is_live_but_held_by_no_workflow(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene, holds = await _submit_scene(schedulers, tmp_path)

        holds.take_for_merge(_submitted(), holds.keys_for(_TID, _FILES))

        assert _TID in held_by_task(scene.scheduler)
        assert scene.scheduler.is_actively_held(_TID)
        assert not scene.scheduler.is_workflow_held(_TID)

    async def test_a_dispatch_over_the_hold_is_a_workflow(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene, holds = await _submit_scene(schedulers, tmp_path, switch=False)
        holds.take_for_merge(_submitted(), holds.keys_for(_TID, _FILES))

        await _dispatch(scene, _TID, _FILES)

        assert scene.scheduler.is_actively_held(_TID)
        assert scene.scheduler.is_workflow_held(_TID)


@pytest.mark.asyncio
class TestMayTakeForMerge:
    async def test_a_task_holding_nothing(self, schedulers: Schedulers, tmp_path: Path) -> None:
        _scene_, holds = await _submit_scene(schedulers, tmp_path)

        assert holds.may_take_for_merge(_TID)

    async def test_a_task_whose_locks_are_a_submitted_hold(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        _scene_, holds = await _submit_scene(schedulers, tmp_path)
        holds.take_for_merge(_submitted(), holds.keys_for(_TID, _FILES))

        assert holds.may_take_for_merge(_TID)

    async def test_a_task_whose_locks_are_a_recovered_hold(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene = _scene(schedulers, tmp_path)
        holds, _request = await _restored(scene)
        assert _TID in held_by_task(scene.scheduler)

        assert holds.may_take_for_merge(_TID)

    async def test_not_a_dispatched_task(self, schedulers: Schedulers, tmp_path: Path) -> None:
        scene, holds = await _submit_scene(schedulers, tmp_path)
        await _dispatch(scene, _TID, _FILES)

        assert not holds.may_take_for_merge(_TID)

    async def test_not_a_task_whose_hold_a_stamp_owns(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        _scene_, holds = await _submit_scene(schedulers, tmp_path)
        request = _submitted()
        holds.take_for_merge(request, holds.keys_for(_TID, _FILES))

        holds.hand_to_stamp(_TID, request.request_id, _stamp(request.request_id))

        assert not holds.may_take_for_merge(_TID)


@pytest.mark.asyncio
class TestASubmittedHoldEndsWithItsRequest:
    async def test_a_later_request_inherits_the_hold(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene, holds = await _submit_scene(schedulers, tmp_path)
        first, second = _submitted('mr-first'), _submitted('mr-second')
        holds.take_for_merge(first, holds.keys_for(_TID, _FILES))

        holds.take_for_merge(second, holds.keys_for(_TID, _FILES))

        assert holds.holds(_TID, second.request_id)
        assert not holds.holds(_TID, first.request_id)
        holds.release(_TID, first.request_id)
        assert held_by_task(scene.scheduler)[_TID] == lock_keys(scene.harness, _FILES, _TID)
        assert event_data(scene.store, 'lock_released', _TID) == []
        holds.release(_TID, second.request_id)
        assert _TID not in held_by_task(scene.scheduler)

    async def test_hand_to_stamp_makes_the_hold_wait_for_a_start(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene, holds = await _submit_scene(schedulers, tmp_path)
        request = _submitted()
        holds.take_for_merge(request, holds.keys_for(_TID, _FILES))
        stamp = _stamp(request.request_id)

        holds.hand_to_stamp(_TID, request.request_id, stamp)

        assert _restored_kind(scene.scheduler) is RestoredHoldKind.WAITING_FOR_START
        assert holds.stamp_owned(_TID) == stamp
        assert held_by_task(scene.scheduler)[_TID] == lock_keys(scene.harness, _FILES, _TID)

    async def test_release_ends_the_hold_and_its_attempt(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        scene, holds = await _submit_scene(schedulers, tmp_path, switch=True)
        request = _submitted()
        holds.take_for_merge(request, holds.keys_for(_TID, _FILES))
        attempt = scene.scheduler.attempts.current(_TID)
        assert attempt is not None

        holds.release(_TID, request.request_id)

        assert _TID not in held_by_task(scene.scheduler)
        assert scene.scheduler.restored_hold(_TID) is None
        assert scene.scheduler.attempts.state(attempt) is AttemptState.ENDED
