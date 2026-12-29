"""RecoveredMergeOwner settles the outcome of a journal-recovered merge request (task 7277).

Public seams only (``adopt``, ``settle``): this file imports lane types, so the
merge-lane ratchet counts every private read and lane patch target in it.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, get_args, get_type_hints
from unittest.mock import AsyncMock, MagicMock

import pytest
from escalation.models import Escalation, ResolutionEvent
from escalation.queue import EscalationQueue
from shared.branch_names import QueuedBranch
from shared.merge_rejoin_record import RecordedVerifyFailure, RejoinKind, RejoinStamp

from orchestrator.event_store import EventType
from orchestrator.merge_halt_escalation import (
    MERGE_HALT_CATEGORY_BY_STATUS,
    submit_halt_owning_escalation,
)
from orchestrator.merge_lane import (
    MERGE_WORKER_SHUTDOWN_REASON,
    InFlightMergeRegistry,
    MergeBlockCategory,
    MergeOutcome,
    WaiterRecord,
)
from orchestrator.merge_lane.disposition import MergeFailureDisposition
from orchestrator.merge_lane.landed_disposition import LandedDisposition
from orchestrator.merge_rejoin import RejoinStampUnwritten, RejoinStep, RejoinWrite
from orchestrator.recovered_merge_owner import (
    REJOIN_ON,
    RecoveredMergeOwner,
    Settled,
    rejoin_kind,
)
from orchestrator.stranded_verified_green import DURABLE_MERGE_FAILURE_STATUSES

_TID = '40'
_REQUEST_ID = 'mr-recovered'
_VERIFY_RED = MergeOutcome(
    status='blocked',
    reason='post-merge verify red: test_x',
    block_category=MergeBlockCategory.POST_MERGE_VERIFY,
)
_SHUTDOWN = MergeOutcome(status='blocked', reason=MERGE_WORKER_SHUTDOWN_REASON)
_SCREEN_RED = MergeOutcome(
    status='blocked',
    reason='merge screen red: lint',
    block_category=MergeBlockCategory.MERGE_SCREEN,
)


class StoreDown(Exception):
    pass


class FakeTaskStore:
    def __init__(
        self, status: str | None = 'in-progress', *, held: bool = False,
        reads_fail: bool = False, writes_fail: bool = False,
    ) -> None:
        self.status = status
        self.held = held
        self.reads_fail = reads_fail
        self.writes_fail = writes_fail
        self.writes: list[tuple[str, str]] = []
        self.rejoin_answer: RejoinWrite | Exception = RejoinWrite.PENDED
        self.stamps: list[tuple[str, RejoinStamp]] = []

    async def stamp_rejoin_then_pend(self, tid: str, stamp: RejoinStamp) -> RejoinWrite:
        self.stamps.append((tid, stamp))
        if isinstance(self.rejoin_answer, Exception):
            raise self.rejoin_answer
        if self.rejoin_answer is RejoinWrite.PENDED:
            self.status = 'pending'
        return self.rejoin_answer

    def is_actively_held(self, tid: str) -> bool:
        return self.held

    async def get_status(self, tid: str) -> str | None:
        if self.reads_fail:
            raise StoreDown('status read failed')
        return self.status

    async def clear_claim_then_set_status(self, tid: str, status: str) -> None:
        if self.writes_fail:
            raise StoreDown('status write failed')
        self.writes.append((tid, status))
        self.status = status


class FakeMergeHalt:
    def __init__(
        self, *, is_wip_halted: bool = True, halt_owner_esc_id: str | None = None,
    ) -> None:
        self.is_wip_halted = is_wip_halted
        self.halt_owner_esc_id = halt_owner_esc_id
        self.owners: list[str] = []
        self.unhalt_reasons: list[str | None] = []

    def set_halt_owner(self, esc_id: str) -> None:
        assert self.is_wip_halted
        assert self.halt_owner_esc_id is None
        self.halt_owner_esc_id = esc_id
        self.owners.append(esc_id)

    def is_halt_owner(self, esc_id: str) -> bool:
        return self.halt_owner_esc_id == esc_id

    def unhalt_wip(self, reason: str | None = None) -> None:
        self.is_wip_halted = False
        self.unhalt_reasons.append(reason)

    def unhalt_all_lanes(self, reason: str | None = None) -> None:
        self.is_wip_halted = False
        self.halt_owner_esc_id = None

    def halt_for_wip(self, reason: str) -> None:
        self.is_wip_halted = True
        self.halt_owner_esc_id = None


def _unhalt_when_its_owner_resolves(halt: FakeMergeHalt) -> Callable[[ResolutionEvent], None]:
    """The halt rule of ``harness.py::Harness._on_escalation_resolved``."""
    def on_resolved(event: ResolutionEvent) -> None:
        esc = event.record
        if esc.status != 'pending' and halt.is_halt_owner(esc.id):
            halt.unhalt_wip()
    return on_resolved


@dataclass(frozen=True)
class Request:
    result: asyncio.Future
    task_id: str = _TID
    request_id: str = _REQUEST_ID
    branch: QueuedBranch = QueuedBranch.parse(_TID, 'task/')
    task_files: list[str] | None = field(default_factory=lambda: ['orchestrator/a.py', 'docs/b.md'])
    snapshot_tip: str | None = None
    route: str = 'restart-recovery'


@dataclass
class FakeHolds:
    """The restored-hold surface the owner calls; ``owned`` maps a task to its restoring request."""

    owned: dict[str, str] = field(default_factory=lambda: {_TID: _REQUEST_ID})
    released: list[tuple[str, str]] = field(default_factory=list)
    handed: list[tuple[str, str, RejoinStamp]] = field(default_factory=list)

    def holds(self, task_id: str, request_id: str) -> bool:
        return self.owned.get(task_id) == request_id

    def release(self, task_id: str, request_id: str) -> None:
        self.released.append((task_id, request_id))

    def hand_to_stamp(self, task_id: str, request_id: str, stamp: RejoinStamp) -> None:
        self.handed.append((task_id, request_id, stamp))


@dataclass
class ScheduleCollector:
    scheduled: list[tuple[Coroutine[Any, Any, Settled], str]] = field(default_factory=list)

    def __call__(self, coro: Coroutine[Any, Any, Settled], *, label: str) -> None:
        self.scheduled.append((coro, label))


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def reconcile_landing() -> AsyncMock:
    return AsyncMock(return_value=LandedDisposition.MARKED_DONE)


def _owner(
    store: FakeTaskStore, queue: EscalationQueue, reconcile_landing: AsyncMock,
    event_store: MagicMock | None = None, *, merge_halt: FakeMergeHalt | None = None,
    in_flight: InFlightMergeRegistry | None = None, holds: FakeHolds | None = None,
    branch_tip: Callable[[Any], Awaitable[str | None]] | None = None,
) -> RecoveredMergeOwner:
    return RecoveredMergeOwner(
        tasks=store, escalations=queue, reconcile_landing=reconcile_landing,
        merge_halt=merge_halt,
        in_flight=in_flight if in_flight is not None else InFlightMergeRegistry(),
        event_store=event_store,
        holds=holds,
        branch_tip=branch_tip,
    )


def _request() -> Request:
    return Request(result=asyncio.get_running_loop().create_future())


def _open_l1s(queue: EscalationQueue) -> list:
    return queue.get_by_task(_TID, status='pending', level=1)


@pytest.mark.asyncio
class TestDurableFailureBlocksAndEscalates:
    async def test_in_progress_task_is_blocked_with_one_l1(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')

        settled = await _owner(store, queue, reconcile_landing).settle(_request(), _SCREEN_RED)

        assert settled == Settled.BLOCKED
        assert store.writes == [(_TID, 'blocked')]
        [esc] = _open_l1s(queue)
        assert esc.category == 'merge_screen'
        assert esc.agent_role == 'harness-recovered-merge-owner'
        assert esc.severity == 'blocking'
        assert _REQUEST_ID in esc.summary
        assert 'merge screen red: lint' in esc.summary + esc.detail
        reconcile_landing.assert_not_awaited()

    async def test_task_a_sweep_already_re_pended_is_blocked_with_one_l1(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('pending')

        settled = await _owner(store, queue, reconcile_landing).settle(_request(), _SCREEN_RED)

        assert settled == Settled.BLOCKED
        assert store.writes == [(_TID, 'blocked')]
        assert len(_open_l1s(queue)) == 1

    async def test_a_second_settle_files_no_second_l1(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        owner = _owner(store, queue, reconcile_landing)

        await owner.settle(_request(), _SCREEN_RED)
        store.status = 'in-progress'
        await owner.settle(_request(), _SCREEN_RED)

        assert len(_open_l1s(queue)) == 1

    async def test_filing_emits_escalation_created(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        event_store = MagicMock()

        await _owner(FakeTaskStore(), queue, reconcile_landing, event_store).settle(
            _request(), _SCREEN_RED,
        )

        [esc] = _open_l1s(queue)
        event_store.emit.assert_called_once()
        assert event_store.emit.call_args.args == (EventType.escalation_created,)
        assert event_store.emit.call_args.kwargs['task_id'] == _TID
        assert event_store.emit.call_args.kwargs['data']['escalation_id'] == esc.id

    async def test_a_task_a_workflow_holds_is_left_alone(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress', held=True)

        settled = await _owner(store, queue, reconcile_landing).settle(_request(), _SCREEN_RED)

        assert settled == Settled.WORKFLOW_HELD
        assert store.writes == []
        assert _open_l1s(queue) == []

    @pytest.mark.parametrize('status', ['done', 'blocked', 'cancelled'])
    async def test_a_task_another_owner_moved_is_left_alone(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock, status: str,
    ) -> None:
        store = FakeTaskStore(status)

        settled = await _owner(store, queue, reconcile_landing).settle(_request(), _SCREEN_RED)

        assert settled == Settled.STATUS_MOVED
        assert store.writes == []
        assert _open_l1s(queue) == []

    async def test_a_block_that_never_reaches_the_store_is_still_escalated_as_unwritten(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress', writes_fail=True)

        settled = await _owner(store, queue, reconcile_landing).settle(_request(), _SCREEN_RED)

        assert settled == Settled.BLOCK_UNWRITTEN
        [esc] = _open_l1s(queue)
        assert 'did not reach the store' in esc.detail
        assert '-> blocked' not in esc.detail

    async def test_a_failing_status_read_settles_as_raised_with_nothing_filed(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore(reads_fail=True)

        settled = await _owner(store, queue, reconcile_landing).settle(_request(), _SCREEN_RED)

        assert settled == Settled.RAISED
        assert _open_l1s(queue) == []


# What a recovered landed merge settles as, for every disposition of
# merge_lane/worker.py::reconcile_landed_row: LANDED when the task is left done
# or resting in a status its steward owns, LANDING_NOT_DONE otherwise.
_SETTLED_BY_DISPOSITION: dict[LandedDisposition, Settled] = {
    LandedDisposition.MARKED_DONE: Settled.LANDED,
    LandedDisposition.ALREADY_DONE_PRUNED: Settled.LANDED,
    LandedDisposition.SKIPPED_PARKED: Settled.LANDED,
    LandedDisposition.SKIPPED: Settled.LANDING_NOT_DONE,
    LandedDisposition.STALE_CONFLICT: Settled.LANDING_NOT_DONE,
    LandedDisposition.DELIVERED_CHECKS_WITHHELD: Settled.LANDING_NOT_DONE,
    LandedDisposition.PRUNED_NOT_LANDED: Settled.LANDING_NOT_DONE,
    LandedDisposition.PRUNED_STALE_EVIDENCE: Settled.LANDING_NOT_DONE,
}


def test_every_disposition_has_an_expected_settled_outcome() -> None:
    """A new disposition must be given its expected settled outcome above."""
    assert set(_SETTLED_BY_DISPOSITION) == set(LandedDisposition)


@pytest.mark.asyncio
class TestLandingDrivesTheLandedOutboxDoneWrite:
    @pytest.mark.parametrize('outcome', [
        MergeOutcome(status='done', merge_sha='a' * 40),
        MergeOutcome(status='already_merged', merge_sha='a' * 40),
    ], ids=lambda outcome: outcome.status)
    async def test_landing_calls_reconcile_landing(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock, outcome: MergeOutcome,
    ) -> None:
        store = FakeTaskStore('in-progress')

        settled = await _owner(store, queue, reconcile_landing).settle(_request(), outcome)

        assert settled == Settled.LANDED
        reconcile_landing.assert_awaited_once_with(_TID)
        assert store.writes == []
        assert _open_l1s(queue) == []

    async def test_landing_with_no_outbox_row_is_reported_unrecorded(
        self, queue: EscalationQueue,
    ) -> None:
        store = FakeTaskStore('in-progress')
        no_row = AsyncMock(return_value=None)

        settled = await _owner(store, queue, no_row).settle(
            _request(), MergeOutcome(status='already_merged'),
        )

        assert settled == Settled.LANDING_UNRECORDED
        assert store.writes == []

    @pytest.mark.parametrize(
        'disposition,settled', list(_SETTLED_BY_DISPOSITION.items()), ids=str,
    )
    async def test_only_a_done_write_or_a_resting_task_settles_as_landed(
        self, queue: EscalationQueue, disposition: LandedDisposition, settled: Settled,
    ) -> None:
        owner = _owner(FakeTaskStore('in-progress'), queue, AsyncMock(return_value=disposition))

        assert await owner.settle(_request(), MergeOutcome(status='done')) == settled
        assert _open_l1s(queue) == []


@pytest.mark.asyncio
class TestTransientOutcomeIsLeftToTheSweep:
    @pytest.mark.parametrize('outcome', [
        MergeOutcome(status='superseded'),
    ], ids=lambda outcome: outcome.status)
    async def test_nothing_happens(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock, outcome: MergeOutcome,
    ) -> None:
        store = FakeTaskStore('in-progress')

        settled = await _owner(store, queue, reconcile_landing).settle(_request(), outcome)

        assert settled == Settled.TRANSIENT
        reconcile_landing.assert_not_awaited()
        assert store.writes == []
        assert _open_l1s(queue) == []


_HALT_OUTCOMES = {
    'wip_halted': MergeOutcome(status='wip_halted', overlap_files=['x.py']),
    'done_wip_recovery': MergeOutcome(
        status='done_wip_recovery', recovery_branch='wip/r', merge_sha='a' * 40,
    ),
    'wip_recovery_no_advance': MergeOutcome(
        status='wip_recovery_no_advance', recovery_branch='wip/r',
    ),
    'unmerged_state': MergeOutcome(status='unmerged_state'),
    'stash_failed': MergeOutcome(status='stash_failed', dirty_files=['README.md']),
}
_STASH_FAILED = _HALT_OUTCOMES['stash_failed']


def _open_l1s_in(queue: EscalationQueue, category: str) -> list:
    return [esc for esc in _open_l1s(queue) if esc.category == category]


_WORKFLOW_ROLE = 'orchestrator'


async def _workflow_attached_to(
    registry: InFlightMergeRegistry, queue: EscalationQueue, halt: FakeMergeHalt,
) -> None:
    """A workflow peer-attached to the in-flight request, awaiting it as
    ``workflow.py::TaskWorkflow._await_cancellable`` does, then filing its halt
    record as its wip handler does."""
    waiter: asyncio.Future[MergeOutcome] = asyncio.get_running_loop().create_future()
    assert registry.attach(_TID, WaiterRecord(request_id='mr-workflow', future=waiter, source='workflow'))
    cancel_task = asyncio.create_task(asyncio.Event().wait())
    try:
        await asyncio.wait({waiter, cancel_task}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        cancel_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await cancel_task
    outcome = waiter.result()
    submit_halt_owning_escalation(queue, halt, Escalation(
        id=queue.make_id(_TID), task_id=_TID, agent_role=_WORKFLOW_ROLE,
        severity='blocking', category=MERGE_HALT_CATEGORY_BY_STATUS[outcome.status],
        summary=f'merge {outcome.status}', detail='', level=1,
    ))


def _adopt_as_recovered(
    owner: RecoveredMergeOwner, registry: InFlightMergeRegistry, request: Request,
) -> list[asyncio.Task[Settled]]:
    """Acquire *request*'s slot as journal recovery does, then adopt it; its settles, once scheduled."""
    registry.acquire(_TID, _TID, request.result, request_id=_REQUEST_ID, source='recovery')
    settles: list[asyncio.Task[Settled]] = []
    owner.adopt(
        [request], schedule=lambda coro, *, label: settles.append(asyncio.create_task(coro)),
    )
    return settles


async def _finalize(
    request: Request, outcome: MergeOutcome, settles: list[asyncio.Task[Settled]],
) -> Settled:
    request.result.set_result(outcome)
    await asyncio.sleep(0)
    [settle] = settles
    return await settle


async def _settle_adopted(
    owner: RecoveredMergeOwner, registry: InFlightMergeRegistry, request: Request,
    outcome: MergeOutcome,
) -> Settled:
    return await _finalize(request, outcome, _adopt_as_recovered(owner, registry, request))


@pytest.mark.asyncio
class TestHaltOutcomeOwnsTheMergeHalt:
    @pytest.mark.parametrize('status', sorted(_HALT_OUTCOMES))
    async def test_halt_outcome_files_the_halt_owning_l1(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock, status: str,
    ) -> None:
        store = FakeTaskStore('in-progress')
        halt = FakeMergeHalt()

        settled = await _owner(store, queue, reconcile_landing, merge_halt=halt).settle(
            _request(), _HALT_OUTCOMES[status],
        )

        assert settled == Settled.HALTED
        [esc] = _open_l1s(queue)
        assert esc.category == MERGE_HALT_CATEGORY_BY_STATUS[status]
        assert esc.suggested_action == 'manual_intervention'
        assert _REQUEST_ID in esc.detail
        assert halt.owners == [esc.id]
        if status == 'done_wip_recovery':
            reconcile_landing.assert_awaited_once_with(_TID)
            assert (_TID, 'blocked') not in store.writes
        else:
            assert store.writes == [(_TID, 'blocked')]
            reconcile_landing.assert_not_awaited()

    async def test_an_already_owned_halt_gets_a_non_owning_record(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        halt = FakeMergeHalt(halt_owner_esc_id='esc-other')

        await _owner(store, queue, reconcile_landing, merge_halt=halt).settle(
            _request(), _STASH_FAILED,
        )

        assert _open_l1s_in(queue, 'stash_failed') == []
        [esc] = _open_l1s(queue)
        assert esc.category == 'task_failure'
        assert 'esc-other' in esc.detail
        assert halt.owners == []
        assert store.writes == [(_TID, 'blocked')]

    @pytest.mark.parametrize('halt', [None, FakeMergeHalt(is_wip_halted=False)],
                             ids=['no_merge_worker', 'force_unhalted'])
    async def test_no_ownable_halt_files_no_halt_category_record(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
        halt: FakeMergeHalt | None,
    ) -> None:
        store = FakeTaskStore('in-progress')

        await _owner(store, queue, reconcile_landing, merge_halt=halt).settle(
            _request(), _STASH_FAILED,
        )

        assert _open_l1s_in(queue, 'stash_failed') == []
        [esc] = _open_l1s(queue)
        assert esc.category == 'task_failure'
        assert store.writes == [(_TID, 'blocked')]

    async def test_a_moved_task_status_still_files_the_halt_owner(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('blocked')
        halt = FakeMergeHalt()

        await _owner(store, queue, reconcile_landing, merge_halt=halt).settle(
            _request(), _STASH_FAILED,
        )

        [esc] = _open_l1s_in(queue, 'stash_failed')
        assert halt.owners == [esc.id]
        assert store.writes == []

    @pytest.mark.parametrize('status', sorted(_HALT_OUTCOMES))
    async def test_a_held_task_no_workflow_attached_to_gets_one_halt_owning_record(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock, status: str,
    ) -> None:
        store = FakeTaskStore('in-progress', held=True)
        halt = FakeMergeHalt()
        registry = InFlightMergeRegistry()
        owner = _owner(store, queue, reconcile_landing, merge_halt=halt, in_flight=registry)

        settled = await _settle_adopted(owner, registry, _request(), _HALT_OUTCOMES[status])

        assert settled == Settled.HALTED
        [esc] = _open_l1s(queue)
        assert esc.category == MERGE_HALT_CATEGORY_BY_STATUS[status]
        assert esc.agent_role == 'harness-recovered-merge-owner'
        assert halt.owners == [esc.id]
        assert store.writes == []
        reconcile_landing.assert_not_awaited()

    async def test_a_workflow_that_detached_before_the_outcome_leaves_the_halt_to_the_owner(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        halt = FakeMergeHalt()
        registry = InFlightMergeRegistry()
        owner = _owner(
            FakeTaskStore('in-progress', held=True), queue, reconcile_landing,
            merge_halt=halt, in_flight=registry,
        )
        request = _request()
        settles = _adopt_as_recovered(owner, registry, request)
        assert registry.attach(_TID, WaiterRecord(
            request_id='mr-workflow', future=asyncio.get_running_loop().create_future(),
            source='workflow',
        ))
        registry.detach(_TID, 'mr-workflow')

        settled = await _finalize(request, _HALT_OUTCOMES['wip_halted'], settles)

        assert settled == Settled.HALTED
        [esc] = _open_l1s(queue)
        assert esc.category == MERGE_HALT_CATEGORY_BY_STATUS['wip_halted']
        assert esc.agent_role == 'harness-recovered-merge-owner'
        assert halt.owners == [esc.id]

    @pytest.mark.parametrize('status', ['wip_halted', 'done_wip_recovery'])
    async def test_a_workflow_attached_to_the_recovered_request_alone_owns_the_halt(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock, status: str,
    ) -> None:
        registry = InFlightMergeRegistry()
        primary = _request()
        registry.acquire(_TID, _TID, primary.result, request_id=_REQUEST_ID, source='recovery')
        halt = FakeMergeHalt()
        settles: list[asyncio.Task[Settled]] = []
        _owner(
            FakeTaskStore('in-progress', held=True), queue, reconcile_landing,
            merge_halt=halt, in_flight=registry,
        ).adopt(
            [primary], schedule=lambda coro, *, label: settles.append(asyncio.create_task(coro)),
        )
        workflow = asyncio.create_task(_workflow_attached_to(registry, queue, halt))
        await asyncio.sleep(0)

        primary.result.set_result(_HALT_OUTCOMES[status])
        await workflow
        assert [await settle for settle in settles] == [Settled.WORKFLOW_HELD]

        [esc] = _open_l1s(queue)
        assert esc.category == MERGE_HALT_CATEGORY_BY_STATUS[status]
        assert esc.agent_role == _WORKFLOW_ROLE
        assert halt.owners == [esc.id]

    async def test_a_second_settle_files_no_second_halt_record(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        halt = FakeMergeHalt()
        owner = _owner(store, queue, reconcile_landing, merge_halt=halt)

        await owner.settle(_request(), _STASH_FAILED)
        await owner.settle(_request(), _STASH_FAILED)

        assert len(_open_l1s_in(queue, 'stash_failed')) == 1
        assert len(halt.owners) == 1

    async def test_a_recurrence_after_a_force_unhalt_files_and_owns_a_fresh_record(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        halt = FakeMergeHalt()
        queue.set_resolve_callback(_unhalt_when_its_owner_resolves(halt))
        owner = _owner(FakeTaskStore('in-progress'), queue, reconcile_landing, merge_halt=halt)
        await owner.settle(_request(), _STASH_FAILED)
        [first] = _open_l1s_in(queue, 'stash_failed')

        halt.unhalt_all_lanes()
        halt.halt_for_wip('stash failed again')
        await owner.settle(_request(), _STASH_FAILED)

        records = _open_l1s_in(queue, 'stash_failed')
        assert len(records) == 2
        [fresh] = [esc for esc in records if esc.id != first.id]
        assert halt.owners == [first.id, fresh.id]
        assert halt.is_halt_owner(fresh.id)
        queue.resolve(first.id, 'the earlier stash failure')
        assert halt.is_wip_halted, 'resolving the stale record released a halt it does not own'
        queue.resolve(fresh.id, 'the recurrence')
        assert not halt.is_wip_halted


@pytest.mark.asyncio
class TestWorkerShutdownOutcomeIsLeftForTheNextStart:
    async def test_shutdown_outcome_writes_and_files_nothing(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        halt = FakeMergeHalt()

        settled = await _owner(store, queue, reconcile_landing, merge_halt=halt).settle(
            _request(), _SHUTDOWN,
        )

        assert settled == Settled.WORKER_SHUTDOWN
        assert store.writes == []
        assert _open_l1s(queue) == []
        reconcile_landing.assert_not_awaited()
        assert halt.owners == []

    async def test_the_restored_requests_real_failure_still_gets_its_owner(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        owner = _owner(store, queue, reconcile_landing, merge_halt=FakeMergeHalt())

        await owner.settle(_request(), _SHUTDOWN)
        settled = await owner.settle(_request(), _SCREEN_RED)

        assert settled == Settled.BLOCKED
        assert store.writes == [(_TID, 'blocked')]
        [esc] = _open_l1s(queue)
        assert 'merge screen red' in esc.summary

    async def test_the_restored_requests_landing_leaves_no_stale_l1(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        owner = _owner(
            FakeTaskStore('in-progress'), queue, reconcile_landing, merge_halt=FakeMergeHalt(),
        )

        await owner.settle(_request(), _SHUTDOWN)
        settled = await owner.settle(_request(), MergeOutcome(status='done', merge_sha='a' * 40))

        assert settled == Settled.LANDED
        reconcile_landing.assert_awaited_once_with(_TID)
        assert _open_l1s(queue) == []

    async def test_adopt_schedules_a_settle_that_leaves_the_shutdown_alone(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        collector = ScheduleCollector()
        request = _request()
        _owner(store, queue, reconcile_landing, merge_halt=FakeMergeHalt()).adopt(
            [request], schedule=collector,
        )

        request.result.set_result(_SHUTDOWN)
        await asyncio.sleep(0)

        [(coro, _label)] = collector.scheduled
        assert await coro == Settled.WORKER_SHUTDOWN
        assert store.writes == []

    async def test_only_the_exact_shutdown_reason_is_left_alone(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        # The journal removes this record too, so nothing retries it at the next start.
        aborted = MergeOutcome(
            status='blocked', reason=f'{MERGE_WORKER_SHUTDOWN_REASON}: verify aborted',
        )

        settled = await _owner(
            FakeTaskStore('in-progress'), queue, reconcile_landing, merge_halt=FakeMergeHalt(),
        ).settle(_request(), aborted)

        assert settled == Settled.BLOCKED
        assert len(_open_l1s(queue)) == 1


@pytest.mark.asyncio
class TestAdoptSchedulesASettleWhenTheFutureFinalizes:
    async def test_resolved_failure_blocks_and_escalates(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        collector = ScheduleCollector()
        request = _request()
        _owner(store, queue, reconcile_landing).adopt([request], schedule=collector)

        request.result.set_result(_SCREEN_RED)
        await asyncio.sleep(0)

        [(coro, label)] = collector.scheduled
        assert _TID in label
        assert await coro == Settled.BLOCKED
        assert store.writes == [(_TID, 'blocked')]
        assert len(_open_l1s(queue)) == 1

    async def test_raised_future_is_a_merge_error_failure(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        collector = ScheduleCollector()
        request = _request()
        _owner(store, queue, reconcile_landing).adopt([request], schedule=collector)

        request.result.set_exception(RuntimeError('verify host lost'))
        await asyncio.sleep(0)

        [(coro, _label)] = collector.scheduled
        assert await coro == Settled.BLOCKED
        assert store.writes == [(_TID, 'blocked')]
        [esc] = _open_l1s(queue)
        assert esc.category == 'merge_error'
        assert 'verify host lost' in esc.detail

    async def test_cancelled_future_schedules_nothing(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        collector = ScheduleCollector()
        request = _request()
        _owner(FakeTaskStore(), queue, reconcile_landing).adopt([request], schedule=collector)

        request.result.cancel()
        await asyncio.sleep(0)

        assert collector.scheduled == []


_CONFLICT = MergeOutcome(status='conflict', reason='rebase conflict in app.py')
_SHUTDOWN_STATUS = 'blocked'


class TestRejoinOnNamesTheFixableOutcomes:
    def test_rejoin_kind_is_rejoin_on_for_every_status_and_category(self) -> None:
        for status in get_args(get_type_hints(MergeOutcome)['status']):
            for category in MergeBlockCategory:
                outcome = MergeOutcome(status=status, reason='x', block_category=category)
                assert rejoin_kind(outcome) == REJOIN_ON.get((status, category)), (status, category)

    def test_rejoin_on_is_a_content_conflict_or_a_red_verify(self) -> None:
        expected = {('conflict', category): RejoinKind.CONTENT_CONFLICT for category in MergeBlockCategory}
        expected[('blocked', MergeBlockCategory.MERGE_NEEDS_REBASE)] = RejoinKind.CONTENT_CONFLICT
        expected[('blocked', MergeBlockCategory.POST_MERGE_VERIFY)] = RejoinKind.RED_VERIFY
        assert dict(REJOIN_ON) == expected

    def test_every_rejoin_status_is_a_durable_failure(self) -> None:
        assert {status for status, _category in REJOIN_ON} <= DURABLE_MERGE_FAILURE_STATUSES

    @pytest.mark.parametrize('category', list(MergeBlockCategory), ids=lambda c: c.value)
    def test_the_worker_shutdown_outcome_never_rejoins(self, category: MergeBlockCategory) -> None:
        shutdown = MergeOutcome(
            status=_SHUTDOWN_STATUS, reason=MERGE_WORKER_SHUTDOWN_REASON, block_category=category,
        )
        assert rejoin_kind(shutdown) is None


def _emitted(event_store: MagicMock, event_type: EventType) -> list[dict[str, Any]]:
    return [
        call.kwargs['data'] for call in event_store.emit.call_args_list
        if call.args == (event_type,)
    ]


async def _tip_from_branch(_request: Any) -> str | None:
    return 'b' * 40


@pytest.mark.asyncio
class TestAFixableOutcomeRejoinsTheTasksWorkflow:
    @pytest.mark.parametrize(('snapshot_tip', 'branch_tip', 'tip'), [
        pytest.param('a' * 40, _tip_from_branch, 'a' * 40, id='snapshot_tip'),
        pytest.param(None, _tip_from_branch, 'b' * 40, id='branch_tip'),
        pytest.param(None, None, None, id='no_tip'),
    ])
    async def test_a_conflict_stamps_then_pends_and_keeps_the_hold(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
        snapshot_tip: str | None, branch_tip: Any, tip: str | None,
    ) -> None:
        store = FakeTaskStore('in-progress', held=True)
        holds = FakeHolds()
        event_store = MagicMock()
        request = Request(
            result=asyncio.get_running_loop().create_future(), snapshot_tip=snapshot_tip,
        )

        settled = await _owner(
            store, queue, reconcile_landing, event_store, holds=holds, branch_tip=branch_tip,
        ).settle(request, _CONFLICT)

        assert settled == Settled.REJOINED
        [(tid, stamp)] = store.stamps
        assert tid == _TID
        assert stamp.request_id == _REQUEST_ID
        assert stamp.outcome_kind is RejoinKind.CONTENT_CONFLICT
        assert stamp.reason == 'rebase conflict in app.py'
        assert stamp.tip == tip
        assert stamp.files == ('orchestrator/a.py', 'docs/b.md')
        stamped_at = datetime.fromisoformat(stamp.stamped_at)
        assert stamped_at.utcoffset() == timedelta(0)
        assert store.writes == []
        assert _open_l1s(queue) == []
        assert holds.released == []
        assert holds.handed == [(_TID, _REQUEST_ID, stamp)]
        assert _emitted(event_store, EventType.escalation_created) == []
        [rejoined] = _emitted(event_store, EventType.task_rejoined_merge)
        assert rejoined['request_id'] == _REQUEST_ID
        assert rejoined['outcome_kind'] == RejoinKind.CONTENT_CONFLICT
        assert rejoined['step'] == RejoinStep.STAMPED

    async def test_a_red_verify_rejoins_as_a_red_verify(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')

        settled = await _owner(store, queue, reconcile_landing, holds=FakeHolds()).settle(
            _request(), _VERIFY_RED,
        )

        assert settled == Settled.REJOINED
        [(_tid, stamp)] = store.stamps
        assert stamp.outcome_kind is RejoinKind.RED_VERIFY

    async def test_a_task_fault_red_verify_stamps_its_typed_failure_and_full_reason(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        skew = MergeOutcome(
            status='blocked',
            reason='Post-merge verification failed: 2 tests red\n\n<full verify report>',
            block_category=MergeBlockCategory.POST_MERGE_VERIFY,
            failure_category='pytest',
            failure_cause_hint='tests/test_x.py::test_y',
            disposition=MergeFailureDisposition.INTEGRATION_SKEW,
        )

        settled = await _owner(store, queue, reconcile_landing, holds=FakeHolds()).settle(_request(), skew)

        assert settled == Settled.REJOINED
        [(_tid, stamp)] = store.stamps
        assert stamp.reason == skew.reason
        assert stamp.verify_failure == RecordedVerifyFailure(
            category='pytest', cause_hint='tests/test_x.py::test_y', disposition='integration_skew',
        )

    @pytest.mark.parametrize('outcome', [
        _CONFLICT,
        MergeOutcome(
            status='blocked', reason='train suffix needs rebase',
            block_category=MergeBlockCategory.MERGE_NEEDS_REBASE,
        ),
    ], ids=['conflict', 'needs_rebase'])
    async def test_a_content_conflict_stamp_records_no_verify_failure(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock, outcome: MergeOutcome,
    ) -> None:
        store = FakeTaskStore('in-progress')

        settled = await _owner(store, queue, reconcile_landing, holds=FakeHolds()).settle(_request(), outcome)

        assert settled == Settled.REJOINED
        [(_tid, stamp)] = store.stamps
        assert stamp.outcome_kind is RejoinKind.CONTENT_CONFLICT
        assert stamp.verify_failure is None

    async def test_a_branch_tip_reader_that_raises_stamps_no_tip(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')

        async def unreadable(_request: Any) -> str | None:
            raise OSError('git gone')

        settled = await _owner(
            store, queue, reconcile_landing, holds=FakeHolds(), branch_tip=unreadable,
        ).settle(_request(), _CONFLICT)

        assert settled == Settled.REJOINED
        [(_tid, stamp)] = store.stamps
        assert stamp.tip is None

    async def test_at_the_rejoin_bound_the_task_is_blocked_with_one_l1(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        store.rejoin_answer = RejoinWrite.BOUND_REACHED
        holds = FakeHolds()

        settled = await _owner(store, queue, reconcile_landing, holds=holds).settle(
            _request(), _VERIFY_RED,
        )

        assert settled == Settled.BLOCKED
        assert store.writes == [(_TID, 'blocked')]
        [esc] = _open_l1s(queue)
        assert esc.category == 'post_merge_verify'
        assert 'rejoin bound' in esc.detail
        assert holds.released == [(_TID, _REQUEST_ID)]
        assert holds.handed == []

    async def test_a_stamp_that_never_reaches_the_store_blocks_with_one_l1(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        store.rejoin_answer = RejoinStampUnwritten(_TID, 'update_task failed or was refused')
        holds = FakeHolds()

        settled = await _owner(store, queue, reconcile_landing, holds=holds).settle(
            _request(), _CONFLICT,
        )

        assert settled == Settled.BLOCKED
        assert store.writes == [(_TID, 'blocked')]
        [esc] = _open_l1s(queue)
        assert 'rejoin stamp did not reach the store' in esc.detail
        assert holds.released == [(_TID, _REQUEST_ID)]
        assert holds.handed == []

    async def test_a_pend_that_fails_after_the_stamp_landed_still_rejoins(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress')
        store.rejoin_answer = StoreDown('status write failed after the stamp landed')
        holds = FakeHolds()
        event_store = MagicMock()

        settled = await _owner(
            store, queue, reconcile_landing, event_store, holds=holds,
        ).settle(_request(), _CONFLICT)

        assert settled == Settled.REJOINED
        [(_tid, stamp)] = store.stamps
        assert store.writes == []
        assert _open_l1s(queue) == []
        assert holds.released == []
        assert holds.handed == [(_TID, _REQUEST_ID, stamp)]
        [rejoined] = _emitted(event_store, EventType.task_rejoined_merge)
        assert rejoined['step'] == RejoinStep.STAMPED

    @pytest.mark.parametrize('outcome', [
        _SCREEN_RED,
        MergeOutcome(status='error', reason='git exploded'),
        MergeOutcome(status='unknown_branch', reason='no such branch'),
    ], ids=lambda outcome: f'{outcome.status}-{outcome.block_category.value}')
    async def test_an_outcome_outside_rejoin_on_blocks_and_never_stamps(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock, outcome: MergeOutcome,
    ) -> None:
        store = FakeTaskStore('in-progress')

        settled = await _owner(store, queue, reconcile_landing, holds=FakeHolds()).settle(
            _request(), outcome,
        )

        assert settled == Settled.BLOCKED
        assert store.stamps == []
        assert len(_open_l1s(queue)) == 1

    async def test_a_task_its_workflow_holds_is_never_stamped(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock,
    ) -> None:
        store = FakeTaskStore('in-progress', held=True)

        settled = await _owner(store, queue, reconcile_landing, holds=FakeHolds(owned={})).settle(
            _request(), _CONFLICT,
        )

        assert settled == Settled.WORKFLOW_HELD
        assert store.stamps == []

    @pytest.mark.parametrize('outcome', [_SHUTDOWN, *_HALT_OUTCOMES.values()],
                             ids=lambda outcome: outcome.status)
    async def test_the_shutdown_and_halt_arms_never_stamp(
        self, queue: EscalationQueue, reconcile_landing: AsyncMock, outcome: MergeOutcome,
    ) -> None:
        store = FakeTaskStore('in-progress')

        await _owner(
            store, queue, reconcile_landing, merge_halt=FakeMergeHalt(), holds=FakeHolds(),
        ).settle(_request(), outcome)

        assert store.stamps == []
