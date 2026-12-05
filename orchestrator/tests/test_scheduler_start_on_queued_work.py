"""The Scheduler's claim of a start on queued work (plans/start-on-queued-work-prd.md T4).

Sections 5.3 and 5.4 and the boundary rows of section 8 at the scheduler
boundary: the claim creates the task's attempt and the release ends it, a
start is built on the sealed holders that refuse it, and a start that may
not be built on them is refused with a reason.  Driven through
``Scheduler.acquire_next`` on the rig of ``_queued_work_rig.py``, the switch
on unless a case says off.
"""

from __future__ import annotations

import pytest
from _queued_work_rig import (
    Rig,
    acquired_rows,
    build_rig,
    dispatch,
    offer,
    pending,
    running,
    store_rows,
)

from orchestrator.attempt_register import AttemptState
from orchestrator.event_store import EventType
from orchestrator.lock_table import EdgeKind
from orchestrator.pin_reservation import Blocker, BlockerKind
from orchestrator.queued_work_claim import QueuedWorkRefusal

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio]

LOCK, DEPENDENCY = EdgeKind.LOCK, EdgeKind.DEPENDENCY
HELD, SEALED, PARKED = BlockerKind.HELD, BlockerKind.SEALED, BlockerKind.PARKED


def _built_on(rig: Rig, task_id: str) -> list[tuple[str, EdgeKind]]:
    return [(edge.built_on.task_id, edge.kind) for edge in rig.scheduler.lock_table.built_on_of(task_id)]


class TestAttemptLifecycle:
    @pytest.mark.parametrize('switch', [True, False], ids=['switch-on', 'switch-off'])
    async def test_a_dispatch_creates_a_working_attempt_and_the_release_ends_it(
        self, tmp_path, monkeypatch, switch,
    ):
        rig = build_rig(tmp_path, monkeypatch, switch=switch)

        await dispatch(rig, pending('X', 'x.py'))

        attempts = rig.scheduler.attempts
        attempt = attempts.current('X')
        assert attempt is not None and attempts.state(attempt) is AttemptState.WORKING
        assert rig.scheduler.lock_table.built_on_of('X') == ()

        rig.scheduler.release('X')

        assert attempts.current('X') is None
        assert attempts.state(attempt) is AttemptState.ENDED

    async def test_a_released_task_is_claimed_again_with_a_new_attempt(self, tmp_path, monkeypatch):
        rig = build_rig(tmp_path, monkeypatch)
        await dispatch(rig, pending('X', 'x.py'))
        first = rig.scheduler.attempts.current('X')
        rig.scheduler.release('X')

        await dispatch(rig, pending('X', 'x.py'))

        second = rig.scheduler.attempts.current('X')
        assert first is not None and second is not None and second > first

    @pytest.mark.real_dispatch_row_refresh
    async def test_a_claim_refused_at_confirmation_ends_its_attempt_and_holds_nothing(
        self, tmp_path, monkeypatch,
    ):
        rig = build_rig(tmp_path, monkeypatch)
        offer(rig.scheduler, pending('X', 'x.py'))
        store_rows(rig.scheduler, {**pending('X', 'x.py'), 'status': 'in-progress'})
        before = rig.scheduler.attempts.moment

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.attempts.moment > before
        assert rig.scheduler.attempts.current('X') is None
        assert not rig.scheduler.lock_table.is_held('X')


class TestRow10TheFirstStartBuiltOnASealedHolder:
    async def test_the_higher_priority_task_starts_and_the_next_waits_on_it(self, tmp_path, monkeypatch):
        rig = build_rig(tmp_path, monkeypatch)
        rig.sealed('S', 'f.py')
        offer(
            rig.scheduler,
            running('S', 'f.py'),
            pending('N', 'f.py', priority='high'),
            pending('L', 'f.py', priority='low'),
        )

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'N'
        assert _built_on(rig, 'N') == [('S', LOCK)]
        assert acquired_rows(rig.store, 'N')[-1]['built_on'] == [{'task_id': 'S', 'kind': 'lock'}]

        offer(rig.scheduler, running('S', 'f.py'), running('N', 'f.py'), pending('L', 'f.py', priority='low'))

        assert await rig.scheduler.acquire_next() is None
        assert not rig.scheduler.lock_table.is_held('L')
        assert Blocker('f.py', 'N', HELD) in rig.scheduler.lock_table.blockers('L', ['f.py'])


class TestRow11APinBuiltOnASealedHolder:
    async def test_the_pin_starts_and_reserves_nothing(self, tmp_path, monkeypatch):
        rig = build_rig(tmp_path, monkeypatch, pinned=('P',))
        rig.sealed('S', 'f.py')
        offer(rig.scheduler, running('S', 'f.py'), pending('P', 'f.py', priority='medium'))

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'P'
        assert _built_on(rig, 'P') == [('S', LOCK)]
        assert rig.scheduler.lock_table.snapshot_pin_reservations() == {}
        assert not rig.store.fetch_events_by_type(EventType.pin_blocked)


class TestRow12ASealedHolderUnderAPinReservation:
    """S is sealed on the key; pinned P declares it and w.py, which writer W holds, so P reserves both."""

    def _reserved(self, tmp_path, monkeypatch, key: str) -> Rig:
        rig = build_rig(tmp_path, monkeypatch, pinned=('P',))
        rig.sealed('S', key)
        rig.writer('W', 'w.py')
        return rig

    def _offer(self, rig: Rig, key: str, *more: dict) -> None:
        offer(
            rig.scheduler,
            running('S', key),
            running('W', 'w.py'),
            pending('P', key, 'w.py', priority='medium'),
            *more,
        )

    async def test_on_a_two_holder_key_a_third_task_starts_built_on_the_sealed_holder(
        self, tmp_path, monkeypatch,
    ):
        rig = self._reserved(tmp_path, monkeypatch, 'two.py')
        self._offer(rig, 'two.py', pending('T', 'two.py', priority='low'))

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'T'
        assert _built_on(rig, 'T') == [('S', LOCK)]
        assert set(rig.scheduler.lock_table.snapshot_pin_reservations()) == {'two.py', 'w.py'}

    async def test_on_a_one_holder_key_the_reservation_refuses_a_third_task(self, tmp_path, monkeypatch):
        rig = self._reserved(tmp_path, monkeypatch, 'a.py')
        self._offer(rig, 'a.py', pending('T', 'a.py', priority='low'))

        assert await rig.scheduler.acquire_next() is None

        assert not rig.scheduler.lock_table.is_held('T')
        assert Blocker('a.py', 'P', PARKED) in rig.scheduler.lock_table.blockers('T', ['a.py'])

    async def test_once_its_other_key_frees_the_pin_starts_built_on_the_sealed_holder(
        self, tmp_path, monkeypatch,
    ):
        rig = self._reserved(tmp_path, monkeypatch, 'a.py')
        self._offer(rig, 'a.py')
        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.lock_table.snapshot_pin_reservations()

        rig.scheduler.release('W')
        offer(rig.scheduler, running('S', 'a.py'), pending('P', 'a.py', 'w.py', priority='medium'))
        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'P'
        assert _built_on(rig, 'P') == [('S', LOCK)]


class TestRow40AKeyThatNeverRefuses:
    async def test_the_start_is_ordinary(self, tmp_path, monkeypatch):
        rig = build_rig(tmp_path, monkeypatch)
        rig.sealed('S', 'wide.py')

        await dispatch(rig, pending('N', 'wide.py'), running('S', 'wide.py'))

        assert rig.scheduler.lock_table.built_on_of('N') == ()


class TestRow25TheRequestersEarlierAttempt:
    async def test_a_task_reopened_beside_a_holder_built_on_it_is_refused(self, tmp_path, monkeypatch):
        """S's attempt was sealed; N was built on it and is sealed; S's attempt ended and S is pending again."""
        rig = build_rig(tmp_path, monkeypatch)
        rig.sealed('S', 'a.py')
        assert rig.built_on('N', 'a.py', on=('S',))
        rig.seal('N')
        rig.scheduler.release('S')
        offer(rig.scheduler, running('N', 'a.py'), pending('S', 'a.py'))

        assert await rig.scheduler.acquire_next() is None

        assert not rig.scheduler.lock_table.is_held('S')
        assert rig.scheduler.queued_work_refusal('S') is QueuedWorkRefusal.BUILT_ON_REQUESTER
        assert _built_on(rig, 'N') == [('S', LOCK)]


class TestRow38TheSwitchOff:
    async def test_a_sealed_holder_refuses_as_a_writer(self, tmp_path, monkeypatch):
        rig = build_rig(tmp_path, monkeypatch, switch=False)
        rig.sealed('S', 'f.py')
        offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.lock_table.blockers('N', ['f.py']) == [Blocker('f.py', 'S', HELD)]
        assert rig.scheduler.queued_work_refusal('N') is None
