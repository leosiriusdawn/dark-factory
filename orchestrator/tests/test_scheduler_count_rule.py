"""The Scheduler's answers under the one count rule (start on queued work, PRD section 5.1).

``plans/start-on-queued-work-prd.md`` section 8 rows 1-8, 12, 24 and 38 at the
scheduler boundary: the attempt register the Scheduler owns says who is sealed, the lock table
counts writers, sealed holders refuse a start that is not built on them, a
dependent does not count against its dependency (answered from the tick's task
records), and the lock event and blocker payloads name what a task is built on
and who is sealed.  Holders are set up by creating and sealing attempts
through ``Scheduler.attempts`` and naming edges through the lock table; the
claim that computes them is test_scheduler_start_on_queued_work.py's.

The Scheduler runs on the code defaults: pydantic-settings would otherwise merge
the operational yaml's own ``module_overrides`` into the test's holder limits.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from _park_test_helpers import event_data_for, make_task, park_world
from _queued_work_rig import (
    Rig,
    acquired_rows,
    build_rig,
    dispatch,
    offer,
    pending,
    released_rows,
    running,
)
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from shared.scheduler_state import BuiltOnRecord, HolderRoles

from orchestrator.attempt_register import AttemptOrigin
from orchestrator.config import EarlyStartConfig
from orchestrator.lock_table import EdgeKind
from orchestrator.pin_reservation import Blocker, BlockerKind, PinOrder

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio]

LOCK, DEPENDENCY = EdgeKind.LOCK, EdgeKind.DEPENDENCY
HELD, SEALED, PARKED = BlockerKind.HELD, BlockerKind.SEALED, BlockerKind.PARKED


class TestRow2AWriterRefuses:
    async def test_a_dispatched_working_holder_refuses_a_start(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        await dispatch(rig, pending('W', 'a.py'))
        offer(rig.scheduler, running('W', 'a.py'), pending('N', 'a.py'))

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.lock_table.blockers('N', ['a.py']) == [Blocker('a.py', 'W', HELD)]


class TestRow5AWorkingTaskBuiltOnASealedOne:
    async def test_a_third_task_waits_and_then_builds_on_both(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'a.py')
        assert rig.built_on('N', 'a.py', on=('S',))
        offer(rig.scheduler, running('S', 'a.py'), running('N', 'a.py'), pending('M', 'a.py'))

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.lock_table.blockers('M', ['a.py']) == [
            Blocker('a.py', 'N', HELD), Blocker('a.py', 'S', SEALED),
        ]

        rig.seal('N')
        assert rig.built_on('M', 'a.py', on=('N', 'S'))
        m_attempt, n_attempt = rig.scheduler.attempts.current('M'), rig.scheduler.attempts.current('N')
        assert m_attempt is not None and n_attempt is not None
        assert m_attempt > n_attempt


class TestRow8EveryUnfinishedDependencyMustBeSealed:
    """Row 8 through the dependency gate: one sealed dependency and one working one do not start D.

    The verdict half is test_dependency_verdict.py's.
    """

    async def test_one_sealed_dependency_and_one_working_does_not_start(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P1', 'p1.py')
        rig.writer('P2', 'p2.py')
        dependent = pending('D', 'd.py')
        dependent['dependencies'] = ['P1', 'P2']
        offer(rig.scheduler, running('P1', 'p1.py'), running('P2', 'p2.py'), dependent)

        assert await rig.scheduler.acquire_next() is None
        assert not rig.scheduler.lock_table.is_held('D')


class TestRow24ADependentDoesNotCountAgainstItsDependency:
    def _reopened(self, rig: Rig, *, with_edge: bool) -> None:
        """P's first attempt was sealed; D, which depends on P, took a.py; P was reopened and is pending."""
        rig.claim('P')
        rig.seal('P')
        if with_edge:
            assert rig.built_on('D', 'a.py', on=('P',), kind=DEPENDENCY)
        else:
            rig.writer('D', 'a.py')
        rig.end('P')
        offer(rig.scheduler, running('D', 'a.py', dependencies=('P',)), pending('P', 'a.py'))

    @pytest.mark.parametrize('with_edge', [True, False], ids=['dependency-edge', 'no-edge'])
    async def test_the_reopened_dependency_starts_beside_its_dependent(
        self, schedulers: Schedulers, tmp_path, monkeypatch, with_edge,
    ):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        self._reopened(rig, with_edge=with_edge)

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'P'
        assert rig.scheduler.lock_table.built_on_of('P') == ()
        assert all('built_on' not in row for row in acquired_rows(rig.store, 'P'))

    async def test_row_38_with_the_switch_off_the_dependent_counts(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch, switch=False)
        self._reopened(rig, with_edge=False)

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.lock_table.blockers('P', ['a.py']) == [Blocker('a.py', 'D', HELD)]


def _reserved_two_holder_key(rig: Rig) -> None:
    """S is sealed on two.py and P reserves two.py at a pin rank."""
    rig.sealed('S', 'two.py')
    rig.claim('P')
    rig.scheduler.lock_table.install_parks('P', ['two.py'], PinOrder(0))


class TestRow12ASealedHolderUnderAReservation:
    """The claim half of row 12 is test_scheduler_start_on_queued_work.py's."""

    async def test_the_reservation_owner_builds_on_the_sealed_holder(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        _reserved_two_holder_key(rig)

        assert rig.scheduler.lock_table.try_acquire('P', ['two.py'], edges=rig.edges('P', 'S'))


class TestRow38TheSwitchOff:
    async def test_a_sealed_holder_counts_as_a_writer(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch, switch=False)
        rig.sealed('S', 'a.py')
        offer(rig.scheduler, running('S', 'a.py'), pending('N', 'a.py'))

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.lock_table.blockers('N', ['a.py']) == [Blocker('a.py', 'S', HELD)]

    async def test_the_reservation_counts_the_sealed_holder(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch, switch=False)
        _reserved_two_holder_key(rig)

        assert rig.scheduler.lock_table.blockers('T', ['two.py']) == [Blocker('two.py', 'P', PARKED)]

    async def test_no_edge_can_be_named(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch, switch=False)
        rig.sealed('S', 'a.py')
        rig.claim('N')

        with pytest.raises(ValueError, match='early_start'):
            rig.scheduler.lock_table.try_acquire('N', ['a.py'], edges=rig.edges('N', 'S'))
        assert not rig.scheduler.lock_table.is_held('N')


class TestAcquireHalves:
    async def test_row_1_built_on_one_sealed_holder(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'a.py')

        assert rig.built_on('N', 'a.py', on=('S',))
        assert rig.scheduler.lock_table.snapshot_held_by_task() == {'S': ('a.py',), 'N': ('a.py',)}

    async def test_row_3_built_on_two_sealed_holders(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S1', 'a.py')
        rig.sealed('S2', 'b.py')

        assert rig.built_on('N', 'a.py', 'b.py', on=('S1', 'S2'))
        edges = rig.scheduler.lock_table.built_on_of('N')
        assert [(edge.built_on.task_id, edge.kind) for edge in edges] == [('S1', LOCK), ('S2', LOCK)]
        assert all(edge.built_on < edge.attempt for edge in edges)

    async def test_row_4_room_on_a_two_holder_key_still_needs_the_edge(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'two.py')
        rig.claim('N')

        assert not rig.scheduler.lock_table.try_acquire('N', ['two.py'])
        assert rig.scheduler.lock_table.try_acquire('N', ['two.py'], edges=rig.edges('N', 'S'))

    async def test_row_6_a_dependency_edge(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')

        assert rig.built_on('D', 'p.py', on=('P',), kind=DEPENDENCY)
        assert [edge.kind for edge in rig.scheduler.lock_table.built_on_of('D')] == [DEPENDENCY]

    async def test_row_7_a_dependency_edge_and_a_lock_edge(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')
        rig.sealed('S', 's.py')
        rig.claim('D')
        edges = rig.edges('D', 'P', kind=DEPENDENCY) + rig.edges('D', 'S', kind=LOCK)

        assert rig.scheduler.lock_table.try_acquire('D', ['p.py', 's.py'], edges=edges)
        assert rig.scheduler.lock_table.built_on_of('D') == edges


class TestBuiltOnOnTheLockEvent:
    async def test_a_widening_of_a_task_built_on_others_names_them(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'a.py')
        assert rig.built_on('N', 'a.py', on=('S',))

        result = await rig.scheduler.handle_blast_radius_expansion(
            'N', ['a.py'], ['a.py', 'e.py'], persist_files=['a.py', 'e.py'],
        )

        assert result.applied
        assert acquired_rows(rig.store, 'N')[-1] == {
            'modules': ['e.py'],
            'reason': 'plan_refinement',
            'built_on': [{'task_id': 'S', 'kind': 'lock'}],
        }

    async def test_ordinary_acquires_carry_no_built_on(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        await dispatch(rig, pending('X', 'x.py'))

        rows = acquired_rows(rig.store, 'X')
        assert rows and all('built_on' not in row for row in rows)


class TestRelease:
    async def test_release_drops_the_edges(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'a.py')
        assert rig.built_on('N', 'a.py', 'b.py', on=('S',))

        rig.scheduler.release('N')

        assert rig.scheduler.lock_table.built_on_of('N') == ()
        assert released_rows(rig.store, 'N') == [{'modules': ['a.py', 'b.py']}]
        assert rig.scheduler.lock_table.blockers('N', ['a.py']) == [Blocker('a.py', 'S', SEALED)]


async def test_pin_blocked_names_a_sealed_holder(schedulers: Schedulers, tmp_path):
    """W writes b.py, so the pin stays blocked though it could be built on H."""
    world = park_world(schedulers, tmp_path, pinned=('P1',), early_start=EarlyStartConfig(enabled=True))
    attempts = world.scheduler.attempts
    attempts.create('H', AttemptOrigin.CLAIM)
    assert world.scheduler.lock_table.try_acquire('H', ['a.py'])
    holder = attempts.current('H')
    assert holder is not None
    attempts.seal(holder)
    attempts.create('W', AttemptOrigin.CLAIM)
    assert world.scheduler.lock_table.try_acquire('W', ['b.py'])
    world.scheduler.get_tasks = AsyncMock(return_value=[
        make_task('P1', 'medium', ['a.py', 'b.py']),
        make_task('H', 'low', ['a.py'], status='in-progress'),
        make_task('W', 'low', ['b.py'], status='in-progress'),
    ])

    assert await world.scheduler.acquire_next() is None

    assert [data['blockers'] for data in event_data_for(world.store, 'pin_blocked', 'P1')] == [
        [
            {'module': 'a.py', 'owner': 'H', 'kind': 'sealed'},
            {'module': 'b.py', 'owner': 'W', 'kind': 'held'},
        ],
    ]


class TestStateSnapshot:
    """The snapshot lists each held key's writers and sealed holders, split as the count splits them."""

    def _built(self, schedulers: Schedulers, tmp_path, monkeypatch) -> Rig:
        """S is sealed on a.py, N is built on S and holds a.py, W writes b.py."""
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'a.py')
        assert rig.built_on('N', 'a.py', on=('S',))
        rig.writer('W', 'b.py')
        return rig

    async def test_writers_sealed_holders_and_edges(self, schedulers: Schedulers, tmp_path, monkeypatch):
        snapshot = self._built(schedulers, tmp_path, monkeypatch).scheduler.get_state_snapshot()

        assert snapshot.holder_roles == {
            'a.py': HolderRoles(writers=('N',), sealed=('S',)),
            'b.py': HolderRoles(writers=('W',), sealed=()),
        }
        assert snapshot.built_on == {'N': (BuiltOnRecord(task_id='S', kind=LOCK),)}
        assert snapshot.successor_of == {}

    async def test_successor_of_names_a_single_dependency_edge(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')
        rig.sealed('Q', 'q.py')
        assert rig.built_on('D', 'd.py', on=('P',), kind=DEPENDENCY)
        assert rig.built_on('E', 'e.py', on=('P', 'Q'), kind=DEPENDENCY)

        snapshot = rig.scheduler.get_state_snapshot()

        assert snapshot.successor_of == {'D': 'P'}
        assert snapshot.built_on == {
            'D': (BuiltOnRecord(task_id='P', kind=DEPENDENCY),),
            'E': (
                BuiltOnRecord(task_id='P', kind=DEPENDENCY),
                BuiltOnRecord(task_id='Q', kind=DEPENDENCY),
            ),
        }

    async def test_with_the_switch_off_a_sealed_holder_is_listed_as_a_writer(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = self._built(schedulers, tmp_path, monkeypatch)
        rig.scheduler.config.early_start.enabled = False

        assert rig.scheduler.get_state_snapshot().holder_roles['a.py'] == HolderRoles(
            writers=('N', 'S'), sealed=(),
        )

    async def test_a_release_drops_the_task_from_both(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = self._built(schedulers, tmp_path, monkeypatch)

        rig.scheduler.release('N')

        snapshot = rig.scheduler.get_state_snapshot()
        assert snapshot.built_on == {}
        assert snapshot.holder_roles['a.py'] == HolderRoles(writers=(), sealed=('S',))
