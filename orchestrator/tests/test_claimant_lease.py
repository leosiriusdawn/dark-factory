"""The orchestrator's claimant lease and the liveness rule its config defaults derive from (task 10941)."""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta

import pytest
from _cancel_immune import ignore_cancels_until
from _claimant_lease_doubles import FakeClaimantRows
from _orch_helpers import HermeticMcpSession, mcp_tool_envelope
from shared.task_claimant import CLAIMANT_LIVENESS, compose_claimant_run_id
from shared.testing_virtual_clock import virtual_clock_test

from orchestrator.background_service import LifecycleService
from orchestrator.claimant_lease import (
    CLAIMANT_LEASE_SESSION_ID,
    ClaimantLease,
    Ownership,
    lease_claimant_run_id,
)
from orchestrator.config import OrchestratorConfig
from orchestrator.scheduler import Scheduler

_NOW = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
_BEAT = _NOW.isoformat()
_IDENTITY = 'run-1/claimant-lease/pid=4242'
_STAMP = {'claimant_run_id': _IDENTITY, 'heartbeat_at': _BEAT}
_CLEAR = {'claimant_run_id': None, 'heartbeat_at': None}
_HEARTBEAT = {'heartbeat_at': _BEAT}
_WORKFLOW = 'run-1/t-session/pid=4242'
_WORKFLOW_STAMP = {'claimant_run_id': _WORKFLOW, 'heartbeat_at': _BEAT}


class _Owned:
    """The mutable side of the ownership snapshot a lease reads."""

    def __init__(self) -> None:
        self.current = Ownership(held=frozenset(), by_workflow=frozenset())
        self.workflows: dict[str, str] = {}

    def set(self, held: Iterable[str] = (), by_workflow: Iterable[str] = ()) -> None:
        self.current = Ownership(held=frozenset(held), by_workflow=frozenset(by_workflow))


class _Identity:
    def __init__(self, value: str | None = _IDENTITY) -> None:
        self.value = value


class _Clock:
    def __init__(self) -> None:
        self.now = _NOW

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now += delta


def _lease(
    rows: FakeClaimantRows,
    owned: _Owned,
    *,
    identity: _Identity | None = None,
    call_timeout_secs: float = 20.0,
    interval_secs: float = 60.0,
    now: Callable[[], datetime] = lambda: _NOW,
) -> ClaimantLease:
    who = identity if identity is not None else _Identity()
    return ClaimantLease(
        rows=rows,
        ownership=lambda: owned.current,
        identity=lambda: who.value,
        workflow_identity=owned.workflows.get,
        interval_secs=interval_secs,
        call_timeout_secs=call_timeout_secs,
        now=now,
    )


class _StampTimesOutOnce(HermeticMcpSession):
    """A fused-memory session whose rows are in progress and whose first claimant write times out."""

    def __init__(self) -> None:
        super().__init__()
        self.claimant_writes: list[dict] = []

    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        if name == 'get_task':
            return mcp_tool_envelope({'id': arguments['id'], 'status': 'in-progress'})
        if name == 'set_task_claimant':
            self.claimant_writes.append(dict(arguments))
            if len(self.claimant_writes) == 1:
                raise TimeoutError
        return await super().call_tool(name, arguments, timeout)


def _strand_the_first_write(task_id: str, release: asyncio.Event):
    """A write hook that strands *task_id*'s first claimant write, cancel-immune, until *release* is set."""
    stranded: list[str] = []

    async def strand(written: str) -> None:
        if written == task_id and not stranded:
            stranded.append(written)
            await ignore_cancels_until(release)

    return strand


async def _yield_until(predicate, *, turns: int = 200) -> None:
    for _ in range(turns):
        if predicate():
            return
        await asyncio.sleep(0)


class TestConfigDefaultsDeriveFromTheLivenessRule:
    def test_heartbeat_interval_default_is_the_rule_interval(self, tmp_path):
        config = OrchestratorConfig(project_root=tmp_path)
        assert config.claimant_heartbeat_interval_secs == CLAIMANT_LIVENESS.heartbeat_interval.total_seconds()

    def test_dispatch_ttl_default_is_the_rule_dispatch_ttl(self, tmp_path):
        config = OrchestratorConfig(project_root=tmp_path)
        assert config.claimant_liveness_ttl_secs == CLAIMANT_LIVENESS.dispatch_ttl.total_seconds()


class TestConfigKnobsKeepTheLivenessRule:
    @pytest.mark.parametrize(
        ('interval', 'dispatch_ttl', 'broken'),
        [
            (400.0, 300.0, 'at least 2 heartbeat intervals'),
            (60.0, 100.0, 'at least 2 heartbeat intervals'),
            (60.0, 900.0, 'stranded TTL must be at least the dispatch TTL'),
        ],
    )
    def test_knobs_that_break_the_rule_are_refused(self, tmp_path, interval, dispatch_ttl, broken):
        with pytest.raises(ValueError, match=broken):
            OrchestratorConfig(
                project_root=tmp_path,
                claimant_heartbeat_interval_secs=interval,
                claimant_liveness_ttl_secs=dispatch_ttl,
            )

    @pytest.mark.parametrize(('interval', 'dispatch_ttl'), [(30.0, 60.0), (60.0, 600.0), (120.0, 600.0)])
    def test_knobs_within_the_rule_are_accepted(self, tmp_path, interval, dispatch_ttl):
        config = OrchestratorConfig(
            project_root=tmp_path,
            claimant_heartbeat_interval_secs=interval,
            claimant_liveness_ttl_secs=dispatch_ttl,
        )
        assert (config.claimant_heartbeat_interval_secs, config.claimant_liveness_ttl_secs) == (interval, dispatch_ttl)


class TestOwnership:
    def test_workflow_owned_tasks_are_held(self):
        ownership = Ownership(held=frozenset({'a'}), by_workflow=frozenset({'w'}))
        assert ownership.held == frozenset({'a', 'w'})


class TestLeaseIdentity:
    def test_composes_the_run_the_lease_session_and_this_pid(self):
        assert lease_claimant_run_id('run-1') == compose_claimant_run_id(
            'run-1', CLAIMANT_LEASE_SESSION_ID, os.getpid(),
        )

    @pytest.mark.parametrize('run_id', [None, ''])
    def test_no_identity_without_a_run_id(self, run_id):
        assert lease_claimant_run_id(run_id) is None


class TestReconcile:
    @pytest.mark.asyncio
    async def test_a_newly_held_task_is_stamped_once(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        owned.set(held={'t'})

        await lease.reconcile()
        await lease.reconcile()

        assert rows.writes == [('t', _STAMP)]

    @pytest.mark.asyncio
    async def test_a_workflow_owned_task_gets_no_identity_write(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        owned.set(by_workflow={'t'})
        owned.workflows['t'] = _WORKFLOW

        await lease.reconcile()

        assert rows.writes == []

    @pytest.mark.asyncio
    async def test_a_task_its_workflow_left_but_still_held_is_restamped_once(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        owned.set(held={'t'}, by_workflow={'t'})
        await lease.reconcile()

        owned.set(held={'t'})
        await lease.reconcile()
        await lease.reconcile()

        assert rows.writes == [('t', _STAMP)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('owner', ['workflow', 'process'])
    async def test_a_task_no_longer_held_is_cleared_then_forgotten(self, owner):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        owned.set(held={'t'}, by_workflow={'t'} if owner == 'workflow' else ())
        await lease.reconcile()
        rows.writes.clear()

        owned.set()
        await lease.reconcile()
        await lease.reconcile()
        assert rows.writes == [('t', _CLEAR)]

        owned.set(held={'t'})
        await lease.reconcile()
        assert rows.writes == [('t', _CLEAR), ('t', _STAMP)]

    @pytest.mark.asyncio
    async def test_a_terminal_row_is_neither_stamped_nor_beaten_and_is_cleared_once_unheld(self):
        rows, owned = FakeClaimantRows(statuses={'t': 'done'}), _Owned()
        lease = _lease(rows, owned)
        owned.set(held={'t'})

        await lease.reconcile()
        await lease.refresh()
        assert rows.writes == []

        owned.set()
        await lease.reconcile()
        assert rows.writes == [('t', _CLEAR)]

    @pytest.mark.asyncio
    async def test_a_task_its_workflow_left_on_a_terminal_row_is_no_longer_beaten(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        owned.set(by_workflow={'t'})
        await lease.reconcile()

        rows.statuses['t'] = 'done'
        owned.set(held={'t'})
        await lease.reconcile()
        await lease.refresh()

        assert rows.writes == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    async def test_a_terminal_row_is_never_stamped(self, status):
        rows, owned = FakeClaimantRows(statuses={'t': status}), _Owned()
        lease = _lease(rows, owned)
        owned.set(held={'t'})

        await lease.reconcile()
        await lease.reconcile()

        assert not any('claimant_run_id' in fields for fields in rows.writes_for('t'))

    @pytest.mark.asyncio
    async def test_no_identity_stamps_nothing_until_one_is_known(self):
        rows, owned, identity = FakeClaimantRows(), _Owned(), _Identity(None)
        lease = _lease(rows, owned, identity=identity)
        owned.set(held={'t'})

        await lease.reconcile()
        assert rows.writes == []

        identity.value = _IDENTITY
        await lease.reconcile()
        assert rows.writes == [('t', _STAMP)]

    @pytest.mark.asyncio
    async def test_a_reconcile_waits_for_the_one_holding_the_lease(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        owned.set(held={'t'})
        release = asyncio.Event()

        async def hold(task_id: str) -> None:
            await release.wait()

        rows.status_hook = hold
        finished: list[str] = []
        first = asyncio.create_task(lease.reconcile())
        first.add_done_callback(lambda _: finished.append('first'))
        await _yield_until(lambda: rows.status_reads == ['t'])
        second = asyncio.create_task(lease.reconcile())
        second.add_done_callback(lambda _: finished.append('second'))
        await _yield_until(lambda: False, turns=20)
        assert not second.done()

        release.set()
        await asyncio.gather(first, second)

        assert finished == ['first', 'second']
        assert rows.writes == [('t', _STAMP)]


class TestAStampThatDidNotLand:
    @pytest.mark.asyncio
    async def test_a_stamp_that_did_not_land_is_retried_by_the_next_reconcile(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        rows.fail_writes = {'t': 1}
        owned.set(held={'t'})

        await lease.reconcile()
        assert rows.writes == [('t', _STAMP)]
        assert 't' not in rows.rows

        await lease.refresh()
        assert rows.writes == [('t', _STAMP)]

        await lease.reconcile()
        assert rows.writes == [('t', _STAMP), ('t', _STAMP)]
        assert rows.rows['t'] == _STAMP

        await lease.reconcile()
        assert rows.writes == [('t', _STAMP), ('t', _STAMP)]

    @pytest.mark.asyncio
    async def test_a_failed_restamp_of_a_task_its_workflow_left_is_retried(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        owned.set(held={'t'}, by_workflow={'t'})
        await lease.reconcile()

        rows.fail_writes = {'t': 1}
        owned.set(held={'t'})
        await lease.reconcile()
        await lease.refresh()
        await lease.reconcile()

        assert rows.writes == [('t', _STAMP), ('t', _STAMP)]
        assert rows.rows['t'] == _STAMP

    @virtual_clock_test
    async def test_a_stamp_still_in_flight_is_not_resent_and_is_cleared_again_once_it_lands_after_the_hold(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, call_timeout_secs=20.0)
        release = asyncio.Event()
        rows.write_hook = _strand_the_first_write('t', release)
        try:
            owned.set(held={'t'})
            await lease.reconcile()
            await lease.reconcile()
            await lease.refresh()
            assert rows.writes == []

            owned.set()
            await lease.reconcile()
            assert rows.writes == [('t', _CLEAR)]
        finally:
            release.set()
        await _yield_until(lambda: len(rows.writes) == 2)
        assert rows.writes == [('t', _CLEAR), ('t', _STAMP)]

        await lease.reconcile()
        await lease.reconcile()

        assert rows.writes == [('t', _CLEAR), ('t', _STAMP), ('t', _CLEAR)]
        assert rows.rows['t'] == _CLEAR

    @pytest.mark.asyncio
    async def test_a_real_scheduler_whose_stamp_times_out_is_restamped(self, tmp_path):
        session, owned = _StampTimesOutOnce(), _Owned()
        lease = ClaimantLease(
            rows=Scheduler(OrchestratorConfig(project_root=tmp_path), mcp_session=session),
            ownership=lambda: owned.current,
            identity=lambda: _IDENTITY,
            workflow_identity=owned.workflows.get,
            interval_secs=60.0,
            now=lambda: _NOW,
        )
        owned.set(held={'42'})

        await lease.reconcile()
        assert [write.get('claimant_run_id') for write in session.claimant_writes] == [_IDENTITY]

        await lease.refresh()
        assert len(session.claimant_writes) == 1

        await lease.reconcile()
        assert [write.get('claimant_run_id') for write in session.claimant_writes] == [_IDENTITY, _IDENTITY]

        await lease.reconcile()
        assert len(session.claimant_writes) == 2


def _raise_on_the_first_write(task_id: str):
    """A write hook that raises on *task_id*'s first claimant write only."""
    raised: list[str] = []

    async def fail(written: str) -> None:
        if written == task_id and not raised:
            raised.append(written)
            raise RuntimeError('fused-memory unreachable')

    return fail


class TestAClearThatDidNotLand:
    """Task 5366: a release clear that did not land is retried, never silently forgotten (INV-6)."""

    @staticmethod
    async def _held_and_stamped(
        now: Callable[[], datetime] = lambda: _NOW,
    ) -> tuple[FakeClaimantRows, _Owned, ClaimantLease]:
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, now=now)
        owned.set(held={'t'})
        await lease.reconcile()
        assert rows.rows['t'] == _STAMP
        rows.writes.clear()
        return rows, owned, lease

    @pytest.mark.asyncio
    @pytest.mark.parametrize('failure', ['rejected', 'raised'])
    async def test_a_clear_that_did_not_land_is_retried_by_the_next_reconcile(self, failure):
        rows, owned, lease = await self._held_and_stamped()
        if failure == 'rejected':
            rows.fail_writes = {'t': 1}
        else:
            rows.write_hook = _raise_on_the_first_write('t')

        owned.set()
        await lease.reconcile()
        assert rows.rows['t'] == _STAMP

        await lease.reconcile()
        assert rows.rows['t'] == _CLEAR

        sent = len(rows.writes_for('t'))
        await lease.reconcile()
        assert len(rows.writes_for('t')) == sent

    @pytest.mark.asyncio
    async def test_a_pending_clear_is_dropped_once_the_task_is_held_again(self):
        rows, owned, lease = await self._held_and_stamped()
        rows.fail_writes = {'t': 1}
        owned.set()
        await lease.reconcile()
        assert rows.writes == [('t', _CLEAR)]

        owned.set(held={'t'})
        await lease.reconcile()
        await lease.reconcile()

        assert rows.writes[1:]
        assert all(fields == _STAMP for fields in rows.writes_for('t')[1:])
        assert rows.rows['t'] == _STAMP

    @pytest.mark.asyncio
    async def test_a_burst_of_reconciles_does_not_exhaust_a_clear_inside_the_liveness_ttl(self, caplog):
        clock = _Clock()
        rows, owned, lease = await self._held_and_stamped(now=clock)
        rows.fail_writes = {'t': 1000}
        owned.set()

        with caplog.at_level(logging.ERROR, logger='orchestrator.claimant_lease'):
            for _ in range(20):
                await lease.reconcile()
            clock.advance(CLAIMANT_LIVENESS.dispatch_ttl - timedelta(seconds=1))
            await lease.reconcile()

        assert rows.writes_for('t') == [_CLEAR] * 21
        assert not [record for record in caplog.records if record.levelno == logging.ERROR]

    @pytest.mark.asyncio
    async def test_a_clear_that_never_lands_is_given_up_loudly_once_the_claim_has_aged_past_the_liveness_ttl(
        self, caplog,
    ):
        clock = _Clock()
        rows, owned, lease = await self._held_and_stamped(now=clock)
        rows.fail_writes = {'t': 1000}
        owned.set()

        with caplog.at_level(logging.ERROR, logger='orchestrator.claimant_lease'):
            await lease.reconcile()
            clock.advance(CLAIMANT_LIVENESS.dispatch_ttl)
            for _ in range(3):
                await lease.reconcile()

        assert rows.writes_for('t') == [_CLEAR] * 2
        errors = [record for record in caplog.records if record.levelno == logging.ERROR]
        assert len(errors) == 1
        assert 't' in errors[0].getMessage()
        assert 'status-matches-liveness' in errors[0].getMessage()

    @virtual_clock_test
    async def test_a_clear_interrupted_by_a_cancelled_reconcile_is_sent_by_the_next(self):
        rows, owned, lease = await self._held_and_stamped()
        entered = asyncio.Event()

        async def hang_the_first_clear(task_id: str) -> None:
            if task_id == 't' and not entered.is_set():
                entered.set()
                await asyncio.Event().wait()

        rows.write_hook = hang_the_first_clear
        owned.set()
        interrupted = asyncio.create_task(lease.reconcile())
        await entered.wait()
        interrupted.cancel()
        with pytest.raises(asyncio.CancelledError):
            await interrupted

        await lease.reconcile()

        assert rows.rows['t'] == _CLEAR


class TestALateStampOnAWorkflowOwnedTask:
    """A lease stamp that lands after the task's workflow stamped is followed by a re-assertion of the workflow's identity."""

    @staticmethod
    async def _land_a_late_stamp(
        rows: FakeClaimantRows,
        owned: _Owned,
        lease: ClaimantLease,
        *,
        workflow_built: bool = True,
        also_held: Iterable[str] = (),
    ) -> None:
        others = frozenset(also_held)
        release = asyncio.Event()
        rows.write_hook = _strand_the_first_write('t', release)
        try:
            owned.set(held={'t', *others})
            await lease.reconcile()
            owned.set(held=others, by_workflow={'t'})
            await lease.reconcile()
            if workflow_built:
                owned.workflows['t'] = _WORKFLOW
                rows.rows['t'] = dict(_WORKFLOW_STAMP)
        finally:
            release.set()
        await _yield_until(lambda: rows.rows.get('t', {}).get('claimant_run_id') == _IDENTITY)
        assert rows.rows['t']['claimant_run_id'] == _IDENTITY
        assert sorted(rows.writes) == sorted([('t', _STAMP), *((other, _STAMP) for other in others)])

    @pytest.mark.defect('followup:10941:767341d8e8fdc629')
    @virtual_clock_test
    async def test_the_workflow_identity_is_reasserted_over_a_late_lease_stamp(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, call_timeout_secs=20.0)
        await self._land_a_late_stamp(rows, owned, lease)

        await lease.reconcile()

        assert rows.rows['t'] == _WORKFLOW_STAMP
        assert rows.writes == [('t', _STAMP), ('t', _WORKFLOW_STAMP)]

        await lease.reconcile()
        await lease.refresh()

        assert rows.writes == [('t', _STAMP), ('t', _WORKFLOW_STAMP), ('t', _HEARTBEAT)]

    @virtual_clock_test
    async def test_a_stamp_that_lands_before_the_workflow_is_built_is_not_followed_by_a_reassertion(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, call_timeout_secs=20.0)
        await self._land_a_late_stamp(rows, owned, lease, workflow_built=False)
        await lease.reconcile()

        owned.workflows['t'] = _WORKFLOW
        rows.rows['t'] = dict(_WORKFLOW_STAMP)
        await lease.reconcile()

        assert not any(fields.get('claimant_run_id') == _WORKFLOW for fields in rows.writes_for('t'))
        assert rows.rows['t'] == _WORKFLOW_STAMP

    @virtual_clock_test
    async def test_a_reassertion_that_did_not_land_is_retried(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, call_timeout_secs=20.0)
        await self._land_a_late_stamp(rows, owned, lease)
        rows.fail_writes = {'t': 1}

        await lease.reconcile()
        await lease.reconcile()

        assert rows.writes[1:] == [('t', _WORKFLOW_STAMP), ('t', _WORKFLOW_STAMP)]
        assert rows.rows['t'] == _WORKFLOW_STAMP

        await lease.reconcile()
        assert len(rows.writes) == 3

    @virtual_clock_test
    async def test_a_held_task_whose_workflow_left_before_its_reassertion_landed_gets_the_lease_identity(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, call_timeout_secs=20.0)
        await self._land_a_late_stamp(rows, owned, lease)
        rows.fail_writes = {'t': 1}
        await lease.reconcile()

        owned.set(held={'t'})
        del owned.workflows['t']
        await lease.reconcile()

        assert rows.writes[-1] == ('t', _STAMP)
        assert rows.rows['t'] == _STAMP

    @virtual_clock_test
    async def test_a_late_reassertion_of_a_previous_workflow_is_followed_by_the_redispatched_workflow_identity(self):
        redispatched_stamp = {'claimant_run_id': 'run-1/t-session-2/pid=4242', 'heartbeat_at': _BEAT}
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, call_timeout_secs=20.0)
        await self._land_a_late_stamp(rows, owned, lease)
        release = asyncio.Event()
        rows.write_hook = _strand_the_first_write('t', release)
        try:
            await lease.reconcile()
            owned.workflows['t'] = redispatched_stamp['claimant_run_id']
            rows.rows['t'] = dict(redispatched_stamp)
        finally:
            release.set()
        await _yield_until(lambda: rows.rows['t'] == _WORKFLOW_STAMP)
        assert rows.writes == [('t', _STAMP), ('t', _WORKFLOW_STAMP)]

        await lease.reconcile()

        assert rows.writes[2:] == [('t', redispatched_stamp)]
        assert rows.rows['t'] == redispatched_stamp

    @pytest.mark.defect('followup:10941:767341d8e8fdc629')
    @pytest.mark.defect('review:13491:b58f50b71bc3')
    @virtual_clock_test
    async def test_a_late_stamp_seen_by_a_reconcile_cancelled_mid_clear_is_still_overridden(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, call_timeout_secs=20.0)
        await self._land_a_late_stamp(rows, owned, lease, also_held={'u'})

        clear_stranded, release_u = asyncio.Event(), asyncio.Event()

        async def strand_the_clear(task_id: str) -> None:
            if task_id == 'u':
                clear_stranded.set()
                await ignore_cancels_until(release_u)

        rows.write_hook = strand_the_clear
        owned.set(by_workflow={'t'})
        cancelled_reconcile = asyncio.create_task(lease.reconcile())
        try:
            await clear_stranded.wait()
            cancelled_reconcile.cancel()
            with pytest.raises(asyncio.CancelledError):
                await cancelled_reconcile
        finally:
            release_u.set()

        await lease.reconcile()

        assert rows.rows['t'] == _WORKFLOW_STAMP


class TestRefresh:
    @pytest.mark.asyncio
    async def test_refresh_writes_only_the_heartbeat_of_every_recorded_task(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        owned.set(held={'process', 'gone'}, by_workflow={'workflow'})
        await lease.reconcile()
        owned.set(held={'process'}, by_workflow={'workflow'})
        await lease.reconcile()
        rows.writes.clear()

        await lease.refresh()

        assert sorted(rows.writes) == [('process', _HEARTBEAT), ('workflow', _HEARTBEAT)]

    @pytest.mark.asyncio
    async def test_one_slow_heartbeat_does_not_hold_back_the_others(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        owned.set(held={'slow', 'b', 'c'})
        await lease.reconcile()
        rows.writes.clear()
        release = asyncio.Event()

        async def hold_slow(task_id: str) -> None:
            if task_id == 'slow':
                await release.wait()

        rows.write_hook = hold_slow
        refresh = asyncio.create_task(lease.refresh())
        try:
            await _yield_until(lambda: len(rows.writes) == 2)
            assert {task_id for task_id, _ in rows.writes} == {'b', 'c'}
            assert not refresh.done()
        finally:
            release.set()
        await refresh

        assert {task_id for task_id, _ in rows.writes} == {'slow', 'b', 'c'}


class TestStop:
    @pytest.mark.asyncio
    async def test_a_stopped_lease_writes_nothing_even_when_ownership_ends(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned)
        owned.set(held={'t'})
        await lease.reconcile()
        rows.writes.clear()

        await lease.stop()
        owned.set()
        await lease.reconcile()
        await lease.refresh()
        await lease.tick()

        assert rows.writes == []

    def test_the_lease_is_a_lifecycle_service(self):
        lease = _lease(FakeClaimantRows(), _Owned())
        assert isinstance(lease, LifecycleService)
        assert lease.name == 'claimant-lease'

    @virtual_clock_test
    async def test_a_started_lease_ticks_every_interval_until_stopped(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, interval_secs=60.0)
        owned.set(held={'t'})

        lease.start()
        try:
            await asyncio.sleep(59.0)
            assert rows.writes == []
            await asyncio.sleep(2.0)
            assert rows.writes == [('t', _STAMP), ('t', _HEARTBEAT)]
        finally:
            await lease.stop()
        await asyncio.sleep(600.0)

        assert len(rows.writes) == 2


class TestBoundedRowCalls:
    @virtual_clock_test
    async def test_a_stranded_row_call_is_abandoned_at_the_bound(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, call_timeout_secs=20.0)
        release = asyncio.Event()
        rows.write_hook = _strand_the_first_write('stuck', release)
        loop = asyncio.get_running_loop()
        try:
            owned.set(held={'stuck'})
            started = loop.time()
            await lease.reconcile()
            assert loop.time() - started == pytest.approx(20.0)

            owned.set(held={'free'})
            await asyncio.wait_for(lease.reconcile(), timeout=1.0)
            assert rows.writes == [('stuck', _CLEAR), ('free', _STAMP)]
        finally:
            release.set()

    @virtual_clock_test
    async def test_cancelling_a_reconcile_stranded_in_a_row_call_returns_promptly(self):
        rows, owned = FakeClaimantRows(), _Owned()
        lease = _lease(rows, owned, call_timeout_secs=20.0)
        release = asyncio.Event()
        rows.write_hook = _strand_the_first_write('stuck', release)
        try:
            owned.set(held={'stuck'})
            reconcile = asyncio.create_task(lease.reconcile())
            await asyncio.sleep(1.0)
            reconcile.cancel()
            done, _ = await asyncio.wait({reconcile}, timeout=1.0)
            assert reconcile in done

            owned.set(held={'free'})
            await asyncio.wait_for(lease.reconcile(), timeout=1.0)
            assert rows.writes == [('stuck', _CLEAR), ('free', _STAMP)]
        finally:
            release.set()
