"""The UsageGate's public test seam (S20 ι).

``UsageGate.account_snapshot()`` reads every account's state as frozen copies,
and ``UsageGate.reopen_expired_caps(now=...)`` is the clock's public edge out of
CAPPED. ``shared.testing.drive_to`` puts an account in a chosen phase through
those and the gate's other public calls, never by writing ``phase``. And
``AccountState``'s four phase flags are read-only views of ``phase``.

Every gate here is real (``_usage_gate_test_helpers.make_gate``: reset-wait off,
``_run_probe`` stubbed), and its state moves only through public calls.
"""

from __future__ import annotations

import dataclasses
import json
import operator
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from _usage_gate_test_helpers import SCOPE, make_gate, make_mock_cost_store

import shared.testing
from shared.account_state import AccountPhase, AccountSnapshot, AccountState, PoolFrozen
from shared.cli_result import AgentResult
from shared.testing import (
    claim_probe,
    drive_to,
    observe_alone,
    snapshot_of,
)
from shared.testing_reserve import PROTECTED, RESERVE_ACCOUNT, ReserveClock, reserve_gate
from shared.usage_gate import AccountVerdict, InvokeSlot, UsageGate

_MONTHS = ('Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec')


def _future_minute(hours: int = 2) -> datetime:
    """A whole-minute UTC instant *hours* from now."""
    return (datetime.now(UTC) + timedelta(hours=hours)).replace(second=0, microsecond=0)


def _cap_banner(resets_at: datetime | None) -> str:
    """The CLI's cap banner, naming *resets_at* in its dated form when given."""
    banner = "You've hit your usage limit"
    if resets_at is None:
        return banner
    hour = resets_at.hour % 12 or 12
    meridiem = 'AM' if resets_at.hour < 12 else 'PM'
    return (
        f'{banner} · resets {_MONTHS[resets_at.month - 1]} {resets_at.day}, '
        f'{hour}:{resets_at.minute:02d}{meridiem} (UTC)'
    )


def _cap_result(resets_at: datetime | None = None) -> AgentResult:
    return AgentResult(success=False, output='', stderr=_cap_banner(resets_at))


async def _account_events(
    gate: UsageGate, store: AsyncMock, event_type: str,
) -> list[tuple[str, dict[str, object]]]:
    """The ``(account_name, details)`` of every *event_type* row *gate* wrote to *store*.

    Gate events are fire-and-forget tasks, so this first waits on ``UsageGate.flush_events``
    until every event write the gate owes has landed.
    """
    await gate.flush_events()
    return [
        (call.kwargs['account_name'], json.loads(call.kwargs['details']))
        for call in store.save_account_event.call_args_list
        if call.kwargs['event_type'] == event_type
    ]


class TestAccountSnapshot:
    def test_fresh_gate_reads_every_account_available_in_roster_order(self) -> None:
        gate = make_gate(['a', 'b'])

        snapshots = gate.account_snapshot()

        assert isinstance(snapshots, tuple)
        assert all(isinstance(s, AccountSnapshot) for s in snapshots)
        assert tuple(s.name for s in snapshots) == gate.account_names == ('a', 'b')
        for snap in snapshots:
            assert snap.phase is AccountPhase.AVAILABLE
            assert snap.resets_at is None
            assert snap.near_cap is False
            assert dict(snap.scope_caps) == {}

    async def test_a_snapshot_is_a_copy_taken_when_asked(self) -> None:
        gate = make_gate(['a', 'b'])
        reset = _future_minute()
        before = gate.account_snapshot()

        async with gate.invoke_slot() as slot:
            slot.observe(_cap_result(reset))

        after = gate.account_snapshot()
        assert after[0].name == 'a'
        assert after[0].phase is AccountPhase.CAPPED
        assert after[0].resets_at == reset
        assert after[1].phase is AccountPhase.AVAILABLE
        assert before[0].phase is AccountPhase.AVAILABLE
        assert before[0].resets_at is None

    def test_a_snapshot_field_cannot_be_reassigned(self) -> None:
        snap = make_gate(['a']).account_snapshot()[0]

        pytest.raises(dataclasses.FrozenInstanceError, setattr, snap, 'phase', AccountPhase.CAPPED)

    async def test_snapshots_hash_and_equal_ones_collapse_in_a_set(self) -> None:
        gate = make_gate(['a', 'b'], scoped_cap_models=[SCOPE])
        async with gate.invoke_slot(model=SCOPE) as slot:
            slot.observe(_cap_result())
        first, second = gate.account_snapshot(), gate.account_snapshot()

        assert {*first, *second} == set(first)
        assert len(set(first)) == 2
        assert {first[0]: 'a'}[second[0]] == 'a'
        assert dataclasses.replace(first[0], scope_caps={}) != first[0]

    async def test_scope_caps_are_read_only_copies(self) -> None:
        gate = make_gate(['a', 'b'], scoped_cap_models=[SCOPE])

        async with gate.invoke_slot(model=SCOPE) as slot:
            slot.observe(_cap_result())

        snap = gate.account_snapshot()[0]
        assert snap.phase is AccountPhase.AVAILABLE
        assert snap.scope_caps[SCOPE].capped is True
        pytest.raises(
            TypeError, operator.setitem, snap.scope_caps, SCOPE, dataclasses.replace(snap.scope_caps[SCOPE])
        )

        copy = snap.scope_caps[SCOPE]
        copy.near_cap = True

        assert gate.account_snapshot()[0].scope_caps[SCOPE].near_cap is False


def _cap_by_lease(gate: UsageGate, name: str, resets_at: datetime | None) -> None:
    """Cap *name* by leasing it alone and observing a real cap banner on its slot."""
    others = [n for n in gate.account_names if n != name]
    lease = gate.try_lease(exclude=others)
    assert lease is not None and lease.name == name
    InvokeSlot(gate, lease).observe(_cap_result(resets_at))


def _phases(gate: UsageGate) -> dict[str, AccountPhase]:
    return {snap.name: snap.phase for snap in gate.account_snapshot()}


class TestReopenExpiredCaps:
    def test_wall_clock_before_the_reset_reopens_nothing(self) -> None:
        gate = make_gate(['a', 'b'])
        _cap_by_lease(gate, 'a', _future_minute())

        assert gate.reopen_expired_caps() is False
        assert _phases(gate) == {'a': AccountPhase.CAPPED, 'b': AccountPhase.AVAILABLE}

    def test_the_clock_at_the_reset_reopens_the_cap_while_another_account_is_open(self) -> None:
        gate = make_gate(['a', 'b'])
        reset = _future_minute()
        _cap_by_lease(gate, 'a', reset)

        assert gate.reopen_expired_caps(now=reset) is True
        assert _phases(gate) == {'a': AccountPhase.PROBING, 'b': AccountPhase.AVAILABLE}

    def test_a_cap_with_no_known_reset_stays_capped_whatever_the_clock(self) -> None:
        gate = make_gate(['a', 'b'])
        _cap_by_lease(gate, 'a', None)

        far = datetime.now(UTC) + timedelta(days=3650)
        assert gate.reopen_expired_caps(now=far) is False
        assert _phases(gate)['a'] is AccountPhase.CAPPED

    def test_the_swept_account_is_one_selection_claims(self) -> None:
        gate = make_gate(['a', 'b'])
        reset = _future_minute()
        _cap_by_lease(gate, 'a', reset)
        gate.reopen_expired_caps(now=reset)

        lease = gate.try_lease(exclude=['b'])

        assert lease is not None and lease.name == 'a'
        assert _phases(gate)['a'] is AccountPhase.PROBE_IN_FLIGHT


class TestDriveTo:
    """``shared.testing.drive_to`` reaches a phase only through the gate's public calls (B14)."""

    async def test_a_driven_cap_reads_as_a_real_cap_hit(self) -> None:
        driven, observed = make_gate(['a', 'b']), make_gate(['a', 'b'])

        drive_to(driven, 'a', AccountPhase.CAPPED)
        async with observed.invoke_slot() as slot:
            slot.observe(AgentResult(
                success=False, output='', stderr="You've hit your usage limit · upgrade your plan",
            ))

        assert driven.account_snapshot() == observed.account_snapshot()

    async def test_a_driven_cap_with_a_reset_reads_as_a_real_banner_naming_it(self) -> None:
        driven, observed = make_gate(['a', 'b']), make_gate(['a', 'b'])
        reset = _future_minute()

        drive_to(driven, 'a', AccountPhase.CAPPED, resets_at=reset)
        async with observed.invoke_slot() as slot:
            slot.observe(_cap_result(reset))

        assert driven.account_snapshot() == observed.account_snapshot()
        assert driven.account_snapshot()[0].resets_at == reset

    @pytest.mark.parametrize('phase', list(AccountPhase))
    def test_every_phase_is_reachable_from_a_fresh_account(self, phase: AccountPhase) -> None:
        gate = make_gate(['a', 'b'])

        reached = drive_to(gate, 'a', phase)

        assert reached.phase is phase
        assert reached == gate.account_snapshot()[0]
        assert gate.account_snapshot()[1].phase is AccountPhase.AVAILABLE

    async def test_a_driven_cap_freezes_a_one_account_pool(self) -> None:
        gate = make_gate(['a'])

        drive_to(gate, 'a', AccountPhase.CAPPED)

        assert gate.is_paused
        with pytest.raises(PoolFrozen):
            await gate.before_invoke(park=False)

    async def test_a_cap_with_a_known_reset_drives_back_open(self) -> None:
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=_future_minute())

        assert drive_to(gate, 'a', AccountPhase.PROBING).phase is AccountPhase.PROBING
        assert drive_to(gate, 'a', AccountPhase.AVAILABLE).phase is AccountPhase.AVAILABLE
        lease = await gate.before_invoke(park=False)

        assert lease is not None and lease.name == 'a'

    def test_a_same_phase_drive_takes_no_edge(self) -> None:
        gate = make_gate(['a', 'b'])
        reset = _future_minute()
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)
        lease = gate.try_lease(exclude=['a'])
        assert lease is not None
        before = gate.account_snapshot()

        assert drive_to(gate, 'a', AccountPhase.CAPPED) == before[0]
        assert drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset) == before[0]
        assert drive_to(gate, 'b', AccountPhase.AVAILABLE) == before[1]
        assert gate.account_snapshot() == before
        assert gate.lease_is_current(lease)

    def test_a_capped_account_is_not_redriven_to_another_reset(self) -> None:
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=_future_minute())

        with pytest.raises(ValueError, match="'a'"):
            drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=_future_minute(hours=3))

    @pytest.mark.parametrize(
        ('setup', 'target'),
        [
            pytest.param(AccountPhase.AUTH_FAILED, AccountPhase.AVAILABLE, id='auth_failed-to-available'),
            pytest.param(AccountPhase.PROBE_IN_FLIGHT, AccountPhase.AVAILABLE, id='claim-to-available'),
            pytest.param(AccountPhase.CAPPED, AccountPhase.PROBING, id='unknown-reset-to-probing'),
            pytest.param(AccountPhase.CAPPED, AccountPhase.AUTH_FAILED, id='capped-to-auth_failed'),
        ],
    )
    def test_a_route_with_no_public_edge_is_refused(
        self, setup: AccountPhase, target: AccountPhase,
    ) -> None:
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', setup)
        before = gate.account_snapshot()

        with pytest.raises(ValueError) as refused:
            drive_to(gate, 'a', target)

        message = str(refused.value)
        assert "'a'" in message
        assert setup.value in message
        assert target.value in message
        assert gate.account_snapshot() == before

    def test_an_unknown_account_is_refused(self) -> None:
        gate = make_gate(['a', 'b'])

        with pytest.raises(ValueError) as refused:
            drive_to(gate, 'zz', AccountPhase.CAPPED)

        assert "'zz'" in str(refused.value)
        assert AccountPhase.CAPPED.value in str(refused.value)

    def test_a_reset_the_clock_would_share_with_another_cap_is_refused(self) -> None:
        gate = make_gate(['a', 'b'])
        reset = _future_minute()
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)
        drive_to(gate, 'b', AccountPhase.CAPPED, resets_at=reset)
        before = gate.account_snapshot()

        with pytest.raises(ValueError, match="'b'"):
            drive_to(gate, 'a', AccountPhase.PROBING)

        assert gate.account_snapshot() == before

    @pytest.mark.defect('review:9857:8869b1d08c8a')
    def test_an_uncapped_account_probes_past_a_later_cap_on_another_account(self) -> None:
        gate = make_gate(['a', 'b'])
        b_reset = _future_minute(hours=2)
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=_future_minute(hours=3))
        drive_to(gate, 'a', AccountPhase.AVAILABLE)
        drive_to(gate, 'b', AccountPhase.CAPPED, resets_at=b_reset)

        reached = drive_to(gate, 'a', AccountPhase.PROBING)

        assert reached.phase is AccountPhase.PROBING
        b = gate.account_snapshot()[1]
        assert (b.name, b.phase, b.resets_at) == ('b', AccountPhase.CAPPED, b_reset)

    @pytest.mark.parametrize(
        ('resets_at', 'target'),
        [
            pytest.param(_future_minute().replace(tzinfo=None), AccountPhase.CAPPED, id='naive'),
            pytest.param(_future_minute().replace(second=30), AccountPhase.CAPPED, id='sub-minute'),
            pytest.param(_future_minute(hours=-2), AccountPhase.CAPPED, id='past'),
            pytest.param(_future_minute(), AccountPhase.AUTH_FAILED, id='not-a-cap'),
        ],
    )
    def test_a_reset_the_banner_cannot_carry_is_refused(
        self, resets_at: datetime, target: AccountPhase,
    ) -> None:
        gate = make_gate(['a', 'b'])

        with pytest.raises(ValueError) as refused:
            drive_to(gate, 'a', target, resets_at=resets_at)

        assert resets_at.isoformat() in str(refused.value)
        assert gate.account_snapshot()[0].phase is AccountPhase.AVAILABLE

    def test_the_reserve_is_driven_inside_its_protected_window(self, tmp_path) -> None:
        gate = reserve_gate(tmp_path, clock=ReserveClock(PROTECTED))
        assert gate.try_lease(exclude=[n for n in gate.account_names if n != RESERVE_ACCOUNT]) is None

        reached = drive_to(gate, RESERVE_ACCOUNT, AccountPhase.CAPPED)

        assert reached.phase is AccountPhase.CAPPED

    async def test_a_reserve_drive_is_recorded_as_the_essential_work_it_leased_as(
        self, tmp_path,
    ) -> None:
        store = make_mock_cost_store()
        gate = reserve_gate(tmp_path, clock=ReserveClock(PROTECTED))
        gate.attach_cost_store(store)

        drive_to(gate, RESERVE_ACCOUNT, AccountPhase.CAPPED)

        served = await _account_events(gate, store, 'reserve_served')
        assert [(name, details['kind']) for name, details in served] == [
            (RESERVE_ACCOUNT, 'essential')
        ]


class TestClaimProbe:
    def test_the_claim_is_handed_to_the_test_which_settles_it(self) -> None:
        gate = make_gate(['a', 'b'])

        lease = claim_probe(gate, 'a')

        assert lease.name == 'a'
        assert gate.lease_is_current(lease)
        assert _phases(gate) == {'a': AccountPhase.PROBE_IN_FLIGHT, 'b': AccountPhase.AVAILABLE}
        InvokeSlot(gate, lease).observe(AgentResult(success=True, output=''))
        assert _phases(gate)['a'] is AccountPhase.AVAILABLE

    def test_the_holder_can_release_the_claim_opening_the_account(self) -> None:
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=_future_minute())

        lease = claim_probe(gate, 'a')
        assert _phases(gate) == {'a': AccountPhase.PROBE_IN_FLIGHT}
        gate.release_probe_slot(lease.token)

        assert _phases(gate) == {'a': AccountPhase.AVAILABLE}

    def test_a_claim_held_elsewhere_is_refused_naming_claim_probe(self) -> None:
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.PROBE_IN_FLIGHT)
        before = gate.account_snapshot()

        with pytest.raises(ValueError, match=AccountPhase.PROBE_IN_FLIGHT.value) as refused:
            claim_probe(gate, 'a')

        assert "'a'" in str(refused.value)
        assert 'claim_probe' in str(refused.value)
        assert gate.account_snapshot() == before


class TestSnapshotOf:
    """``shared.testing.snapshot_of`` reads one account's state by name."""

    def test_it_reads_the_named_accounts_snapshot(self) -> None:
        gate = make_gate(['a', 'b'])
        reset = _future_minute()
        drive_to(gate, 'b', AccountPhase.CAPPED, resets_at=reset)

        b = snapshot_of(gate, 'b')

        assert b == next(snap for snap in gate.account_snapshot() if snap.name == 'b')
        assert (b.phase, b.resets_at) == (AccountPhase.CAPPED, reset)
        assert snapshot_of(gate, 'a').phase is AccountPhase.AVAILABLE

    def test_it_is_a_copy_a_later_edge_does_not_change(self) -> None:
        gate = make_gate(['a', 'b'])
        before = snapshot_of(gate, 'a')

        drive_to(gate, 'a', AccountPhase.CAPPED)

        assert before.phase is AccountPhase.AVAILABLE

    def test_an_unknown_account_is_refused_naming_the_roster(self) -> None:
        gate = make_gate(['a', 'b'])

        with pytest.raises(LookupError) as refused:
            snapshot_of(gate, 'zz')

        assert "'zz'" in str(refused.value)
        assert str(list(gate.account_names)) in str(refused.value)

    def test_it_is_part_of_the_public_surface(self) -> None:
        assert 'snapshot_of' in shared.testing.__all__


class TestObserveAlone:
    """``shared.testing.observe_alone`` observes one result on a slot leasing the named account."""

    def test_the_named_account_takes_the_verdict_and_no_other_does(self) -> None:
        gate = make_gate(['a', 'b'])

        decision = observe_alone(gate, 'b', _cap_result())

        assert (decision.verdict, decision.account_name) == (AccountVerdict.CAPPED, 'b')
        assert snapshot_of(gate, 'b').phase is AccountPhase.CAPPED
        assert snapshot_of(gate, 'a').phase is AccountPhase.AVAILABLE

    def test_a_cap_on_a_scoped_slot_caps_the_scope_not_the_account(self) -> None:
        gate = make_gate(['a'])

        decision = observe_alone(gate, 'a', _cap_result(), scope=SCOPE)

        assert (decision.verdict, decision.scope) == (AccountVerdict.CAPPED, SCOPE)
        snap = snapshot_of(gate, 'a')
        assert snap.phase is AccountPhase.AVAILABLE
        assert snap.scope_caps[SCOPE].capped

    def test_an_account_the_gate_will_not_lease_is_refused_naming_it(self) -> None:
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'b', AccountPhase.CAPPED)
        before = gate.account_snapshot()

        with pytest.raises(ValueError, match="'b' could not be leased alone"):
            observe_alone(gate, 'b', _cap_result())

        assert gate.account_snapshot() == before  # nothing was observed on 'a' instead

    def test_it_and_the_loop_helpers_are_part_of_the_public_surface(self) -> None:
        public = set(shared.testing.__all__)

        assert {'observe_alone', 'let_tasks_run', 'pass_a_clock_tick', 'TaskWatch'} <= public


_FLAG_PHASES = {
    'capped': AccountPhase.CAPPED,
    'probing': AccountPhase.PROBING,
    'probe_in_flight': AccountPhase.PROBE_IN_FLIGHT,
    'auth_failed': AccountPhase.AUTH_FAILED,
}


class TestAccountStatePhaseViews:
    """B14: the four phase flags are read-only views of ``phase``.

    Only ``UsageGate._transition`` writes ``phase``; a test puts an account in
    a phase with ``drive_to``, never by assigning a flag.
    """

    @pytest.mark.parametrize('flag', list(_FLAG_PHASES))
    def test_a_flag_cannot_be_assigned(self, flag: str) -> None:
        acct = AccountState(name='a', token='t')

        with pytest.raises(AttributeError):
            setattr(acct, flag, True)

        assert acct.phase is AccountPhase.AVAILABLE

    @pytest.mark.parametrize('flag', list(_FLAG_PHASES))
    def test_a_flag_reads_its_phase_and_only_its_phase(self, flag: str) -> None:
        acct = AccountState(name='a', token='t', phase=_FLAG_PHASES[flag])

        assert {name: getattr(acct, name) for name in _FLAG_PHASES} == {
            name: name == flag for name in _FLAG_PHASES
        }
