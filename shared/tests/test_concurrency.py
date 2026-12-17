"""Exhaustive concurrency tests for UsageGate.

Tests race conditions, thundering herd prevention, gate open/close semantics,
probe slot contention, shutdown races, and rapid cap/uncap cycling.

Every gate is real and moved only through its public calls:
``shared.testing.drive_to`` / ``claim_probe``, a lease's observed result,
``reopen_expired_caps`` standing in for the clock, and the gate's own resume
loop bounded by a ``SleepRecorder`` and a fake probe CLI. State is read with
``shared.testing.snapshot_of``; a closed gate is a ``before_invoke`` task still
parked after the loop has run every other task.
"""

from __future__ import annotations

import asyncio
import os
from datetime import timedelta
from unittest.mock import AsyncMock, patch

import pytest
from _usage_gate_seam import (
    SERVED,
    RecordingCostStore,
    SleepRecorder,
    TaskWatch,
    install_probe_cli,
    pass_a_clock_tick,
    pin_inert_probe_cli,
    reset_ahead,
    token_for,
)

from shared.cli_result import AgentResult
from shared.config_models import AccountConfig, UsageCapConfig
from shared.testing import claim_probe, drive_to, snapshot_of
from shared.usage_gate import (
    AccountLease,
    AccountPhase,
    AccountVerdict,
    Decision,
    InvokeSlot,
    SessionBudgetExhausted,
    UsageGate,
)

pytestmark = pytest.mark.medium

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _inert_probe_cli(tmp_path, monkeypatch):
    """Pin the probe's CLI at a fake with no answers, so no probe reaches the real claude."""
    pin_inert_probe_cli(tmp_path, monkeypatch)


def make_gate(
    account_names: list[str],
    *,
    cost_store=None,
    wait_for_reset: bool = False,
    session_budget_usd: float | None = None,
    probe_interval_secs: int = 300,
    max_probe_interval_secs: int = 1800,
) -> UsageGate:
    acct_cfgs = []
    env_vars: dict[str, str] = {}
    for name in account_names:
        env_key = f'TEST_TOKEN_{name.upper().replace("-", "_")}'
        env_vars[env_key] = token_for(name)
        acct_cfgs.append(AccountConfig(name=name, oauth_token_env=env_key))
    config = UsageCapConfig(
        accounts=acct_cfgs,
        wait_for_reset=wait_for_reset,
        session_budget_usd=session_budget_usd,
        probe_interval_secs=probe_interval_secs,
        max_probe_interval_secs=max_probe_interval_secs,
    )
    with patch.dict(os.environ, env_vars):
        gate = UsageGate(config, cost_store=cost_store)
    return gate


def make_held_cost_store() -> AsyncMock:
    """A cost store whose every write waits until cancelled: each row stays in flight."""

    async def held_save(**_row: object) -> None:
        await asyncio.Event().wait()

    store = AsyncMock()
    store.save_account_event = AsyncMock(side_effect=held_save)
    return store


def all_tokens(gate: UsageGate) -> set[str]:
    """Return the set of every account's token in a gate."""
    return {token_for(name) for name in gate.account_names}


async def let_tasks_run() -> None:
    """Yield to the event loop until every runnable task has reached its next wait."""
    for _ in range(5):
        await asyncio.sleep(0)


def capped_turn(resets_in: str) -> AgentResult:
    """A failed turn whose stderr is the cap banner, resetting in *resets_in* (e.g. '3h')."""
    return AgentResult(
        success=False, output='', stderr=f"You've hit your usage limit · resets in {resets_in}",
    )


def observe_cap(gate: UsageGate, name: str, resets_in: str) -> Decision:
    """Lease account *name* alone and observe a cap resetting in *resets_in* on its slot."""
    lease = gate.try_lease(exclude=[other for other in gate.account_names if other != name])
    assert lease is not None and lease.name == name
    return InvokeSlot(gate, lease).observe(capped_turn(resets_in))


# ---------------------------------------------------------------------------
# TestConcurrentBeforeInvoke
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestConcurrentBeforeInvoke:
    """Concurrent before_invoke calls must be serialized and never deadlock."""

    async def test_10_tasks_3_accounts_all_get_valid_tokens(self):
        """10 tasks call before_invoke simultaneously with 3 uncapped accounts.

        All must get valid tokens and no crashes.
        """
        gate = make_gate(['a', 'b', 'c'])
        valid = all_tokens(gate)

        async def call():
            return await gate.before_invoke()

        tasks = [asyncio.create_task(call()) for _ in range(10)]
        results = await asyncio.gather(*tasks)

        assert len(results) == 10
        for token in results:
            assert token is not None
            assert token.token in valid

    async def test_10_tasks_1_account_all_get_same_token(self):
        """10 tasks with 1 account available: all get the same token (serialized)."""
        gate = make_gate(['solo'])
        expected = token_for('solo')

        tasks = [asyncio.create_task(gate.before_invoke()) for _ in range(10)]
        results = await asyncio.gather(*tasks)

        assert all(t is not None and t.token == expected for t in results)

    async def test_5_tasks_2_accounts_tokens_distributed(self):
        """5 tasks with 2 accounts: each task gets one of the 2 tokens."""
        gate = make_gate(['x', 'y'])
        valid = all_tokens(gate)

        tasks = [asyncio.create_task(gate.before_invoke()) for _ in range(5)]
        results = await asyncio.gather(*tasks)

        for token in results:
            assert token is not None
            assert token.token in valid

    async def test_50_tasks_burst_no_deadlock(self):
        """50 tasks burst: all complete without deadlock."""
        gate = make_gate(['a', 'b', 'c'])

        tasks = [asyncio.create_task(gate.before_invoke()) for _ in range(50)]
        results = await asyncio.gather(*tasks)

        assert len(results) == 50
        valid = all_tokens(gate)
        for token in results:
            assert token is not None
            assert token.token in valid

    async def test_cap_mid_flight(self):
        """Tasks calling before_invoke while another task caps an account mid-flight.

        Start several tasks, then cap an account between iterations. All tasks
        must still complete with valid tokens.
        """
        gate = make_gate(['primary', 'backup'])
        valid = all_tokens(gate)
        results: list[AccountLease | None] = []
        started = asyncio.Event()

        async def slow_caller(idx: int):
            if idx == 0:
                started.set()
            token = await gate.before_invoke()
            results.append(token)
            return token

        async def capper():
            await started.wait()
            # Give tasks a chance to enter before_invoke
            await asyncio.sleep(0)
            drive_to(gate, 'primary', AccountPhase.CAPPED)

        tasks = [asyncio.create_task(slow_caller(i)) for i in range(5)]
        tasks.append(asyncio.create_task(capper()))

        await asyncio.gather(*tasks, return_exceptions=True)

        for token in results:
            assert token is not None
            assert token.token in valid


# ---------------------------------------------------------------------------
# TestProbeSlotContention
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestProbeSlotContention:
    """Probe slot mechanism: exactly one task claims the slot, others block."""

    async def test_one_claims_probe_slot_others_block(self):
        """Account in PROBING, then six before_invoke calls.

        The first claims the probe slot (the account goes PROBE_IN_FLIGHT);
        the other five park until the claim is confirmed.
        """
        gate = make_gate(['acct'])
        drive_to(gate, 'acct', AccountPhase.PROBING)

        claim = await gate.before_invoke()
        assert claim is not None and claim.name == 'acct'
        assert snapshot_of(gate, 'acct').phase is AccountPhase.PROBE_IN_FLIGHT

        blocked_tasks = [asyncio.create_task(gate.before_invoke()) for _ in range(5)]
        await let_tasks_run()

        assert not any(t.done() for t in blocked_tasks), 'a caller got past the held probe claim'

        # Clean up: confirm OK to unblock
        gate.confirm_account_ok(claim.token)
        results = await asyncio.gather(*blocked_tasks)
        assert all(r is not None and r.token == token_for('acct') for r in results)

    async def test_confirm_account_ok_unblocks_waiters(self):
        """confirm_account_ok() on the claim opens the account: blocked tasks proceed."""
        gate = make_gate(['acct'])
        drive_to(gate, 'acct', AccountPhase.PROBING)

        # Claim probe slot
        claim = await gate.before_invoke()
        assert claim is not None
        assert gate.probe_in_flight_account_names == ('acct',)

        # Start blocked tasks
        blocked = [asyncio.create_task(gate.before_invoke()) for _ in range(3)]
        await let_tasks_run()

        for t in blocked:
            assert not t.done()

        # Confirm OK
        gate.confirm_account_ok(claim.token)

        results = await asyncio.gather(*blocked)
        assert len(results) == 3
        assert all(r is not None and r.token == token_for('acct') for r in results)
        assert gate.probe_in_flight_account_names == ()
        assert snapshot_of(gate, 'acct').phase is AccountPhase.AVAILABLE

    async def test_probe_slot_claim_is_atomic(self):
        """Probe slot claim is atomic: no race between the PROBING check and the claim.

        Run the scenario many times to increase probability of hitting a race.
        """
        for _ in range(30):
            gate = make_gate(['acct'])
            drive_to(gate, 'acct', AccountPhase.PROBING)

            # Two tasks race to claim the probe slot
            racers = [asyncio.create_task(gate.before_invoke()) for _ in range(2)]
            await let_tasks_run()

            # Exactly one claims; the other parks behind the claim.
            assert sum(t.done() for t in racers) == 1, 'exactly one racer claims the probe slot'
            assert gate.probe_in_flight_account_names == ('acct',)

            # Unblock the second
            gate.confirm_account_ok(token_for('acct'))
            await asyncio.gather(*racers)


# ---------------------------------------------------------------------------
# TestGateOpenCloseRaces
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestGateOpenCloseRaces:
    """The gate closing and reopening under parked callers: no missed wakeup."""

    async def test_multiple_waiters_all_wake(self):
        """Multiple tasks waiting on gate: all wake up when gate opens."""
        gate = make_gate(['acct'])
        drive_to(gate, 'acct', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))

        tasks = [asyncio.create_task(gate.before_invoke()) for _ in range(10)]
        await let_tasks_run()

        for t in tasks:
            assert not t.done()

        drive_to(gate, 'acct', AccountPhase.AVAILABLE)

        results = await asyncio.gather(*tasks)
        assert len(results) == 10
        assert all(r is not None and r.token == token_for('acct') for r in results)

    async def test_recap_before_lock_acquired_retries(self):
        """Gate opens, task starts before_invoke, but account re-caps before lock acquired.

        The task must retry correctly rather than returning a capped account's token.
        """
        gate = make_gate(['a', 'b'])
        valid = all_tokens(gate)
        # Both capped initially
        reset = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)
        drive_to(gate, 'b', AccountPhase.CAPPED, resets_at=reset + timedelta(minutes=1))

        task = asyncio.create_task(gate.before_invoke())
        await let_tasks_run()
        assert not task.done()

        # Briefly uncap 'a', then immediately re-cap it.
        # Also uncap 'b' so the task can eventually proceed.
        drive_to(gate, 'a', AccountPhase.AVAILABLE)
        await asyncio.sleep(0)  # let waiter wake and re-enter the while loop
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset + timedelta(minutes=2))
        drive_to(gate, 'b', AccountPhase.AVAILABLE)

        result = await task
        # Must have gotten a valid token — either 'a' if grabbed before re-cap, or 'b'
        assert result is not None
        assert result.token in valid

    async def test_rapid_open_close_open_tasks_eventually_proceed(self):
        """Rapid open/close/open: tasks eventually proceed."""
        gate = make_gate(['acct'])
        reset = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'acct', AccountPhase.CAPPED, resets_at=reset)

        task = asyncio.create_task(gate.before_invoke())
        await let_tasks_run()

        # Rapid cycling
        for _ in range(10):
            drive_to(gate, 'acct', AccountPhase.AVAILABLE)
            await asyncio.sleep(0)
            drive_to(gate, 'acct', AccountPhase.CAPPED, resets_at=reset)

        # Final uncap
        drive_to(gate, 'acct', AccountPhase.AVAILABLE)

        result = await task
        assert result is not None
        assert result.token == token_for('acct')


# ---------------------------------------------------------------------------
# TestRefreshVsProbeRace
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestRefreshVsProbeRace:
    """Races between the clock reopening a cap and the resume loop the cap started."""

    async def test_no_double_counting_of_the_pause(self, monkeypatch):
        """The clock reopens the cap while the resume loop waits.

        The reopen consumes the pause; the loop, woken afterwards, finds the
        account no longer capped and ends without adding to it.
        """
        recorder = SleepRecorder().install(monkeypatch)
        watch = TaskWatch()
        gate = make_gate(['acct'], wait_for_reset=True)
        resets_at = reset_ahead(timedelta(hours=1))
        try:
            drive_to(gate, 'acct', AccountPhase.CAPPED, resets_at=resets_at)
            await recorder.wait_parked()
            pass_a_clock_tick()  # the pause has run for some time

            assert gate.reopen_expired_caps(now=resets_at) is True
            assert snapshot_of(gate, 'acct').phase is AccountPhase.PROBING
            consumed = gate.total_pause_secs
            assert consumed > 0

            recorder.release()
            await watch.settle()

            pass_a_clock_tick()  # a pause clock still running would now read more
            assert gate.total_pause_secs == consumed
        finally:
            await gate.shutdown()


# ---------------------------------------------------------------------------
# TestShutdownRaces
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestShutdownRaces:
    """Shutdown during various concurrent operations."""

    async def test_shutdown_during_before_invoke_wait(self):
        """Shutdown while a before_invoke call is parked on the closed gate.

        before_invoke should either return or allow cancellation.
        """
        gate = make_gate(['acct'])
        drive_to(gate, 'acct', AccountPhase.CAPPED)

        task = asyncio.create_task(gate.before_invoke())
        await let_tasks_run()
        assert not task.done()

        # Shutdown the gate
        await gate.shutdown()

        # The parked task is still parked: shutdown doesn't cancel caller
        # tasks, so cancel it explicitly.
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    async def test_shutdown_cancels_a_row_write_in_flight(self):
        """A cap's row is still being written when the gate shuts down: no crash."""
        store = make_held_cost_store()
        watch = TaskWatch()
        gate = make_gate(['acct'], cost_store=store)

        drive_to(gate, 'acct', AccountPhase.CAPPED)  # owes one cap_hit row
        await let_tasks_run()

        (in_flight,) = watch.live()
        assert store.save_account_event.await_count == 1

        # Shutdown while the row is in flight
        await gate.shutdown()
        assert in_flight.cancelled()
        assert watch.live() == set()

    async def test_shutdown_cancels_every_row_write_in_flight(self):
        """Shutdown while several rows are being written: every one is cancelled."""
        store = make_held_cost_store()
        watch = TaskWatch()
        names = ['a', 'b', 'c', 'd', 'e']
        gate = make_gate(names, cost_store=store)

        # Each cap owes a cap_hit row (and each lease after the first a failover row).
        for name in names:
            drive_to(gate, name, AccountPhase.CAPPED)
        await let_tasks_run()

        in_flight = watch.live()
        assert len(in_flight) >= len(names)
        assert store.save_account_event.await_count == len(in_flight)

        await gate.shutdown()
        assert all(task.cancelled() for task in in_flight)
        assert watch.live() == set()


# ---------------------------------------------------------------------------
# TestCapDuringProbing
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestCapDuringProbing:
    """A cap observed while the account is between a cap and its confirmation."""

    async def test_a_cap_observed_while_probing_caps_the_account(self):
        """A turn leased before the account was capped reports its cap after
        the clock reopened the account (PROBING): the account is CAPPED, with
        no probe claim left behind."""
        gate = make_gate(['acct'])
        lease = gate.try_lease()
        assert lease is not None
        drive_to(gate, 'acct', AccountPhase.PROBING)

        decision = InvokeSlot(gate, lease).observe(capped_turn('3h'))

        assert decision.verdict is AccountVerdict.CAPPED
        assert snapshot_of(gate, 'acct').phase is AccountPhase.CAPPED
        assert gate.probe_in_flight_account_names == ()

    async def test_a_cap_observed_on_the_probe_claim_caps_and_releases_it(self):
        """The probe claim's own turn reports a cap: the account is CAPPED and
        the claim is released."""
        gate = make_gate(['acct'])
        claim = claim_probe(gate, 'acct')

        decision = InvokeSlot(gate, claim).observe(capped_turn('3h'))

        assert decision.verdict is AccountVerdict.CAPPED
        assert snapshot_of(gate, 'acct').phase is AccountPhase.CAPPED
        assert gate.probe_in_flight_account_names == ()

    async def test_recap_restarts_probe(self, monkeypatch):
        """A cap after the first resume loop ended starts a new loop."""
        recorder = SleepRecorder().install(monkeypatch)
        gate = make_gate(['acct'], wait_for_reset=True, probe_interval_secs=60)

        # First cap: starts a resume loop, which waits toward its probe
        first_watch = TaskWatch()
        assert observe_cap(gate, 'acct', '1h').verdict is AccountVerdict.CAPPED
        await recorder.wait_parked()
        (first_loop,) = first_watch.live()

        # The clock reaches the reset; the woken loop finds the account no
        # longer capped and ends
        resets_at = snapshot_of(gate, 'acct').resets_at
        assert resets_at is not None
        assert gate.reopen_expired_caps(now=resets_at) is True
        recorder.release()
        await first_loop

        # Second cap: must start a new resume loop
        second_watch = TaskWatch()
        assert observe_cap(gate, 'acct', '2h').verdict is AccountVerdict.CAPPED
        await recorder.wait_parked(2)
        (second_loop,) = second_watch.live()
        assert second_loop is not first_loop

        # Cleanup
        await gate.shutdown()
        assert second_loop.done()


# ---------------------------------------------------------------------------
# TestRapidCapUncapCycling
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestRapidCapUncapCycling:
    """Rapid cap/uncap transitions must leave state consistent."""

    async def test_single_account_rapid_cycling(self):
        """uncapped -> capped -> uncapped -> capped rapidly: state consistent."""
        gate = make_gate(['acct'])
        reset = reset_ahead(timedelta(hours=1))

        for i in range(20):
            if i % 2 == 0:
                # Cap
                drive_to(gate, 'acct', AccountPhase.CAPPED, resets_at=reset)
                assert snapshot_of(gate, 'acct').phase is AccountPhase.CAPPED
                assert gate.is_paused is True
            else:
                # Uncap
                drive_to(gate, 'acct', AccountPhase.AVAILABLE)
                assert snapshot_of(gate, 'acct').phase is AccountPhase.AVAILABLE
                assert gate.is_paused is False

    async def test_3_accounts_rapid_cycling_is_paused_correct(self):
        """3 accounts with rapid cap/uncap: is_paused tracks correctly.

        is_paused is True only when ALL accounts are capped.
        """
        gate = make_gate(['a', 'b', 'c'])

        # Distinct known resets, b's the earliest: the clock reopens each
        # account alone.
        reset = reset_ahead(timedelta(hours=1))

        # Cap a
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset + timedelta(minutes=1))
        assert not gate.is_paused  # b and c still up

        # Cap b
        drive_to(gate, 'b', AccountPhase.CAPPED, resets_at=reset)
        assert not gate.is_paused  # c still up

        # Cap c
        drive_to(gate, 'c', AccountPhase.CAPPED, resets_at=reset + timedelta(minutes=2))
        assert gate.is_paused  # all capped

        # Uncap b
        drive_to(gate, 'b', AccountPhase.AVAILABLE)
        assert not gate.is_paused

        # Re-cap b
        drive_to(gate, 'b', AccountPhase.CAPPED)
        assert gate.is_paused

        # Uncap a and c
        drive_to(gate, 'a', AccountPhase.AVAILABLE)
        drive_to(gate, 'c', AccountPhase.AVAILABLE)
        assert not gate.is_paused

    async def test_a_repeat_cap_does_not_restart_the_pause(self):
        """Two turns in flight on one account both report a cap.

        The second lands on an account already CAPPED: the pause the first
        started keeps running, and the account has one cap_hit row.
        """
        store = RecordingCostStore()
        gate = make_gate(['acct'], cost_store=store)
        first, second = gate.try_lease(), gate.try_lease()
        assert first is not None and second is not None

        # First cap
        assert InvokeSlot(gate, first).observe(capped_turn('5h')).verdict is AccountVerdict.CAPPED
        pass_a_clock_tick()
        paused = gate.total_pause_secs
        assert paused > 0

        # Second cap on same account (idempotent)
        assert InvokeSlot(gate, second).observe(capped_turn('5h')).verdict is AccountVerdict.CAPPED
        pass_a_clock_tick()
        assert gate.total_pause_secs > paused, 'the repeat cap restarted the pause'

        await gate.flush_events()
        assert [row.account_name for row in store.of_type('cap_hit')] == ['acct']


# ---------------------------------------------------------------------------
# TestThunderingHerd
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestThunderingHerd:
    """Thundering herd prevention when accounts uncap."""

    async def test_one_probe_slot_on_uncap(self):
        """All 3 accounts capped, gate closed. One uncaps.

        10 tasks waiting: exactly one gets probe slot, rest wait.
        After confirm, rest proceed.
        """
        gate = make_gate(['a', 'b', 'c'])
        reset = reset_ahead(timedelta(hours=1))
        for i, name in enumerate(gate.account_names):
            drive_to(gate, name, AccountPhase.CAPPED, resets_at=reset + timedelta(minutes=i))

        # Start 10 waiting tasks
        tasks = [asyncio.create_task(gate.before_invoke()) for _ in range(10)]
        await let_tasks_run()
        for t in tasks:
            assert not t.done()

        # The clock reopens account 'a' (PROBING: one caller confirms first)
        drive_to(gate, 'a', AccountPhase.PROBING)

        # Let tasks process: exactly one should claim the probe slot
        await let_tasks_run()

        # The probe claimant completes immediately.
        done = [t for t in tasks if t.done()]
        # Exactly one task should have completed (the probe claimant).
        assert len(done) == 1, f'Expected 1 done task (probe claimant), got {len(done)}'
        assert gate.probe_in_flight_account_names == ('a',)

        # Rest are blocked
        pending = [t for t in tasks if not t.done()]
        assert len(pending) == 9

        # Confirm OK: rest should proceed
        gate.confirm_account_ok(token_for('a'))

        results = await asyncio.gather(*pending)
        assert len(results) == 9
        assert all(r is not None and r.token == token_for('a') for r in results)

    async def test_two_accounts_uncap_simultaneously(self):
        """Two accounts uncap simultaneously.

        Two probe slots claimed (one per account), rest wait until both confirmed.
        """
        gate = make_gate(['a', 'b', 'c'])
        reset = reset_ahead(timedelta(hours=1))
        for i, name in enumerate(gate.account_names):
            drive_to(gate, name, AccountPhase.CAPPED, resets_at=reset + timedelta(minutes=i))

        # Start 10 waiting tasks
        tasks = [asyncio.create_task(gate.before_invoke()) for _ in range(10)]
        await let_tasks_run()

        # The clock reopens a and b
        drive_to(gate, 'a', AccountPhase.PROBING)
        drive_to(gate, 'b', AccountPhase.PROBING)

        # Let tasks process
        await let_tasks_run()

        done = [t for t in tasks if t.done()]
        # Two probe slots: two tasks should have completed
        assert len(done) == 2, f'Expected 2 done tasks (probe claimants), got {len(done)}'

        claimed_tokens = {lease.token for t in done if (lease := t.result()) is not None}
        assert claimed_tokens == {token_for('a'), token_for('b')}

        # Confirm both
        gate.confirm_account_ok(token_for('a'))
        gate.confirm_account_ok(token_for('b'))

        pending = [t for t in tasks if not t.done()]
        results = await asyncio.gather(*pending)
        assert len(results) == 8
        valid = {token_for('a'), token_for('b')}
        for r in results:
            assert r is not None and r.token in valid


# ---------------------------------------------------------------------------
# TestSessionBudgetConcurrency
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestSessionBudgetConcurrency:
    """Session budget checks under concurrent access."""

    async def test_budget_exhausted_during_concurrent_calls(self):
        """Multiple tasks call before_invoke while budget is borderline.

        Some may succeed, but once budget is exhausted, the rest must raise.
        """
        gate = make_gate(['acct'], session_budget_usd=1.0)
        gate.on_agent_complete(0.99)

        # First call succeeds (cost not yet over budget)
        token = await gate.before_invoke()
        assert token is not None
        assert token.token == token_for('acct')

        # Push over budget
        gate.on_agent_complete(0.02)
        assert gate.cumulative_cost >= 1.0

        # Subsequent calls must raise
        with pytest.raises(SessionBudgetExhausted):
            await gate.before_invoke()

    async def test_concurrent_budget_exhaustion(self):
        """10 tasks with budget exactly at limit: no task should hang."""
        gate = make_gate(['acct'], session_budget_usd=1.0)
        gate.on_agent_complete(1.0)

        async def call():
            return await gate.before_invoke()

        tasks = [asyncio.create_task(call()) for _ in range(10)]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for r in results:
            assert isinstance(r, SessionBudgetExhausted)


# ---------------------------------------------------------------------------
# TestConcurrentCapAndBeforeInvoke
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestConcurrentCapAndBeforeInvoke:
    """A cap observed while other callers are selecting accounts."""

    async def test_cap_hit_while_tasks_selecting_accounts(self):
        """A turn on account 'a' reports a cap while tasks are calling before_invoke.

        Tasks that already acquired a lease proceed; a lease taken after the
        cap is for one of the remaining uncapped accounts.
        """
        gate = make_gate(['a', 'b', 'c'])
        turn_on_a = await gate.before_invoke()
        assert turn_on_a is not None and turn_on_a.name == 'a'
        results: list[AccountLease | None] = []

        async def caller():
            token = await gate.before_invoke()
            results.append(token)

        # Start tasks
        tasks = [asyncio.create_task(caller()) for _ in range(5)]
        await asyncio.sleep(0)

        # Cap account 'a' after some tasks may have already started
        decision = InvokeSlot(gate, turn_on_a).observe(capped_turn('3h'))
        assert decision.verdict is AccountVerdict.CAPPED

        await asyncio.gather(*tasks)
        assert len(results) == 5
        # All results must be valid tokens (b or c if a was capped before selection)
        valid = all_tokens(gate)
        for r in results:
            assert r is not None and r.token in valid

        after_the_cap = await gate.before_invoke()
        assert after_the_cap is not None and after_the_cap.name in {'b', 'c'}


# ---------------------------------------------------------------------------
# TestProbeLoopConcurrency
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestProbeLoopConcurrency:
    """Probe loop interacting with concurrent before_invoke calls."""

    async def test_probe_success_wakes_waiting_tasks(self, tmp_path, monkeypatch):
        """The resume loop's probe is served while callers are parked.

        The account reopens (PROBING): exactly one parked caller claims the
        probe slot, and the rest proceed once that claim is confirmed.
        """
        install_probe_cli(tmp_path, monkeypatch, [SERVED])
        recorder = SleepRecorder().install(monkeypatch)
        store = RecordingCostStore()
        gate = make_gate(['acct'], wait_for_reset=True, cost_store=store)
        try:
            # A reset an hour out: before_invoke's own clock sweep does not
            # reopen the account, so the callers park until the probe answers.
            drive_to(gate, 'acct', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))
            await recorder.wait_parked()  # the loop waits toward its probe

            waiting_tasks = [asyncio.create_task(gate.before_invoke()) for _ in range(5)]
            await let_tasks_run()

            for t in waiting_tasks:
                assert not t.done()

            # The wait ends; the probe is served and the loop reopens the account
            recorder.release()
            await store.wait_for('resumed')

            # One waiting task claims the probe slot
            await let_tasks_run()
            done = [t for t in waiting_tasks if t.done()]
            assert len(done) == 1
            assert gate.probe_in_flight_account_names == ('acct',)

            # Confirm to unblock rest
            gate.confirm_account_ok(token_for('acct'))

            pending = [t for t in waiting_tasks if not t.done()]
            await asyncio.gather(*pending)
        finally:
            await gate.shutdown()

    async def test_multiple_probe_loops_dont_conflict(self, tmp_path, monkeypatch):
        """Two accounts have separate probe loops that don't interfere."""
        # More answers than probes: the two loops' probes may run at once.
        install_probe_cli(tmp_path, monkeypatch, [SERVED] * 4)
        store = RecordingCostStore()
        gate = make_gate(['a', 'b'], wait_for_reset=True, cost_store=store)
        try:
            # Each cap's reset is already reached: its loop probes without a wait
            for name in ('a', 'b'):
                assert observe_cap(gate, name, '0m').verdict is AccountVerdict.CAPPED

            resumed = await store.wait_for('resumed', 2)

            # Both should be reopened (PROBING), each by its own loop
            assert sorted(row.account_name for row in resumed) == ['a', 'b']
            assert snapshot_of(gate, 'a').phase is AccountPhase.PROBING
            assert snapshot_of(gate, 'b').phase is AccountPhase.PROBING
        finally:
            await gate.shutdown()


# ---------------------------------------------------------------------------
# TestStressBeforeInvoke
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestStressBeforeInvoke:
    """High-contention stress tests to expose subtle races."""

    async def test_100_tasks_with_intermittent_caps(self):
        """100 tasks interleaved with caps and uncaps: all complete with valid tokens."""
        gate = make_gate(['a', 'b'])
        valid = all_tokens(gate)
        reset = reset_ahead(timedelta(hours=1))
        completed = 0

        async def worker(idx: int):
            nonlocal completed
            for _ in range(idx % 7):  # spread the calls across the chaos steps
                await asyncio.sleep(0)
            token = await gate.before_invoke()
            assert token is not None
            assert token.token in valid
            completed += 1

        async def chaos():
            # Each cap is reopened two steps later, so one account is always open.
            for i in range(20):
                await asyncio.sleep(0)
                name = gate.account_names[i % 2]
                if i % 3 == 0:
                    drive_to(gate, name, AccountPhase.CAPPED, resets_at=reset)
                else:
                    drive_to(gate, name, AccountPhase.AVAILABLE)

        tasks = [asyncio.create_task(worker(i)) for i in range(100)]
        tasks.append(asyncio.create_task(chaos()))

        await asyncio.gather(*tasks)
        assert completed == 100

    async def test_repeated_lock_acquisition_no_starvation(self):
        """30 iterations: repeated before_invoke calls don't starve any task.

        Run the scenario to verify that the lock doesn't consistently favor
        one task over another.
        """
        gate = make_gate(['acct'])

        async def call(idx: int):
            token = await gate.before_invoke()
            return idx, token

        for _ in range(30):
            tasks = [asyncio.create_task(call(i)) for i in range(10)]
            results = await asyncio.gather(*tasks)
            assert len(results) == 10
            # All tasks got the token
            assert all(r[1] is not None and r[1].token == token_for('acct') for r in results)


# ---------------------------------------------------------------------------
# TestConfirmAccountOkEdgeCases
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestConfirmAccountOkEdgeCases:
    """Edge cases in confirm_account_ok."""

    async def test_confirm_with_no_probe_in_flight_is_noop(self):
        """confirm_account_ok on an account holding no probe claim: no edge."""
        gate = make_gate(['acct'])
        lease = gate.try_lease()
        assert lease is not None
        before = snapshot_of(gate, 'acct')
        assert before.phase is AccountPhase.AVAILABLE

        gate.confirm_account_ok(lease.token)

        # No transition: the snapshot is unchanged and the lease still current
        assert snapshot_of(gate, 'acct') == before
        assert gate.lease_is_current(lease)

    async def test_confirm_with_unknown_token_is_noop(self):
        """confirm_account_ok with an unknown token: no crash, no state change."""
        gate = make_gate(['acct'])
        drive_to(gate, 'acct', AccountPhase.PROBE_IN_FLIGHT)

        gate.confirm_account_ok('unknown-token')

        # Probe in flight not cleared (wrong token)
        assert gate.probe_in_flight_account_names == ('acct',)

    async def test_confirm_with_none_token_is_noop(self):
        """confirm_account_ok with None token: no crash."""
        gate = make_gate(['acct'])
        drive_to(gate, 'acct', AccountPhase.PROBE_IN_FLIGHT)

        gate.confirm_account_ok(None)
        assert gate.probe_in_flight_account_names == ('acct',)

    async def test_double_confirm_is_safe(self):
        """confirm_account_ok called twice: second call is a no-op."""
        gate = make_gate(['acct'])
        drive_to(gate, 'acct', AccountPhase.PROBING)

        # Claim probe slot
        claim = await gate.before_invoke()
        assert claim is not None
        assert gate.probe_in_flight_account_names == ('acct',)

        gate.confirm_account_ok(claim.token)
        assert gate.probe_in_flight_account_names == ()
        assert snapshot_of(gate, 'acct').phase is AccountPhase.AVAILABLE
        assert not gate.is_paused
        lease = gate.try_lease()
        assert lease is not None

        # Second confirm — should be safe
        gate.confirm_account_ok(claim.token)
        assert gate.probe_in_flight_account_names == ()
        assert snapshot_of(gate, 'acct').phase is AccountPhase.AVAILABLE
        assert gate.lease_is_current(lease), 'the second confirm took an edge'
