"""Tests for usage cap detection and gate lifecycle.

Every gate here is built by ``_orch_helpers.build_usage_gate`` and moved only
through its public calls: ``try_lease`` / ``before_invoke`` leases, a verdict
observed on an ``InvokeSlot``, ``shared.testing.drive_to`` and
``reopen_expired_caps(now=...)`` standing in for the clock. Per-account state is
read with ``shared.testing.snapshot_of``.

Reset-time parsing is NOT here: task 4357 retired usage_gate.py's
`_parse_resets_at` fork and the orchestrator re-export that kept it importable,
so that coverage lives with the single surviving copy, in
shared/tests/test_invocation_outcome.py::TestParseResetsAt.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from _orch_helpers import build_usage_gate
from shared.account_state import AccountLease, AccountPhase, PoolFrozen
from shared.cli_result import AgentResult
from shared.config_models import AccountConfig, UsageCapConfig
from shared.testing import drive_to, snapshot_of
from shared.usage_gate import (
    AccountVerdict,
    Decision,
    InvokeSlot,
    SessionBudgetExhausted,
    SlotAlreadySettled,
    UsageGate,
)

pytestmark = pytest.mark.medium

# --- Helpers ---


def _make_gate(
    num_accounts: int = 2,
    wait_for_reset: bool = False,
    session_budget_usd: float | None = None,
    probe_interval_secs: int = 300,
    max_probe_interval_secs: int = 1800,
) -> UsageGate:
    """Create a UsageGate with mock accounts (tokens pre-injected)."""
    all_cfgs = [
        AccountConfig(name='max-a', oauth_token_env='CLAUDE_OAUTH_A'),
        AccountConfig(name='max-b', oauth_token_env='CLAUDE_OAUTH_B'),
        AccountConfig(name='max-c', oauth_token_env='CLAUDE_OAUTH_C'),
    ]
    all_tokens = ['token-a', 'token-b', 'token-c']
    return build_usage_gate(
        all_cfgs[:num_accounts],
        all_tokens[:num_accounts],
        wait_for_reset=wait_for_reset,
        session_budget_usd=session_budget_usd,
        probe_interval_secs=probe_interval_secs,
        max_probe_interval_secs=max_probe_interval_secs,
    )


_CAP = "You've hit your usage limit"
_CAP_UNTIL_NOW = f'{_CAP} · resets in 0m'


def _future_minute(hours: int = 1) -> datetime:
    """A whole-minute UTC instant *hours* from now: a reset drive_to accepts."""
    return (datetime.now(UTC) + timedelta(hours=hours)).replace(second=0, microsecond=0)


def _failed(stderr: str = '', output: str = '') -> AgentResult:
    return AgentResult(success=False, output=output, stderr=stderr)


def _lease(gate: UsageGate, name: str) -> AccountLease:
    """Lease account *name* alone, as the gate's own selection would."""
    lease = gate.try_lease(exclude=[n for n in gate.account_names if n != name])
    assert lease is not None and lease.name == name, lease
    return lease


def _observe_on(gate: UsageGate, name: str, result: AgentResult) -> Decision:
    """Lease account *name* and observe *result* on its slot."""
    return InvokeSlot(gate, _lease(gate, name)).observe(result)


async def _parked(task: asyncio.Task) -> bool:
    """Whether *task* is still waiting after the loop has run every ready callback a few times."""
    for _ in range(5):
        await asyncio.sleep(0)
    return not task.done()


# --- Cap classification by observe ---


class TestObserveClassifiesCaps:
    @pytest.mark.parametrize(
        ('stderr', 'output'),
        [
            pytest.param(f'{_CAP} for Claude. Your usage resets in 3h.', '', id='hit-your-limit'),
            pytest.param('', "You've used all available tokens. Usage resets in 45m.", id='youve-used'),
            pytest.param(
                "You're out of extra usage for this period. Your plan resets in 1h.", '',
                id='out-of-extra-usage',
            ),
            # "You're now using extra" is a cap: overage billing started.
            pytest.param(
                '', "You're now using extra usage credits. Your plan resets in 1h.",
                id='now-using-extra',
            ),
            pytest.param("YOU'VE HIT YOUR usage limit resets in 3h", '', id='case-insensitive'),
        ],
    )
    def test_a_cap_phrase_caps_the_leased_account(self, stderr: str, output: str):
        # The "extra usage" phrases were re-added in 1e8a9b2dd0 after
        # "You're out of extra usage" was observed as a real cap signal.
        gate = _make_gate(num_accounts=1)

        decision = _observe_on(gate, 'max-a', _failed(stderr, output))

        assert decision.verdict is AccountVerdict.CAPPED
        assert decision.account_name == 'max-a'
        assert snapshot_of(gate, 'max-a').phase is AccountPhase.CAPPED

    def test_a_near_cap_warning_annotates_without_capping(self):
        gate = _make_gate(num_accounts=1)

        decision = _observe_on(gate, 'max-a', _failed("You're close to your usage limit."))

        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        acct = snapshot_of(gate, 'max-a')
        assert acct.near_cap is True
        assert acct.phase is AccountPhase.AVAILABLE

    @pytest.mark.parametrize(
        ('stderr', 'output'),
        [('', 'Task completed successfully'), ('some warning', 'all good')],
    )
    def test_normal_output_is_no_account_verdict(self, stderr: str, output: str):
        gate = _make_gate(num_accounts=1)
        before = gate.account_snapshot()

        decision = _observe_on(gate, 'max-a', _failed(stderr, output))

        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        assert gate.account_snapshot() == before


# --- Session budget ---


class TestSessionBudget:
    @pytest.mark.asyncio
    async def test_budget_not_exceeded(self):
        gate = _make_gate(num_accounts=1, session_budget_usd=10.0)
        gate.on_agent_complete(5.0)
        # Should not raise
        await gate.before_invoke()

    @pytest.mark.asyncio
    async def test_budget_exceeded_raises(self):
        gate = _make_gate(num_accounts=1, session_budget_usd=10.0)
        gate.on_agent_complete(10.0)
        with pytest.raises(SessionBudgetExhausted) as exc_info:
            await gate.before_invoke()
        assert exc_info.value.cumulative_cost == 10.0

    @pytest.mark.asyncio
    async def test_no_budget_configured(self):
        gate = _make_gate(num_accounts=1)
        gate.on_agent_complete(999.0)
        # Should not raise when no budget is set
        await gate.before_invoke()

    def test_check_session_budget_raises_once_tally_reaches_budget(self):
        gate = _make_gate(num_accounts=1, session_budget_usd=10.0)
        gate.on_agent_complete(10.0)
        with pytest.raises(SessionBudgetExhausted) as exc_info:
            gate.check_session_budget()
        assert exc_info.value.cumulative_cost == 10.0

    def test_check_session_budget_is_silent_under_budget(self):
        gate = _make_gate(num_accounts=1, session_budget_usd=10.0)
        gate.on_agent_complete(5.0)
        assert gate.check_session_budget() is None

    def test_check_session_budget_is_silent_with_no_budget(self):
        gate = _make_gate(num_accounts=1, session_budget_usd=None)
        gate.on_agent_complete(999.0)
        assert gate.check_session_budget() is None


# --- Gate lifecycle ---


class TestGateLifecycle:
    @pytest.mark.asyncio
    async def test_starts_open(self):
        gate = _make_gate(num_accounts=1)
        assert not gate.is_paused
        # park=False: a gate with nothing open raises rather than waiting.
        token = await gate.before_invoke(park=False)
        assert token is not None
        assert token.token == 'token-a'

    @pytest.mark.asyncio
    async def test_capped_account_means_paused(self):
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        assert gate.is_paused

    @pytest.mark.asyncio
    async def test_uncap_unpauses(self):
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=_future_minute())
        assert gate.is_paused
        drive_to(gate, 'max-a', AccountPhase.AVAILABLE)
        assert not gate.is_paused

    @pytest.mark.asyncio
    async def test_before_invoke_blocks_when_all_capped(self):
        gate = _make_gate(num_accounts=1)
        # resets_at in future — the refresh before_invoke runs won't uncap
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=_future_minute())

        waiter = asyncio.create_task(gate.before_invoke())
        try:
            assert await _parked(waiter)
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
        with pytest.raises(PoolFrozen):
            await gate.before_invoke(park=False)

    @pytest.mark.asyncio
    async def test_before_invoke_unblocks_on_uncap(self):
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=_future_minute())
        waiter = asyncio.create_task(gate.before_invoke())
        assert await _parked(waiter)

        drive_to(gate, 'max-a', AccountPhase.AVAILABLE)

        token = await waiter
        assert token is not None
        assert token.token == 'token-a'

    @pytest.mark.asyncio
    async def test_pause_tracks_duration(self):
        gate = _make_gate(num_accounts=1)
        assert gate.total_pause_secs == 0.0
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        paused_at = datetime.now(UTC)
        while datetime.now(UTC) <= paused_at:  # one clock tick, so the pause has a length
            pass
        assert gate.total_pause_secs > 0

    @pytest.mark.asyncio
    async def test_cumulative_cost(self):
        gate = _make_gate(num_accounts=1)
        assert gate.cumulative_cost == 0.0
        gate.on_agent_complete(1.5)
        gate.on_agent_complete(2.3)
        assert gate.cumulative_cost == pytest.approx(3.8)

    @pytest.mark.asyncio
    async def test_no_accounts_raises(self):
        gate = _make_gate(num_accounts=0)
        with pytest.raises(RuntimeError, match='No OAuth accounts'):
            await gate.before_invoke()


# --- Startup check ---


class TestStartupCheck:
    @pytest.mark.asyncio
    async def test_startup_is_noop(self):
        """Startup check no longer queries any API — all accounts remain open."""
        gate = _make_gate(num_accounts=2)
        await gate.check_at_startup()
        assert not gate.is_paused
        assert gate.capped_account_names == ()


# --- Multi-account before_invoke ---


class TestBeforeInvoke:
    @pytest.mark.asyncio
    async def test_returns_first_available_token(self):
        gate = _make_gate()
        token = await gate.before_invoke()
        assert token is not None
        assert token.token == 'token-a'

    @pytest.mark.asyncio
    async def test_returns_second_when_first_capped(self):
        gate = _make_gate()
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        token = await gate.before_invoke()
        assert token is not None
        assert token.token == 'token-b'

    @pytest.mark.asyncio
    async def test_blocks_when_all_capped_then_resumes(self):
        gate = _make_gate()
        # B resets first, so the clock that reopens it reopens nothing else.
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=_future_minute(hours=2))
        drive_to(gate, 'max-b', AccountPhase.CAPPED, resets_at=_future_minute(hours=1))
        waiter = asyncio.create_task(gate.before_invoke())
        assert await _parked(waiter)

        drive_to(gate, 'max-b', AccountPhase.AVAILABLE)

        token = await waiter
        assert token is not None
        assert token.token == 'token-b'

    @pytest.mark.asyncio
    async def test_refresh_uncaps_account_before_blocking(self):
        """When all accounts are capped but one's reset time has passed,
        before_invoke reopens it via its own clock sweep instead of parking."""
        gate = _make_gate()
        # A's banner says it resets now, so by the time before_invoke sweeps
        # the reset has passed; B's is an hour out.
        assert _observe_on(gate, 'max-a', _failed(_CAP_UNTIL_NOW)).verdict is AccountVerdict.CAPPED
        drive_to(gate, 'max-b', AccountPhase.CAPPED, resets_at=_future_minute())

        token = await gate.before_invoke(park=False)

        assert token is not None
        assert token.token == 'token-a'
        assert snapshot_of(gate, 'max-a').phase is AccountPhase.PROBE_IN_FLIGHT
        assert gate.capped_account_names == ('max-b',)


# --- Cap observed on a leased account (multi-account) ---


class TestObserveCapsTheLeasedAccount:
    def test_marks_correct_account_capped(self):
        gate = _make_gate()
        lease = gate.try_lease()
        assert lease is not None and lease.name == 'max-a'

        decision = InvokeSlot(gate, lease).observe(_failed(_CAP))

        assert decision.verdict is AccountVerdict.CAPPED
        assert gate.capped_account_names == ('max-a',)
        # Global gate still open (account B available)
        assert not gate.is_paused

    def test_closes_global_gate_when_all_capped(self):
        gate = _make_gate()
        drive_to(gate, 'max-b', AccountPhase.CAPPED)  # pre-cap account B

        decision = _observe_on(gate, 'max-a', _failed(_CAP))

        assert decision.verdict is AccountVerdict.CAPPED
        assert gate.capped_account_names == ('max-a', 'max-b')
        # Global gate closed — all capped
        assert gate.is_paused

    def test_unknown_token_is_an_unattributed_cap(self):
        """A token that resolves to no account cannot be attributed: the
        verdict is UNATTRIBUTED_CAP and no account state changes, so the retry
        loop does not count a cap against a token it will not retry anyway.
        """
        gate = _make_gate()
        before = gate.account_snapshot()
        ghost = AccountLease(name='max-z', token='unknown-token', generation=0)

        decision = InvokeSlot(gate, ghost).observe(_failed(_CAP))

        assert decision.verdict is AccountVerdict.UNATTRIBUTED_CAP
        assert gate.account_snapshot() == before
        assert not gate.is_paused


# --- is_paused ---


class TestIsPaused:
    def test_not_paused_when_one_account_available(self):
        gate = _make_gate()
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        assert not gate.is_paused

    def test_paused_when_all_accounts_capped(self):
        gate = _make_gate()
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        drive_to(gate, 'max-b', AccountPhase.CAPPED)
        assert gate.is_paused

    def test_not_paused_with_no_accounts(self):
        gate = _make_gate(num_accounts=0)
        assert not gate.is_paused


# --- active_account_name ---


class TestActiveAccountName:
    def test_returns_first_uncapped(self):
        gate = _make_gate()
        assert gate.active_account_name == 'max-a'

    def test_returns_second_when_first_capped(self):
        gate = _make_gate()
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        assert gate.active_account_name == 'max-b'

    def test_returns_none_when_all_capped(self):
        gate = _make_gate()
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        drive_to(gate, 'max-b', AccountPhase.CAPPED)
        assert gate.active_account_name is None


# --- Shutdown ---


class TestShutdown:
    @pytest.mark.asyncio
    async def test_cancels_all_account_resume_tasks(self):
        gate = _make_gate(wait_for_reset=True)
        before = set(asyncio.all_tasks())

        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        drive_to(gate, 'max-b', AccountPhase.CAPPED)
        started = set(asyncio.all_tasks()) - before
        assert len(started) == 2  # one resume loop per capped account

        await gate.shutdown()

        assert [task for task in started if not task.done()] == []


# --- Three-account failover ---


class TestThreeAccountFailover:
    @pytest.mark.asyncio
    async def test_rotates_through_all_three(self):
        """Cap A → picks B, cap B → picks C."""
        gate = _make_gate(num_accounts=3)

        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == 'token-a'

        InvokeSlot(gate, lease).observe(_failed(f'{_CAP} resets in 3h'))
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == 'token-b'

        InvokeSlot(gate, lease).observe(_failed(f'{_CAP} resets in 3h'))
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == 'token-c'

    @pytest.mark.asyncio
    async def test_skips_middle_capped_account(self):
        gate = _make_gate(num_accounts=3)
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        drive_to(gate, 'max-b', AccountPhase.CAPPED)
        token = await gate.before_invoke()
        assert token is not None
        assert token.token == 'token-c'


# --- The clock's edge out of CAPPED (reopen_expired_caps) ---


def _cap_resetting_at(gate: UsageGate, resets: dict[str, datetime]) -> None:
    """Cap each named account until its own reset."""
    for name, resets_at in resets.items():
        drive_to(gate, name, AccountPhase.CAPPED, resets_at=resets_at)


def _phases(gate: UsageGate) -> dict[str, AccountPhase]:
    return {snap.name: snap.phase for snap in gate.account_snapshot()}


class TestReopenExpiredCaps:
    def test_reopens_account_when_resets_at_passed(self):
        gate = _make_gate(num_accounts=1)
        reset = _future_minute()
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=reset)

        assert gate.reopen_expired_caps(now=reset + timedelta(hours=1)) is True

        assert snapshot_of(gate, 'max-a').phase is AccountPhase.PROBING

    def test_keeps_account_capped_when_resets_at_in_future(self):
        gate = _make_gate(num_accounts=1)
        reset = _future_minute()
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=reset)

        assert gate.reopen_expired_caps(now=reset - timedelta(minutes=1)) is False
        assert gate.reopen_expired_caps() is False

        assert snapshot_of(gate, 'max-a').phase is AccountPhase.CAPPED

    def test_keeps_account_capped_when_resets_at_is_none(self):
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.CAPPED)

        assert gate.reopen_expired_caps(now=datetime.now(UTC) + timedelta(days=3650)) is False

        acct = snapshot_of(gate, 'max-a')
        assert (acct.phase, acct.resets_at) == (AccountPhase.CAPPED, None)

    def test_reopens_multiple_past_reset_accounts(self):
        gate = _make_gate(num_accounts=2)
        _cap_resetting_at(gate, {'max-a': _future_minute(1), 'max-b': _future_minute(2)})

        assert gate.reopen_expired_caps(now=_future_minute(3)) is True

        assert _phases(gate) == {'max-a': AccountPhase.PROBING, 'max-b': AccountPhase.PROBING}

    def test_mixed_reset_times(self):
        """One account past reset, the others still in the future."""
        gate = _make_gate(num_accounts=3)
        b_reset = _future_minute(1)
        _cap_resetting_at(gate, {
            'max-a': _future_minute(2), 'max-b': b_reset, 'max-c': _future_minute(3),
        })

        assert gate.reopen_expired_caps(now=b_reset) is True

        assert _phases(gate) == {
            'max-a': AccountPhase.CAPPED,
            'max-b': AccountPhase.PROBING,
            'max-c': AccountPhase.CAPPED,
        }

    def test_gate_reopens_when_any_reopened(self):
        gate = _make_gate(num_accounts=2)
        b_reset = _future_minute(1)
        _cap_resetting_at(gate, {'max-a': _future_minute(2), 'max-b': b_reset})
        assert gate.is_paused

        gate.reopen_expired_caps(now=b_reset)

        assert not gate.is_paused

    def test_tracks_pause_duration_on_reopen(self):
        gate = _make_gate(num_accounts=1)
        reset = _future_minute()
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=reset)
        paused_at = datetime.now(UTC)
        while datetime.now(UTC) <= paused_at:  # one clock tick, so the pause has a length
            pass

        gate.reopen_expired_caps(now=reset)

        paused = gate.total_pause_secs
        assert paused > 0
        reopened_at = datetime.now(UTC)
        while datetime.now(UTC) <= reopened_at:  # a pause clock still running would now read more
            pass
        assert gate.total_pause_secs == paused

    @pytest.mark.asyncio
    async def test_before_invoke_blocks_when_resets_at_in_future(self):
        """When all capped with resets_at in future, before_invoke parks."""
        gate = _make_gate(num_accounts=2)
        _cap_resetting_at(gate, {'max-a': _future_minute(1), 'max-b': _future_minute(2)})

        waiter = asyncio.create_task(gate.before_invoke())
        try:
            assert await _parked(waiter)
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_before_invoke_finds_reset_via_refresh(self):
        """All capped, but B's reset has passed: before_invoke's own sweep picks B."""
        gate = _make_gate(num_accounts=3)
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=_future_minute(1))
        assert _observe_on(gate, 'max-b', _failed(_CAP_UNTIL_NOW)).verdict is AccountVerdict.CAPPED
        drive_to(gate, 'max-c', AccountPhase.CAPPED, resets_at=_future_minute(2))

        token = await gate.before_invoke(park=False)

        assert token is not None
        assert token.token == 'token-b'
        assert gate.capped_account_names == ('max-a', 'max-c')


# --- Cap retry rotation ---


class TestCapRetryRotation:
    @pytest.mark.asyncio
    async def test_cap_retry_rotation_order(self):
        """Cap A → pick B → cap B → pick C."""
        gate = _make_gate(num_accounts=3)

        lease1 = await gate.before_invoke()
        assert lease1 is not None
        assert lease1.token == 'token-a'

        decision = InvokeSlot(gate, lease1).observe(_failed("You've hit your limit · resets 5pm"))
        assert decision.verdict is AccountVerdict.CAPPED
        assert snapshot_of(gate, 'max-a').phase is AccountPhase.CAPPED
        assert not gate.is_paused

        lease2 = await gate.before_invoke()
        assert lease2 is not None
        assert lease2.token == 'token-b'

        decision = InvokeSlot(gate, lease2).observe(_failed("You've hit your limit · resets 6am"))
        assert decision.verdict is AccountVerdict.CAPPED
        assert snapshot_of(gate, 'max-b').phase is AccountPhase.CAPPED
        assert not gate.is_paused

        lease3 = await gate.before_invoke()
        assert lease3 is not None
        assert lease3.token == 'token-c'

    @pytest.mark.asyncio
    async def test_all_capped_then_one_resets_via_timer(self):
        """All three capped, then the clock reaches B's reset."""
        gate = _make_gate(num_accounts=3)
        b_reset = _future_minute(1)
        # B resets first, so the clock that reopens it reopens nothing else.
        _cap_resetting_at(gate, {
            'max-a': _future_minute(2), 'max-b': b_reset, 'max-c': _future_minute(3),
        })
        waiter = asyncio.create_task(gate.before_invoke())
        assert await _parked(waiter)

        gate.reopen_expired_caps(now=b_reset)

        token = await waiter
        assert token is not None
        assert token.token == 'token-b'


# --- Single account via unified path ---


class TestSingleAccountUnifiedPath:
    """Verify that 1 account in the list works correctly through the
    unified (formerly multi-account) code path.
    """

    @pytest.mark.asyncio
    async def test_returns_single_token(self):
        gate = _make_gate(num_accounts=1)
        token = await gate.before_invoke()
        assert token is not None
        assert token.token == 'token-a'

    @pytest.mark.asyncio
    async def test_blocks_when_single_account_capped(self):
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=_future_minute())

        waiter = asyncio.create_task(gate.before_invoke())
        try:
            assert await _parked(waiter)
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_cap_marks_single_account(self):
        gate = _make_gate(num_accounts=1)
        lease = await gate.before_invoke()
        assert lease is not None

        decision = InvokeSlot(gate, lease).observe(_failed(f'{_CAP} resets in 3h'))

        assert decision.verdict is AccountVerdict.CAPPED
        assert gate.capped_account_names == ('max-a',)
        assert gate.is_paused

    @pytest.mark.asyncio
    async def test_reopened_single_account_serves_again(self):
        """The clock passing the reset reopens the account to one probing
        caller, whose served result opens it to all."""
        gate = _make_gate(num_accounts=1)
        reset = _future_minute()
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=reset)

        gate.reopen_expired_caps(now=reset)
        assert not gate.is_paused
        lease = await gate.before_invoke(park=False)
        assert lease is not None
        assert gate.probe_in_flight_account_names == ('max-a',)

        decision = InvokeSlot(gate, lease).observe(AgentResult(success=True, output='done'))

        assert decision.verdict is AccountVerdict.SERVED
        assert snapshot_of(gate, 'max-a').phase is AccountPhase.AVAILABLE

    @pytest.mark.asyncio
    async def test_startup_check_is_noop(self):
        gate = _make_gate(num_accounts=1)
        await gate.check_at_startup()
        assert gate.capped_account_names == ()
        assert not gate.is_paused


# --- Clock sweep vs the resume loops ---


class TestRefreshVsProbeInteraction:
    @pytest.mark.asyncio
    async def test_clock_reopens_an_account_whose_probe_is_still_waiting(self):
        """The clock reopens an account whose reset has passed while its
        resume loop is still waiting out its backoff; the other caps stay."""
        gate = _make_gate(num_accounts=3, wait_for_reset=True)
        b_reset = _future_minute(1)
        try:
            _cap_resetting_at(gate, {
                'max-a': _future_minute(2), 'max-b': b_reset, 'max-c': _future_minute(3),
            })

            assert gate.reopen_expired_caps(now=b_reset) is True

            assert _phases(gate) == {
                'max-a': AccountPhase.CAPPED,
                'max-b': AccountPhase.PROBING,
                'max-c': AccountPhase.CAPPED,
            }
        finally:
            await gate.shutdown()

    @pytest.mark.asyncio
    async def test_gate_reopens_while_the_resume_loops_wait(self):
        gate = _make_gate(num_accounts=2, wait_for_reset=True)
        b_reset = _future_minute(1)
        try:
            _cap_resetting_at(gate, {'max-a': _future_minute(2), 'max-b': b_reset})
            assert gate.is_paused

            gate.reopen_expired_caps(now=b_reset)

            assert not gate.is_paused
        finally:
            await gate.shutdown()


# --- CostStore rows ---


def _attach_store(gate: UsageGate) -> AsyncMock:
    """Attach a recording store to *gate* (call on a running loop) and return it."""
    store = AsyncMock()
    gate.attach_cost_store(store)
    return store


def _rows(store: AsyncMock) -> list[tuple[str, str, dict]]:
    """``(account_name, event_type, details)`` of every row written, in call order."""
    return [
        (call.kwargs['account_name'], call.kwargs['event_type'], json.loads(call.kwargs['details']))
        for call in store.save_account_event.call_args_list
    ]


def _event_types(store: AsyncMock) -> list[str]:
    """The event_type of every row written, in call order."""
    return [event_type for _name, event_type, _details in _rows(store)]


async def _resume_by_the_gates_own_probe(gate: UsageGate, name: str) -> None:
    """Cap *name* with a reset already reached, so the resume loop the cap
    starts (wait_for_reset) probes without a wait; return once it has ended.

    The probe is build_usage_gate's default, which finds the account open.
    """
    before = set(asyncio.all_tasks())
    assert _observe_on(gate, name, _failed(_CAP_UNTIL_NOW)).verdict is AccountVerdict.CAPPED
    await asyncio.gather(*(set(asyncio.all_tasks()) - before))


class TestCostStoreInit:
    @pytest.mark.asyncio
    async def test_a_store_passed_to_the_constructor_receives_the_rows(self, monkeypatch):
        """UsageGate(config, cost_store=...) writes the gate's rows to that store."""
        monkeypatch.setenv('CLAUDE_OAUTH_A', 'token-a')
        store = AsyncMock()
        config = UsageCapConfig(
            wait_for_reset=False,
            accounts=[AccountConfig(name='max-a', oauth_token_env='CLAUDE_OAUTH_A')],
        )
        gate = UsageGate(config, cost_store=store)
        try:
            drive_to(gate, 'max-a', AccountPhase.CAPPED)
            await gate.flush_events()
        finally:
            await gate.shutdown()

        assert _event_types(store) == ['cap_hit']

    @pytest.mark.asyncio
    async def test_a_gate_constructed_without_a_store_writes_nowhere_and_raises_nothing(
        self, monkeypatch,
    ):
        """cost_store defaults to None: the cap still lands, with no row to write."""
        monkeypatch.setenv('CLAUDE_OAUTH_A', 'token-a')
        config = UsageCapConfig(
            wait_for_reset=False,
            accounts=[AccountConfig(name='max-a', oauth_token_env='CLAUDE_OAUTH_A')],
        )
        gate = UsageGate(config)
        try:
            drive_to(gate, 'max-a', AccountPhase.CAPPED)
            await gate.flush_events()
        finally:
            await gate.shutdown()

        assert gate.capped_account_names == ('max-a',)

    def test_project_id_defaults_to_none(self):
        gate = _make_gate()
        assert gate.project_id is None

    def test_run_id_defaults_to_none(self):
        gate = _make_gate()
        assert gate.run_id is None

    def test_project_id_setter(self):
        gate = _make_gate()
        gate.project_id = 'my-project'
        assert gate.project_id == 'my-project'

    def test_run_id_setter(self):
        gate = _make_gate()
        gate.run_id = 'run-abc-123'
        assert gate.run_id == 'run-abc-123'


# --- CostStore cap_hit event ---


class TestCostStoreCapHitEvent:
    @pytest.mark.asyncio
    async def test_cap_hit_calls_save_account_event(self):
        """An observed cap writes one 'cap_hit' row naming the account."""
        gate = _make_gate(num_accounts=1)
        store = _attach_store(gate)
        gate.project_id = 'proj-1'
        gate.run_id = 'run-42'

        _observe_on(gate, 'max-a', _failed(f'{_CAP} resets in 3h'))
        await gate.flush_events()

        assert [(name, event_type) for name, event_type, _ in _rows(store)] == [
            ('max-a', 'cap_hit'),
        ]

    @pytest.mark.asyncio
    async def test_cap_hit_event_carries_project_and_run_ids(self):
        gate = _make_gate(num_accounts=1)
        store = _attach_store(gate)
        gate.project_id = 'dark_factory'
        gate.run_id = 'run-99'

        _observe_on(gate, 'max-a', _failed(f'{_CAP} resets in 1h'))
        await gate.flush_events()

        call = store.save_account_event.call_args
        assert call.kwargs['project_id'] == 'dark_factory'
        assert call.kwargs['run_id'] == 'run-99'

    @pytest.mark.asyncio
    async def test_cap_hit_event_details_contains_reason(self):
        """The row's details are JSON carrying the cap reason."""
        gate = _make_gate(num_accounts=1)
        store = _attach_store(gate)

        _observe_on(gate, 'max-a', _failed(_CAP))
        await gate.flush_events()

        [(_name, event_type, details)] = _rows(store)
        assert event_type == 'cap_hit'
        assert 'reason' in details

    @pytest.mark.asyncio
    async def test_no_cap_hit_event_without_cost_store(self):
        """No row and no error when the gate has no store."""
        gate = _make_gate(num_accounts=1)

        _observe_on(gate, 'max-a', _failed(_CAP))
        await gate.flush_events()

        assert gate.capped_account_names == ('max-a',)


# --- CostStore resumed event ---


class TestCostStoreResumedEvent:
    @pytest.mark.asyncio
    async def test_resumed_event_after_past_reset(self):
        """The resume loop's probe, fired once the reset has passed, writes the 'resumed' row."""
        gate = _make_gate(num_accounts=1, wait_for_reset=True)
        store = _attach_store(gate)
        gate.project_id = 'proj-x'
        gate.run_id = 'run-r1'
        try:
            await _resume_by_the_gates_own_probe(gate, 'max-a')
            await gate.flush_events()
        finally:
            await gate.shutdown()

        # The cap's own row, then the one row the resume writes.
        assert [(name, event_type) for name, event_type, _ in _rows(store)] == [
            ('max-a', 'cap_hit'), ('max-a', 'resumed'),
        ]
        assert snapshot_of(gate, 'max-a').phase is AccountPhase.PROBING

    @pytest.mark.asyncio
    async def test_resumed_event_details_has_label(self):
        """The 'resumed' row's details carry a label naming what reopened the account."""
        gate = _make_gate(num_accounts=1)
        store = _attach_store(gate)
        reset = _future_minute()
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=reset)

        gate.reopen_expired_caps(now=reset)
        await gate.flush_events()

        assert _rows(store)[-1] == ('max-a', 'resumed', {'label': 'reset time passed'})

    @pytest.mark.asyncio
    async def test_no_resumed_event_without_cost_store(self):
        """No error when the gate has no store and the probe resumes the account."""
        gate = _make_gate(num_accounts=1, wait_for_reset=True)
        try:
            await _resume_by_the_gates_own_probe(gate, 'max-a')
        finally:
            await gate.shutdown()

        assert snapshot_of(gate, 'max-a').phase is AccountPhase.PROBING


# --- CostStore failover event ---


class TestCostStoreFailoverEvent:
    @pytest.mark.asyncio
    async def test_failover_event_emitted_on_account_switch(self):
        """When before_invoke switches accounts, a 'failover' row is written."""
        gate = _make_gate(num_accounts=2)
        store = _attach_store(gate)

        # First call — max-a serves; no failover
        token1 = await gate.before_invoke()
        assert token1 is not None
        assert token1.token == 'token-a'
        await gate.flush_events()
        assert _rows(store) == []

        # Cap max-a, second call should pick max-b and write the failover
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        token2 = await gate.before_invoke()
        assert token2 is not None
        assert token2.token == 'token-b'
        await gate.flush_events()

        # The cap's own row, then the one row the switch writes.
        assert _event_types(store) == ['cap_hit', 'failover']

    @pytest.mark.asyncio
    async def test_no_failover_on_first_invoke(self):
        """The first before_invoke picks an account but writes no failover row."""
        gate = _make_gate(num_accounts=2)
        store = _attach_store(gate)

        await gate.before_invoke()
        await gate.flush_events()

        store.save_account_event.assert_not_called()

    @pytest.mark.asyncio
    async def test_no_failover_when_same_account(self):
        """No failover row if the same account serves consecutive calls."""
        gate = _make_gate(num_accounts=2)
        store = _attach_store(gate)

        await gate.before_invoke()
        await gate.before_invoke()
        await gate.flush_events()

        store.save_account_event.assert_not_called()

    @pytest.mark.asyncio
    async def test_failover_details_has_from_and_to(self):
        """The failover row's details name the 'from' and 'to' accounts."""
        gate = _make_gate(num_accounts=2)
        store = _attach_store(gate)

        first = await gate.before_invoke()
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        second = await gate.before_invoke()
        await gate.flush_events()

        assert first is not None and second is not None
        assert _rows(store)[-1] == (
            'max-b', 'failover', {'from': first.name, 'to': second.name},
        )
        assert (first.name, second.name) == ('max-a', 'max-b')

    @pytest.mark.asyncio
    async def test_no_failover_event_without_cost_store(self):
        """No error on failover when the gate has no store."""
        gate = _make_gate(num_accounts=2)

        await gate.before_invoke()
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        token = await gate.before_invoke()
        assert token is not None
        assert token.token == 'token-b'  # failover happened silently


# --- All event paths with no store ---


class TestNoCostStore:
    """All three row-writing paths silently write nothing when the gate has
    no store — no AttributeError, no TypeError, no output."""

    @pytest.mark.asyncio
    async def test_cap_hit_no_error(self):
        gate = _make_gate(num_accounts=1)
        _observe_on(gate, 'max-a', _failed(_CAP))
        await gate.flush_events()
        assert gate.capped_account_names == ('max-a',)  # cap still registered

    @pytest.mark.asyncio
    async def test_resumed_no_error(self):
        gate = _make_gate(num_accounts=1)
        reset = _future_minute()
        drive_to(gate, 'max-a', AccountPhase.CAPPED, resets_at=reset)
        gate.reopen_expired_caps(now=reset)
        await gate.flush_events()
        assert snapshot_of(gate, 'max-a').phase is AccountPhase.PROBING  # still uncapped correctly

    @pytest.mark.asyncio
    async def test_failover_no_error(self):
        gate = _make_gate(num_accounts=2)
        token1 = await gate.before_invoke()
        assert token1 is not None
        assert token1.token == 'token-a'
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        token2 = await gate.before_invoke()
        assert token2 is not None
        assert token2.token == 'token-b'  # failover worked silently

    @pytest.mark.asyncio
    async def test_all_three_paths_no_error(self):
        """Exercise all three paths in one test to prove no leakage of side-effects."""
        gate = _make_gate(num_accounts=2, wait_for_reset=False)

        # Cap A by observe on its lease (cap_hit path)
        lease = await gate.before_invoke()
        assert lease is not None
        InvokeSlot(gate, lease).observe(_failed(f'{_CAP} resets in 3h'))
        await gate.flush_events()

        # Failover to B
        token = await gate.before_invoke()
        assert token is not None
        assert token.token == 'token-b'

        # Reopen A by the clock passing its reset (resumed path)
        assert gate.reopen_expired_caps(now=datetime.now(UTC) + timedelta(hours=4)) is True
        await gate.flush_events()
        assert gate.capped_account_names == ()


# --- build_usage_gate helper ---


class TestBuildUsageGateHelper:
    """Tests for the shared build_usage_gate() helper in _orch_helpers.py."""

    def test_build_usage_gate_returns_usage_gate_instance(self):
        """build_usage_gate with 1 account returns a UsageGate instance."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(acct_cfgs, ['tok-a'])
        assert isinstance(gate, UsageGate)

    def test_build_usage_gate_injects_tokens_without_env_lookup(self):
        """Tokens are taken from the parallel list, not from os.environ."""
        acct_cfgs = [
            AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A'),
            AccountConfig(name='test-b', oauth_token_env='TEST_TOKEN_B'),
        ]
        gate = build_usage_gate(acct_cfgs, ['tok-a', 'tok-b'])
        assert gate.account_names == ('test-a', 'test-b')
        first = gate.try_lease()
        second = gate.try_lease(exclude=['test-a'])
        assert first is not None and second is not None
        assert (first.name, first.token) == ('test-a', 'tok-a')
        assert (second.name, second.token) == ('test-b', 'tok-b')

    @pytest.mark.asyncio
    async def test_build_usage_gate_starts_open(self):
        """The gate is open immediately after construction: before_invoke serves at once."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(acct_cfgs, ['tok-a'])
        assert not gate.is_paused
        lease = await gate.before_invoke(park=False)
        assert lease is not None and lease.name == 'test-a'

    @pytest.mark.asyncio
    async def test_build_usage_gate_applies_wait_for_reset(self):
        """wait_for_reset=True: a cap inside the running loop starts the account's resume task."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(acct_cfgs, ['tok-a'], wait_for_reset=True)
        before = set(asyncio.all_tasks())
        try:
            drive_to(gate, 'test-a', AccountPhase.CAPPED)
            assert len(set(asyncio.all_tasks()) - before) == 1
        finally:
            await gate.shutdown()

    def test_build_usage_gate_applies_session_budget_usd(self):
        """session_budget_usd: check_session_budget raises once the tally reaches it."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(acct_cfgs, ['tok-a'], session_budget_usd=7.5)
        gate.on_agent_complete(7.0)
        gate.check_session_budget()
        gate.on_agent_complete(0.5)
        with pytest.raises(SessionBudgetExhausted):
            gate.check_session_budget()

    def test_build_usage_gate_raises_on_length_mismatch(self):
        """ValueError is raised when account_configs and tokens have different lengths."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        with pytest.raises(ValueError, match='length'):
            build_usage_gate(acct_cfgs, ['tok-a', 'tok-b'])  # 1 cfg, 2 tokens

    def test_build_usage_gate_raises_on_bare_string_tokens(self):
        """TypeError is raised when tokens is a bare str instead of a list/tuple."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        with pytest.raises(TypeError, match='bare str'):
            build_usage_gate(acct_cfgs, 'tok-a')  # bare string, not a list

    @pytest.mark.asyncio
    async def test_build_usage_gate_applies_probe_interval_secs(self, monkeypatch):
        """probe_interval_secs and max_probe_interval_secs set the resume loop's waits:
        the base, doubling per failed probe, held at the ceiling."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(
            acct_cfgs, ['tok-a'],
            wait_for_reset=True,
            probe_interval_secs=7,
            max_probe_interval_secs=42,
            probe=AsyncMock(side_effect=[False, False, False, True]),
        )
        waits: list[float] = []

        async def record_the_wait(delay: float) -> None:
            waits.append(delay)

        monkeypatch.setattr(asyncio, 'sleep', record_the_wait)
        before = set(asyncio.all_tasks())
        try:
            drive_to(gate, 'test-a', AccountPhase.CAPPED, resets_at=_future_minute(hours=5))
            await asyncio.gather(*(set(asyncio.all_tasks()) - before))
        finally:
            await gate.shutdown()

        assert waits == [7, 14, 28, 42]
        assert snapshot_of(gate, 'test-a').phase is AccountPhase.PROBING

    def test_build_usage_gate_run_probe_is_asyncmock(self):
        """gate._run_probe is an AsyncMock so tests don't spawn real claude processes."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(acct_cfgs, ['tok-a'])
        assert isinstance(gate._run_probe, AsyncMock)


class TestInvokeSlot:
    """The invoke_slot context manager's probe claim, settled by observe."""

    @pytest.mark.asyncio
    async def test_an_observed_success_opens_the_probed_account(self):
        """A success observed on the slot that claimed the probe opens the account."""
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.PROBING)

        async with gate.invoke_slot() as slot:
            assert slot.token == 'token-a'
            assert gate.probe_in_flight_account_names == ('max-a',)
            decision = slot.observe(AgentResult(success=True, output='done', cost_usd=0.50))

        assert decision.verdict is AccountVerdict.SERVED
        assert gate.probe_in_flight_account_names == ()
        assert snapshot_of(gate, 'max-a').phase is AccountPhase.AVAILABLE
        assert gate.cumulative_cost == pytest.approx(0.50)

    @pytest.mark.asyncio
    async def test_an_observed_cap_settles_the_slot(self):
        """An observed cap settles the slot: the account is CAPPED, and the
        slot takes no second verdict."""
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.PROBING)

        async with gate.invoke_slot() as slot:
            decision = slot.observe(_failed(f'{_CAP}. Resets in 3h.'))
            assert decision.verdict is AccountVerdict.CAPPED
            assert snapshot_of(gate, 'max-a').phase is AccountPhase.CAPPED
            with pytest.raises(SlotAlreadySettled):
                slot.observe(AgentResult(success=True, output=''))

        assert gate.capped_account_names == ('max-a',)
        assert gate.probe_in_flight_account_names == ()

    @pytest.mark.asyncio
    async def test_unsettled_exit_releases_probe_slot(self):
        """Exiting without an observed verdict releases the probe slot."""
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.PROBING)

        async with gate.invoke_slot() as _:
            # Simulate resume-failed: just exit without settling
            assert gate.probe_in_flight_account_names == ('max-a',)

        # __aexit__ should have released
        assert gate.probe_in_flight_account_names == ()

    @pytest.mark.asyncio
    async def test_exception_releases_probe_slot(self):
        """Exceptions release the probe slot via __aexit__."""
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.PROBING)

        with pytest.raises(RuntimeError, match='boom'):
            async with gate.invoke_slot() as _:
                assert gate.probe_in_flight_account_names == ('max-a',)
                raise RuntimeError('boom')

        assert gate.probe_in_flight_account_names == ()

    @pytest.mark.asyncio
    async def test_an_observed_verdict_suppresses_the_exit_release(self):
        """Once observed, the slot's exit releases nothing — not even a claim
        another caller took on the same account since."""
        gate = _make_gate(num_accounts=2)
        drive_to(gate, 'max-a', AccountPhase.PROBING)

        async with gate.invoke_slot() as slot:
            assert slot.observe(_failed(f'{_CAP} resets in 3h')).verdict is AccountVerdict.CAPPED
            # The clock passes the reset and another caller claims max-a's probe.
            assert gate.reopen_expired_caps(now=datetime.now(UTC) + timedelta(hours=4)) is True
            other = gate.try_lease()
            assert other is not None and other.name == 'max-a'

        assert gate.probe_in_flight_account_names == ('max-a',)
        assert gate.lease_is_current(other)

    @pytest.mark.asyncio
    async def test_normal_account_no_probe(self):
        """A non-probing account: an observed success, no probe claim involved."""
        gate = _make_gate(num_accounts=1)

        async with gate.invoke_slot() as slot:
            assert slot.token == 'token-a'
            assert gate.probe_in_flight_account_names == ()
            decision = slot.observe(AgentResult(success=True, output='done', cost_usd=1.0))

        assert decision.verdict is AccountVerdict.SERVED
        assert gate.probe_in_flight_account_names == ()
        assert gate.cumulative_cost == pytest.approx(1.0)


def test_orchestrator_usage_gate_shim_is_gone() -> None:
    """Task 6641: shared.usage_gate is the only import path; do not restore the orchestrator re-export shim."""
    assert importlib.util.find_spec('orchestrator.usage_gate') is None
