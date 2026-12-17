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


# --- Refresh (time-based) ---


class TestRefreshCappedAccounts:
    @pytest.mark.asyncio
    async def test_uncaps_account_when_resets_at_passed(self):
        gate = _make_gate(num_accounts=1)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.resets_at = datetime.now(UTC) - timedelta(hours=1)
        acct.pause_started_at = datetime.now(UTC) - timedelta(hours=2)

        any_uncapped = await gate._refresh_capped_accounts()

        assert any_uncapped is True
        assert acct.capped is False

    @pytest.mark.asyncio
    async def test_keeps_account_capped_when_resets_at_in_future(self):
        gate = _make_gate(num_accounts=1)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.resets_at = datetime.now(UTC) + timedelta(hours=1)

        any_uncapped = await gate._refresh_capped_accounts()

        assert any_uncapped is False
        assert acct.capped is True

    @pytest.mark.asyncio
    async def test_keeps_account_capped_when_resets_at_is_none(self):
        gate = _make_gate(num_accounts=1)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.resets_at = None

        any_uncapped = await gate._refresh_capped_accounts()

        assert any_uncapped is False
        assert acct.capped is True

    @pytest.mark.asyncio
    async def test_uncaps_multiple_past_reset_accounts(self):
        gate = _make_gate(num_accounts=2)
        for acct in gate._accounts:
            drive_to(gate, acct.name, AccountPhase.CAPPED)
            acct.resets_at = datetime.now(UTC) - timedelta(hours=1)
            acct.pause_started_at = datetime.now(UTC) - timedelta(hours=2)

        any_uncapped = await gate._refresh_capped_accounts()

        assert any_uncapped is True
        assert not gate._accounts[0].capped
        assert not gate._accounts[1].capped

    @pytest.mark.asyncio
    async def test_mixed_reset_times(self):
        """One account past reset, one still in future."""
        gate = _make_gate(num_accounts=3)
        for acct in gate._accounts:
            drive_to(gate, acct.name, AccountPhase.CAPPED)
            acct.pause_started_at = datetime.now(UTC)
        gate._accounts[0].resets_at = datetime.now(UTC) + timedelta(hours=1)  # future
        gate._accounts[1].resets_at = datetime.now(UTC) - timedelta(hours=1)  # past
        gate._accounts[2].resets_at = datetime.now(UTC) + timedelta(hours=2)  # future

        any_uncapped = await gate._refresh_capped_accounts()

        assert any_uncapped is True
        assert gate._accounts[0].capped is True
        assert gate._accounts[1].capped is False
        assert gate._accounts[2].capped is True

    @pytest.mark.asyncio
    async def test_gate_reopens_when_any_uncapped(self):
        gate = _make_gate(num_accounts=2)
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        gate._accounts[0].resets_at = datetime.now(UTC) + timedelta(hours=1)
        drive_to(gate, 'max-b', AccountPhase.CAPPED)
        gate._accounts[1].resets_at = datetime.now(UTC) - timedelta(hours=1)
        gate._accounts[1].pause_started_at = datetime.now(UTC)
        gate._open.clear()

        await gate._refresh_capped_accounts()

        assert gate._open.is_set()

    @pytest.mark.asyncio
    async def test_tracks_pause_duration_on_uncap(self):
        gate = _make_gate(num_accounts=1)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)
        acct.pause_started_at = datetime.now(UTC) - timedelta(seconds=10)
        # step-29/30: _total_pause_secs is gate-level-only. Backdate the gate
        # clock to match the per-account backdate.
        gate._pause_started_at = datetime.now(UTC) - timedelta(seconds=10)

        await gate._refresh_capped_accounts()

        assert gate._total_pause_secs > 9.0

    @pytest.mark.asyncio
    async def test_before_invoke_blocks_when_resets_at_in_future(self):
        """When all capped with resets_at in future, before_invoke should block."""
        gate = _make_gate(num_accounts=2)
        for acct in gate._accounts:
            drive_to(gate, acct.name, AccountPhase.CAPPED)
            acct.resets_at = datetime.now(UTC) + timedelta(hours=1)

        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(gate.before_invoke(), timeout=0.2)

    @pytest.mark.asyncio
    async def test_before_invoke_finds_reset_via_refresh(self):
        """All flagged capped, but B's reset time has passed — should pick B."""
        gate = _make_gate(num_accounts=3)
        for acct in gate._accounts:
            drive_to(gate, acct.name, AccountPhase.CAPPED)
            acct.pause_started_at = datetime.now(UTC)
            acct.resets_at = datetime.now(UTC) + timedelta(hours=1)
        # B has already reset
        gate._accounts[1].resets_at = datetime.now(UTC) - timedelta(hours=1)

        token = await asyncio.wait_for(gate.before_invoke(), timeout=0.5)

        assert token is not None
        assert token.token == 'token-b'
        assert gate._accounts[1].capped is False


# --- Resume probe (timer-based) ---


class TestResumeProbe:
    @pytest.mark.asyncio
    async def test_sleeps_until_resets_at_then_uncaps(self):
        gate = _make_gate()
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) + timedelta(milliseconds=50)

        await asyncio.wait_for(
            gate._account_resume_probe_loop(acct), timeout=1.0,
        )

        assert acct.capped is False
        assert gate._open.is_set()

    @pytest.mark.asyncio
    async def test_reopens_global_gate(self):
        gate = _make_gate()
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)  # already past
        gate._open.clear()

        await gate._account_resume_probe_loop(acct)

        assert gate._open.is_set()

    @pytest.mark.asyncio
    async def test_noop_if_already_uncapped(self):
        """If _refresh_capped_accounts already uncapped the account, probe skips."""
        gate = _make_gate()
        acct = gate._accounts[0]
        acct.pause_started_at = None
        acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)

        old_pause_secs = gate._total_pause_secs
        await gate._account_resume_probe_loop(acct)

        # No double-counting of pause duration
        assert gate._total_pause_secs == old_pause_secs

    @pytest.mark.asyncio
    async def test_defaults_to_1h_when_no_resets_at(self):
        """When resets_at is None, probe defaults to 1h — verify it doesn't crash."""
        gate = _make_gate()
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = None

        # Start probe, then cancel after a short delay (don't wait 1h)
        task = asyncio.create_task(gate._account_resume_probe_loop(acct))
        await asyncio.sleep(0.05)
        # Probe should still be sleeping (1h default)
        assert not task.done()
        assert acct.capped is True
        task.cancel()
        await asyncio.wait_for(task, timeout=1.0)

    @pytest.mark.asyncio
    async def test_probe_cancellation(self):
        """Probe should be cancellable while sleeping and leave account capped."""
        gate = _make_gate()
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.resets_at = datetime.now(UTC) + timedelta(hours=1)

        task = asyncio.create_task(gate._account_resume_probe_loop(acct))
        await asyncio.sleep(0.05)
        task.cancel()
        await asyncio.wait_for(task, timeout=1.0)

        assert acct.capped is True

    @pytest.mark.asyncio
    async def test_tracks_pause_duration(self):
        gate = _make_gate()
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC) - timedelta(seconds=10)
        acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)
        # step-29/30: _total_pause_secs is gate-level-only. Backdate the gate
        # clock to match the per-account backdate.
        gate._pause_started_at = datetime.now(UTC) - timedelta(seconds=10)

        await gate._account_resume_probe_loop(acct)

        assert gate._total_pause_secs > 9.0
        assert acct.pause_started_at is None


# --- Cap retry rotation ---


class TestCapRetryRotation:
    @pytest.mark.asyncio
    async def test_cap_retry_rotation_order(self):
        """Cap A → pick B → cap B → pick C."""
        gate = _make_gate(num_accounts=3)

        token1 = await gate.before_invoke()
        assert token1 is not None
        assert token1.token == 'token-a'

        gate.detect_cap_hit("You've hit your limit · resets 5pm",
                            '', 'claude', oauth_token='token-a')
        assert gate._accounts[0].capped is True
        assert gate._open.is_set()

        token2 = await gate.before_invoke()
        assert token2 is not None
        assert token2.token == 'token-b'

        gate.detect_cap_hit("You've hit your limit · resets 6am",
                            '', 'claude', oauth_token='token-b')
        assert gate._accounts[1].capped is True
        assert gate._open.is_set()

        token3 = await gate.before_invoke()
        assert token3 is not None
        assert token3.token == 'token-c'

    @pytest.mark.asyncio
    async def test_all_capped_then_one_resets_via_timer(self):
        """All three capped, then B's reset time arrives."""
        gate = _make_gate(num_accounts=3)
        now = datetime.now(UTC)
        # B resets first, so the clock that reopens it reopens nothing else.
        for acct, hours in zip(gate._accounts, (2, 1, 3), strict=True):
            drive_to(gate, acct.name, AccountPhase.CAPPED)
            acct.resets_at = now + timedelta(hours=hours)
        gate._open.clear()

        async def uncap_b_after_delay():
            await asyncio.sleep(0.05)
            drive_to(gate, 'max-b', AccountPhase.AVAILABLE)
            gate._accounts[1].pause_started_at = None

        # Bind to a name (and await it below): a task with no strong
        # reference can be garbage-collected mid-execution (see the asyncio
        # docs on create_task), and awaiting it in `finally` reaps it
        # deterministically instead of leaking a pending task into the loop
        # if the assertions below fail first.
        uncap_task = asyncio.create_task(uncap_b_after_delay())
        try:
            # The background task's 0.05s uncap delay can be pushed well past
            # a tight ceiling when the event loop is starved under full-suite
            # xdist load (14k+ tests, 16 workers) — this is not a correctness
            # signal, just scheduling latency. Use a generous, load-tolerant
            # budget so the assertion is effectively on the rotation OUTCOME
            # (token-b) rather than wall-clock timing; it still raises
            # TimeoutError (failing the test) if the timer-reset rotation
            # never fires at all. 5s is ~100x the 0.05s delay — load-tolerant
            # while staying well clear of the 60s global pytest-timeout
            # (orchestrator/pyproject.toml): that timeout's thread method
            # os._exit()s the xdist worker on expiry rather than failing this
            # test cleanly, so a ceiling closer to it would trade one flake
            # class for a worse one. Matches the 5.0s precedent set for the
            # same starved-loop rationale in
            # fused-memory/tests/test_event_queue.py's _wait_for.
            token = await asyncio.wait_for(gate.before_invoke(), timeout=5)
        finally:
            await uncap_task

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
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        gate._accounts[0].resets_at = datetime.now(UTC) + timedelta(hours=1)

        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(gate.before_invoke(), timeout=0.1)

    @pytest.mark.asyncio
    async def test_cap_hit_marks_single_account(self):
        gate = _make_gate(num_accounts=1)
        gate.detect_cap_hit("You've hit your usage limit resets in 3h", '', 'claude', 'token-a')
        assert gate._accounts[0].capped is True
        assert gate.is_paused
        assert not gate._open.is_set()

    @pytest.mark.asyncio
    async def test_probe_uncaps_single_account(self):
        gate = _make_gate(num_accounts=1)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) + timedelta(milliseconds=50)

        await asyncio.wait_for(
            gate._account_resume_probe_loop(acct), timeout=1.0,
        )

        assert acct.capped is False
        assert gate._open.is_set()

    @pytest.mark.asyncio
    async def test_startup_check_is_noop(self):
        gate = _make_gate(num_accounts=1)
        await gate.check_at_startup()
        assert gate._accounts[0].capped is False
        assert not gate.is_paused


# --- Refresh vs probe interaction ---


class TestRefreshVsProbeInteraction:
    @pytest.mark.asyncio
    async def test_refresh_detects_reset_even_if_probe_sleeping(self):
        """Refresh should uncap an account whose reset time has passed,
        even though its probe task is still sleeping."""
        gate = _make_gate(num_accounts=3)
        for acct in gate._accounts:
            drive_to(gate, acct.name, AccountPhase.CAPPED)
            acct.pause_started_at = datetime.now(UTC)
            acct.resets_at = datetime.now(UTC) + timedelta(hours=1)
        # B has already reset
        gate._accounts[1].resets_at = datetime.now(UTC) - timedelta(hours=1)

        refreshed = await gate._refresh_capped_accounts()

        assert refreshed is True
        assert gate._accounts[0].capped is True
        assert gate._accounts[1].capped is False
        assert gate._accounts[2].capped is True

    @pytest.mark.asyncio
    async def test_gate_reopens_when_refresh_finds_uncapped(self):
        gate = _make_gate(num_accounts=2)
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        gate._accounts[0].resets_at = datetime.now(UTC) + timedelta(hours=1)
        drive_to(gate, 'max-b', AccountPhase.CAPPED)
        gate._accounts[1].pause_started_at = datetime.now(UTC)
        gate._accounts[1].resets_at = datetime.now(UTC) - timedelta(hours=1)
        gate._open.clear()

        await gate._refresh_capped_accounts()

        assert gate._open.is_set()


# --- Probe interval / backoff ---


class TestProbeInterval:
    @pytest.mark.asyncio
    async def test_probe_uncaps_after_interval_not_resets_at(self):
        """Probe should uncap after probe_interval_secs, not wait for resets_at."""
        gate = _make_gate(probe_interval_secs=1, max_probe_interval_secs=10)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        # resets_at is far in the future
        acct.resets_at = datetime.now(UTC) + timedelta(hours=5)

        await asyncio.wait_for(
            gate._account_resume_probe_loop(acct), timeout=3.0,
        )

        # Should have uncapped optimistically before resets_at
        assert acct.capped is False
        assert gate._open.is_set()
        # probe_count reset to 0 after successful probe
        assert acct.probe_count == 0

    @pytest.mark.asyncio
    async def test_probe_backoff(self):
        """Higher probe_count should mean longer sleep via exponential backoff."""
        gate = _make_gate(probe_interval_secs=1, max_probe_interval_secs=100)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) + timedelta(hours=5)
        acct.probe_count = 3  # 2^3 = 8 second interval

        # Should NOT complete in 0.5 seconds (interval is 8s)
        task = asyncio.create_task(gate._account_resume_probe_loop(acct))
        await asyncio.sleep(0.5)
        assert not task.done()
        assert acct.capped is True
        task.cancel()
        await asyncio.wait_for(task, timeout=1.0)

    @pytest.mark.asyncio
    async def test_probe_resets_count_after_resets_at(self):
        """probe_count should reset to 0 when past resets_at."""
        gate = _make_gate(probe_interval_secs=1, max_probe_interval_secs=10)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)  # already past
        acct.probe_count = 5

        await gate._account_resume_probe_loop(acct)

        assert acct.capped is False
        assert acct.probe_count == 0

    @pytest.mark.asyncio
    async def test_probe_respects_ceiling(self):
        """Backoff should be capped at max_probe_interval_secs."""
        gate = _make_gate(probe_interval_secs=1, max_probe_interval_secs=2)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) + timedelta(hours=5)
        acct.probe_count = 10  # 2^10 = 1024, but capped at 2

        # Should complete within 3 seconds (ceiling = 2s, not 1024s)
        await asyncio.wait_for(
            gate._account_resume_probe_loop(acct), timeout=4.0,
        )
        assert acct.capped is False

    @pytest.mark.asyncio
    async def test_probe_sleeps_remaining_when_close_to_reset(self):
        """When resets_at is closer than probe interval, sleep only until resets_at."""
        gate = _make_gate(probe_interval_secs=100, max_probe_interval_secs=1000)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        # 50ms until reset — much less than 100s probe interval
        acct.resets_at = datetime.now(UTC) + timedelta(milliseconds=50)

        await asyncio.wait_for(
            gate._account_resume_probe_loop(acct), timeout=1.0,
        )

        assert acct.capped is False
        assert acct.probe_count == 0  # past reset → count reset


# --- CostStore init / properties ---


class TestCostStoreInit:
    def test_init_accepts_cost_store_param(self):
        """UsageGate.__init__ must accept an optional cost_store keyword arg."""
        mock_cs = AsyncMock()
        config = UsageCapConfig(wait_for_reset=False, accounts=[])
        gate = UsageGate(config, cost_store=mock_cs)
        assert gate._cost_store is mock_cs

    def test_init_cost_store_defaults_to_none(self):
        """cost_store defaults to None when not supplied."""
        config = UsageCapConfig(wait_for_reset=False, accounts=[])
        gate = UsageGate(config)
        assert gate._cost_store is None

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

    def test_last_account_name_defaults_to_none(self):
        """_last_account_name is initialised to None."""
        gate = _make_gate()
        assert gate._last_account_name is None


# --- CostStore cap_hit event ---


class TestCostStoreCapHitEvent:
    @pytest.mark.asyncio
    async def test_cap_hit_calls_save_account_event(self):
        """detect_cap_hit fires save_account_event('cap_hit') when cost_store is set."""
        mock_cs = AsyncMock()
        gate = _make_gate(num_accounts=1)
        gate._cost_store = mock_cs
        gate._project_id = 'proj-1'
        gate._run_id = 'run-42'

        gate.detect_cap_hit(
            "You've hit your usage limit resets in 3h", '', 'claude', 'token-a',
        )
        # Drain the fire-and-forget task
        await asyncio.sleep(0)

        mock_cs.save_account_event.assert_called_once()
        call_kwargs = mock_cs.save_account_event.call_args
        assert call_kwargs.kwargs.get('account_name', call_kwargs.args[0] if call_kwargs.args else None) == 'max-a' or \
               call_kwargs.args[0] == 'max-a'
        # event_type must be 'cap_hit'
        event_type = call_kwargs.kwargs.get('event_type') or call_kwargs.args[1]
        assert event_type == 'cap_hit'

    @pytest.mark.asyncio
    async def test_cap_hit_event_carries_project_and_run_ids(self):
        mock_cs = AsyncMock()
        gate = _make_gate(num_accounts=1)
        gate._cost_store = mock_cs
        gate._project_id = 'dark_factory'
        gate._run_id = 'run-99'

        gate.detect_cap_hit(
            "You've hit your usage limit resets in 1h", '', 'claude', 'token-a',
        )
        await asyncio.sleep(0)

        call = mock_cs.save_account_event.call_args
        # project_id and run_id must be passed
        all_args = list(call.args) + list(call.kwargs.values())
        assert 'dark_factory' in all_args
        assert 'run-99' in all_args

    @pytest.mark.asyncio
    async def test_cap_hit_event_details_contains_reason(self):
        """details field should be a JSON string containing the cap reason."""
        mock_cs = AsyncMock()
        gate = _make_gate(num_accounts=1)
        gate._cost_store = mock_cs

        gate.detect_cap_hit(
            "You've hit your usage limit", '', 'claude', 'token-a',
        )
        await asyncio.sleep(0)

        call = mock_cs.save_account_event.call_args
        # Find the details arg (should be a JSON string with 'reason' key)
        all_args = list(call.args) + list(call.kwargs.values())
        details_str = next((a for a in all_args if isinstance(a, str) and 'reason' in a), None)
        assert details_str is not None
        import json as _json
        details = _json.loads(details_str)
        assert 'reason' in details

    @pytest.mark.asyncio
    async def test_no_cap_hit_event_without_cost_store(self):
        """No event emitted and no error raised when cost_store is None."""
        gate = _make_gate(num_accounts=1)
        assert gate._cost_store is None
        # Should complete without error
        gate.detect_cap_hit("You've hit your usage limit", '', 'claude', 'token-a')
        await asyncio.sleep(0)  # no tasks to drain, but no error either


# --- CostStore resumed event ---


async def _drain_cost_events(gate) -> None:
    """Await the gate's fire-and-forget cost-event writes.

    Since task 9804 (D11) _transition writes the 'resumed' row through the
    gate's fire-and-forget writer, so it lands after the loop returns.
    """
    await gate.flush_events()


def _event_types(cost_store) -> list[str]:
    """The event_type of every save_account_event call, in call order."""
    return [
        call.kwargs.get('event_type') or call.args[1]
        for call in cost_store.save_account_event.call_args_list
    ]


class TestCostStoreResumedEvent:
    @pytest.mark.asyncio
    async def test_resumed_event_after_past_reset(self):
        """'resumed' event is emitted when probe uncaps after resets_at has passed."""
        mock_cs = AsyncMock()
        gate = _make_gate(num_accounts=1)
        gate._cost_store = mock_cs
        gate._project_id = 'proj-x'
        gate._run_id = 'run-r1'

        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)  # past

        await gate._account_resume_probe_loop(acct)
        await _drain_cost_events(gate)

        # The cap's own row, then the one row the resume writes.
        assert _event_types(mock_cs) == ['cap_hit', 'resumed']
        call = mock_cs.save_account_event.call_args
        event_type = call.kwargs.get('event_type') or call.args[1]
        assert event_type == 'resumed'
        account_name = call.kwargs.get('account_name') or call.args[0]
        assert account_name == 'max-a'

    @pytest.mark.asyncio
    async def test_resumed_event_optimistic_probe(self):
        """'resumed' event is emitted on optimistic probe (resets_at in future)."""
        mock_cs = AsyncMock()
        gate = _make_gate(probe_interval_secs=1, max_probe_interval_secs=10,
                          num_accounts=1)
        gate._cost_store = mock_cs

        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) + timedelta(hours=5)  # future

        await asyncio.wait_for(
            gate._account_resume_probe_loop(acct), timeout=3.0,
        )
        await _drain_cost_events(gate)

        # The cap's own row, then the one row the resume writes.
        assert _event_types(mock_cs) == ['cap_hit', 'resumed']
        call = mock_cs.save_account_event.call_args
        event_type = call.kwargs.get('event_type') or call.args[1]
        assert event_type == 'resumed'

    @pytest.mark.asyncio
    async def test_resumed_event_details_has_label(self):
        """details JSON should include 'label' key describing the resume type."""
        mock_cs = AsyncMock()
        gate = _make_gate(num_accounts=1)
        gate._cost_store = mock_cs

        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)

        await gate._account_resume_probe_loop(acct)
        await _drain_cost_events(gate)

        call = mock_cs.save_account_event.call_args
        all_args = list(call.args) + list(call.kwargs.values())
        import json as _json
        details_str = next((a for a in all_args if isinstance(a, str) and 'label' in a), None)
        assert details_str is not None
        details = _json.loads(details_str)
        assert 'label' in details

    @pytest.mark.asyncio
    async def test_no_resumed_event_without_cost_store(self):
        """No error when cost_store is None and probe loop completes."""
        gate = _make_gate(num_accounts=1)
        assert gate._cost_store is None

        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)

        # Should complete cleanly with no AttributeError
        await gate._account_resume_probe_loop(acct)
        assert acct.capped is False


# --- CostStore failover event ---


class TestCostStoreFailoverEvent:
    @pytest.mark.asyncio
    async def test_failover_event_emitted_on_account_switch(self):
        """When before_invoke switches accounts, a 'failover' event is emitted."""
        mock_cs = AsyncMock()
        gate = _make_gate(num_accounts=2)
        gate._cost_store = mock_cs

        # First call — establishes max-a as last_account_name, no failover
        token1 = await gate.before_invoke()
        assert token1 is not None
        assert token1.token == 'token-a'
        assert gate._last_account_name == 'max-a'
        mock_cs.save_account_event.assert_not_called()

        # Cap max-a, second call should pick max-b and emit failover
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        token2 = await gate.before_invoke()
        assert token2 is not None
        assert token2.token == 'token-b'
        assert gate._last_account_name == 'max-b'

        # Let fire-and-forget cost event task run
        await asyncio.sleep(0)

        # The cap's own row, then the one row the switch writes.
        assert _event_types(mock_cs) == ['cap_hit', 'failover']
        call = mock_cs.save_account_event.call_args
        event_type = call.kwargs.get('event_type') or call.args[1]
        assert event_type == 'failover'

    @pytest.mark.asyncio
    async def test_no_failover_on_first_invoke(self):
        """First call to before_invoke sets last_account_name but emits no event."""
        mock_cs = AsyncMock()
        gate = _make_gate(num_accounts=2)
        gate._cost_store = mock_cs

        await gate.before_invoke()
        mock_cs.save_account_event.assert_not_called()

    @pytest.mark.asyncio
    async def test_no_failover_when_same_account(self):
        """No failover event if same account is returned on consecutive calls."""
        mock_cs = AsyncMock()
        gate = _make_gate(num_accounts=2)
        gate._cost_store = mock_cs

        await gate.before_invoke()
        mock_cs.save_account_event.assert_not_called()

        await gate.before_invoke()
        mock_cs.save_account_event.assert_not_called()

    @pytest.mark.asyncio
    async def test_failover_details_has_from_and_to(self):
        """details JSON should include 'from' and 'to' account names."""
        mock_cs = AsyncMock()
        gate = _make_gate(num_accounts=2)
        gate._cost_store = mock_cs

        await gate.before_invoke()
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        await gate.before_invoke()

        # Let fire-and-forget cost event task run
        await asyncio.sleep(0)

        call = mock_cs.save_account_event.call_args
        all_args = list(call.args) + list(call.kwargs.values())
        import json as _json
        details_str = next((a for a in all_args if isinstance(a, str) and 'from' in a), None)
        assert details_str is not None
        details = _json.loads(details_str)
        assert details.get('from') == 'max-a'
        assert details.get('to') == 'max-b'

    @pytest.mark.asyncio
    async def test_no_failover_event_without_cost_store(self):
        """No error on failover when cost_store is None."""
        gate = _make_gate(num_accounts=2)
        assert gate._cost_store is None

        await gate.before_invoke()
        drive_to(gate, 'max-a', AccountPhase.CAPPED)
        token = await gate.before_invoke()
        assert token is not None
        assert token.token == 'token-b'  # failover happened silently


# --- All event paths with cost_store=None ---


class TestNoCostStore:
    """Comprehensive test that all three event emission paths silently no-op
    when cost_store is None — no AttributeError, no TypeError, no output."""

    @pytest.mark.asyncio
    async def test_cap_hit_no_error(self):
        gate = _make_gate(num_accounts=1)
        assert gate._cost_store is None
        gate.detect_cap_hit("You've hit your usage limit", '', 'claude', 'token-a')
        await asyncio.sleep(0)
        assert gate._accounts[0].capped is True  # cap still registered

    @pytest.mark.asyncio
    async def test_resumed_no_error(self):
        gate = _make_gate(num_accounts=1)
        assert gate._cost_store is None
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)
        await gate._account_resume_probe_loop(acct)
        assert acct.capped is False  # still uncapped correctly

    @pytest.mark.asyncio
    async def test_failover_no_error(self):
        gate = _make_gate(num_accounts=2)
        assert gate._cost_store is None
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
        assert gate._cost_store is None

        # Cap A via detect_cap_hit (cap_hit path)
        await gate.before_invoke()  # sets last_account_name = max-a
        gate.detect_cap_hit("You've hit your usage limit resets in 3h", '', 'claude', 'token-a')
        await asyncio.sleep(0)

        # Failover to B
        token = await gate.before_invoke()
        assert token is not None
        assert token.token == 'token-b'

        # Uncap A via probe loop (resumed path)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.pause_started_at = datetime.now(UTC)
        acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)
        await gate._account_resume_probe_loop(acct)
        assert acct.capped is False


# --- build_usage_gate helper ---


class TestBuildUsageGateHelper:
    """Tests for the shared build_usage_gate() helper in conftest.py."""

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
        assert len(gate._accounts) == 2
        assert gate._accounts[0].name == 'test-a'
        assert gate._accounts[0].token == 'tok-a'
        assert gate._accounts[1].name == 'test-b'
        assert gate._accounts[1].token == 'tok-b'

    def test_build_usage_gate_open_event_starts_set(self):
        """The gate's _open event is set (unpaused) immediately after construction."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(acct_cfgs, ['tok-a'])
        assert gate._open.is_set()

    def test_build_usage_gate_applies_wait_for_reset(self):
        """wait_for_reset=True is reflected in gate._config.wait_for_reset."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(acct_cfgs, ['tok-a'], wait_for_reset=True)
        assert gate._config.wait_for_reset is True

    def test_build_usage_gate_applies_session_budget_usd(self):
        """session_budget_usd is reflected in gate._config.session_budget_usd."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(acct_cfgs, ['tok-a'], session_budget_usd=7.5)
        assert gate._config.session_budget_usd == pytest.approx(7.5)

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

    def test_build_usage_gate_applies_probe_interval_secs(self):
        """probe_interval_secs and max_probe_interval_secs are forwarded to gate._config."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(
            acct_cfgs, ['tok-a'],
            probe_interval_secs=7,
            max_probe_interval_secs=42,
        )
        assert gate._config.probe_interval_secs == 7
        assert gate._config.max_probe_interval_secs == 42

    def test_build_usage_gate_run_probe_is_asyncmock(self):
        """gate._run_probe is an AsyncMock so tests don't spawn real claude processes."""
        acct_cfgs = [AccountConfig(name='test-a', oauth_token_env='TEST_TOKEN_A')]
        gate = build_usage_gate(acct_cfgs, ['tok-a'])
        assert isinstance(gate._run_probe, AsyncMock)


class TestInvokeSlot:
    """Tests for the InvokeSlot context manager."""

    @pytest.mark.asyncio
    async def test_confirm_clears_probe_in_flight(self):
        """Calling slot.confirm() clears probe_in_flight — normal success path."""
        gate = _make_gate(num_accounts=1)
        # Simulate freshly-probed account
        drive_to(gate, 'max-a', AccountPhase.PROBING)
        gate._open.set()

        async with gate.invoke_slot() as slot:
            assert slot.token == 'token-a'
            assert gate._accounts[0].probe_in_flight is True
            slot.confirm(0.50)

        assert gate._accounts[0].probe_in_flight is False

    @pytest.mark.asyncio
    async def test_detect_cap_hit_settles_slot(self):
        """slot.detect_cap_hit() returning True settles the slot — no double release."""
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.PROBING)
        gate._open.set()

        async with gate.invoke_slot() as slot:
            hit = slot.detect_cap_hit(
                "You've hit your usage limit. Resets in 3h.", '', 'claude',
            )
            assert hit is True
            assert gate._accounts[0].capped is True
            assert gate._accounts[0].probe_in_flight is False

        # __aexit__ should NOT re-release (idempotent, but verify no crash)
        assert gate._accounts[0].probe_in_flight is False

    @pytest.mark.asyncio
    async def test_unsettled_exit_releases_probe_slot(self):
        """Exiting without confirm or cap-hit releases the probe slot."""
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.PROBING)
        gate._open.set()

        async with gate.invoke_slot() as _:
            # Simulate resume-failed: just exit without settling
            assert gate._accounts[0].probe_in_flight is True

        # __aexit__ should have released
        assert gate._accounts[0].probe_in_flight is False

    @pytest.mark.asyncio
    async def test_exception_releases_probe_slot(self):
        """Exceptions release the probe slot via __aexit__."""
        gate = _make_gate(num_accounts=1)
        drive_to(gate, 'max-a', AccountPhase.PROBING)
        gate._open.set()

        with pytest.raises(RuntimeError, match='boom'):
            async with gate.invoke_slot() as _:
                assert gate._accounts[0].probe_in_flight is True
                raise RuntimeError('boom')

        assert gate._accounts[0].probe_in_flight is False

    @pytest.mark.asyncio
    async def test_settle_prevents_release(self):
        """Calling slot.settle() prevents __aexit__ from releasing."""
        gate = _make_gate(num_accounts=2)
        # Simulate heuristic cap detection path: _handle_cap_detected is
        # called directly, which clears probe_in_flight; slot.settle() marks
        # the slot as handled so __aexit__ doesn't call release_probe_slot.
        drive_to(gate, 'max-a', AccountPhase.PROBING)
        gate._open.set()

        async with gate.invoke_slot() as slot:
            assert gate._accounts[0].probe_in_flight is True
            # Simulate _handle_cap_detected clearing probe_in_flight
            gate._handle_cap_detected('heuristic cap', None, slot.token)
            slot.settle()

        assert gate._accounts[0].capped is True
        assert gate._accounts[0].probe_in_flight is False

    @pytest.mark.asyncio
    async def test_normal_account_no_probe(self):
        """Non-probing accounts: confirm works, no probe_in_flight involved."""
        gate = _make_gate(num_accounts=1)

        async with gate.invoke_slot() as slot:
            assert slot.token == 'token-a'
            assert gate._accounts[0].probe_in_flight is False
            slot.confirm(1.0)

        assert gate._accounts[0].probe_in_flight is False


def test_orchestrator_usage_gate_shim_is_gone() -> None:
    """Task 6641: shared.usage_gate is the only import path; do not restore the orchestrator re-export shim."""
    assert importlib.util.find_spec('orchestrator.usage_gate') is None
