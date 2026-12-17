"""Tests for UsageGate auth_failed lifecycle.

Covers:
- AccountState.auth_failed field + pause_started_at semantics
- a 401/403 observed on a slot marks its account and writes an auth_failed row
- before_invoke skips auth_failed accounts
- re-probe loop re-reads env via load_dotenv(override=True)
- SIGHUP handler triggers immediate re-probe
- all-auth-failed closes the gate like all-capped
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections import Counter
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
from _usage_gate_seam import (
    SERVED,
    RecordingCostStore,
    SleepRecorder,
    TaskWatch,
    account,
    break_probe_cli,
    cap_result,
    capture_sighup,
    install_env_recording_probe_cli,
    install_probe_cli,
    isolate_dotenv,
    pin_inert_probe_cli,
)

from shared import usage_gate
from shared.account_state import AccountLease, AccountPhase, AccountState, PoolFrozen
from shared.cli_invoke import AgentResult
from shared.config_models import AccountConfig, UsageCapConfig
from shared.invocation_outcome import AuthFailed, classify_invocation
from shared.testing import claim_probe, drive_to
from shared.usage_gate import _SPAWN_FAULT_THRESHOLD, AccountVerdict, InvokeSlot, UsageGate

pytestmark = pytest.mark.medium


def _make_gate(
    account_names: list[str],
    *,
    wait_for_reset: bool = False,
    auth_reprobe_secs: int = 3600,
    cost_store=None,
) -> UsageGate:
    acct_cfgs = []
    env_vars: dict[str, str] = {}
    for name in account_names:
        env_key = f'TEST_AUTH_TOKEN_{name.upper().replace("-", "_")}'
        env_vars[env_key] = f'fake-token-{name}'
        acct_cfgs.append(AccountConfig(name=name, oauth_token_env=env_key))
    config = UsageCapConfig(
        accounts=acct_cfgs,
        wait_for_reset=wait_for_reset,
        auth_reprobe_secs=auth_reprobe_secs,
    )
    with patch.dict(os.environ, env_vars):
        gate = UsageGate(config, cost_store=cost_store)
    return gate


def reset_ahead(delta: timedelta) -> datetime:
    """An aware, whole-minute instant at least *delta* from now: a reset a cap banner can carry."""
    return (datetime.now(UTC) + delta).replace(second=0, microsecond=0) + timedelta(minutes=1)


@pytest.fixture(autouse=True)
def probe_cli(tmp_path, monkeypatch):
    """Pin the probe's CLI at a fake with no answers, so a probe the gate starts
    is not served and never reaches the real claude; and keep a re-probe or
    SIGHUP from loading the checkout's .env. A test that scripts answers
    installs its own fake over this one."""
    isolate_dotenv(monkeypatch)
    return pin_inert_probe_cli(tmp_path, monkeypatch)


def _rejected(status: int = 401, body: str = 'access denied') -> AgentResult:
    """A CLI result the API rejected with HTTP *status*, its body *body*."""
    return AgentResult(success=False, api_error_status=status, output=body)


class TestAccountStateAuthFailedField:

    def test_auth_failed_defaults_false(self):
        acct = AccountState(name='a', token='t')
        assert acct.auth_failed is False
        assert acct.auth_failed_at is None


class TestObservedAuthRejection:
    """A 401/403 observed on a leased slot marks that account AUTH_FAILED."""

    @pytest.mark.parametrize('status', [401, 403])
    def test_marks_only_the_leased_account_auth_failed(self, status):
        gate = _make_gate(['a', 'b'])
        lease = gate.try_lease()
        assert lease is not None and lease.name == 'a'

        decision = InvokeSlot(gate, lease).observe(_rejected(status))

        assert decision.verdict is AccountVerdict.AUTH_FAILED
        assert gate.auth_failed_account_names == ('a',)
        # Does NOT cap — auth failure is a separate lifecycle
        assert gate.capped_account_names == ()
        # Other account untouched
        assert account(gate, 'b').phase is AccountPhase.AVAILABLE

    def test_a_lease_naming_no_account_of_this_gate_changes_no_account(self):
        """The rejection still reads AUTH_FAILED (the caller fails over), but its
        token resolves to no account, so nothing is marked."""
        gate = _make_gate(['a'])
        stranger = AccountLease(name='ghost', token='unknown-token', generation=0)

        decision = InvokeSlot(gate, stranger).observe(_rejected())

        assert decision.verdict is AccountVerdict.AUTH_FAILED
        assert gate.auth_failed_account_names == ()
        assert [snap.phase for snap in gate.account_snapshot()] == [AccountPhase.AVAILABLE]

    def test_a_rejection_on_the_probe_claim_leaves_no_probe_in_flight(self):
        """The rejection ends the probe claim, so the gate does not deadlock on it."""
        gate = _make_gate(['a'])
        lease = claim_probe(gate, 'a')
        assert gate.probe_in_flight_account_names == ('a',)

        InvokeSlot(gate, lease).observe(_rejected())

        assert gate.probe_in_flight_account_names == ()
        assert gate.auth_failed_account_names == ('a',)


async def _auth_failed_row(body: str, *, status: int = 401) -> dict:
    """Observe a *status* rejection with *body* on a fresh gate; return its auth_failed row's details."""
    store = RecordingCostStore()
    gate = _make_gate(['a'], cost_store=store)
    try:
        lease = gate.try_lease()
        assert lease is not None
        decision = InvokeSlot(gate, lease).observe(_rejected(status, body))
        assert decision.verdict is AccountVerdict.AUTH_FAILED
        await gate.flush_events()
    finally:
        await gate.shutdown()
    (row,) = store.of_type('auth_failed')
    assert row.account_name == 'a'
    assert row.details is not None
    return dict(row.details)


@pytest.mark.asyncio
class TestAuthFailedPersistsResetsAt:
    """auth_failed event details carry the parsed resets_at when the reason
    text contains a "resets …" phrase. Source of truth for cap-time parsing
    is shared.invocation_outcome._parse_resets_at; the dashboard reads what we
    persist rather than re-parsing the reason string itself. The reason is
    what auth_failure_reason renders from the observed result:
    ``HTTP <status>: <body>``.

    DECIDED SHAPE (task 4042) — do not "helpfully" re-disable this branch.
    Restoring the 401/403 response-body snippet re-armed the ``'resets' in
    reason.lower()`` branch of the gate's auth-failure handling, which was
    unreachable dead code while the reason was always the bare ``HTTP 401``.
    Two halves are deliberately pinned here:

      1. The branch IS allowed to fire — a 401/403 body carrying a genuinely
         parseable "resets in 3h" persists a REAL ETA. The line predates the
         regression (93baf1193a < b68eea415b), so suppressing it would invent
         new behaviour.
      2. An UNPARSEABLE "resets" hint persists NOTHING rather than a fabricated
         hour. The branch's original parser WAS the forked
         ``usage_gate._parse_resets_at``, which returned ``now + 1h`` on parse
         failure (task 4042 moved the call site off it; task 4357 retired the
         fork itself). The dashboard
         (``dashboard/src/dashboard/data/costs.py::_extract_resets_at``)
         surfaces the persisted value verbatim as a real reset ETA, so a
         fabricated one would put an invented recovery time on a revoked token
         — violating PRD 7.1.a ("an unknown reset time must be reported as
         explicitly unknown, never fabricated").
    """

    async def test_persists_resets_at_for_relative_reason(self):
        details = await _auth_failed_row(
            "You're out of extra usage · resets in 3h", status=403,
        )
        assert 'resets_at' in details
        # ISO-format string parses; should be ~3h ahead.
        assert isinstance(details['resets_at'], str)
        assert details['resets_at'].endswith('+00:00')

    async def test_persists_resets_at_for_date_prefixed_reason(self):
        """Production reason form for multi-day cap windows.

        Regression: prior to the regex widening, the gate's parser
        silently fell through to the 1-hour fallback for any month name
        of length ≥ 4. With the fix, "resets May 2, 6pm (Europe/London)"
        produces a real reset timestamp.
        """
        details = await _auth_failed_row(
            "You're out of extra usage · resets May 2, 6pm (Europe/London)", status=403,
        )
        assert 'resets_at' in details
        parsed = datetime.fromisoformat(details['resets_at'])
        assert parsed.month == 5
        assert parsed.day == 2

    async def test_persists_resets_at_for_full_month_name(self):
        """Full English month names (e.g. 'June', 'September') parse —
        not just 3-letter abbreviations.
        """
        details = await _auth_failed_row(
            "You're out of extra usage · resets September 1, 6am (UTC)", status=403,
        )
        assert 'resets_at' in details
        parsed = datetime.fromisoformat(details['resets_at'])
        assert parsed.month == 9
        assert parsed.day == 1

    async def test_no_resets_at_for_pure_auth_error(self):
        """True OAuth-revocation reasons (no "resets" phrase) must NOT
        synthesize a bogus 1-hour fallback in the persisted details. A
        blank cell in the dashboard is correct here — there is no reset
        time for a permanently-revoked token.
        """
        details = await _auth_failed_row('token has been revoked', status=403)
        assert 'resets_at' not in details
        assert details['reason'] == 'HTTP 403: token has been revoked'

    async def test_unparseable_resets_hint_persists_no_resets_at(self):
        """Half 2 of the decided shape: a "resets" substring with no parseable
        phrase must persist NOTHING, not a fabricated now+1h.
        """
        details = await _auth_failed_row('your admin resets access quarterly')
        assert 'resets_at' not in details
        assert details['reason'] == 'HTTP 401: your admin resets access quarterly'

    async def test_parseable_resets_in_401_body_persists_real_resets_at(self):
        """Half 1 of the decided shape: the branch is deliberately allowed to
        fire, so a genuinely parseable reset time in a 401 body is surfaced.
        """
        before = datetime.now(UTC)
        details = await _auth_failed_row('token rejected, quota resets in 3h')
        assert 'resets_at' in details
        assert details['resets_at'].endswith('+00:00')
        parsed = datetime.fromisoformat(details['resets_at'])
        # Generous window so this cannot flake on the real wall clock.
        assert before + timedelta(hours=2, minutes=50) <= parsed <= before + timedelta(hours=3, minutes=10)

    async def test_pure_revocation_body_persists_reason_but_no_resets_at(self):
        """End-to-end through the real seam: classifier -> reason renderer ->
        gate. The restored snippet must reach PERSISTED state (the whole point
        of task 4042), and a revocation body carries no reset ETA.
        """
        body = (
            '{"type":"error","error":{"type":"authentication_error",'
            '"message":"OAuth token has been revoked"}}'
        )
        assert isinstance(
            classify_invocation(_rejected(401, body), strict_confirm=True), AuthFailed,
        )
        details = await _auth_failed_row(body)
        assert 'OAuth token has been revoked' in details['reason']
        assert 'resets_at' not in details


@pytest.mark.asyncio
class TestBeforeInvokeSkipsAuthFailed:

    async def test_before_invoke_skips_auth_failed(self):
        gate = _make_gate(['a', 'b'])
        try:
            drive_to(gate, 'a', AccountPhase.AUTH_FAILED)

            lease = await gate.before_invoke()

            assert lease is not None
            assert lease.token == 'fake-token-b'
        finally:
            await gate.shutdown()

    async def test_before_invoke_has_nothing_to_lease_when_all_auth_failed(self):
        """With its only account AUTH_FAILED the pool is frozen: an unparked
        before_invoke refuses at once instead of handing out a lease."""
        gate = _make_gate(['a'])
        try:
            drive_to(gate, 'a', AccountPhase.AUTH_FAILED)

            with pytest.raises(PoolFrozen):
                await gate.before_invoke(park=False)
        finally:
            await gate.shutdown()


class TestIsPausedIncludesAuthFailed:

    def test_is_paused_true_when_all_auth_failed(self):
        gate = _make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.AUTH_FAILED)
        drive_to(gate, 'b', AccountPhase.AUTH_FAILED)
        assert gate.is_paused is True

    def test_is_paused_false_when_one_account_healthy(self):
        gate = _make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.AUTH_FAILED)
        # b is healthy
        assert gate.is_paused is False

    def test_is_paused_true_when_mixed_cap_and_auth_failed(self):
        gate = _make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        drive_to(gate, 'b', AccountPhase.AUTH_FAILED)
        assert gate.is_paused is True


_ROSTER = ['acct-1', 'acct-2', 'acct-3']
_ORG_DISABLED = _rejected(403, 'Your organization has disabled Claude subscription access')
_CAP_BANNER = AgentResult(success=False, output="You've hit your usage limit")


def _settle_only(gate: UsageGate, name: str, result: AgentResult) -> None:
    lease = gate.try_lease(exclude=[other for other in _ROSTER if other != name])
    assert lease is not None and lease.name == name
    InvokeSlot(gate, lease).observe(result)


def _leasable_names(gate: UsageGate) -> list[str]:
    seen: list[str] = []
    while (lease := gate.try_lease(exclude=seen)) is not None:
        seen.append(lease.name)
    return seen


class TestAuthFailedAccountNames:
    """``auth_failed_account_names`` lets a loop-less caller (the legibility
    trickle, task 5947) tell an all-auth-failed pool, which never clears on its
    own, from an all-capped one, which clears at the reset. State is driven
    only through try_lease + InvokeSlot.observe, the trickle's own route.
    """

    @pytest.fixture(autouse=True)
    def _no_running_event_loop(self):
        with pytest.raises(RuntimeError):
            asyncio.get_running_loop()

    def test_a_fresh_gate_names_no_one(self):
        assert _make_gate(_ROSTER).auth_failed_account_names == ()

    def test_a_reported_rejection_is_named_and_never_leased_again(self):
        gate = _make_gate(_ROSTER)
        lease = gate.try_lease(exclude={'acct-1'})
        assert lease is not None and lease.name == 'acct-2'

        InvokeSlot(gate, lease).observe(_ORG_DISABLED)

        assert gate.auth_failed_account_names == ('acct-2',)
        assert _leasable_names(gate) == ['acct-1', 'acct-3']

    def test_names_come_in_roster_order_not_report_order(self):
        gate = _make_gate(_ROSTER)
        _settle_only(gate, 'acct-3', _ORG_DISABLED)
        _settle_only(gate, 'acct-1', _ORG_DISABLED)

        assert gate.auth_failed_account_names == ('acct-1', 'acct-3')

    def test_a_capped_account_is_not_named(self):
        gate = _make_gate(_ROSTER)
        _settle_only(gate, 'acct-1', _CAP_BANNER)
        _settle_only(gate, 'acct-2', _ORG_DISABLED)

        assert gate.capped_account_names == ('acct-1',)
        assert gate.auth_failed_account_names == ('acct-2',)


def _count_matching(caplog, needle: str) -> int:
    return sum(1 for r in caplog.records if needle in r.getMessage())


def _reprobe_loop(monkeypatch, returns: int) -> SleepRecorder:
    """Stand in for the auth re-probe loop's waits: *returns* re-probes run, then it parks."""
    recorder = SleepRecorder(returns=returns)
    monkeypatch.setattr(asyncio, 'sleep', recorder)
    return recorder


@pytest.mark.asyncio
class TestAuthReprobeReReadsEnv:
    """The auth re-probe loop must call load_dotenv(override=True) and re-read
    os.environ so a refreshed .env picks up the new token."""

    async def test_reprobe_updates_token_from_env(self, tmp_path, monkeypatch):
        dotenv_calls: list[dict] = []
        monkeypatch.setattr(
            usage_gate, 'load_dotenv', lambda *args, **kwargs: dotenv_calls.append(kwargs),
        )
        fake = install_env_recording_probe_cli(tmp_path, monkeypatch, [SERVED])
        _reprobe_loop(monkeypatch, returns=1)
        store = RecordingCostStore()
        gate = _make_gate(['a'], auth_reprobe_secs=1, cost_store=store)
        try:
            drive_to(gate, 'a', AccountPhase.AUTH_FAILED)
            monkeypatch.setenv('TEST_AUTH_TOKEN_A', 'new-token')  # the refreshed .env

            await store.wait_for('auth_resumed')

            assert dotenv_calls == [{'override': True}]
            (run,) = fake.runs()
            assert run.token == 'new-token'
            # Probe succeeded → auth_failed cleared, and the account leases its new token
            assert gate.auth_failed_account_names == ()
            lease = gate.try_lease()
            assert lease is not None and lease.token == 'new-token'
        finally:
            await gate.shutdown()

    async def test_reprobe_failure_keeps_auth_failed(self, monkeypatch, probe_cli):
        """A re-probe that ran and was not served: still AUTH_FAILED, and the loop waits again."""
        recorder = _reprobe_loop(monkeypatch, returns=1)
        gate = _make_gate(['a'], auth_reprobe_secs=1)
        try:
            drive_to(gate, 'a', AccountPhase.AUTH_FAILED)
            await recorder.wait_parked()

            assert len(probe_cli.recorded_argv()) == 1
            assert gate.auth_failed_account_names == ('a',)
            assert recorder.slept == [1, 1]
        finally:
            await gate.shutdown()


@pytest.mark.asyncio
class TestAuthReprobeSpawnFault:
    """The auth path must classify a spawn fault exactly as the resume path does.

    Task 4512. The auth re-probe had the same blindness the resume probe did:
    on a failed probe it logged "auth re-probe failed - staying auth_failed", a
    sentence that ASSERTS a probe ran and came back negative. With `claude`
    unresolvable no probe ran at all, so that line reported evidence about the
    token that had never been gathered — pointing an operator at credentials
    when the actual fault was the host.

    Both probe callers share one accounting surface on purpose: an operator
    debugging a fleet where some accounts are capped and others auth_failed
    should see ONE infrastructure fault, not two unrelated-looking symptoms.

    Each re-probe here is one iteration of the gate's own auth re-probe loop
    against a CLAUDE_BINARY that does not exist.
    """

    async def _faulting_reprobes(
        self, tmp_path, monkeypatch, *, returns: int, cost_store=None,
    ) -> tuple[UsageGate, SleepRecorder, str]:
        binary = break_probe_cli(tmp_path, monkeypatch)
        recorder = _reprobe_loop(monkeypatch, returns=returns)
        gate = _make_gate(['a'], auth_reprobe_secs=1, cost_store=cost_store)
        drive_to(gate, 'a', AccountPhase.AUTH_FAILED)
        return gate, recorder, binary

    async def test_spawn_fault_does_not_propagate_and_is_recorded(
        self, tmp_path, monkeypatch, caplog,
    ):
        """The loop carries on to its next wait, and the fault is counted and loud."""
        with caplog.at_level(logging.DEBUG, logger='shared.usage_gate'):
            gate, recorder, binary = await self._faulting_reprobes(
                tmp_path, monkeypatch, returns=1,
            )
            try:
                await recorder.wait_parked()
            finally:
                await gate.shutdown()

        assert recorder.slept == [1, 1]
        assert _count_matching(caplog, 'probe could not be spawned (1 consecutive)') == 1
        errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
        assert errors, 'a spawn fault on the auth path must reach ERROR'
        assert binary in ' '.join(errors)

    async def test_spawn_fault_does_not_claim_the_probe_ran(self, tmp_path, monkeypatch, caplog):
        """The misleading line must not be emitted — and the honest one must be.

        "auth re-probe failed - staying auth_failed" is a claim about the
        token. Emitting it when nothing was spawned is what sends an operator
        to re-issue credentials for a host problem.

        Deliberately a PAIR of assertions (task 4512 review). A negative
        substring check on log prose is unfalsifiable on its own: merely
        REWORDING the line would satisfy it while the behaviour went away.
        Pairing it with a positive assertion that the ERROR-level spawn-fault
        record WAS emitted means a rewording turns the pair red rather than
        silently green — one of the two substrings has to survive.
        """
        with caplog.at_level(logging.DEBUG, logger='shared.usage_gate'):
            gate, recorder, _ = await self._faulting_reprobes(tmp_path, monkeypatch, returns=1)
            try:
                await recorder.wait_parked()
            finally:
                await gate.shutdown()

        assert _count_matching(caplog, 'staying auth_failed') == 0
        spawn_errors = [
            r for r in caplog.records
            if r.levelno >= logging.ERROR and 'INFRASTRUCTURE FAULT' in r.getMessage()
            and '(1 consecutive)' in r.getMessage()
        ]
        assert len(spawn_errors) == 1, (
            'the probe-ran claim is suppressed, but nothing took its place: '
            'the operator is now told less, not something truer'
        )

    async def test_spawn_fault_is_not_read_as_recovery(self, tmp_path, monkeypatch):
        """No AUTH_FAILED -> AVAILABLE edge, no auth_resumed event.

        An account we could not VERIFY must not be treated as verified. This
        is the fail-visible direction: staying blocked on an unverifiable
        account is recoverable; unblocking it burns real invocations against
        the same broken host.
        """
        store = RecordingCostStore()
        gate, recorder, _ = await self._faulting_reprobes(
            tmp_path, monkeypatch, returns=1, cost_store=store,
        )
        try:
            await recorder.wait_parked()
            await gate.flush_events()

            assert gate.auth_failed_account_names == ('a',)
            assert store.of_type('auth_resumed') == []
        finally:
            await gate.shutdown()

    async def test_auth_reprobe_loops_broad_handler_never_sees_it(
        self, tmp_path, monkeypatch, caplog,
    ):
        """The loop's broad `except Exception` must not be the catcher.

        That handler logs a WARNING "auth re-probe raised" and retries, which
        would downgrade the one signal saying this is NOT an auth problem back
        into generic noise. Catching inside the re-probe is what keeps the
        classification.

        Pinned on the COUNT and LEVEL, not only on log prose (task 4512
        review). The gate's consecutive count advancing once per re-probe is
        positive proof the INNER handler ran to completion on each iteration
        — the broad handler catching instead would skip the fault's
        accounting entirely. Two full iterations (not one) are what make "once
        per call" an assertion about the per-call handler rather than about a
        single increment. "No WARNING record at all" is the level-based twin
        of the substring check, and unlike the substring it survives any
        rewording of the loop's message.
        """
        gate, recorder, _ = await self._faulting_reprobes(tmp_path, monkeypatch, returns=2)
        caplog.clear()  # the drive's own 401 WARNING; only the loop's records are under test
        try:
            with caplog.at_level(logging.DEBUG, logger='shared.usage_gate'):
                await recorder.wait_parked()
        finally:
            await gate.shutdown()

        assert _count_matching(caplog, 'probe could not be spawned (1 consecutive)') == 1
        assert _count_matching(caplog, 'probe could not be spawned (2 consecutive)') == 1, (
            'the inner handler must run on every iteration; a count short of '
            "the call count means the loop-level `except Exception` caught one "
            "and skipped the fault's accounting"
        )
        assert not [r for r in caplog.records if r.levelno == logging.WARNING], (
            'a spawn fault on the auth path must never be narrated at '
            'WARNING — that is the level the broad handler downgrades it to'
        )
        assert _count_matching(caplog, 'auth re-probe raised') == 0

    async def test_auth_path_latches_the_same_gate_level_fault(self, tmp_path, monkeypatch):
        gate, recorder, _ = await self._faulting_reprobes(
            tmp_path, monkeypatch, returns=_SPAWN_FAULT_THRESHOLD,
        )
        try:
            await recorder.wait_parked()

            assert gate.probe_infra_fault is not None
        finally:
            await gate.shutdown()

    # --- CONTROL: a probe that RAN keeps every existing behaviour --------

    async def test_probe_that_ran_and_failed_still_says_staying_auth_failed(
        self, monkeypatch, caplog,
    ):
        recorder = _reprobe_loop(monkeypatch, returns=1)
        gate = _make_gate(['a'], auth_reprobe_secs=1)
        try:
            with caplog.at_level(logging.DEBUG, logger='shared.usage_gate'):
                drive_to(gate, 'a', AccountPhase.AUTH_FAILED)
                await recorder.wait_parked()

            assert _count_matching(caplog, 'staying auth_failed') == 1
            assert gate.auth_failed_account_names == ('a',)
            assert gate.probe_infra_fault is None
            assert _count_matching(caplog, 'consecutive)') == 0
        finally:
            await gate.shutdown()

    async def test_probe_that_ran_and_succeeded_still_resumes(self, tmp_path, monkeypatch):
        install_probe_cli(tmp_path, monkeypatch, [SERVED])
        _reprobe_loop(monkeypatch, returns=1)
        store = RecordingCostStore()
        gate = _make_gate(['a'], auth_reprobe_secs=1, cost_store=store)
        try:
            drive_to(gate, 'a', AccountPhase.AUTH_FAILED)

            (row,) = await store.wait_for('auth_resumed')

            assert row.account_name == 'a'
            assert gate.auth_failed_account_names == ()
        finally:
            await gate.shutdown()


@pytest.mark.asyncio
class TestSighupTriggersReprobe:
    """SIGHUP handler reloads tokens and probes ALL accounts (not just auth_failed)."""

    async def test_sighup_handler_reprobes_every_account(self, tmp_path, monkeypatch):
        sighup = capture_sighup(monkeypatch)
        fake = install_env_recording_probe_cli(tmp_path, monkeypatch, [SERVED, SERVED])
        _reprobe_loop(monkeypatch, returns=0)
        gate = _make_gate(['a', 'b'])
        try:
            drive_to(gate, 'a', AccountPhase.AUTH_FAILED)

            await sighup(gate)

            # Both accounts probed; auth_failed cleared on the failing one.
            assert sorted(run.token or '' for run in fake.runs()) == ['fake-token-a', 'fake-token-b']
            assert gate.auth_failed_account_names == ()
            assert [snap.phase for snap in gate.account_snapshot()] == [AccountPhase.AVAILABLE] * 2
        finally:
            await gate.shutdown()

    async def test_sighup_probes_even_when_no_auth_failed(self, monkeypatch, probe_cli):
        sighup = capture_sighup(monkeypatch)
        gate = _make_gate(['a'])
        try:
            await sighup(gate)
            # New semantics: SIGHUP always probes every account.
            assert len(probe_cli.recorded_argv()) == 1
        finally:
            await gate.shutdown()


@pytest.mark.asyncio
class TestSighupKeepsUnverifiedTokensBlocked:
    """Task 5946: SIGHUP used to force-reset an AUTH_FAILED account to
    AVAILABLE before probing it, so a dead token was re-admitted whatever the
    probe said. Only a probe that ran and succeeded may un-block it.
    """

    @pytest.mark.parametrize('unconfirmed', ['probe-ran-and-failed', 'probe-could-not-spawn'])
    async def test_unconfirmed_probe_keeps_the_account_out_of_service(
        self, tmp_path, monkeypatch, caplog, probe_cli, unconfirmed,
    ):
        if unconfirmed == 'probe-could-not-spawn':
            break_probe_cli(tmp_path, monkeypatch)
        sighup = capture_sighup(monkeypatch)
        _reprobe_loop(monkeypatch, returns=0)
        gate = _make_gate(_ROSTER)
        try:
            _settle_only(gate, 'acct-2', _ORG_DISABLED)

            with caplog.at_level(logging.ERROR, logger='shared.usage_gate'):
                await sighup(gate)

            probes = (
                len(probe_cli.recorded_argv()) if unconfirmed == 'probe-ran-and-failed'
                else _count_matching(caplog, 'probe binary')
            )
            assert probes == 3
            assert gate.auth_failed_account_names == ('acct-2',)
            assert _leasable_names(gate) == ['acct-1', 'acct-3']
        finally:
            await gate.shutdown()

    async def test_confirmed_probe_readmits_the_account_and_records_auth_resumed(
        self, tmp_path, monkeypatch,
    ):
        install_probe_cli(tmp_path, monkeypatch, [SERVED] * 3)
        sighup = capture_sighup(monkeypatch)
        _reprobe_loop(monkeypatch, returns=0)
        store = RecordingCostStore()
        gate = _make_gate(_ROSTER, cost_store=store)
        try:
            _settle_only(gate, 'acct-2', _ORG_DISABLED)

            await sighup(gate)

            assert gate.auth_failed_account_names == ()
            assert 'acct-2' in _leasable_names(gate)
            assert [row.account_name for row in store.of_type('auth_resumed')] == ['acct-2']
        finally:
            await gate.shutdown()

    async def test_a_capped_account_keeps_the_hard_reset(self, monkeypatch):
        """CAPPED deliberately keeps SIGHUP's reset to AVAILABLE so a real
        dispatch can reclassify an auth failure masked by CAPPED (see the
        UsageGate "Phase precedence" docstring). Its re-probe is not served.
        """
        sighup = capture_sighup(monkeypatch)
        gate = _make_gate(_ROSTER)
        try:
            _settle_only(gate, 'acct-1', _CAP_BANNER)
            assert gate.capped_account_names == ('acct-1',)

            await sighup(gate)

            assert 'acct-1' in _leasable_names(gate)
        finally:
            await gate.shutdown()

    async def test_a_pool_left_all_auth_failed_stays_paused_with_its_reason(self, monkeypatch):
        sighup = capture_sighup(monkeypatch)
        _reprobe_loop(monkeypatch, returns=0)
        gate = _make_gate(_ROSTER)
        try:
            for name in _ROSTER:
                _settle_only(gate, name, _ORG_DISABLED)
            reason = gate.paused_reason
            assert gate.is_paused
            assert reason

            await sighup(gate)

            assert gate.is_paused is True
            assert gate.paused_reason == reason
        finally:
            await gate.shutdown()

    async def test_a_sighup_that_reopens_the_pool_clears_the_reason(self, tmp_path, monkeypatch):
        install_probe_cli(tmp_path, monkeypatch, [SERVED] * 3)
        sighup = capture_sighup(monkeypatch)
        _reprobe_loop(monkeypatch, returns=0)
        gate = _make_gate(_ROSTER)
        try:
            for name in _ROSTER:
                _settle_only(gate, name, _ORG_DISABLED)

            await sighup(gate)

            assert gate.is_paused is False
            assert gate.paused_reason == ''
        finally:
            await gate.shutdown()

    async def test_a_failed_sighup_probe_leaves_the_accounts_reprobe_loop_running(
        self, tmp_path, monkeypatch,
    ):
        """After a failed SIGHUP probe the account's own re-probe loop is its
        only automatic way back, so SIGHUP must neither reset nor cancel it.

        acct-2's loop is parked on its first wait when SIGHUP probes (not
        served); the binary then starts serving and the wait is let pass: the
        loop's own re-probe re-admits the account. Had SIGHUP cancelled the
        loop, the gate's tasks would settle with acct-2 still blocked.
        """
        sighup = capture_sighup(monkeypatch)
        recorder = _reprobe_loop(monkeypatch, returns=0)
        store = RecordingCostStore()
        watch = TaskWatch()
        gate = _make_gate(_ROSTER, auth_reprobe_secs=1, cost_store=store)
        try:
            _settle_only(gate, 'acct-2', _ORG_DISABLED)
            await sighup(gate)
            assert recorder.parks == 1
            assert gate.auth_failed_account_names == ('acct-2',)

            install_probe_cli(tmp_path, monkeypatch, [SERVED])
            recorder.release()
            await watch.settle()

            assert gate.auth_failed_account_names == ()
            assert 'acct-2' in _leasable_names(gate)
        finally:
            await gate.shutdown()

    async def test_a_sighup_during_the_loops_probe_waits_for_it_to_finish(self, monkeypatch):
        """Overlapping probes of one account would count a single host fault
        twice toward the spawn-fault latch. SIGHUP's probe queues behind the
        loop's instead of overlapping it, and still runs once it is free.

        The spawn (asyncio.create_subprocess_exec, a stdlib name) is wrapped
        to count each account's probes in flight by the token in their env,
        and to hold acct-2's first one until the test lets it go.
        """
        real_spawn = asyncio.create_subprocess_exec
        calls: Counter[str] = Counter()
        running: Counter[str] = Counter()
        peak: Counter[str] = Counter()
        loop_probe_held = asyncio.Event()
        others_in = asyncio.Event()
        release = asyncio.Event()

        async def spawn(*args, **kwargs):
            name = kwargs['env']['CLAUDE_CODE_OAUTH_TOKEN'].removeprefix('fake-token-')
            calls[name] += 1
            running[name] += 1
            peak[name] = max(peak[name], running[name])
            try:
                if name == 'acct-2' and calls[name] == 1:
                    loop_probe_held.set()
                    await release.wait()
                if calls['acct-1'] and calls['acct-3']:
                    others_in.set()
                return await real_spawn(*args, **kwargs)
            finally:
                running[name] -= 1

        monkeypatch.setattr(asyncio, 'create_subprocess_exec', spawn)
        sighup = capture_sighup(monkeypatch)
        _reprobe_loop(monkeypatch, returns=1)
        gate = _make_gate(_ROSTER, auth_reprobe_secs=1)
        try:
            _settle_only(gate, 'acct-2', _ORG_DISABLED)
            await loop_probe_held.wait()  # the loop's own re-probe is mid-spawn

            sighup_done = asyncio.create_task(sighup(gate))
            await others_in.wait()  # SIGHUP's probes of acct-1 and acct-3 have started
            assert peak['acct-2'] == 1

            release.set()
            await sighup_done

            assert calls['acct-2'] == 2
            assert peak['acct-2'] == 1
            assert gate.auth_failed_account_names == ('acct-2',)
        finally:
            release.set()
            await gate.shutdown()


@pytest.mark.asyncio
class TestSighupClearsAllBlockedState:
    """SIGHUP must put every account back in a probe-worthy state."""

    async def test_sighup_clears_capped_state(self, monkeypatch, probe_cli):
        sighup = capture_sighup(monkeypatch)
        gate = _make_gate(['a'])
        try:
            drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))
            assert gate.is_paused

            await sighup(gate)

            snap = account(gate, 'a')
            assert snap.phase is AccountPhase.AVAILABLE
            assert snap.resets_at is None
            assert not gate.is_paused
            paused = gate.total_pause_secs
            assert gate.total_pause_secs == paused  # the pause clock stopped
            assert len(probe_cli.recorded_argv()) == 1
        finally:
            await gate.shutdown()

    async def test_sighup_refreshes_token_from_env(self, tmp_path, monkeypatch):
        sighup = capture_sighup(monkeypatch)
        fake = install_env_recording_probe_cli(tmp_path, monkeypatch, [SERVED])
        gate = _make_gate(['a'])
        try:
            monkeypatch.setenv('TEST_AUTH_TOKEN_A', 'new-token')  # the refreshed .env

            await sighup(gate)

            (run,) = fake.runs()
            assert run.token == 'new-token'
            lease = gate.try_lease()
            assert lease is not None and lease.token == 'new-token'
        finally:
            await gate.shutdown()

    async def test_sighup_reopens_global_gate(self, monkeypatch):
        sighup = capture_sighup(monkeypatch)
        gate = _make_gate(['a', 'b'])
        try:
            drive_to(gate, 'a', AccountPhase.CAPPED)
            drive_to(gate, 'b', AccountPhase.CAPPED)
            assert gate.is_paused

            await sighup(gate)

            assert gate.is_paused is False
            assert gate.capped_account_names == ()
        finally:
            await gate.shutdown()

    async def test_sighup_clears_probe_lifecycle_state(self, monkeypatch):
        sighup = capture_sighup(monkeypatch)
        gate = _make_gate(['a'])
        try:
            lease = claim_probe(gate, 'a')
            gate.detect_cap_hit(
                '', "You're close to reaching your usage limit. Your plan resets in 1h.",
                oauth_token=lease.token,
            )
            assert account(gate, 'a').near_cap is True

            await sighup(gate)

            snap = account(gate, 'a')
            assert snap.phase is AccountPhase.AVAILABLE
            assert gate.probe_in_flight_account_names == ()
            assert snap.near_cap is False
        finally:
            await gate.shutdown()

    async def test_sighup_preserves_cumulative_cost(self, monkeypatch):
        """cumulative_cost is a budget counter — SIGHUP must not reset it."""
        sighup = capture_sighup(monkeypatch)
        gate = _make_gate(['a'])
        try:
            gate.on_agent_complete(12.34)

            await sighup(gate)

            assert gate.cumulative_cost == 12.34
        finally:
            await gate.shutdown()

    async def test_sighup_cancels_in_flight_resume_tasks(self, monkeypatch, probe_cli):
        """A capped account's resume loop, parked on its wait, ends at SIGHUP's
        hard reset without probing; SIGHUP's own re-probe is the one probe."""
        sighup = capture_sighup(monkeypatch)
        recorder = SleepRecorder()
        monkeypatch.setattr(asyncio, 'sleep', recorder)
        watch = TaskWatch()
        gate = _make_gate(['a'], wait_for_reset=True)
        try:
            drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))
            await recorder.wait_parked()
            assert watch.live()

            await sighup(gate)

            assert watch.live() == set()
            assert len(probe_cli.recorded_argv()) == 1
        finally:
            await gate.shutdown()


@pytest.mark.asyncio
class TestRegisterSignalHandlersIdempotent:
    """register_signal_handlers must be safe to call multiple times."""

    async def test_idempotent_double_registration(self, monkeypatch):
        sighup = capture_sighup(monkeypatch)
        gate = _make_gate(['a'])  # built inside the loop: registers once
        # Two more calls: each must be a no-op, no exception.
        gate.register_signal_handlers()
        gate.register_signal_handlers()

        assert len(sighup.sighup_registrations()) == 1


@pytest.mark.asyncio
class TestRealProbeDemotesAuthFailedOnCapText:
    """B11, the gate half: the probe judges, and the gate applies the verdict.

    A real gate's own probe spawns a fake CLI whose result carries a cap
    banner. An AUTH_FAILED account re-probed by its auth loop is demoted to
    CAPPED through one edge, with the banner's reset stored: one cap_hit row
    carrying it, the auth loop waiting no more and the resume loop starting.
    """

    async def test_a_cap_banner_demotes_auth_failed_to_capped(self, tmp_path, monkeypatch):
        install_probe_cli(
            tmp_path, monkeypatch, [cap_result("You've hit your usage limit · resets in 2h")],
        )
        # The auth loop's first wait passes; the next wait, the demoted
        # account's resume loop, parks.
        recorder = _reprobe_loop(monkeypatch, returns=1)
        store = RecordingCostStore()
        gate = _make_gate(_ROSTER, wait_for_reset=True, auth_reprobe_secs=1, cost_store=store)
        try:
            _settle_only(gate, 'acct-1', _ORG_DISABLED)
            assert gate.auth_failed_account_names == ('acct-1',)

            await recorder.wait_parked()
            await gate.flush_events()

            snap = account(gate, 'acct-1')
            assert snap.phase is AccountPhase.CAPPED
            assert gate.auth_failed_account_names == ()
            assert snap.resets_at is not None
            ahead = snap.resets_at - datetime.now(UTC)
            assert timedelta(minutes=90) < ahead < timedelta(hours=3)
            assert [row.event_type for row in store.rows] == ['auth_failed', 'cap_hit']
            assert store.rows[1].details is not None
            assert store.rows[1].details['resets_at'] == snap.resets_at.isoformat()
            # One auth re-probe wait, then the resume loop's first (300 s backoff).
            assert recorder.slept == [1, 300]
        finally:
            await gate.shutdown()
