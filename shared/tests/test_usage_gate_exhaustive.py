"""Exhaustive unit tests for UsageGate, through its public seam.

Covers: caps and near-caps observed on a slot (which account one lands on,
the pause it starts, the resume loop it starts, its cost rows), the clock's
reopen of expired caps, before_invoke (selection, the probe claim, the
session budget, blocking, failover rows), confirm_account_ok and
release_probe_slot, shutdown, construction fallbacks, the auth re-probe's
demote on a cap banner, leases and their staleness, and the public
properties. State is set with shared.testing.drive_to / claim_probe /
observe_alone, a late verdict on a capped account arrives on a held_lease
taken before the cap, and state is read with account_snapshot; a probe the
gate starts runs a fake CLI pinned through CLAUDE_BINARY.

Which texts are caps or near-caps (the prefixes, the confirm-keyword guard,
the backends) is the classifier's, pinned in
shared/tests/test_invocation_outcome.py; the verdict each outcome amounts to
is pinned in shared/tests/test_slot_observe.py.

Reset-time parsing and cap-message extraction are deliberately NOT here: task
4357 retired usage_gate.py's `_parse_resets_at` / `_extract_cap_message` forks,
so both now live — and are tested — with their single surviving copy, in
shared/tests/test_invocation_outcome.py::TestParseResetsAt and
::TestExtractCapMessage.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import logging
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from _usage_gate_seam import (
    SERVED,
    RecordingCostStore,
    SleepRecorder,
    TaskWatch,
    account,
    cap_result,
    failed_attempt,
    foreign_lease,
    held_lease,
    install_env_recording_probe_cli,
    install_probe_cli,
    isolate_dotenv,
    pass_a_clock_tick,
    pin_inert_probe_cli,
    reset_ahead,
    token_for,
)
from _usage_gate_test_helpers import cap_banner

from shared.account_state import AccountLease, AccountPhase, SessionBudgetExhausted
from shared.cli_invoke import invoke_with_cap_retry
from shared.cli_result import AgentResult
from shared.config_models import AccountConfig, UsageCapConfig
from shared.testing import claim_probe, drive_to, observe_alone
from shared.usage_gate import AccountVerdict, InvokeSlot, UsageGate, _read_oauth_token

pytestmark = pytest.mark.medium

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def make_gate(
    account_names: list[str],
    *,
    cost_store=None,
    wait_for_reset: bool = False,
    session_budget_usd: float | None = None,
    probe_interval_secs: int = 300,
    max_probe_interval_secs: int = 1800,
    auth_reprobe_secs: int = 3600,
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
        auth_reprobe_secs=auth_reprobe_secs,
    )
    with patch.dict(os.environ, env_vars):
        gate = UsageGate(config, cost_store=cost_store)
    return gate


@pytest.fixture(autouse=True)
def _inert_probe_cli(tmp_path, monkeypatch):
    """Pin the probe's CLI at a fake with no answers, so no probe reaches the real claude."""
    pin_inert_probe_cli(tmp_path, monkeypatch)


def make_mock_cost_store() -> AsyncMock:
    store = AsyncMock()
    store.save_account_event = AsyncMock(return_value=None)
    store.save_invocation = AsyncMock(return_value=None)
    return store


# =========================================================================
# TestCapObservation
# =========================================================================


class TestCapObservation:
    """A cap observed on a slot lands on the slot's account, found by its token.

    Which texts are caps (the prefixes, the confirm-keyword guard, the
    backends) is the classifier's, pinned in test_invocation_outcome.py; the
    verdict-to-effect map is pinned in test_slot_observe.py (B7).
    """

    _CAP = "You've hit your usage limit resets in 3h"

    def test_marks_correct_account_by_token(self):
        gate = make_gate(['a', 'b'])
        decision = observe_alone(gate, 'b', failed_attempt(self._CAP))
        assert decision.verdict is AccountVerdict.CAPPED
        assert gate.capped_account_names == ('b',)

    def test_unknown_token_does_not_cap_any_account(self):
        """A token no account holds resolves nothing: UNATTRIBUTED_CAP, nothing capped."""
        gate = make_gate(['a', 'b'])
        decision = InvokeSlot(gate, foreign_lease()).observe(failed_attempt(self._CAP))
        assert decision.verdict is AccountVerdict.UNATTRIBUTED_CAP
        assert gate.capped_account_names == ()


# =========================================================================
# TestNearCapStateDistinction
# =========================================================================


class TestNearCapStateDistinction:
    """A near-cap observed on a slot flags its account and blocks nothing; a cap caps it.

    observe answers NOT_ACCOUNT for a near-cap: it is the attempt's own
    failure, not a cap (D5).
    """

    _NEAR = "You're close to reaching your usage limit. Your plan resets in 4h."

    def test_near_cap_then_cap_hit_sets_capped(self):
        """Near-cap followed by cap-hit on the same account caps it and clears near_cap."""
        gate = make_gate(['a'])

        decision = observe_alone(gate, 'a', failed_attempt(self._NEAR))
        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        snap = account(gate, 'a')
        assert snap.near_cap is True
        assert snap.phase is AccountPhase.AVAILABLE

        decision = observe_alone(
            gate, 'a', failed_attempt("You've hit your usage limit. Your plan resets in 3h."),
        )
        assert decision.verdict is AccountVerdict.CAPPED
        snap = account(gate, 'a')
        assert snap.phase is AccountPhase.CAPPED
        assert snap.near_cap is False

    def test_near_cap_does_not_close_gate(self):
        """A single-account gate must remain open after a NEAR_CAP message."""
        gate = make_gate(['a'])
        observe_alone(
            gate, 'a',
            failed_attempt("You're close to reaching your usage limit. Your plan resets in 1h."),
        )
        assert gate.is_paused is False

    def test_near_cap_marks_correct_account_by_token(self):
        """A near-cap on b's slot flags b alone; nothing is capped and the gate stays open."""
        gate = make_gate(['a', 'b'])
        decision = observe_alone(gate, 'b', failed_attempt(self._NEAR))
        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        assert [snap.near_cap for snap in gate.account_snapshot()] == [False, True]
        assert gate.capped_account_names == ()
        assert gate.is_paused is False

    def test_near_cap_unknown_token_does_not_mark_any_account(self):
        """A near-cap on a token no account holds marks nothing."""
        gate = make_gate(['a', 'b'])
        decision = InvokeSlot(gate, foreign_lease()).observe(failed_attempt(self._NEAR))
        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        assert [snap.near_cap for snap in gate.account_snapshot()] == [False, False]
        assert gate.capped_account_names == ()
        assert gate.is_paused is False

    @pytest.mark.asyncio
    async def test_near_cap_does_not_start_resume_probe(self, monkeypatch):
        """NEAR_CAP must NOT launch a resume probe loop, even with wait_for_reset=True.

        The gate has no cost store, so a task it starts can only be a loop:
        none is live, whenever the loop would first sleep.
        """
        recorder = SleepRecorder().install(monkeypatch)
        watch = TaskWatch()
        gate = make_gate(['a'], wait_for_reset=True)
        try:
            observe_alone(gate, 'a', failed_attempt(self._NEAR))
            await asyncio.sleep(0)  # one real yield: a started loop would record its first wait
            assert watch.live() == set()
            assert recorder.slept == []

            # Positive control: a cap on the same gate does start the loop.
            observe_alone(
                gate, 'a',
                failed_attempt("You've hit your usage limit. Your plan resets in 4h."),
            )
            await recorder.wait_parked()
            assert recorder.slept == [300]
            assert watch.live()
        finally:
            await gate.shutdown()

    @pytest.mark.asyncio
    async def test_near_cap_writes_near_cap_row_with_cost_store(self):
        """A near-cap warning writes one near_cap row naming the account and the reason."""
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        observe_alone(gate, 'a', failed_attempt(self._NEAR))
        await gate.flush_events()
        assert [(row.account_name, row.event_type) for row in store.rows] == [('a', 'near_cap')]
        assert store.rows[0].details == {'reason': self._NEAR}

    @pytest.mark.asyncio
    async def test_near_cap_round_trip_via_probe_loop(self, tmp_path, monkeypatch):
        """Capped → near-cap warning → probe succeeds → near_cap cleared → re-detected.

        The account is capped until now with wait_for_reset=True, so the gate
        starts its own resume loop; a near-cap warning then arrives on a lease
        an in-flight call took before the cap. The loop needs no wait (the
        reset has passed), probes the fake CLI, which answers served, and the
        account resumes with its near-cap flag cleared.
        """
        install_probe_cli(tmp_path, monkeypatch, [SERVED])
        recorder = SleepRecorder().install(monkeypatch)
        store = RecordingCostStore()
        gate = make_gate(['a'], wait_for_reset=True, cost_store=store)
        try:
            held = held_lease(gate, 'a')
            decision = observe_alone(gate, 'a', failed_attempt(cap_banner(timedelta(0))))
            assert decision.verdict is AccountVerdict.CAPPED
            InvokeSlot(gate, held).observe(failed_attempt(
                "You're close to reaching your usage limit. Your plan resets in 1h.",
            ))
            snap = account(gate, 'a')
            assert snap.phase is AccountPhase.CAPPED
            assert snap.near_cap is True

            await store.wait_for('resumed')

            snap = account(gate, 'a')
            assert snap.phase is AccountPhase.PROBING
            assert snap.near_cap is False
            assert recorder.slept == []  # a reset already reached needs no wait

            observe_alone(gate, 'a', failed_attempt(
                "You're close to reaching your usage limit. Your plan resets in 2h.",
            ))
            assert account(gate, 'a').near_cap is True
        finally:
            await gate.shutdown()


# =========================================================================
# TestCapHitNowUsingExtraSemantics
# =========================================================================


class TestCapHitNowUsingExtraSemantics:
    """Asserts that the 'You're now using extra' prefix is a cap hit, not a near-cap.

    Semantically 'now using extra compute credits' means the account has crossed
    its base plan's hard cap and is billing overage, so observing it must cap
    the account, close the gate and trigger the resume probe loop, not merely
    flag near_cap.
    """

    # All messages include 'resets' as a secondary keyword so they remain valid
    # through the CAP_CONFIRM_KEYWORDS enforcement.

    _MSG = "You're now using extra compute credits. Your plan resets in 4h."

    def test_now_using_extra_sets_capped_true(self):
        """'You're now using extra' must cap the account."""
        gate = make_gate(['a'])
        decision = observe_alone(gate, 'a', failed_attempt(self._MSG))
        assert decision.verdict is AccountVerdict.CAPPED
        assert gate.capped_account_names == ('a',)

    def test_now_using_extra_does_not_set_near_cap(self):
        """'You're now using extra' must leave the near-cap flag unset."""
        gate = make_gate(['a'])
        observe_alone(gate, 'a', failed_attempt(self._MSG))
        assert account(gate, 'a').near_cap is False

    @pytest.mark.asyncio
    async def test_now_using_extra_records_a_cap_not_a_near_cap(self):
        """The cap path runs, not the near-cap path: one cap_hit row and no near_cap row."""
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        observe_alone(gate, 'a', failed_attempt(self._MSG))
        await gate.flush_events()
        snap = account(gate, 'a')
        assert snap.phase is AccountPhase.CAPPED
        assert snap.near_cap is False
        assert [row.event_type for row in store.rows] == ['cap_hit']

    def test_now_using_extra_closes_gate_when_single_account(self):
        """A single-account gate must pause after a cap hit."""
        gate = make_gate(['a'])
        observe_alone(gate, 'a', failed_attempt(self._MSG))
        assert gate.is_paused is True

    def test_now_using_extra_parses_resets_at_from_message(self):
        """The cap parses 'resets in 4h': 4h after the classifier's clock read, which the
        observe brackets."""
        gate = make_gate(['a'])
        before = datetime.now(UTC)
        observe_alone(gate, 'a', failed_attempt(self._MSG))
        after = datetime.now(UTC)
        resets_at = account(gate, 'a').resets_at
        assert resets_at is not None
        assert before + timedelta(hours=4) <= resets_at <= after + timedelta(hours=4)


# =========================================================================
# TestCapAttribution
# =========================================================================


class TestCapAttribution:
    """An observed cap: which account it marks, the gate's pause, the loop, cost rows.

    Token-routing basics (by token, unknown token) are pinned by
    TestCapObservation; this class covers the rest of the cap's effects.
    """

    _CAP = "You've hit your usage limit"

    def test_all_capped_unknown_token_logs_warning_and_changes_nothing(self, caplog):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        before = gate.account_snapshot()

        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            decision = InvokeSlot(gate, foreign_lease()).observe(failed_attempt(self._CAP))

        assert decision.verdict is AccountVerdict.UNATTRIBUTED_CAP
        assert gate.account_snapshot() == before
        assert any('no matching account' in r.message.lower() for r in caplog.records)

    def test_cap_on_a_claimed_probe_ends_the_claim(self):
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')
        decision = InvokeSlot(gate, lease).observe(failed_attempt(self._CAP))
        assert decision.verdict is AccountVerdict.CAPPED
        assert account(gate, 'a').phase is AccountPhase.CAPPED
        assert gate.probe_in_flight_account_names == ()

    def test_sets_resets_at(self):
        gate = make_gate(['a'])
        target = (datetime.now(UTC) + timedelta(hours=2)).replace(second=0, microsecond=0)
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=target)
        assert account(gate, 'a').resets_at == target

    def test_cap_that_pauses_the_gate_starts_the_pause_clock(self):
        gate = make_gate(['a'])
        assert gate.total_pause_secs == 0
        observe_alone(gate, 'a', failed_attempt(cap_banner(timedelta(0))))
        assert gate.is_paused is True
        assert 'usage limit' in gate.paused_reason
        pass_a_clock_tick()
        gate.reopen_expired_caps()
        assert gate.is_paused is False
        assert gate.total_pause_secs > 0

    def test_repeat_cap_does_not_restart_the_pause(self):
        """A repeat cap on a CAPPED account takes no edge, so the pause does not start over.

        The repeat arrives on a lease an in-flight call took before the first
        cap. Only the recorded reason pins it. The pause clock is
        ``datetime.now`` with no injected clock, so a restarted pause and a
        continued one read alike here: a few microseconds of pause either way.
        """
        gate = make_gate(['a'])
        held = held_lease(gate, 'a')
        observe_alone(gate, 'a', failed_attempt(f'{self._CAP} · resets in 2h'))
        decision = InvokeSlot(gate, held).observe(failed_attempt(f'{self._CAP} · resets in 3h'))
        assert decision.verdict is AccountVerdict.CAPPED
        assert gate.is_paused is True
        assert 'resets in 2h' in gate.paused_reason

    @pytest.mark.asyncio
    async def test_starts_probe_loop_when_wait_for_reset(self, monkeypatch):
        recorder = SleepRecorder().install(monkeypatch)
        gate = make_gate(['a'], wait_for_reset=True)
        try:
            observe_alone(gate, 'a', failed_attempt(f'{self._CAP} · resets in 1h'))
            await recorder.wait_parked()
            assert recorder.slept == [300]
        finally:
            await gate.shutdown()

    @pytest.mark.asyncio
    async def test_no_probe_loop_when_not_wait_for_reset(self, monkeypatch):
        recorder = SleepRecorder().install(monkeypatch)
        watch = TaskWatch()
        gate = make_gate(['a'], wait_for_reset=False)
        try:
            observe_alone(gate, 'a', failed_attempt(f'{self._CAP} · resets in 1h'))
            await asyncio.sleep(0)  # one real yield: a started loop would record its first wait
            assert watch.live() == set()  # no cost store, so a started task could only be a loop
            assert recorder.slept == []
        finally:
            await gate.shutdown()

    def test_closes_gate_when_all_capped(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        observe_alone(gate, 'b', failed_attempt(self._CAP))
        assert gate.is_paused is True

    def test_does_not_close_gate_when_others_uncapped(self):
        gate = make_gate(['a', 'b'])
        observe_alone(gate, 'a', failed_attempt(self._CAP))
        assert gate.is_paused is False

    @pytest.mark.asyncio
    async def test_cost_row_details_include_resets_at(self):
        """cap_hit details carry resets_at so the dashboard can surface
        per-account uncap ETAs without re-parsing the reason string.
        """
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        target = (datetime.now(UTC) + timedelta(hours=2)).replace(second=0, microsecond=0)
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=target)
        await gate.flush_events()
        (row,) = store.of_type('cap_hit')
        assert row.account_name == 'a'
        assert row.details is not None
        assert 'usage limit' in row.details['reason']
        assert row.details['resets_at'] == target.isoformat()

    @pytest.mark.asyncio
    async def test_cost_row_details_omit_resets_at_when_unknown(self):
        """When no reset is parsed, it stays out of the details, so legacy
        dashboard code never sees a null field it has to special-case.
        """
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        observe_alone(gate, 'a', failed_attempt(self._CAP))
        await gate.flush_events()
        assert [(row.event_type, set(row.details or ())) for row in store.rows] == [('cap_hit', {'reason'})]

    @pytest.mark.asyncio
    async def test_repeat_cap_writes_no_second_row(self):
        """A repeat cap on a lease held from before the first writes no second cap_hit.

        The stale lease adds its own lease_stale row, so only cap_hit rows are counted.
        """
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        held = held_lease(gate, 'a')
        observe_alone(gate, 'a', failed_attempt(self._CAP))
        InvokeSlot(gate, held).observe(failed_attempt(self._CAP))
        await gate.flush_events()
        assert len(store.of_type('cap_hit')) == 1


# =========================================================================
# TestNearCapAttribution
# =========================================================================


class TestNearCapAttribution:
    """An observed near-cap: which account it marks, logging, and cost rows.

    Token-routing basics are pinned by TestNearCapStateDistinction.
    """

    _NEAR = "You're close to your usage limit"

    def test_marks_correct_account_by_token_and_logs(self, caplog):
        gate = make_gate(['a', 'b'])
        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            observe_alone(gate, 'b', failed_attempt(self._NEAR))
        assert account(gate, 'b').near_cap is True
        assert account(gate, 'a').near_cap is False
        # Neither account should be capped — near-cap only
        assert gate.capped_account_names == ()
        assert any('near cap' in r.message.lower() for r in caplog.records)

    def test_all_capped_unknown_token_logs_warning(self, caplog):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            decision = InvokeSlot(gate, foreign_lease()).observe(failed_attempt(self._NEAR))
        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        assert any('no matching account' in r.message.lower() for r in caplog.records)
        assert account(gate, 'a').near_cap is False

    def test_unknown_token_with_first_capped_does_not_mark_any(self):
        """Explicit unknown token does not mark near_cap on any account, even if first is capped."""
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        InvokeSlot(gate, foreign_lease()).observe(failed_attempt(self._NEAR))
        assert [snap.near_cap for snap in gate.account_snapshot()] == [False, False]

    @pytest.mark.asyncio
    async def test_repeated_warnings_write_a_row_each_time(self, caplog):
        """Two near-cap warnings document the no-dedup behavior: near_cap stays
        True, a near_cap row is written each time, and a WARNING is logged
        each time.  If a dedup guard is ever added this test will break
        intentionally — update the expected counts when that happens."""
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            observe_alone(gate, 'a', failed_attempt(self._NEAR))
            observe_alone(gate, 'a', failed_attempt(self._NEAR))
        await gate.flush_events()
        assert account(gate, 'a').near_cap is True
        assert [row.event_type for row in store.rows] == ['near_cap', 'near_cap']
        near_cap_warnings = [
            r for r in caplog.records
            if r.levelno == logging.WARNING and 'near cap' in r.message.lower()
        ]
        assert len(near_cap_warnings) == 2


# =========================================================================
# TestTokenResolution
# =========================================================================


class TestTokenResolution:
    """Which account an observed cap lands on: the one holding the lease's token, or none.

    The by-token and unknown-token basics are pinned by TestCapObservation and
    TestNearCapStateDistinction.
    """

    _CAP = "You've hit your usage limit"

    def test_unknown_token_logs_config_drift_debug(self, caplog):
        """Explicit unknown token logs a config-drift breadcrumb at DEBUG level (not WARNING).

        The primary WARNING is the 'no matching account' line, so the
        resolution's own message stays at DEBUG to avoid duplicate WARNING
        noise for a single event.
        """
        gate = make_gate(['a', 'b'])
        with caplog.at_level(logging.DEBUG, logger='shared.usage_gate'):
            decision = InvokeSlot(gate, foreign_lease()).observe(failed_attempt(self._CAP))
        assert decision.verdict is AccountVerdict.UNATTRIBUTED_CAP
        assert any('config drift' in r.message.lower() for r in caplog.records)
        # Must be DEBUG, not WARNING — the 'no matching account' line owns the WARNING
        assert not any(
            'config drift' in r.message.lower() and r.levelno >= logging.WARNING
            for r in caplog.records
        )

    def test_all_capped_unknown_token_resolves_nothing(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        drive_to(gate, 'b', AccountPhase.CAPPED)
        before = gate.account_snapshot()
        decision = InvokeSlot(gate, foreign_lease()).observe(failed_attempt(self._CAP))
        assert decision.verdict is AccountVerdict.UNATTRIBUTED_CAP
        assert gate.account_snapshot() == before

    def test_empty_pool_resolves_nothing(self):
        gate = make_gate([])
        decision = InvokeSlot(gate, foreign_lease()).observe(failed_attempt(self._CAP))
        assert decision.verdict is AccountVerdict.UNATTRIBUTED_CAP
        assert gate.account_snapshot() == ()

    def test_token_match_preferred_even_when_capped(self):
        """A late cap lands on the lease's account even when it is capped and another is open."""
        gate = make_gate(['a', 'b'])
        held = held_lease(gate, 'a')
        drive_to(gate, 'a', AccountPhase.CAPPED)
        assert account(gate, 'a').resets_at is None

        decision = InvokeSlot(gate, held).observe(failed_attempt(f'{self._CAP} · resets in 2h'))
        assert decision.verdict is AccountVerdict.CAPPED

        # The repeat landed on 'a' (its reset is refreshed), not on open 'b'.
        assert gate.capped_account_names == ('a',)
        assert account(gate, 'a').resets_at is not None


# =========================================================================
# TestReopenExpiredCaps
# =========================================================================


class TestReopenExpiredCaps:
    """reopen_expired_caps: the clock's edge out of CAPPED, by each account's reset."""

    def test_past_resets_at_uncaps(self):
        gate = make_gate(['a'])
        reset = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)
        assert gate.reopen_expired_caps(now=reset + timedelta(minutes=5)) is True
        assert account(gate, 'a').phase is AccountPhase.PROBING

    def test_future_resets_at_stays_capped(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=2)))
        assert gate.reopen_expired_caps() is False
        assert gate.capped_account_names == ('a',)

    def test_none_resets_at_stays_capped(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        assert gate.reopen_expired_caps(now=datetime.now(UTC) + timedelta(days=30)) is False
        assert gate.capped_account_names == ('a',)

    def test_mixed_past_future_none(self):
        gate = make_gate(['a', 'b', 'c'])
        soon = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=soon)
        drive_to(gate, 'b', AccountPhase.CAPPED, resets_at=soon + timedelta(hours=2))
        drive_to(gate, 'c', AccountPhase.CAPPED)
        assert gate.reopen_expired_caps(now=soon + timedelta(minutes=1)) is True
        assert account(gate, 'a').phase is AccountPhase.PROBING
        assert gate.capped_account_names == ('b', 'c')

    def test_already_uncapped_no_change(self):
        gate = make_gate(['a'])
        assert gate.reopen_expired_caps() is False
        assert account(gate, 'a').phase is AccountPhase.AVAILABLE

    def test_gate_reopens_when_any_uncapped(self):
        gate = make_gate(['a'])
        reset = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)
        assert gate.is_paused is True
        gate.reopen_expired_caps(now=reset)
        assert gate.is_paused is False

    def test_gate_stays_closed_when_none_uncapped(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=2)))
        gate.reopen_expired_caps()
        assert gate.is_paused is True

    def test_pause_duration_tracked(self):
        """Reopening consumes the pause into a fixed total, which stops growing once open."""
        gate = make_gate(['a'])
        reset = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)
        pass_a_clock_tick()
        gate.reopen_expired_caps(now=reset)
        total = gate.total_pause_secs
        assert total > 0
        pass_a_clock_tick()  # a pause clock still running would now read more
        assert gate.total_pause_secs == total

    @pytest.mark.asyncio
    async def test_uncap_writes_resumed_row(self):
        """Leaving CAPPED on the clock answers the cap_hit with a resumed row."""
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        reset = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)
        gate.reopen_expired_caps(now=reset)
        await gate.flush_events()
        assert [(row.event_type, row.details) for row in store.rows] == [
            ('cap_hit', store.rows[0].details),
            ('resumed', {'label': 'reset time passed'}),
        ]

    def test_multiple_accounts_uncap_simultaneously(self):
        gate = make_gate(['a', 'b'])
        reset = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)
        drive_to(gate, 'b', AccountPhase.CAPPED, resets_at=reset)
        assert gate.reopen_expired_caps(now=reset) is True
        assert gate.capped_account_names == ()
        assert gate.is_paused is False

    # --- near_cap clearing on uncap ---

    def test_clears_near_cap_on_uncap(self):
        # near_cap AND capped: when reset time passes, uncap should also clear near_cap.
        # The near-cap lands on the capped account from a lease held since before the cap.
        gate = make_gate(['a'])
        held = held_lease(gate, 'a')
        reset = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)
        InvokeSlot(gate, held).observe(failed_attempt("You're close to your usage limit"))
        assert account(gate, 'a').near_cap is True
        assert gate.reopen_expired_caps(now=reset) is True
        snap = account(gate, 'a')
        assert snap.phase is AccountPhase.PROBING
        assert snap.near_cap is False

    def test_does_not_clear_near_cap_when_still_capped(self):
        # Regression guard: near_cap must NOT be touched when account stays capped.
        gate = make_gate(['a'])
        held = held_lease(gate, 'a')
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=2)))
        InvokeSlot(gate, held).observe(failed_attempt("You're close to your usage limit"))
        assert gate.reopen_expired_caps() is False
        snap = account(gate, 'a')
        assert snap.phase is AccountPhase.CAPPED
        assert snap.near_cap is True


# =========================================================================
# TestBeforeInvokeCore
# =========================================================================


@pytest.mark.asyncio
class TestBeforeInvokeCore:
    """before_invoke: account selection, probing, session budget, blocking."""

    async def test_returns_first_available_token(self):
        gate = make_gate(['a', 'b'])
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == token_for('a')

    async def test_skips_capped_accounts(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == token_for('b')

    async def test_skips_probe_in_flight_accounts(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.PROBE_IN_FLIGHT)
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == token_for('b')

    async def test_claims_probe_slot(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.PROBING)
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == token_for('a')
        assert account(gate, 'a').phase is AccountPhase.PROBE_IN_FLIGHT
        # The claim closes the gate to every other task until it settles.
        assert gate.try_lease() is None

    async def test_session_budget_below_limit(self):
        gate = make_gate(['a'], session_budget_usd=10.0)
        gate.on_agent_complete(5.0)
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == token_for('a')

    async def test_session_budget_at_exact_limit_raises(self):
        gate = make_gate(['a'], session_budget_usd=10.0)
        gate.on_agent_complete(10.0)
        with pytest.raises(SessionBudgetExhausted):
            await gate.before_invoke()

    async def test_session_budget_above_limit_raises(self):
        gate = make_gate(['a'], session_budget_usd=10.0)
        gate.on_agent_complete(15.0)
        with pytest.raises(SessionBudgetExhausted) as exc_info:
            await gate.before_invoke()
        assert exc_info.value.cumulative_cost == 15.0

    async def test_session_budget_not_configured(self):
        gate = make_gate(['a'], session_budget_usd=None)
        gate.on_agent_complete(999999.0)
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == token_for('a')

    async def test_session_budget_float_edge(self):
        gate = make_gate(['a'], session_budget_usd=10.0)
        gate.on_agent_complete(9.999999999)
        # 9.999999999 < 10.0, so should not raise
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == token_for('a')

    async def test_no_accounts_raises_runtime_error(self):
        gate = make_gate([])
        with pytest.raises(RuntimeError, match='No OAuth accounts'):
            await gate.before_invoke()

    async def test_blocks_when_all_capped(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=5)))
        waiter = asyncio.create_task(gate.before_invoke())
        try:
            for _ in range(5):
                await asyncio.sleep(0)
            assert not waiter.done()
        finally:
            waiter.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await waiter

    async def test_unblocks_when_gate_opened(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=5)))
        waiter = asyncio.create_task(gate.before_invoke())
        await asyncio.sleep(0)
        assert not waiter.done()

        drive_to(gate, 'a', AccountPhase.AVAILABLE)

        lease = await waiter
        assert lease is not None
        assert lease.token == token_for('a')

    async def test_failover_event_on_account_change(self):
        store = RecordingCostStore()
        gate = make_gate(['a', 'b'], cost_store=store)
        await gate.before_invoke()  # served by 'a'
        drive_to(gate, 'a', AccountPhase.CAPPED)
        await gate.before_invoke()  # served by 'b'
        await gate.flush_events()
        assert [(row.account_name, row.details) for row in store.of_type('failover')] == [
            ('b', {'from': 'a', 'to': 'b'}),
        ]

    async def test_no_failover_event_on_first_invoke(self):
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        await gate.before_invoke()
        await gate.flush_events()
        assert store.rows == []

    async def test_no_failover_event_when_same_account(self):
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        await gate.before_invoke()
        await gate.before_invoke()
        await gate.flush_events()
        assert store.rows == []


# =========================================================================
# TestConfirmAccountOk
# =========================================================================


class TestConfirmAccountOk:
    """confirm_account_ok: settling a probe claim, and clearing near_cap."""

    _NEAR = "You're close to reaching your usage limit. Your plan resets in 4h."

    def test_clears_probe_in_flight(self):
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')
        gate.confirm_account_ok(lease.token)
        assert account(gate, 'a').phase is AccountPhase.AVAILABLE
        assert gate.probe_in_flight_account_names == ()

    def test_opens_gate(self):
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')
        assert gate.try_lease() is None  # the claim holds the gate for its holder
        gate.confirm_account_ok(lease.token)
        reopened = gate.try_lease()
        assert reopened is not None
        assert reopened.name == 'a'

    def test_noop_when_no_probe_claim(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'b', AccountPhase.CAPPED)
        before = gate.account_snapshot()
        gate.confirm_account_ok(token_for('a'))
        gate.confirm_account_ok(token_for('b'))
        # No claim to settle: no edge is taken on either account.
        assert gate.account_snapshot() == before

    def test_noop_with_none_token(self):
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')
        gate.confirm_account_ok(None)
        assert gate.probe_in_flight_account_names == (lease.name,)

    def test_noop_with_unknown_token(self):
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')
        gate.confirm_account_ok('completely-unknown-token')
        assert gate.probe_in_flight_account_names == (lease.name,)

    def test_no_crash_with_empty_accounts(self):
        gate = make_gate([])
        gate.confirm_account_ok('any-token')
        assert gate.account_snapshot() == ()

    # --- near_cap clearing ---

    def test_clears_near_cap_without_probe_in_flight(self):
        # Happy-path bug guard: near_cap clears when billing resets and the probe never ran.
        gate = make_gate(['a'])
        observe_alone(gate, 'a', failed_attempt(self._NEAR))
        gate.confirm_account_ok(token_for('a'))
        assert account(gate, 'a').near_cap is False

    def test_does_not_clear_near_cap_with_none_token(self):
        gate = make_gate(['a'])
        observe_alone(gate, 'a', failed_attempt(self._NEAR))
        gate.confirm_account_ok(None)
        assert account(gate, 'a').near_cap is True

    def test_does_not_clear_near_cap_with_unknown_token(self):
        gate = make_gate(['a'])
        observe_alone(gate, 'a', failed_attempt(self._NEAR))
        gate.confirm_account_ok('completely-unknown-token')
        assert account(gate, 'a').near_cap is True

    def test_near_cap_resets_after_confirm_then_warning(self):
        """Locks in the clear/re-detect contract for near_cap.

        Sequence: NEAR_CAP warning → confirm_account_ok → NEAR_CAP warning again.
        After the first warning near_cap is True; after confirm_account_ok it is
        False; after the second warning it must flip back to True.  This guards
        against a future change that accidentally latches near_cap (i.e. stops
        re-detection after a clear) or that makes the clear irreversible.
        """
        gate = make_gate(['a'])
        # Step 1: trigger a NEAR_CAP warning — near_cap should become True
        observe_alone(gate, 'a', failed_attempt(self._NEAR))
        assert account(gate, 'a').near_cap is True

        # Step 2: a successful invocation clears near_cap
        gate.confirm_account_ok(token_for('a'))
        assert account(gate, 'a').near_cap is False

        # Step 3: the same NEAR_CAP warning fires again — near_cap must be re-set to True
        observe_alone(gate, 'a', failed_attempt(self._NEAR))
        assert account(gate, 'a').near_cap is True

    def test_confirm_account_ok_on_capped_account_behavior(self):
        """confirm_account_ok clears near_cap even when the account is capped.

        Regression guard: a successful invocation proves the account is healthy, so
        near_cap must be cleared unconditionally on any token-matched account — the
        method does not guard against the capped state, and capped remains unchanged.
        The near-cap lands on the capped account from a lease held since before the cap.
        """
        gate = make_gate(['a'])
        held = held_lease(gate, 'a')
        drive_to(gate, 'a', AccountPhase.CAPPED)
        InvokeSlot(gate, held).observe(failed_attempt(self._NEAR))
        assert account(gate, 'a').near_cap is True
        gate.confirm_account_ok(token_for('a'))
        snap = account(gate, 'a')
        assert snap.near_cap is False  # cleared unconditionally
        assert snap.phase is AccountPhase.CAPPED  # capped state is untouched


# =========================================================================
# TestProperties
# =========================================================================


class TestProperties:
    """Property accessors: is_paused, paused_reason, cumulative_cost, etc."""

    # --- is_paused ---

    def test_is_paused_all_capped(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        drive_to(gate, 'b', AccountPhase.CAPPED)
        assert gate.is_paused is True

    def test_is_paused_some_capped(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        assert gate.is_paused is False

    def test_is_paused_none_capped(self):
        gate = make_gate(['a', 'b'])
        assert gate.is_paused is False

    def test_is_paused_no_accounts(self):
        gate = make_gate([])
        assert gate.is_paused is False

    # --- paused_reason ---

    def test_paused_reason_names_the_cap_that_paused_the_gate(self):
        gate = make_gate(['a'])
        assert gate.paused_reason == ''
        observe_alone(gate, 'a', failed_attempt("You've hit your usage limit for Claude Pro"))
        assert 'usage limit for Claude Pro' in gate.paused_reason

    # --- cumulative_cost ---

    def test_cumulative_cost_starts_at_zero(self):
        gate = make_gate(['a'])
        assert gate.cumulative_cost == 0.0

    def test_cumulative_cost_accumulates(self):
        gate = make_gate(['a'])
        gate.on_agent_complete(1.5)
        gate.on_agent_complete(2.3)
        assert gate.cumulative_cost == pytest.approx(3.8)

    # --- total_pause_secs ---

    def test_total_pause_secs_zero_when_no_pause(self):
        gate = make_gate(['a'])
        assert gate.total_pause_secs == 0.0

    def test_total_pause_secs_includes_current_active_pause(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        assert gate.is_paused is True
        assert gate.total_pause_secs > 0

    def test_total_pause_secs_sum_of_completed_pauses(self):
        gate = make_gate(['a'])
        first = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=first)
        gate.reopen_expired_caps(now=first)
        after_first = gate.total_pause_secs

        second = reset_ahead(timedelta(hours=2))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=second)
        gate.reopen_expired_caps(now=second)
        after_second = gate.total_pause_secs

        assert 0 < after_first < after_second
        assert gate.total_pause_secs == after_second  # open again: the total holds

    # --- account_count ---

    def test_account_count(self):
        gate = make_gate(['a', 'b', 'c'])
        assert gate.account_count == 3

    # --- active_account_name ---

    def test_active_account_name_first_uncapped(self):
        gate = make_gate(['a', 'b'])
        assert gate.active_account_name == 'a'

    def test_active_account_name_skips_capped(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        assert gate.active_account_name == 'b'

    def test_active_account_name_none_when_all_capped(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        drive_to(gate, 'b', AccountPhase.CAPPED)
        assert gate.active_account_name is None


# =========================================================================
# TestShutdownExhaustive
# =========================================================================


class _BlockingCostStore:
    """A cost store whose every write waits until the test releases it."""

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def save_account_event(self, **row: object) -> None:
        self.started.set()
        await self.release.wait()


@pytest.mark.asyncio
class TestShutdownExhaustive:
    """shutdown: ending the probe loops and pending cost writes, cleanup, idempotency."""

    async def test_cancels_resume_loops(self, monkeypatch):
        recorder = SleepRecorder().install(monkeypatch)
        watch = TaskWatch()
        gate = make_gate(['a', 'b'], wait_for_reset=True)
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=5)))
        drive_to(gate, 'b', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=5)))
        await recorder.wait_parked(2)
        assert watch.live()

        await gate.shutdown()

        assert watch.live() == set()

    async def test_drains_pending_cost_writes(self):
        store = _BlockingCostStore()
        watch = TaskWatch()
        gate = make_gate(['a'], cost_store=store)
        drive_to(gate, 'a', AccountPhase.CAPPED)
        await store.started.wait()
        assert watch.live()

        await gate.shutdown()

        assert watch.live() == set()

    async def test_empty_state_no_crash(self):
        gate = make_gate([])
        await gate.shutdown()

    async def test_probe_config_dir_cleaned_up(self, tmp_path, monkeypatch):
        """The config dir a real probe ran in is gone once the gate shuts down."""
        fake = install_env_recording_probe_cli(tmp_path, monkeypatch, [SERVED])
        store = RecordingCostStore()
        gate = make_gate(['a'], wait_for_reset=True, cost_store=store)
        observe_alone(gate, 'a', failed_attempt(cap_banner(timedelta(0))))
        await store.wait_for('resumed')
        (run,) = fake.runs()
        assert run.config_dir is not None
        assert Path(run.config_dir).is_dir()

        await gate.shutdown()

        assert not Path(run.config_dir).exists()

    async def test_double_shutdown_no_crash(self):
        gate = make_gate(['a'])
        await gate.shutdown()
        await gate.shutdown()

    async def test_resume_loop_already_finished_no_crash(self, tmp_path, monkeypatch):
        install_probe_cli(tmp_path, monkeypatch, [SERVED])
        store = RecordingCostStore()
        gate = make_gate(['a'], wait_for_reset=True, cost_store=store)
        observe_alone(gate, 'a', failed_attempt(cap_banner(timedelta(0))))
        await store.wait_for('resumed')  # the loop's served probe ended it
        await gate.shutdown()

    # --- B10: shutdown-refuses-new-probe gate invariant (task W4-ι) ---
    #
    # The gate itself (not harness caller-ordering) must refuse to START a
    # new resume/auth-reprobe background loop once shutdown() has begun.
    # wait_for_reset=True is mandatory here: with wait_for_reset=False the
    # resume loop is never started regardless of shutdown, which would make
    # the resume-path assertion vacuous and guard-insensitive.

    async def test_shutdown_then_caphit_spawns_no_resume_probe(self, monkeypatch):
        recorder = SleepRecorder().install(monkeypatch)
        gate = make_gate(['a'], wait_for_reset=True)
        await gate.shutdown()
        watch = TaskWatch()

        decision = observe_alone(gate, 'a', failed_attempt(cap_banner(timedelta(hours=1))))
        await asyncio.sleep(0)  # one real yield: a started loop would record its first wait

        assert decision.verdict is AccountVerdict.CAPPED
        assert account(gate, 'a').phase is AccountPhase.CAPPED
        # Gate refused to start a new resume loop after shutdown. With no cost
        # store, a task it started could only be that loop.
        assert watch.live() == set()
        assert recorder.slept == []

    async def test_shutdown_then_authfail_spawns_no_auth_reprobe(self, monkeypatch):
        recorder = SleepRecorder().install(monkeypatch)
        gate = make_gate(['a'], wait_for_reset=True)
        await gate.shutdown()
        watch = TaskWatch()

        drive_to(gate, 'a', AccountPhase.AUTH_FAILED)
        await asyncio.sleep(0)  # one real yield: a started loop would record its first wait

        assert gate.auth_failed_account_names == ('a',)
        # Gate refused to start a new auth re-probe loop after shutdown. With
        # no cost store, a task it started could only be that loop.
        assert watch.live() == set()
        assert recorder.slept == []


# ---------------------------------------------------------------------------
# Account resolution at construction: missing env vars, default credential
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestInitAccountsFallbacks:
    """Missing env vars are skipped; the default credential is an opt-in fallback."""

    async def test_missing_env_var_skips_account(self):
        config = UsageCapConfig(
            accounts=[AccountConfig(name='missing', oauth_token_env='NONEXISTENT_TOKEN_VAR')],
            wait_for_reset=False,
        )
        gate = UsageGate(config)
        assert gate.account_names == ()
        assert gate.account_count == 0

    async def test_no_accounts_no_default_credential(self):
        """Opted in, but no configured accounts and no default cred → empty."""
        config = UsageCapConfig(
            accounts=[], wait_for_reset=False, fallback_to_default_credential=True,
        )
        with patch('shared.usage_gate._read_oauth_token', return_value=None):
            gate = UsageGate(config)
        assert gate.account_names == ()

    async def test_no_accounts_falls_back_to_default_credential(self):
        """Opted in, no configured accounts → falls back to default credential."""
        config = UsageCapConfig(
            accounts=[], wait_for_reset=False, fallback_to_default_credential=True,
        )
        with patch('shared.usage_gate._read_oauth_token', return_value='default-tok'):
            gate = UsageGate(config)
        assert gate.account_names == ('default',)
        lease = gate.try_lease()
        assert lease is not None
        assert lease.token == 'default-tok'

    async def test_partial_env_vars_skips_missing(self):
        """Mix of valid and missing env vars."""
        config = UsageCapConfig(
            accounts=[
                AccountConfig(name='valid', oauth_token_env='TEST_VALID_TOKEN'),
                AccountConfig(name='missing', oauth_token_env='TEST_MISSING_TOKEN'),
            ],
            wait_for_reset=False,
        )
        with patch.dict(os.environ, {'TEST_VALID_TOKEN': 'tok-valid'}):
            gate = UsageGate(config)
        assert gate.account_names == ('valid',)


# ---------------------------------------------------------------------------
# Coverage gap: _read_oauth_token
# ---------------------------------------------------------------------------


class TestReadOauthToken:
    """Cover lines 618-638: reading default credential from disk."""

    def test_direct_access_token(self, tmp_path):
        cred_file = tmp_path / '.credentials.json'
        cred_file.write_text(json.dumps({'accessToken': 'tok-direct'}))
        with patch('shared.usage_gate.CREDENTIALS_PATH', cred_file):
            assert _read_oauth_token() == 'tok-direct'

    def test_direct_access_token_snake_case(self, tmp_path):
        cred_file = tmp_path / '.credentials.json'
        cred_file.write_text(json.dumps({'access_token': 'tok-snake'}))
        with patch('shared.usage_gate.CREDENTIALS_PATH', cred_file):
            assert _read_oauth_token() == 'tok-snake'

    def test_nested_access_token(self, tmp_path):
        cred_file = tmp_path / '.credentials.json'
        cred_file.write_text(json.dumps({'claudeAiOauth': {'accessToken': 'tok-nested'}}))
        with patch('shared.usage_gate.CREDENTIALS_PATH', cred_file):
            assert _read_oauth_token() == 'tok-nested'

    def test_nested_access_token_snake_case(self, tmp_path):
        cred_file = tmp_path / '.credentials.json'
        cred_file.write_text(json.dumps({'provider': {'access_token': 'tok-nested-snake'}}))
        with patch('shared.usage_gate.CREDENTIALS_PATH', cred_file):
            assert _read_oauth_token() == 'tok-nested-snake'

    def test_file_not_found(self, tmp_path):
        cred_file = tmp_path / '.credentials.json'
        with patch('shared.usage_gate.CREDENTIALS_PATH', cred_file):
            assert _read_oauth_token() is None

    def test_invalid_json(self, tmp_path):
        cred_file = tmp_path / '.credentials.json'
        cred_file.write_text('not json')
        with patch('shared.usage_gate.CREDENTIALS_PATH', cred_file):
            assert _read_oauth_token() is None

    def test_empty_dict(self, tmp_path):
        cred_file = tmp_path / '.credentials.json'
        cred_file.write_text('{}')
        with patch('shared.usage_gate.CREDENTIALS_PATH', cred_file):
            assert _read_oauth_token() is None

    def test_non_dict_json(self, tmp_path):
        cred_file = tmp_path / '.credentials.json'
        cred_file.write_text('"just a string"')
        with patch('shared.usage_gate.CREDENTIALS_PATH', cred_file):
            assert _read_oauth_token() is None


# ---------------------------------------------------------------------------
# Coverage gap: property setters (lines 597-610)
# ---------------------------------------------------------------------------


class TestPropertySetters:
    """Cover project_id and run_id getter/setter pairs."""

    def test_project_id_round_trip(self):
        gate = make_gate(['a'])
        assert gate.project_id is None
        gate.project_id = 'proj-123'
        assert gate.project_id == 'proj-123'
        gate.project_id = None
        assert gate.project_id is None

    def test_run_id_round_trip(self):
        gate = make_gate(['a'])
        assert gate.run_id is None
        gate.run_id = 'run-456'
        assert gate.run_id == 'run-456'
        gate.run_id = None
        assert gate.run_id is None


# ---------------------------------------------------------------------------
# A cap seen with no running event loop
# ---------------------------------------------------------------------------


class TestCapWithoutRunningLoop:
    """A cap observed outside an event loop starts no loop, writes no row, and does not crash."""

    def test_no_event_loop_does_not_crash(self, caplog):
        store = RecordingCostStore()
        gate = make_gate(['a'], wait_for_reset=True, cost_store=store)
        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            decision = observe_alone(gate, 'a', failed_attempt("You've hit your usage limit"))
        assert decision.verdict is AccountVerdict.CAPPED
        assert gate.capped_account_names == ('a',)
        assert store.rows == []
        assert any('No running event loop' in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# A cost store that fails to write
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestCostStoreWriteErrors:
    async def test_write_error_is_swallowed_and_logged(self, caplog):
        """A store that raises is logged and does not break the gate."""
        store = RecordingCostStore(fail_with=RuntimeError('db error'))
        gate = make_gate(['a'], cost_store=store)
        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            observe_alone(gate, 'a', failed_attempt("You've hit your usage limit"))
            await gate.flush_events()
        assert store.attempts == 1
        assert gate.capped_account_names == ('a',)
        assert any('CostStore write failed' in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# before_invoke with every account capped
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestBeforeInvokeAllCappedLog:
    async def test_all_capped_log_reached(self, caplog):
        """With every account capped until a future reset, before_invoke logs
        'All accounts capped' and parks rather than returning."""
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))
        with caplog.at_level(logging.INFO, logger='shared.usage_gate'):
            waiter = asyncio.create_task(gate.before_invoke())
            try:
                for _ in range(5):
                    await asyncio.sleep(0)
                assert not waiter.done()
            finally:
                waiter.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await waiter
        assert any('All accounts capped' in r.message for r in caplog.records)


# =========================================================================
# TestReleaseProbeSlot
# =========================================================================


class TestReleaseProbeSlot:
    """UsageGate.release_probe_slot(): hands a probe claim back on paths that settle nothing."""

    _NEAR = "You're close to your usage limit. resets in 2h"

    def test_clears_probe_in_flight(self):
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')

        gate.release_probe_slot(lease.token)

        assert account(gate, 'a').phase is AccountPhase.AVAILABLE
        assert gate.probe_in_flight_account_names == ()

    def test_reopens_gate(self):
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')
        assert gate.try_lease() is None  # closed by the claim

        gate.release_probe_slot(lease.token)

        reopened = gate.try_lease()
        assert reopened is not None
        assert reopened.name == 'a'

    def test_noop_when_no_probe_claim(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'b', AccountPhase.CAPPED)
        before = gate.account_snapshot()

        gate.release_probe_slot(token_for('a'))
        gate.release_probe_slot(token_for('b'))

        assert gate.account_snapshot() == before

    def test_noop_with_unknown_token(self):
        gate = make_gate(['a'])
        claim_probe(gate, 'a')

        gate.release_probe_slot('totally-unknown-token')

        # State unchanged — unknown token should not touch the account
        assert gate.probe_in_flight_account_names == ('a',)
        assert gate.try_lease() is None

    def test_noop_with_none_token(self):
        gate = make_gate(['a'])
        claim_probe(gate, 'a')

        gate.release_probe_slot(None)

        # State unchanged — None token should not touch the account
        assert gate.probe_in_flight_account_names == ('a',)
        assert gate.try_lease() is None

    def test_does_not_touch_near_cap_flag(self):
        """A near-cap observed on the claim's slot: observe's own release_probe_slot
        hands the claim back and leaves the near-cap flag set."""
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')

        decision = InvokeSlot(gate, lease).observe(failed_attempt(self._NEAR))

        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        snap = account(gate, 'a')
        assert snap.phase is AccountPhase.AVAILABLE  # claim released
        assert snap.near_cap is True  # untouched

    def test_noop_after_handle_cap_detected_already_cleared(self):
        """release_probe_slot is a no-op after a cap already ended the claim.

        Named for the private handler it once called directly: the name is
        cited by shared/src/shared/usage_gate.py::InvokeSlot, so it stays.

        The key idempotency guarantee: an unscoped cap moves the claimed
        account to CAPPED and (in a single-account gate) pauses the gate. A
        subsequent release_probe_slot() must not reopen it.
        """
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')
        InvokeSlot(gate, lease).observe(failed_attempt("You've hit your usage limit"))
        assert gate.capped_account_names == ('a',)
        assert gate.is_paused is True

        gate.release_probe_slot(lease.token)

        assert gate.capped_account_names == ('a',)  # capped state untouched
        assert gate.is_paused is True  # still closed — NOT re-opened
        assert gate.try_lease() is None


# =========================================================================
# TestAuthReprobeDemoteOnCapMessage — when an auth_failed account's reprobe
# returns a cap-message body, the gate must demote it to capped (not leave
# it auth_failed) so the resume-probe loop kicks in instead of the periodic
# auth-reprobe loop. This is the in-flight correction for the 429-as-auth
# misclassification cap-retry now prevents on the entry path.
# =========================================================================


@pytest.mark.asyncio
class TestAuthReprobeDemoteOnCapMessage:
    """An ``auth_failed`` account whose re-probe answers with a cap banner
    must be demoted to ``capped`` so the resume-probe loop is the one
    watching for reset, not the longer-cadence auth-reprobe loop.

    This closes the recovery gap for any 429 that was read as an auth
    failure before the cap-retry routing fix landed (and for any future
    provider whose error body conflates auth + cap).
    """

    async def test_auth_reprobe_seeing_cap_message_demotes_to_capped(
        self, tmp_path, monkeypatch,
    ):
        isolate_dotenv(monkeypatch)
        install_probe_cli(tmp_path, monkeypatch, [cap_result("You're out of extra usage · resets in 2h")])
        # The auth re-probe loop's first wait returns at once; the next wait,
        # the demoted account's resume loop, parks.
        recorder = SleepRecorder(returns=1).install(monkeypatch)
        # wait_for_reset=True so the demoted account's resume loop starts.
        gate = make_gate(['a'], wait_for_reset=True, auth_reprobe_secs=1)
        try:
            drive_to(gate, 'a', AccountPhase.AUTH_FAILED)
            lease = gate.try_lease()  # nothing open: the only account is AUTH_FAILED
            assert lease is None

            await recorder.wait_parked()

            snap = account(gate, 'a')
            assert snap.phase is AccountPhase.CAPPED
            assert gate.auth_failed_account_names == ()
            assert snap.resets_at is not None, 'expected resets_at parsed from "resets in 2h"'
            delta = snap.resets_at - datetime.now(UTC)
            assert timedelta(minutes=90) < delta < timedelta(hours=3), (
                f'resets_at {delta} not ~2h ahead'
            )
            # One auth re-probe wait, then the resume loop's first wait (the
            # 300 s backoff, under the 2 h reset); the auth loop ran no more.
            assert recorder.slept == [1, 300]
        finally:
            await gate.shutdown()


# =========================================================================
# TestAccountGeneration — monotonic per-account counter (PRD §7.4, task W4-δ)
#
# Every phase edge bumps the account's generation, so an `AccountLease`
# captured before a mid-flight re-transition can be detected as stale.
# =========================================================================


class TestAccountGeneration:
    """A lease's generation: zero on a fresh account, and raised by every phase edge."""

    def test_fresh_account_generation_is_zero(self):
        gate = make_gate(['a'])
        lease = gate.try_lease()
        assert lease is not None
        assert lease.generation == 0

    def test_transition_bumps_generation_monotonically(self):
        gate = make_gate(['a'])
        first = gate.try_lease()
        assert first is not None

        reset = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)  # edge 1
        assert gate.lease_is_current(first) is False
        gate.reopen_expired_caps(now=reset)  # edge 2: CAPPED -> PROBING
        claim = gate.try_lease()  # edge 3: the PROBING -> PROBE_IN_FLIGHT claim

        assert claim is not None
        assert claim.generation == first.generation + 3
        assert gate.lease_is_current(claim) is True


# =========================================================================
# TestAccountLease — frozen (name, token, generation) snapshot of the
# account selected by before_invoke() (PRD §7.4, task W4-δ). Not added to
# usage_gate.__all__ (see the NOTE near that list) — imported explicitly.
# =========================================================================


class TestAccountLease:
    """AccountLease: frozen, hashable dataclass with name/token/generation."""

    def test_fields(self):
        lease = AccountLease(name='a', token=token_for('a'), generation=0)
        assert lease.name == 'a'
        assert lease.token == token_for('a')
        assert lease.generation == 0

    def test_frozen(self):
        lease = AccountLease(name='a', token=token_for('a'), generation=0)
        with pytest.raises(dataclasses.FrozenInstanceError):
            lease.name = 'b'  # type: ignore[misc]

    def test_hashable(self):
        lease = AccountLease(name='a', token=token_for('a'), generation=0)
        other = AccountLease(name='a', token=token_for('a'), generation=0)
        assert hash(lease) == hash(other)


# =========================================================================
# TestBeforeInvokeReturnsLease — before_invoke() returns an AccountLease
# (not a bare token) whose name/token/generation match the account it
# actually selected, across every selection branch (PRD §7.4, task W4-δ).
# =========================================================================


@pytest.mark.asyncio
class TestBeforeInvokeReturnsLease:
    async def test_first_available_returns_lease(self):
        gate = make_gate(['a', 'b'])
        lease = await gate.before_invoke()
        assert isinstance(lease, AccountLease)
        assert lease.name == 'a'
        assert lease.token == token_for('a')
        assert gate.lease_is_current(lease)

    async def test_skip_capped_returns_lease_for_next_account(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        lease = await gate.before_invoke()
        assert isinstance(lease, AccountLease)
        assert lease.name == 'b'
        assert lease.token == token_for('b')
        assert gate.lease_is_current(lease)

    async def test_skip_probe_in_flight_returns_lease_for_next_account(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.PROBE_IN_FLIGHT)
        lease = await gate.before_invoke()
        assert isinstance(lease, AccountLease)
        assert lease.name == 'b'
        assert lease.token == token_for('b')
        assert gate.lease_is_current(lease)

    async def test_probe_claim_returns_lease(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.PROBING)
        lease = await gate.before_invoke()
        assert isinstance(lease, AccountLease)
        assert lease.name == 'a'
        assert lease.token == token_for('a')
        assert account(gate, 'a').phase is AccountPhase.PROBE_IN_FLIGHT
        # The lease is built AFTER the PROBING -> PROBE_IN_FLIGHT claim, so
        # its generation snapshot must reflect that transition's bump.
        assert gate.lease_is_current(lease)


# =========================================================================
# TestInvokeSlotLease — the real InvokeSlot (via gate.invoke_slot()) carries
# an AccountLease; token/account_name are read-only properties derived from
# it rather than independently re-resolved (PRD §7.4, task W4-δ).
# =========================================================================


@pytest.mark.asyncio
class TestInvokeSlotLease:
    async def test_invoke_slot_carries_lease(self):
        gate = make_gate(['a'])
        async with gate.invoke_slot() as slot:
            assert isinstance(slot.lease, AccountLease)
            assert slot.account_name == slot.lease.name
            assert slot.token == slot.lease.token


# =========================================================================
# TestB5AttributionSkew — boundary test B5 / finding 3: with account[0] in
# PROBE_IN_FLIGHT and account[1] handed to the caller, the account NAMED
# for attribution must match the account INVOKED WITH. Before this fix,
# InvokeSlot re-derived account_name from active_account_name, whose
# predicate (`not capped and not auth_failed`) omits probe_in_flight, so it
# named account[0] while slot.token (and now slot.lease) named account[1].
# =========================================================================


@pytest.mark.asyncio
class TestB5AttributionSkew:
    async def test_pure_gate_skew(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.PROBE_IN_FLIGHT)
        async with gate.invoke_slot() as slot:
            assert isinstance(slot.lease, AccountLease)
            assert slot.lease.name == 'b'
            assert slot.account_name == 'b'
            assert slot.token == token_for('b')

    async def test_cost_store_records_invoked_account_not_probe_in_flight_one(self):
        cost_store = make_mock_cost_store()
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.PROBE_IN_FLIGHT)

        async def stub_invoke_fn(**kwargs) -> AgentResult:
            return AgentResult(success=True, output='ok', cost_usd=0.02, turns=3)

        result = await invoke_with_cap_retry(
            gate,
            'test-label',
            cost_store=cost_store,
            invoke_fn=stub_invoke_fn,
            prompt='do the thing',
            model='opus',
        )

        assert result.success is True
        cost_store.save_invocation.assert_awaited_once()
        _, kwargs = cost_store.save_invocation.call_args
        assert kwargs['account_name'] == 'b'


# =========================================================================
# TestLeaseIsCurrent — gate.lease_is_current(lease) detects a lease gone
# stale from either of two signals: a mid-flight account re-transition, or
# the lease naming no account of this gate (PRD §7.4, task W4-δ). This is the
# detectability primitive InvokeSlot's log-and-proceed fail-safe hooks into.
# =========================================================================


@pytest.mark.asyncio
class TestLeaseIsCurrent:
    async def test_current_lease_then_stale_after_transition(self):
        gate = make_gate(['a'])
        async with gate.invoke_slot() as slot:
            lease = slot.lease

        assert isinstance(lease, AccountLease)
        assert gate.lease_is_current(lease) is True

        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))

        assert gate.lease_is_current(lease) is False

    async def test_stale_when_lease_names_no_account_of_this_gate(self):
        """Pins the missing-account branch: a lease naming an account this gate
        does not have is stale, while the gate's own accounts' leases are not."""
        gate = make_gate(['a', 'b'])
        async with gate.invoke_slot() as slot:
            lease = slot.lease

        assert isinstance(lease, AccountLease)
        assert gate.lease_is_current(lease) is True
        ghost = AccountLease(name='ghost', token=token_for('ghost'), generation=lease.generation)
        assert gate.lease_is_current(ghost) is False
