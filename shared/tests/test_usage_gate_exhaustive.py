"""Exhaustive unit tests for UsageGate, through its public seam.

Covers: cap and near-cap detection (patterns, the confirm-keyword guard,
which account a detection lands on, the pause it starts, the resume loop it
starts, its cost rows), the clock's reopen of expired caps, before_invoke
(selection, the probe claim, the session budget, blocking, failover rows),
confirm_account_ok and release_probe_slot, shutdown, construction fallbacks,
the auth re-probe's demote on a cap banner, leases and their staleness, and
the public properties. State is set with shared.testing.drive_to /
claim_probe and read with account_snapshot; a probe the gate starts runs a
fake CLI pinned through CLAUDE_BINARY.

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
    account,
    cap_result,
    install_env_recording_probe_cli,
    install_probe_cli,
    isolate_dotenv,
    pin_inert_probe_cli,
)

from shared.cli_invoke import AgentResult, invoke_with_cap_retry
from shared.config_models import AccountConfig, UsageCapConfig
from shared.invocation_outcome import (
    CAP_HIT_PREFIXES,
    CODEX_CAP_PATTERNS,
    GEMINI_CAP_PATTERNS,
    NEAR_CAP_PREFIXES,
)
from shared.testing import claim_probe, drive_to
from shared.usage_gate import (
    AccountLease,
    AccountPhase,
    InvokeSlot,
    SessionBudgetExhausted,
    UsageGate,
    _read_oauth_token,
)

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
        env_vars[env_key] = f'fake-token-{name}'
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


def token_for(name: str) -> str:
    """The OAuth token make_gate gives account *name*."""
    return f'fake-token-{name}'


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
# TestCapDetectionPatterns
# =========================================================================


class TestCapDetectionPatterns:
    """detect_cap_hit pattern matching — all prefixes, backends, and edge cases."""

    # --- CAP_HIT_PREFIXES (3 tests) ---

    @pytest.mark.parametrize('prefix', CAP_HIT_PREFIXES, ids=lambda p: p[:30])
    def test_cap_hit_prefix_detected(self, prefix):
        gate = make_gate(['a'])
        text = f'{prefix} usage limit. Your plan resets in 5h.'
        assert gate.detect_cap_hit('', text) is True

    # --- NEAR_CAP_PREFIXES (2 tests) ---

    @pytest.mark.parametrize('prefix', NEAR_CAP_PREFIXES, ids=lambda p: p[:30])
    def test_near_cap_prefix_detected(self, prefix):
        gate = make_gate(['a'])
        text = f'{prefix} your usage limit. Your plan resets in 2h.'
        assert gate.detect_cap_hit('', text) is True

    # --- CODEX_CAP_PATTERNS with backend='codex' (5 tests) ---

    @pytest.mark.parametrize('pattern', CODEX_CAP_PATTERNS)
    def test_codex_cap_pattern_detected(self, pattern):
        gate = make_gate(['a'])
        text = f'Error: {pattern}'
        assert gate.detect_cap_hit('', text, backend='codex') is True

    # --- GEMINI_CAP_PATTERNS with backend='gemini' (5 tests) ---

    @pytest.mark.parametrize('pattern', GEMINI_CAP_PATTERNS)
    def test_gemini_cap_pattern_detected(self, pattern):
        gate = make_gate(['a'])
        text = f'Error: {pattern}'
        assert gate.detect_cap_hit('', text, backend='gemini') is True

    # --- Case insensitivity for Claude patterns ---

    def test_cap_hit_prefix_uppercase(self):
        gate = make_gate(['a'])
        text = "YOU'VE HIT YOUR usage limit resets in 3h"
        assert gate.detect_cap_hit('', text) is True

    def test_cap_hit_prefix_lowercase(self):
        gate = make_gate(['a'])
        text = "you've hit your usage limit resets in 3h"
        assert gate.detect_cap_hit('', text) is True

    def test_cap_hit_prefix_mixed_case(self):
        gate = make_gate(['a'])
        text = "You'Ve HiT yOuR usage limit resets in 3h"
        assert gate.detect_cap_hit('', text) is True

    # --- Pattern location: stderr only, result_text only, both ---

    def test_cap_in_stderr_only(self):
        gate = make_gate(['a'])
        stderr = "You've hit your usage limit. resets in 3h"
        assert gate.detect_cap_hit(stderr, '') is True

    def test_cap_in_result_text_only(self):
        gate = make_gate(['a'])
        result = "You've hit your usage limit. resets in 3h"
        assert gate.detect_cap_hit('', result) is True

    def test_cap_in_both(self):
        gate = make_gate(['a'])
        text = "You've hit your usage limit. resets in 3h"
        assert gate.detect_cap_hit(text, text) is True

    # --- No false positives ---

    def test_no_false_positive_normal_output(self):
        gate = make_gate(['a'])
        assert gate.detect_cap_hit('', 'Task completed successfully') is False

    def test_no_false_positive_compliment(self):
        gate = make_gate(['a'])
        assert gate.detect_cap_hit('', 'Your code is great') is False

    def test_no_false_positive_partial_match(self):
        """'You've hit the nail on the head' contains 'You've hit' but not 'your'."""
        gate = make_gate(['a'])
        # The prefix is "You've hit your" — 'You've hit the nail' should NOT match
        assert gate.detect_cap_hit('', "You've hit the nail on the head") is False

    # --- Backend routing: codex patterns don't trigger for claude ---

    def test_codex_pattern_not_detected_for_claude_backend(self):
        gate = make_gate(['a'])
        # 'insufficient_quota' is codex-only
        assert gate.detect_cap_hit('', 'insufficient_quota', backend='claude') is False

    def test_claude_patterns_checked_for_all_backends(self):
        """Claude CAP_HIT_PREFIXES are always checked regardless of backend."""
        gate = make_gate(['a'])
        text = "You've hit your usage limit. resets in 3h"
        assert gate.detect_cap_hit('', text, backend='codex') is True
        gate2 = make_gate(['b'])
        assert gate2.detect_cap_hit('', text, backend='gemini') is True

    # --- Empty strings ---

    def test_empty_strings(self):
        gate = make_gate(['a'])
        assert gate.detect_cap_hit('', '') is False

    # --- Pattern marks correct account as capped ---

    def test_marks_correct_account_by_token(self):
        gate = make_gate(['a', 'b'])
        gate.detect_cap_hit(
            '', "You've hit your usage limit resets in 3h", oauth_token=token_for('b'),
        )
        assert gate.capped_account_names == ('b',)

    # --- Unknown token does not cap any account ---

    def test_unknown_token_does_not_cap_any_account(self):
        """Explicit unknown token: detect_cap_hit returns False (no account resolved/mutated)."""
        gate = make_gate(['a', 'b'])
        result = gate.detect_cap_hit(
            '', "You've hit your usage limit resets in 3h", oauth_token='unknown-token'
        )
        assert result is False
        assert gate.capped_account_names == ()

    # --- No oauth_token and all uncapped ---

    def test_no_oauth_token_caps_first_uncapped(self):
        gate = make_gate(['a', 'b'])
        gate.detect_cap_hit('', "You've hit your usage limit resets in 3h", oauth_token=None)
        assert gate.capped_account_names == ('a',)

    # --- Gemini RESOURCE_EXHAUSTED exact case ---

    def test_gemini_resource_exhausted_exact_case(self):
        gate = make_gate(['a'])
        assert gate.detect_cap_hit('', 'RESOURCE_EXHAUSTED', backend='gemini') is True

    # --- Realistic cap-hit smoke tests (verbatim Claude UI strings) ---

    def test_realistic_cap_hit_out_of_extra_usage(self):
        """Verbatim: 'You're out of extra usage for this billing period.'"""
        gate = make_gate(['a'])
        msg = "You're out of extra usage for this billing period. Your plan resets in 3 hours."
        assert gate.detect_cap_hit('', msg) is True

    def test_realistic_cap_hit_pro_plan_date_format(self):
        """Verbatim: 'You've hit your usage limit for Claude Pro. Your plan resets on Apr 10, 9pm (UTC).'"""
        gate = make_gate(['a'])
        msg = "You've hit your usage limit for Claude Pro. Your plan resets on Apr 10, 9pm (UTC)."
        assert gate.detect_cap_hit('', msg) is True

    # --- Realistic near-cap smoke tests (verbatim Claude UI strings) ---

    def test_realistic_near_cap_close_to_limit(self):
        """Verbatim: 'You're close to reaching your usage limit. Your plan resets in 1h.'"""
        gate = make_gate(['a'])
        msg = "You're close to reaching your usage limit. Your plan resets in 1h."
        assert gate.detect_cap_hit('', msg) is True

    # --- Parametrized realistic cap messages (one per prefix) ---

    @pytest.mark.parametrize(
        'message,expected',
        [
            # CAP_HIT_PREFIXES
            (
                "You've hit your usage limit for Claude Pro. Your plan resets in 3 hours.",
                True,
            ),
            (
                "You've used all available credits. Upgrade your plan for more capacity.",
                True,
            ),
            (
                "You're out of extra usage for this billing period. Your plan resets in 2h.",
                True,
            ),
            (
                "You're now using extra compute credits. Your plan resets in 1h.",
                True,
            ),
            # NEAR_CAP_PREFIXES
            (
                "You're close to reaching your plan limit. Your plan resets in 5h.",
                True,
            ),
            # Negative case: bare 'upgrade' no longer satisfies the confirm-keyword
            # guard after task-662 narrowing to 'upgrade your plan' / 'upgrade your
            # subscription'.  This was previously a True row before narrowing.
            (
                "You've used all available credits. Upgrade for more capacity.",
                False,
            ),
        ],
        ids=[
            'cap_hit_prefix_hit_your',
            'cap_hit_prefix_used',
            'cap_hit_prefix_out_of_extra',
            'cap_hit_prefix_now_using_extra',
            'near_cap_prefix_close_to',
            'cap_hit_prefix_used_bare_upgrade_negative',
        ],
    )
    def test_realistic_cap_messages(self, message, expected):
        gate = make_gate(['a'])
        assert gate.detect_cap_hit('', message) is expected


# =========================================================================
# TestNearCapStateDistinction
# =========================================================================


class TestNearCapStateDistinction:
    """Behavioral tests that distinguish NEAR_CAP from CAP_HIT state transitions."""

    _NEAR = "You're close to reaching your usage limit. Your plan resets in 4h."

    def test_near_cap_does_not_set_capped_true(self):
        """NEAR_CAP message must NOT cap the account; it must set its near-cap flag."""
        gate = make_gate(['a'])
        result = gate.detect_cap_hit('', self._NEAR)
        snap = account(gate, 'a')
        assert result is True  # detection must still return True
        assert snap.phase is AccountPhase.AVAILABLE  # account is NOT blocked
        assert snap.near_cap is True  # but the near-cap warning flag is set

    def test_cap_hit_still_sets_capped_true(self):
        """CAP_HIT message must still cap the account (existing behavior preserved)."""
        gate = make_gate(['a'])
        result = gate.detect_cap_hit('', "You've hit your usage limit. Your plan resets in 3h.")
        assert result is True
        assert gate.capped_account_names == ('a',)

    def test_near_cap_then_cap_hit_sets_capped(self):
        """Near-cap followed by cap-hit on the same account caps it and clears near_cap."""
        gate = make_gate(['a'])

        gate.detect_cap_hit('', self._NEAR)
        snap = account(gate, 'a')
        assert snap.near_cap is True
        assert snap.phase is AccountPhase.AVAILABLE

        gate.detect_cap_hit('', "You've hit your usage limit. Your plan resets in 3h.")
        snap = account(gate, 'a')
        assert snap.phase is AccountPhase.CAPPED
        assert snap.near_cap is False

    def test_near_cap_does_not_close_gate(self):
        """A single-account gate must remain open after a NEAR_CAP message."""
        gate = make_gate(['a'])
        gate.detect_cap_hit(
            '', "You're close to reaching your usage limit. Your plan resets in 1h."
        )
        assert gate.is_paused is False

    def test_near_cap_marks_correct_account_by_token(self):
        """NEAR_CAP message with oauth_token=token_b must set near_cap only on account b."""
        gate = make_gate(['a', 'b'])
        result = gate.detect_cap_hit('', self._NEAR, oauth_token=token_for('b'))
        assert result is True
        assert account(gate, 'a').near_cap is False
        assert account(gate, 'b').near_cap is True
        assert gate.capped_account_names == ()
        assert gate.is_paused is False

    def test_near_cap_unknown_token_does_not_mark_any_account(self):
        """NEAR_CAP with an explicit unknown oauth_token: detect_cap_hit returns False (no account resolved/mutated)."""
        gate = make_gate(['a', 'b'])
        result = gate.detect_cap_hit('', self._NEAR, oauth_token='unknown-token')
        assert result is False
        assert [snap.near_cap for snap in gate.account_snapshot()] == [False, False]
        assert gate.capped_account_names == ()
        assert gate.is_paused is False

    def test_near_cap_no_oauth_token_falls_back_to_first_uncapped(self):
        """NEAR_CAP with oauth_token=None falls back to the first uncapped account."""
        gate = make_gate(['a', 'b'])
        result = gate.detect_cap_hit('', self._NEAR, oauth_token=None)
        assert result is True
        assert account(gate, 'a').near_cap is True
        assert account(gate, 'b').near_cap is False
        assert gate.is_paused is False

    @pytest.mark.asyncio
    async def test_near_cap_does_not_start_resume_probe(self, monkeypatch):
        """NEAR_CAP must NOT launch a resume probe loop, even with wait_for_reset=True."""
        recorder = SleepRecorder()
        monkeypatch.setattr(asyncio, 'sleep', recorder)
        gate = make_gate(['a'], wait_for_reset=True)
        try:
            gate.detect_cap_hit('', self._NEAR)
            await asyncio.sleep(0)  # one real yield: a started loop would record its first wait
            assert recorder.slept == []

            # Positive control: a cap on the same gate does start the loop.
            gate.detect_cap_hit('', "You've hit your usage limit. Your plan resets in 4h.")
            await recorder.wait_parked()
            assert recorder.slept == [300]
        finally:
            await gate.shutdown()

    @pytest.mark.asyncio
    async def test_near_cap_writes_near_cap_row_with_cost_store(self):
        """A near-cap warning writes one near_cap row naming the account and the reason."""
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        gate.detect_cap_hit('', self._NEAR)
        await gate.flush_events()
        assert [(row.account_name, row.event_type) for row in store.rows] == [('a', 'near_cap')]
        assert store.rows[0].details == {'reason': self._NEAR}

    @pytest.mark.asyncio
    async def test_near_cap_round_trip_via_probe_loop(self, tmp_path, monkeypatch):
        """Capped → near-cap warning → probe succeeds → near_cap cleared → re-detected.

        The account is capped until now with wait_for_reset=True, so the gate
        starts its own resume loop; a near-cap warning then arrives with the
        capped account's token. The loop needs no wait (the reset has passed),
        probes the fake CLI, which answers served, and the account resumes
        with its near-cap flag cleared.
        """
        install_probe_cli(tmp_path, monkeypatch, [SERVED])
        recorder = SleepRecorder()
        monkeypatch.setattr(asyncio, 'sleep', recorder)
        store = RecordingCostStore()
        gate = make_gate(['a'], wait_for_reset=True, cost_store=store)
        try:
            gate.detect_cap_hit(
                '', "You've hit your usage limit · resets in 0m", oauth_token=token_for('a'),
            )
            gate.detect_cap_hit(
                '',
                "You're close to reaching your usage limit. Your plan resets in 1h.",
                oauth_token=token_for('a'),
            )
            snap = account(gate, 'a')
            assert snap.phase is AccountPhase.CAPPED
            assert snap.near_cap is True

            await store.wait_for('resumed')

            snap = account(gate, 'a')
            assert snap.phase is AccountPhase.PROBING
            assert snap.near_cap is False
            assert recorder.slept == []  # a reset already reached needs no wait

            gate.detect_cap_hit(
                '', "You're close to reaching your usage limit. Your plan resets in 2h."
            )
            assert account(gate, 'a').near_cap is True
        finally:
            await gate.shutdown()

    def test_near_cap_multi_account_isolation_keeps_gate_open(self):
        """Multi-account: NEAR_CAP on one account leaves the other untouched and gate open."""
        gate = make_gate(['a', 'b'])
        gate.detect_cap_hit(
            '',
            self._NEAR,
            oauth_token=None,  # routes to first uncapped account ('a')
        )
        assert [snap.near_cap for snap in gate.account_snapshot()] == [True, False]
        assert gate.capped_account_names == ()
        assert gate.is_paused is False

    def test_near_cap_with_precapped_account_falls_back_to_next_uncapped(self):
        """NEAR_CAP with oauth_token=None skips the pre-capped account and sets near_cap on 'b'."""
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)

        result = gate.detect_cap_hit('', self._NEAR, oauth_token=None)

        assert result is True
        assert account(gate, 'a').phase is AccountPhase.CAPPED  # 'a' stays capped
        assert account(gate, 'a').near_cap is False  # NEAR_CAP did not touch 'a'
        assert account(gate, 'b').near_cap is True  # 'b' got the near-cap flag
        assert gate.capped_account_names == ('a',)  # 'b' is not capped
        assert gate.is_paused is False  # NEAR_CAP must never close the gate

    def test_near_cap_all_accounts_capped_returns_false(self):
        """NEAR_CAP with oauth_token=None returns False when all accounts are capped."""
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        drive_to(gate, 'b', AccountPhase.CAPPED)
        before = gate.account_snapshot()

        result = gate.detect_cap_hit('', self._NEAR, oauth_token=None)

        assert result is False  # no account was resolved
        assert gate.account_snapshot() == before  # nothing changed


# =========================================================================
# TestCapHitNowUsingExtraSemantics
# =========================================================================


class TestCapHitNowUsingExtraSemantics:
    """Asserts that the 'You're now using extra' prefix is a cap hit, not a near-cap.

    Semantically 'now using extra compute credits' means the account has crossed
    its base plan's hard cap and is billing overage, so it must close the gate
    and trigger the resume probe loop, not merely flag near_cap.
    """

    # All messages include 'resets' as a secondary keyword so they remain valid
    # through the CAP_CONFIRM_KEYWORDS enforcement.

    _MSG = "You're now using extra compute credits. Your plan resets in 4h."

    def test_now_using_extra_sets_capped_true(self):
        """'You're now using extra' must cap the account."""
        gate = make_gate(['a'])
        gate.detect_cap_hit('', self._MSG)
        assert gate.capped_account_names == ('a',)

    def test_now_using_extra_does_not_set_near_cap(self):
        """'You're now using extra' must leave the near-cap flag unset."""
        gate = make_gate(['a'])
        gate.detect_cap_hit('', self._MSG)
        assert account(gate, 'a').near_cap is False

    @pytest.mark.asyncio
    async def test_now_using_extra_records_a_cap_not_a_near_cap(self):
        """The cap path runs, not the near-cap path: one cap_hit row and no near_cap row."""
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        gate.detect_cap_hit('', self._MSG)
        await gate.flush_events()
        snap = account(gate, 'a')
        assert snap.phase is AccountPhase.CAPPED
        assert snap.near_cap is False
        assert [row.event_type for row in store.rows] == ['cap_hit']

    def test_now_using_extra_closes_gate_when_single_account(self):
        """A single-account gate must pause after a cap hit."""
        gate = make_gate(['a'])
        gate.detect_cap_hit('', self._MSG)
        assert gate.is_paused is True

    def test_now_using_extra_parses_resets_at_from_message(self):
        """The cap parses 'resets in 4h' and carries a reset ~4h ahead."""
        gate = make_gate(['a'])
        before = datetime.now(UTC)
        gate.detect_cap_hit('', self._MSG)
        resets_at = account(gate, 'a').resets_at
        assert resets_at is not None
        expected = before + timedelta(hours=4)
        assert abs((resets_at - expected).total_seconds()) < 5


# =========================================================================
# TestCapConfirmKeywordEnforcement
# =========================================================================


class TestCapConfirmKeywordEnforcement:
    """Asserts that detect_cap_hit requires BOTH a matching prefix AND at least one CAP_CONFIRM_KEYWORDS entry.

    The secondary keyword guard ('resets', 'usage limit', 'upgrade your plan',
    'upgrade your subscription') must be present in the combined text before
    the gate records a cap or a near-cap. This is the
    defense-in-depth guard against false positives on ambiguous generic prefixes
    like 'You've used' or 'You're close to'.

    Note: 'upgrade' was narrowed to multi-word phrases (task 662) because the
    bare verb is too common in unrelated CLI messaging and would reduce the guard
    to near-prefix-only behaviour in false-positive scenarios.
    """

    def test_cap_hit_prefix_without_confirm_keyword_returns_false(self):
        """Prefix match alone must not trigger detection when no secondary keyword present."""
        gate = make_gate(['a'])
        # Exercises the 'You've used' prefix false-positive scenario from commit 5e01a8ee3f:
        # generic verb-use of 'used' (e.g. 'used this tool correctly' / 'used the --verbose
        # flag incorrectly') must not be misclassified as a cap hit.
        result = gate.detect_cap_hit('', "You've used the --verbose flag incorrectly")
        assert result is False
        assert gate.capped_account_names == ()

    def test_near_cap_prefix_without_confirm_keyword_returns_false(self):
        """NEAR_CAP prefix alone must not trigger detection when no secondary keyword present."""
        gate = make_gate(['a'])
        result = gate.detect_cap_hit('', "You're close to the finish line")
        assert result is False
        assert account(gate, 'a').near_cap is False

    def test_cap_hit_prefix_with_resets_keyword_returns_true(self):
        """Prefix + 'resets' secondary keyword must trigger CAP_HIT detection."""
        gate = make_gate(['a'])
        result = gate.detect_cap_hit('', "You've hit your quota. resets in 3h.")
        assert result is True
        assert gate.capped_account_names == ('a',)

    def test_cap_hit_prefix_with_usage_limit_keyword_returns_true(self):
        """Prefix + 'usage limit' secondary keyword must trigger CAP_HIT detection."""
        gate = make_gate(['a'])
        result = gate.detect_cap_hit('', "You've hit your usage limit")
        assert result is True
        assert gate.capped_account_names == ('a',)

    def test_cap_hit_prefix_with_upgrade_your_plan_keyword_returns_true(self):
        """Prefix + 'upgrade your plan' secondary keyword must trigger CAP_HIT detection."""
        gate = make_gate(['a'])
        result = gate.detect_cap_hit('', "You've used all credits. Upgrade your plan for more.")
        assert result is True
        assert gate.capped_account_names == ('a',)

    def test_cap_hit_prefix_with_upgrade_your_subscription_keyword_returns_true(self):
        """Prefix + 'upgrade your subscription' secondary keyword must trigger CAP_HIT detection."""
        gate = make_gate(['a'])
        result = gate.detect_cap_hit(
            '', "You've used all credits. Upgrade your subscription for more."
        )
        assert result is True
        assert gate.capped_account_names == ('a',)

    def test_non_cap_upgrade_message_returns_false(self):
        """Non-cap 'upgrade' message must NOT be misclassified as a cap hit.

        The bare word 'upgrade' is a common English verb that appears in many
        unrelated CLI messages (e.g. tool version announcements).  A message like
        "You've used the CLI. Upgrade to v2 for more features." matches the
        'You've used' prefix AND the broad bare 'upgrade' keyword — so it would
        produce a false cap-hit under the old ['resets', 'usage limit', 'upgrade']
        guard.  After narrowing to 'upgrade your plan' this test must return False.
        """
        gate = make_gate(['a'])
        result = gate.detect_cap_hit('', "You've used the CLI. Upgrade to v2 for more features.")
        assert result is False
        assert gate.capped_account_names == ()

    def test_near_cap_prefix_with_confirm_keyword_returns_true(self):
        """NEAR_CAP prefix + secondary keyword must trigger near-cap detection."""
        gate = make_gate(['a'])
        result = gate.detect_cap_hit('', "You're close to your usage limit")
        assert result is True
        assert account(gate, 'a').near_cap is True

    def test_confirm_keyword_without_prefix_returns_false(self):
        """Confirm keyword alone (no matching prefix) must not trigger detection."""
        gate = make_gate(['a'])
        result = gate.detect_cap_hit(
            '',
            'Your test run resets the state and the upgrade worked',
        )
        assert result is False

    def test_detect_cap_hit_cap_prefix_without_confirm_logs_debug(self, caplog):
        """CAP_HIT prefix without confirm keyword → returns False AND emits debug breadcrumb.

        When a CAP_HIT prefix is present but no CAP_CONFIRM_KEYWORDS keyword,
        detect_cap_hit must emit a logger.debug('Cap-like prefix ...') breadcrumb
        to help diagnose silent false-negatives in production.
        """
        gate = make_gate(['a'])
        prefix = CAP_HIT_PREFIXES[0]  # e.g. "You've hit your"
        msg = f'{prefix} some message with no confirm keyword'
        with caplog.at_level(logging.DEBUG, logger='shared.usage_gate'):
            result = gate.detect_cap_hit('', msg)
        assert result is False
        debug_msgs = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
        assert any('Cap-like prefix' in m and prefix in m for m in debug_msgs), (
            f"Expected 'Cap-like prefix' debug breadcrumb containing {prefix!r} in {debug_msgs!r}"
        )

    def test_detect_cap_hit_near_cap_prefix_without_confirm_logs_debug(self, caplog):
        """NEAR_CAP prefix without confirm keyword → returns False AND emits debug breadcrumb.

        Same as the CAP_HIT variant but for NEAR_CAP_PREFIXES.
        """
        gate = make_gate(['a'])
        prefix = NEAR_CAP_PREFIXES[0]  # "You're close to"
        msg = f'{prefix} the end of the road'
        with caplog.at_level(logging.DEBUG, logger='shared.usage_gate'):
            result = gate.detect_cap_hit('', msg)
        assert result is False
        debug_msgs = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
        assert any('Cap-like prefix' in m and prefix in m for m in debug_msgs), (
            f"Expected 'Cap-like prefix' debug breadcrumb containing {prefix!r} in {debug_msgs!r}"
        )

    def test_detect_cap_hit_no_prefix_no_debug_log(self, caplog):
        """Unrelated string → no 'Cap-like prefix' debug log emitted.

        Regression guard: the debug breadcrumb must NOT fire when the input
        contains neither a CAP_HIT nor NEAR_CAP prefix.
        """
        gate = make_gate(['a'])
        with caplog.at_level(logging.DEBUG, logger='shared.usage_gate'):
            gate.detect_cap_hit('', 'Task completed successfully')
        debug_msgs = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
        assert not any('Cap-like prefix' in m for m in debug_msgs), (
            f"Unexpected 'Cap-like prefix' debug breadcrumb in {debug_msgs!r}"
        )

    def test_detect_cap_hit_normal_path_no_debug_log(self, caplog):
        """Prefix + confirm keyword → returns True and no 'Cap-like prefix' debug log.

        Regression guard: when the normal detection path succeeds (prefix AND
        confirm keyword both present), no debug breadcrumb should be emitted.
        """
        gate = make_gate(['a'])
        prefix = CAP_HIT_PREFIXES[0]  # e.g. "You've hit your"
        msg = f'{prefix} usage limit'  # 'usage limit' is a CAP_CONFIRM_KEYWORDS entry
        with caplog.at_level(logging.DEBUG, logger='shared.usage_gate'):
            result = gate.detect_cap_hit('', msg)
        assert result is True
        debug_msgs = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
        assert not any('Cap-like prefix' in m for m in debug_msgs), (
            f"Unexpected 'Cap-like prefix' debug breadcrumb on happy path in {debug_msgs!r}"
        )


# =========================================================================
# TestCapAttribution
# =========================================================================


class TestCapAttribution:
    """A detected cap: which account it marks, the gate's pause, the loop, cost rows.

    Token-routing basics (by token, unknown token, no token) are pinned by
    TestCapDetectionPatterns; this class covers the rest of the cap's effects.
    """

    _CAP = "You've hit your usage limit"

    def test_all_capped_unknown_token_logs_warning_and_changes_nothing(self, caplog):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        before = gate.account_snapshot()

        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            result = gate.detect_cap_hit('', self._CAP, oauth_token='unknown-token')

        assert result is False
        assert gate.account_snapshot() == before
        assert any('no matching account' in r.message.lower() for r in caplog.records)

    def test_cap_on_a_claimed_probe_ends_the_claim(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.PROBE_IN_FLIGHT)
        gate.detect_cap_hit('', self._CAP, oauth_token=token_for('a'))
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
        gate.detect_cap_hit('', f'{self._CAP} · resets in 0m', oauth_token=token_for('a'))
        assert gate.is_paused is True
        assert 'usage limit' in gate.paused_reason
        gate.reopen_expired_caps()
        assert gate.is_paused is False
        assert gate.total_pause_secs > 0

    def test_repeat_cap_does_not_restart_the_pause(self):
        gate = make_gate(['a'])
        gate.detect_cap_hit('', f'{self._CAP} · resets in 2h', oauth_token=token_for('a'))
        first_total = gate.total_pause_secs
        # A repeat detection on a CAPPED account takes no edge, so neither the
        # pause clock nor the recorded reason starts over.
        gate.detect_cap_hit('', f'{self._CAP} · resets in 3h', oauth_token=token_for('a'))
        assert gate.total_pause_secs >= first_total
        assert 'resets in 2h' in gate.paused_reason

    @pytest.mark.asyncio
    async def test_starts_probe_loop_when_wait_for_reset(self, monkeypatch):
        recorder = SleepRecorder()
        monkeypatch.setattr(asyncio, 'sleep', recorder)
        gate = make_gate(['a'], wait_for_reset=True)
        try:
            gate.detect_cap_hit('', f'{self._CAP} · resets in 1h', oauth_token=token_for('a'))
            await recorder.wait_parked()
            assert recorder.slept == [300]
        finally:
            await gate.shutdown()

    @pytest.mark.asyncio
    async def test_no_probe_loop_when_not_wait_for_reset(self, monkeypatch):
        recorder = SleepRecorder()
        monkeypatch.setattr(asyncio, 'sleep', recorder)
        gate = make_gate(['a'], wait_for_reset=False)
        try:
            gate.detect_cap_hit('', f'{self._CAP} · resets in 1h', oauth_token=token_for('a'))
            await asyncio.sleep(0)  # one real yield: a started loop would record its first wait
            assert recorder.slept == []
        finally:
            await gate.shutdown()

    def test_closes_gate_when_all_capped(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        gate.detect_cap_hit('', self._CAP, oauth_token=token_for('b'))
        assert gate.is_paused is True

    def test_does_not_close_gate_when_others_uncapped(self):
        gate = make_gate(['a', 'b'])
        gate.detect_cap_hit('', self._CAP, oauth_token=token_for('a'))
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
        gate.detect_cap_hit('', self._CAP, oauth_token=token_for('a'))
        await gate.flush_events()
        assert [(row.event_type, set(row.details or ())) for row in store.rows] == [('cap_hit', {'reason'})]

    @pytest.mark.asyncio
    async def test_repeat_cap_writes_no_second_row(self):
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)
        gate.detect_cap_hit('', self._CAP, oauth_token=token_for('a'))
        gate.detect_cap_hit('', self._CAP, oauth_token=token_for('a'))
        await gate.flush_events()
        assert [row.event_type for row in store.rows] == ['cap_hit']


# =========================================================================
# TestNearCapAttribution
# =========================================================================


class TestNearCapAttribution:
    """A detected near-cap: which account it marks, logging, and cost rows.

    Token-routing basics are pinned by TestNearCapStateDistinction.
    """

    _NEAR = "You're close to your usage limit"

    def test_marks_correct_account_by_token_and_logs(self, caplog):
        gate = make_gate(['a', 'b'])
        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            gate.detect_cap_hit('', self._NEAR, oauth_token=token_for('b'))
        assert account(gate, 'b').near_cap is True
        assert account(gate, 'a').near_cap is False
        # Neither account should be capped — near-cap only
        assert gate.capped_account_names == ()
        assert any('near cap' in r.message.lower() for r in caplog.records)

    def test_all_capped_unknown_token_logs_warning(self, caplog):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            result = gate.detect_cap_hit('', self._NEAR, oauth_token='unknown-token')
        assert result is False
        assert any('no matching account' in r.message.lower() for r in caplog.records)
        assert account(gate, 'a').near_cap is False

    def test_unknown_token_with_first_capped_does_not_mark_any(self):
        """Explicit unknown token does not mark near_cap on any account, even if first is capped."""
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        gate.detect_cap_hit('', self._NEAR, oauth_token='unknown-token')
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
            gate.detect_cap_hit('', self._NEAR, oauth_token=token_for('a'))
            gate.detect_cap_hit('', self._NEAR, oauth_token=token_for('a'))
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
    """Which account a detection lands on: token match, else the first open account.

    The by-token, unknown-token and no-token basics are pinned by
    TestCapDetectionPatterns and TestNearCapStateDistinction.
    """

    _CAP = "You've hit your usage limit"

    def test_no_token_cap_skips_a_capped_account(self):
        """No token (no identity) skips capped accounts in the first-open fallback."""
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        assert gate.detect_cap_hit('', self._CAP, oauth_token=None) is True
        assert gate.capped_account_names == ('a', 'b')

    def test_unknown_token_logs_config_drift_debug(self, caplog):
        """Explicit unknown token logs a config-drift breadcrumb at DEBUG level (not WARNING).

        The primary WARNING is the 'no matching account' line, so the
        resolution's own message stays at DEBUG to avoid duplicate WARNING
        noise for a single event.
        """
        gate = make_gate(['a', 'b'])
        with caplog.at_level(logging.DEBUG, logger='shared.usage_gate'):
            result = gate.detect_cap_hit('', self._CAP, oauth_token='unknown-token')
        assert result is False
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
        assert gate.detect_cap_hit('', self._CAP, oauth_token='unknown-token') is False
        assert gate.account_snapshot() == before

    def test_empty_pool_resolves_nothing(self):
        gate = make_gate([])
        assert gate.detect_cap_hit('', self._CAP, oauth_token='any-token') is False
        assert gate.account_snapshot() == ()

    def test_token_match_preferred_even_when_capped(self):
        """Token match wins over the open-account fallback, even if the matched account is capped."""
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        assert account(gate, 'a').resets_at is None

        assert gate.detect_cap_hit(
            '', f'{self._CAP} · resets in 2h', oauth_token=token_for('a'),
        ) is True

        # The repeat landed on 'a' (its reset is refreshed), not on open 'b'.
        assert gate.capped_account_names == ('a',)
        assert account(gate, 'a').resets_at is not None


# =========================================================================
# TestReopenExpiredCaps
# =========================================================================


def reset_ahead(delta: timedelta) -> datetime:
    """An aware, whole-minute instant at least *delta* from now: a reset a cap banner can carry."""
    return (datetime.now(UTC) + delta).replace(second=0, microsecond=0) + timedelta(minutes=1)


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
        gate.reopen_expired_caps(now=reset)
        total = gate.total_pause_secs
        assert total > 0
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
        gate = make_gate(['a'])
        reset = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset)
        gate.detect_cap_hit('', "You're close to your usage limit", oauth_token=token_for('a'))
        assert account(gate, 'a').near_cap is True
        assert gate.reopen_expired_caps(now=reset) is True
        snap = account(gate, 'a')
        assert snap.phase is AccountPhase.PROBING
        assert snap.near_cap is False

    def test_does_not_clear_near_cap_when_still_capped(self):
        # Regression guard: near_cap must NOT be touched when account stays capped.
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=2)))
        gate.detect_cap_hit('', "You're close to your usage limit", oauth_token=token_for('a'))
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
        assert lease.token == 'fake-token-a'

    async def test_skips_capped_accounts(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == 'fake-token-b'

    async def test_skips_probe_in_flight_accounts(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.PROBE_IN_FLIGHT)
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == 'fake-token-b'

    async def test_claims_probe_slot(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.PROBING)
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == 'fake-token-a'
        assert account(gate, 'a').phase is AccountPhase.PROBE_IN_FLIGHT
        # The claim closes the gate to every other task until it settles.
        assert gate.try_lease() is None

    async def test_session_budget_below_limit(self):
        gate = make_gate(['a'], session_budget_usd=10.0)
        gate.on_agent_complete(5.0)
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == 'fake-token-a'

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
        assert lease.token == 'fake-token-a'

    async def test_session_budget_float_edge(self):
        gate = make_gate(['a'], session_budget_usd=10.0)
        gate.on_agent_complete(9.999999999)
        # 9.999999999 < 10.0, so should not raise
        lease = await gate.before_invoke()
        assert lease is not None
        assert lease.token == 'fake-token-a'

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
        assert lease.token == 'fake-token-a'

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

    def test_clears_near_cap_with_probe_in_flight(self):
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')
        gate.detect_cap_hit('', self._NEAR, oauth_token=lease.token)
        assert account(gate, 'a').near_cap is True
        gate.confirm_account_ok(lease.token)
        assert account(gate, 'a').near_cap is False

    def test_clears_near_cap_without_probe_in_flight(self):
        # Happy-path bug guard: near_cap clears when billing resets and the probe never ran.
        gate = make_gate(['a'])
        gate.detect_cap_hit('', self._NEAR, oauth_token=token_for('a'))
        gate.confirm_account_ok(token_for('a'))
        assert account(gate, 'a').near_cap is False

    def test_does_not_clear_near_cap_with_none_token(self):
        gate = make_gate(['a'])
        gate.detect_cap_hit('', self._NEAR, oauth_token=token_for('a'))
        gate.confirm_account_ok(None)
        assert account(gate, 'a').near_cap is True

    def test_does_not_clear_near_cap_with_unknown_token(self):
        gate = make_gate(['a'])
        gate.detect_cap_hit('', self._NEAR, oauth_token=token_for('a'))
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
        gate.detect_cap_hit('', self._NEAR)
        assert account(gate, 'a').near_cap is True

        # Step 2: a successful invocation clears near_cap
        gate.confirm_account_ok(token_for('a'))
        assert account(gate, 'a').near_cap is False

        # Step 3: the same NEAR_CAP warning fires again — near_cap must be re-set to True
        gate.detect_cap_hit('', self._NEAR)
        assert account(gate, 'a').near_cap is True

    def test_confirm_account_ok_on_capped_account_behavior(self):
        """confirm_account_ok clears near_cap even when the account is capped.

        Regression guard: a successful invocation proves the account is healthy, so
        near_cap must be cleared unconditionally on any token-matched account — the
        method does not guard against the capped state, and capped remains unchanged.
        """
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        gate.detect_cap_hit('', self._NEAR, oauth_token=token_for('a'))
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
        gate.detect_cap_hit('', "You've hit your usage limit for Claude Pro", oauth_token=token_for('a'))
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


def _tasks_since(before: set[asyncio.Task]) -> set[asyncio.Task]:
    """The live tasks started after *before* was taken, other than the test's own."""
    return {
        task for task in asyncio.all_tasks()
        if task not in before and task is not asyncio.current_task() and not task.done()
    }


@pytest.mark.asyncio
class TestShutdownExhaustive:
    """shutdown: ending the probe loops and pending cost writes, cleanup, idempotency."""

    async def test_cancels_resume_loops(self, monkeypatch):
        recorder = SleepRecorder()
        monkeypatch.setattr(asyncio, 'sleep', recorder)
        before = set(asyncio.all_tasks())
        gate = make_gate(['a', 'b'], wait_for_reset=True)
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=5)))
        drive_to(gate, 'b', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=5)))
        await recorder.wait_parked(2)
        assert _tasks_since(before)

        await gate.shutdown()

        assert _tasks_since(before) == set()

    async def test_drains_pending_cost_writes(self):
        store = _BlockingCostStore()
        before = set(asyncio.all_tasks())
        gate = make_gate(['a'], cost_store=store)
        gate.detect_cap_hit('', "You've hit your usage limit", oauth_token=token_for('a'))
        await store.started.wait()
        assert _tasks_since(before)

        await gate.shutdown()

        assert _tasks_since(before) == set()

    async def test_empty_state_no_crash(self):
        gate = make_gate([])
        await gate.shutdown()

    async def test_probe_config_dir_cleaned_up(self, tmp_path, monkeypatch):
        """The config dir a real probe ran in is gone once the gate shuts down."""
        fake = install_env_recording_probe_cli(tmp_path, monkeypatch, [SERVED])
        store = RecordingCostStore()
        gate = make_gate(['a'], wait_for_reset=True, cost_store=store)
        gate.detect_cap_hit(
            '', "You've hit your usage limit · resets in 0m", oauth_token=token_for('a'),
        )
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
        gate.detect_cap_hit(
            '', "You've hit your usage limit · resets in 0m", oauth_token=token_for('a'),
        )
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
        recorder = SleepRecorder()
        monkeypatch.setattr(asyncio, 'sleep', recorder)
        gate = make_gate(['a'], wait_for_reset=True)
        await gate.shutdown()

        hit = gate.detect_cap_hit(
            '', "You've hit your usage limit · resets in 1h", oauth_token=token_for('a'),
        )
        await asyncio.sleep(0)  # one real yield: a started loop would record its first wait

        assert hit is True
        assert account(gate, 'a').phase is AccountPhase.CAPPED
        # Gate refused to start a new resume loop after shutdown.
        assert recorder.slept == []

    async def test_shutdown_then_authfail_spawns_no_auth_reprobe(self, monkeypatch):
        recorder = SleepRecorder()
        monkeypatch.setattr(asyncio, 'sleep', recorder)
        gate = make_gate(['a'], wait_for_reset=True)
        await gate.shutdown()

        drive_to(gate, 'a', AccountPhase.AUTH_FAILED)
        await asyncio.sleep(0)  # one real yield: a started loop would record its first wait

        assert gate.auth_failed_account_names == ('a',)
        # Gate refused to start a new auth re-probe loop after shutdown.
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
    """A cap detected outside an event loop starts no loop, writes no row, and does not crash."""

    def test_no_event_loop_does_not_crash(self, caplog):
        store = RecordingCostStore()
        gate = make_gate(['a'], wait_for_reset=True, cost_store=store)
        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            hit = gate.detect_cap_hit('', "You've hit your usage limit", oauth_token=token_for('a'))
        assert hit is True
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
            gate.detect_cap_hit('', "You've hit your usage limit", oauth_token=token_for('a'))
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
        gate = make_gate(['a'])
        lease = claim_probe(gate, 'a')
        gate.detect_cap_hit('', self._NEAR, oauth_token=lease.token)

        gate.release_probe_slot(lease.token)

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
        gate.detect_cap_hit('', "You've hit your usage limit", oauth_token=lease.token)
        assert gate.capped_account_names == ('a',)
        assert gate.is_paused is True

        gate.release_probe_slot(lease.token)

        assert gate.capped_account_names == ('a',)  # capped state untouched
        assert gate.is_paused is True  # still closed — NOT re-opened
        assert gate.try_lease() is None

    async def test_near_cap_via_detect_cap_hit_releases_probe(self):
        """Near-cap detected while PROBE_IN_FLIGHT must still release the probe
        claim: a near-cap is annotation-only and never moves the phase, so
        only the slot's explicit release reopens the gate. Scoped counterpart:
        ``test_usage_gate_scope_attribution.py::TestScopedCapHitReleasesProbeSlot``.
        """
        gate = make_gate(['a'])
        # make_gate leaves wait_for_reset off, so the drive starts no resume
        # loop; before_invoke() then performs the genuine PROBING ->
        # PROBE_IN_FLIGHT claim.
        drive_to(gate, 'a', AccountPhase.PROBING)
        lease = await gate.before_invoke(scope=None)
        assert account(gate, 'a').phase is AccountPhase.PROBE_IN_FLIGHT
        assert gate.try_lease() is None  # single-account gate closed by the claim
        slot = InvokeSlot(gate, lease, scope=None)

        assert slot.detect_cap_hit(self._NEAR, '') is True

        snap = account(gate, 'a')
        assert snap.near_cap is True  # annotation kept
        assert snap.phase is AccountPhase.AVAILABLE
        reopened = gate.try_lease()
        assert reopened is not None
        assert reopened.name == 'a'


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
        recorder = SleepRecorder(returns=1)
        monkeypatch.setattr(asyncio, 'sleep', recorder)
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
        lease = AccountLease(name='a', token='fake-token-a', generation=0)
        assert lease.name == 'a'
        assert lease.token == 'fake-token-a'
        assert lease.generation == 0

    def test_frozen(self):
        lease = AccountLease(name='a', token='fake-token-a', generation=0)
        with pytest.raises(dataclasses.FrozenInstanceError):
            lease.name = 'b'  # type: ignore[misc]

    def test_hashable(self):
        lease = AccountLease(name='a', token='fake-token-a', generation=0)
        other = AccountLease(name='a', token='fake-token-a', generation=0)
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
        assert lease.token == 'fake-token-a'
        assert gate.lease_is_current(lease)

    async def test_skip_capped_returns_lease_for_next_account(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.CAPPED)
        lease = await gate.before_invoke()
        assert isinstance(lease, AccountLease)
        assert lease.name == 'b'
        assert lease.token == 'fake-token-b'
        assert gate.lease_is_current(lease)

    async def test_skip_probe_in_flight_returns_lease_for_next_account(self):
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'a', AccountPhase.PROBE_IN_FLIGHT)
        lease = await gate.before_invoke()
        assert isinstance(lease, AccountLease)
        assert lease.name == 'b'
        assert lease.token == 'fake-token-b'
        assert gate.lease_is_current(lease)

    async def test_probe_claim_returns_lease(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.PROBING)
        lease = await gate.before_invoke()
        assert isinstance(lease, AccountLease)
        assert lease.name == 'a'
        assert lease.token == 'fake-token-a'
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
            assert slot.token == 'fake-token-b'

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
        ghost = AccountLease(name='ghost', token='fake-token-ghost', generation=lease.generation)
        assert gate.lease_is_current(ghost) is False
