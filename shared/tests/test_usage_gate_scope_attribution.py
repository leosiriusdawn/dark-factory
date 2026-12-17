"""Scope-aware cap attribution (PRD task β — contract C3, invariant S5).

Each invocation's cap *scope* (its model when scoped, else ``None``) rides the
slot into ``InvokeSlot.observe``, so a scoped (fable) cap caps ONLY that
account's model-scope (its snapshot's ``scope_caps[m]``) while leaving the
account-level phase machine untouched — the account keeps serving general
work. Attribution is by *invoked model*, never by cap-message text
(PRD decision 2). This is the "write half" of boundary B1; γ (task 2857)
consumes it for scope-aware selection.

Every gate is real and moved only through public calls: a lease, an observed
CLI result, ``shared.testing.claim_probe`` / ``drive_to``. State is read with
``shared.testing.snapshot_of`` and rows from a ``RecordingCostStore``.
"""

from __future__ import annotations

import dataclasses
import os
from unittest.mock import AsyncMock, patch

import pytest
from _usage_gate_seam import RecordingCostStore, pin_inert_probe_cli, token_for

from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.cli_invoke import (
    AgentResult,
    AllAccountsCappedException,
    invoke_with_cap_retry,
)
from shared.config_models import AccountConfig, UsageCapConfig
from shared.invocation_outcome import CapHit
from shared.testing import claim_probe, drive_to, snapshot_of
from shared.usage_gate import AccountPhase, AccountVerdict, Decision, InvokeSlot, UsageGate

SCOPE = 'claude-fable-5'


# ---------------------------------------------------------------------------
# Local helpers
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _inert_probe_cli(tmp_path, monkeypatch):
    """Pin the probe's CLI at a fake with no answers, so no probe reaches the real claude."""
    pin_inert_probe_cli(tmp_path, monkeypatch)


def make_gate(account_names: list[str], *, cost_store=None, **cfg) -> UsageGate:
    """Create a real UsageGate with fake accounts and reset-wait disabled."""
    acct_cfgs = []
    env_vars: dict[str, str] = {}
    for name in account_names:
        env_key = f'TEST_TOKEN_{name.upper().replace("-", "_")}'
        env_vars[env_key] = token_for(name)
        acct_cfgs.append(AccountConfig(name=name, oauth_token_env=env_key))
    cfg.setdefault('wait_for_reset', False)
    config = UsageCapConfig(accounts=acct_cfgs, **cfg)
    with patch.dict(os.environ, env_vars):
        gate = UsageGate(config, cost_store=cost_store)
    return gate


# Known-good cap / near-cap texts (lifted from test_usage_gate_exhaustive.py):
# "You've hit your" + a confirm keyword ("usage limit"/"resets") → a cap;
# "You're close to" + confirm → a near-cap warning.
CAP_STDERR = "You've hit your usage limit resets in 3h"
CAP_NO_RESET_STDERR = "You've hit your usage limit"
NEAR_CAP_STDERR = "You're close to your usage limit. resets in 2h"


def _failed(stderr: str) -> AgentResult:
    return AgentResult(success=False, output='', stderr=stderr)


def _observe(gate: UsageGate, stderr: str, *, scope: str | None, name: str = 'a') -> Decision:
    """Lease account *name* alone and observe a failed turn with *stderr* on a slot of *scope*."""
    lease = gate.try_lease(exclude=[n for n in gate.account_names if n != name])
    assert lease is not None and lease.name == name
    return InvokeSlot(gate, lease, scope=scope).observe(_failed(stderr))


def _cap(decision: Decision) -> CapHit:
    """The cap *decision* classified its attempt as."""
    assert isinstance(decision.outcome, CapHit), decision.outcome
    return decision.outcome


# ===========================================================================
# Scoped attribution of an observed cap / near-cap (invariant S5)
# ===========================================================================


class TestScopedHandlerAttribution:
    """A cap or near-cap observed on a slot of scope ``<model>`` writes the
    account's ``scope_caps[m]`` and does NOT touch the account-level phase
    machine or flags."""

    # --- scoped cap: state -------------------------------------------------

    def test_scoped_cap_writes_scope_cap_not_account_phase(self):
        gate = make_gate(['a'])

        decision = _observe(gate, CAP_STDERR, scope=SCOPE)

        assert decision.verdict is AccountVerdict.CAPPED
        assert decision.scope == SCOPE
        acct = snapshot_of(gate, 'a')
        sc = acct.scope_caps[SCOPE]
        assert sc.capped is True
        # resets_at is the classifier's parse of "resets in 3h" (decision 2).
        assert sc.resets_at is not None
        assert sc.resets_at == _cap(decision).resets_at
        assert sc.capped_at is not None
        # Account-level phase machine untouched (invariant S5).
        assert acct.phase == AccountPhase.AVAILABLE
        assert not gate.is_paused
        # No stray scope keys created for other models.
        assert set(acct.scope_caps) == {SCOPE}

    def test_scoped_cap_stores_unknown_resets_at_as_none(self):
        """resets_at reaches the scope cap already parsed (decision 2); an
        unknown (None) is stored verbatim — the None-backoff policy is γ's."""
        gate = make_gate(['a'])

        _observe(gate, CAP_NO_RESET_STDERR, scope=SCOPE)

        acct = snapshot_of(gate, 'a')
        sc = acct.scope_caps[SCOPE]
        assert sc.capped is True
        assert sc.resets_at is None
        assert acct.phase == AccountPhase.AVAILABLE

    # --- scoped cap: cost row ---------------------------------------------

    async def test_scoped_cap_writes_cap_hit_row_with_scope(self):
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)

        decision = _observe(gate, CAP_STDERR, scope=SCOPE)
        await gate.flush_events()

        [row] = store.rows
        assert row.account_name == 'a'
        assert row.event_type == 'cap_hit'  # event NAME unchanged (tactical Q3)
        resets_at = snapshot_of(gate, 'a').scope_caps[SCOPE].resets_at
        assert resets_at is not None
        assert row.details == {
            'reason': _cap(decision).reason,
            'resets_at': resets_at.isoformat(),
            'scope': SCOPE,
        }

    async def test_scoped_cap_row_omits_resets_at_when_unknown(self):
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)

        decision = _observe(gate, CAP_NO_RESET_STDERR, scope=SCOPE)
        await gate.flush_events()

        [row] = store.rows
        assert row.event_type == 'cap_hit'
        assert row.details == {'reason': _cap(decision).reason, 'scope': SCOPE}

    # --- scoped near-cap: state -------------------------------------------

    def test_scoped_near_cap_writes_scope_cap_not_account_flag(self):
        gate = make_gate(['a'])

        decision = _observe(gate, NEAR_CAP_STDERR, scope=SCOPE)

        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        acct = snapshot_of(gate, 'a')
        assert acct.scope_caps[SCOPE].near_cap is True
        # Account-level near_cap flag untouched (invariant S5).
        assert acct.near_cap is False
        assert acct.phase == AccountPhase.AVAILABLE

    # --- scoped near-cap: cost row ----------------------------------------

    async def test_scoped_near_cap_writes_near_cap_row_with_scope(self):
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)

        _observe(gate, NEAR_CAP_STDERR, scope=SCOPE)
        await gate.flush_events()

        [row] = store.rows
        assert row.account_name == 'a'
        assert row.event_type == 'near_cap'  # event NAME unchanged (tactical Q3)
        assert row.details is not None
        assert row.details['scope'] == SCOPE
        assert row.details['reason']


class TestUnscopedHandlerByteEquivalence:
    """``scope=None`` (the general scope) keeps today's account-level paths
    byte-identical: account phase machine + flags + cost-row shape."""

    def test_unscoped_cap_transitions_account_no_scope_caps(self):
        gate = make_gate(['a'])

        decision = _observe(gate, CAP_STDERR, scope=None)

        assert decision.verdict is AccountVerdict.CAPPED
        assert decision.scope is None
        acct = snapshot_of(gate, 'a')
        assert acct.phase == AccountPhase.CAPPED
        assert dict(acct.scope_caps) == {}

    async def test_unscoped_cap_row_has_no_scope_key(self):
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)

        decision = _observe(gate, CAP_STDERR, scope=None)
        await gate.flush_events()

        [row] = store.rows
        assert row.event_type == 'cap_hit'
        resets_at = snapshot_of(gate, 'a').resets_at
        assert resets_at is not None
        assert row.details == {'reason': _cap(decision).reason, 'resets_at': resets_at.isoformat()}

    def test_unscoped_near_cap_sets_account_flag_no_scope_caps(self):
        gate = make_gate(['a'])

        decision = _observe(gate, NEAR_CAP_STDERR, scope=None)

        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        acct = snapshot_of(gate, 'a')
        assert acct.near_cap is True
        assert dict(acct.scope_caps) == {}

    async def test_unscoped_near_cap_row_has_no_scope_key(self):
        store = RecordingCostStore()
        gate = make_gate(['a'], cost_store=store)

        _observe(gate, NEAR_CAP_STDERR, scope=None)
        await gate.flush_events()

        [row] = store.rows
        assert row.event_type == 'near_cap'
        assert row.details is not None
        assert set(row.details) == {'reason'}


# ===========================================================================
# InvokeSlot carries scope; observe rides slot.scope
# ===========================================================================


class TestInvokeSlotScope:
    """The slot carries the invocation scope, and ``observe`` attributes by it."""

    def test_ctor_carries_scope(self):
        gate = make_gate(['a'])
        assert InvokeSlot(gate, None, scope=SCOPE).scope == SCOPE

    def test_ctor_scope_defaults_none(self):
        gate = make_gate(['a'])
        assert InvokeSlot(gate, None).scope is None

    async def test_invoke_slot_cm_derives_the_scope_and_observe_is_scoped(self):
        gate = make_gate(['a'])

        async with gate.invoke_slot(model=SCOPE) as slot:
            assert slot.scope == SCOPE
            decision = slot.observe(_failed(CAP_STDERR))

        assert (decision.verdict, decision.scope) == (AccountVerdict.CAPPED, SCOPE)
        acct = snapshot_of(gate, 'a')
        sc = acct.scope_caps[SCOPE]
        assert sc.capped is True
        assert sc.resets_at == _cap(decision).resets_at
        assert acct.phase == AccountPhase.AVAILABLE

    async def test_invoke_slot_cm_no_scope_observe_caps_account(self):
        gate = make_gate(['a'])

        async with gate.invoke_slot() as slot:
            assert slot.scope is None
            decision = slot.observe(_failed(CAP_STDERR))

        assert (decision.verdict, decision.scope) == (AccountVerdict.CAPPED, None)
        acct = snapshot_of(gate, 'a')
        assert acct.phase == AccountPhase.CAPPED
        assert dict(acct.scope_caps) == {}


# ===========================================================================
# Task 4096 — a scoped cap must still release the PROBE_IN_FLIGHT claim
# ===========================================================================


def _probe_in_flight_slot(gate: UsageGate, *, scope: str | None) -> InvokeSlot:
    """Take the sole account's probe claim and return a slot of *scope* on its lease.

    ``claim_probe`` reaches PROBING through the real cap and clock edges (this
    file's ``make_gate`` sets ``wait_for_reset=False``, so the CAPPED edge
    starts no resume-probe task) and takes the genuine PROBING ->
    PROBE_IN_FLIGHT claim, so the lease generation matches (no spurious
    stale-lease warning).
    """
    lease = claim_probe(gate, 'a')
    assert gate.probe_in_flight_account_names == ('a',)
    assert gate.try_lease() is None  # single-account gate closed by the claim
    return InvokeSlot(gate, lease, scope=scope)


class TestScopedCapHitReleasesProbeSlot:
    """A scoped cap observed while the account is PROBE_IN_FLIGHT must release
    the probe claim, exactly as a near-cap does.

    The scoped cap takes no phase transition (invariant S5), so — unlike the
    unscoped cap, which releases the claim as a side effect of the CAPPED
    transition — only observe's own release can clear PROBE_IN_FLIGHT, and
    the settled slot suppresses ``invoke_slot()``'s ``__aexit__`` safety net.
    The claim is released on every path, and a scoped cap leaves the account
    phase AVAILABLE.
    """

    def test_scoped_cap_hit_releases_probe_and_leaves_account_selectable(self):
        gate = make_gate(['a'])
        slot = _probe_in_flight_slot(gate, scope=SCOPE)

        decision = slot.observe(_failed(CAP_STDERR))

        assert slot.verdict is AccountVerdict.CAPPED
        # S5 attribution preserved — the release must not weaken the scoped cap write.
        acct = snapshot_of(gate, 'a')
        sc = acct.scope_caps[SCOPE]
        assert sc.capped is True
        assert sc.resets_at == _cap(decision).resets_at
        # The probe claim is released.
        assert acct.phase == AccountPhase.AVAILABLE
        assert gate.probe_in_flight_account_names == ()
        # DD-5: not deadlocked — general work selects the account again.
        lease = gate.try_lease()
        assert lease is not None
        assert lease.name == 'a'

    def test_unscoped_cap_hit_still_caps_account(self):
        gate = make_gate(['a'])
        slot = _probe_in_flight_slot(gate, scope=None)

        decision = slot.observe(_failed(CAP_STDERR))

        acct = snapshot_of(gate, 'a')
        assert acct.phase == AccountPhase.CAPPED
        assert acct.resets_at == _cap(decision).resets_at
        assert dict(acct.scope_caps) == {}
        # The gate must STAY closed — observe's release is a no-op here (the
        # idempotency already pinned by test_usage_gate_exhaustive.py's
        # test_noop_after_handle_cap_detected_already_cleared).
        assert gate.is_paused

    def test_scoped_cap_hit_preserves_near_cap_annotation(self):
        gate = make_gate(['a'])
        slot = _probe_in_flight_slot(gate, scope=SCOPE)
        # A near-cap seen on a slot with no lease annotates the first open
        # account (the gate's no-identity fallback) without touching the claim.
        InvokeSlot(gate, None).observe(_failed(NEAR_CAP_STDERR))
        assert snapshot_of(gate, 'a').near_cap is True
        assert gate.probe_in_flight_account_names == ('a',)

        slot.observe(_failed(CAP_NO_RESET_STDERR))

        # Releasing the claim leaves the near-cap annotation in place.
        acct = snapshot_of(gate, 'a')
        assert acct.near_cap is True
        assert acct.phase == AccountPhase.AVAILABLE

    # --- through the real invoke_slot() CM, not a hand-built InvokeSlot ----
    #
    # The release reasons about the interaction between the settled slot and
    # ``invoke_slot()``'s ``__aexit__`` safety net, so one test drives that CM.
    # The discriminating assertion is the phase check INSIDE the block: the
    # safety net has not run yet there, so an AVAILABLE phase can only have
    # come from observe itself. Without it, a regression that stopped
    # settling the slot would re-arm the net, mask the bug, and leave the
    # hand-built-slot tests above still green.

    async def test_scoped_cap_hit_through_real_cm_releases_probe(self):
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.PROBING)

        async with gate.invoke_slot(model=SCOPE) as slot:
            assert gate.probe_in_flight_account_names == ('a',)
            assert gate.try_lease() is None
            claim = slot.lease
            assert claim is not None
            slot.observe(_failed(CAP_STDERR))
            # __aexit__ has NOT run — this release is observe's own.
            assert slot.verdict is AccountVerdict.CAPPED
            assert snapshot_of(gate, 'a').phase == AccountPhase.AVAILABLE
        # One transition across the whole block: the claim was released
        # exactly once and the safety net added no second edge.
        assert gate.lease_is_current(dataclasses.replace(claim, generation=claim.generation + 1))

        assert snapshot_of(gate, 'a').scope_caps[SCOPE].capped is True  # S5 attribution preserved
        assert not gate.is_paused
        lease = gate.try_lease()
        assert lease is not None
        assert lease.name == 'a'


# ===========================================================================
# Step 7 — end-to-end β: invoke_with_cap_retry derives + threads scope
# ===========================================================================


async def _fake_cap_invoke(**kwargs) -> AgentResult:
    """An exact-cap invoke_fn: the CLI's real cap banner on a failed turn.

    Accepts arbitrary kwargs (oauth_token / config_dir / backend / model /
    prompt) so it drops into invoke_with_cap_retry's dispatch. The slot's one
    classification reads it as a CapHit and, for a scoped model, attributes it
    to that account's model-scope.  It used to be a zero-cost empty failure
    that only the heuristic net (deleted in S20 η, D3) turned into a cap.
    """
    return AgentResult(
        success=False, output=REAL_CLI_CAP_HIT_MESSAGES[0], cost_usd=0.1, turns=1,
    )


async def _fake_failure_invoke(**kwargs) -> AgentResult:
    """A plain zero-cost failure with no cap text: no backend's cap."""
    return AgentResult(success=False, output='', stderr='')


class TestCliThreadsScope:
    """``invoke_with_cap_retry`` derives the slot scope from the invoked model
    (claude-backend only) and threads it into the slot's observe (boundary
    B1 write half; B8 non-claude bypass)."""

    async def test_claude_scoped_cap_lands_on_scope_not_account(self):
        gate = make_gate(['a'])

        with pytest.raises(AllAccountsCappedException):
            await invoke_with_cap_retry(
                gate,
                'lbl',
                invoke_fn=_fake_cap_invoke,
                backend='claude',
                max_cap_retries=1,
                model=SCOPE,
                prompt='hi',
            )

        # Write half of B1: scoped cap recorded, account phase machine untouched.
        acct = snapshot_of(gate, 'a')
        assert acct.scope_caps[SCOPE].capped is True
        assert acct.phase == AccountPhase.AVAILABLE

    async def test_non_claude_failure_caps_neither_scope_nor_account(self):
        gate = make_gate(['a'])
        invoke_fn = AsyncMock(side_effect=_fake_failure_invoke)

        got = await invoke_with_cap_retry(
            gate,
            'lbl',
            invoke_fn=invoke_fn,
            backend='codex',
            max_cap_retries=1,
            model=SCOPE,  # same model string, but codex → no scope derived
            prompt='hi',
        )

        # B8: codex never derives a scope and spends no pool account, so its
        # failure is returned as-is after one dispatch: neither the scope nor
        # the Claude account is capped.
        assert got.success is False
        assert invoke_fn.await_count == 1
        assert gate.scope_status() == {}
        assert gate.capped_account_names == ()
        assert gate.active_account_name == 'a'
