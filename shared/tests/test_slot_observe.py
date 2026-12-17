"""B7: the producer side of C2 — ``InvokeSlot.observe`` on a REAL gate.

S20 η (task 9846).  A slot classifies its attempt exactly once
(``classify_invocation``, ``strict_confirm=True``, the slot's backend), applies
at most one account transition through the gate's existing handlers, adds the
attempt's cost to the session tally for EVERY verdict, and returns a frozen
``Decision``.  A second ``observe`` on the same slot raises
``SlotAlreadySettled``.

A slot is account-less when the call spends no pool account
(``invoke_slot(leases_account=False)``, the claude-endpoint route) or its
backend is outside ``ACCOUNT_POOL_BACKENDS``.  It takes no lease, never parks,
and every verdict it returns is ``NOT_ACCOUNT``.

Each test opens ``gate.invoke_slot(...)`` and calls ``slot.observe(result)``
once.  Cost events are awaited through ``UsageGate.flush_events`` before they
are read off the mock cost store.

Account phases are set up with ``gate._transition`` and read off
``gate._accounts``: the gate has no public seam for either yet.  They move
onto the UsageGate public test seam when ι (task 9857) lands.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
from _usage_gate_test_helpers import SCOPE, make_gate, make_mock_cost_store

from shared.account_state import AccountLease, AccountPhase, SessionBudgetExhausted
from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES, REAL_CLI_NEAR_CAP_MESSAGES
from shared.cli_result import AgentResult
from shared.invocation_outcome import (
    OK,
    AuthFailed,
    CapHit,
    Failure,
    ModelNotFound,
    NearCap,
    ServerError,
)
from shared.usage_gate import (
    AccountVerdict,
    Decision,
    InvokeSlot,
    SlotAlreadySettled,
    UsageGate,
)

CAP_TEXT = REAL_CLI_CAP_HIT_MESSAGES[2]
NEAR_CAP_TEXT = REAL_CLI_NEAR_CAP_MESSAGES[0]


# ── builders ────────────────────────────────────────────────────────────────


def _ok(cost: float = 0.75) -> AgentResult:
    return AgentResult(success=True, output='done', cost_usd=cost, turns=3)


def _cap(cost: float = 0.25, output: str = CAP_TEXT) -> AgentResult:
    return AgentResult(success=False, output=output, cost_usd=cost, turns=1)


def _auth(status: int, cost: float = 0.0) -> AgentResult:
    return AgentResult(
        success=False, output='Error: Turn execution failed',
        api_error_status=status, cost_usd=cost, turns=0,
    )


def _near_cap(cost: float = 0.3) -> AgentResult:
    return AgentResult(success=False, output=NEAR_CAP_TEXT, cost_usd=cost, turns=1)


def _server_error(cost: float = 0.1) -> AgentResult:
    return AgentResult(
        success=False, output='API Error: 529 Overloaded',
        api_error_status=529, cost_usd=cost, turns=1,
    )


def _model_not_found(cost: float = 0.0) -> AgentResult:
    return AgentResult(
        success=False, output='model not found', api_error_status=404, cost_usd=cost,
    )


def _plain_failure(cost: float = 0.2) -> AgentResult:
    return AgentResult(success=False, output='something broke', cost_usd=cost, turns=2)


def _acct(gate: UsageGate, name: str):
    return next(a for a in gate._accounts if a.name == name)


def _phases(gate: UsageGate) -> dict[str, AccountPhase]:
    return {a.name: a.phase for a in gate._accounts}


async def _event_types(gate: UsageGate, store) -> list[str]:
    await gate.flush_events()
    return [c.kwargs['event_type'] for c in store.save_account_event.await_args_list]


async def _observe_once(gate: UsageGate, result: AgentResult, **slot_kw) -> tuple[Decision, InvokeSlot]:
    async with gate.invoke_slot(**slot_kw) as slot:
        decision = slot.observe(result)
    return decision, slot


# ── (a) success ─────────────────────────────────────────────────────────────


class TestServed:
    async def test_success_is_served(self) -> None:
        gate = make_gate(['a', 'b'])
        decision, _slot = await _observe_once(gate, _ok())
        assert decision.verdict is AccountVerdict.SERVED
        assert isinstance(decision.outcome, OK)
        assert decision.account_name == 'a'
        assert decision.scope is None

    async def test_success_returns_a_probe_in_flight_account_to_available(self) -> None:
        gate = make_gate(['a'])
        acct = _acct(gate, 'a')
        gate._transition(acct, AccountPhase.CAPPED, resets_at=None, reason='test')
        gate._transition(acct, AccountPhase.PROBING)
        async with gate.invoke_slot() as slot:
            assert acct.phase is AccountPhase.PROBE_IN_FLIGHT
            decision = slot.observe(_ok())
        assert decision.verdict is AccountVerdict.SERVED
        assert acct.phase is AccountPhase.AVAILABLE


# ── (b)/(c) caps ────────────────────────────────────────────────────────────


class TestCapped:
    async def test_unscoped_exact_cap_caps_the_account(self) -> None:
        store = make_mock_cost_store()
        gate = make_gate(['a', 'b'], cost_store=store)
        decision, _slot = await _observe_once(gate, _cap())
        assert decision.verdict is AccountVerdict.CAPPED
        assert isinstance(decision.outcome, CapHit)
        assert decision.account_name == 'a'
        assert _acct(gate, 'a').phase is AccountPhase.CAPPED
        assert _acct(gate, 'b').phase is AccountPhase.AVAILABLE
        assert (await _event_types(gate, store)).count('cap_hit') == 1

    async def test_scoped_cap_caps_only_the_scope(self) -> None:
        gate = make_gate(['a', 'b'], scoped_cap_models=[SCOPE])
        decision, _slot = await _observe_once(gate, _cap(), model=SCOPE)
        assert decision.verdict is AccountVerdict.CAPPED
        assert decision.scope == SCOPE
        acct = _acct(gate, 'a')
        assert acct.phase is AccountPhase.AVAILABLE
        assert acct.scope_caps[SCOPE].capped is True

    async def test_scoped_cap_releases_the_probe_claim(self) -> None:
        gate = make_gate(['a'], scoped_cap_models=[SCOPE])
        acct = _acct(gate, 'a')
        gate._transition(acct, AccountPhase.CAPPED, resets_at=None, reason='test')
        gate._transition(acct, AccountPhase.PROBING)
        async with gate.invoke_slot(model=SCOPE) as slot:
            assert acct.phase is AccountPhase.PROBE_IN_FLIGHT
            decision = slot.observe(_cap())
        assert decision.verdict is AccountVerdict.CAPPED
        assert acct.phase is AccountPhase.AVAILABLE
        assert acct.scope_caps[SCOPE].capped is True


# ── (d) unattributed ────────────────────────────────────────────────────────


class TestUnattributedCap:
    async def test_a_slot_with_no_lease_is_unattributed(self) -> None:
        store = make_mock_cost_store()
        gate = make_gate(['a', 'b'], cost_store=store)
        before = _phases(gate)
        decision = InvokeSlot(gate, None).observe(_cap())
        assert decision.verdict is AccountVerdict.UNATTRIBUTED_CAP
        assert isinstance(decision.outcome, CapHit)
        assert decision.account_name == ''
        assert _phases(gate) == before
        assert 'cap_hit' not in await _event_types(gate, store)

    async def test_a_lease_whose_token_resolves_to_no_account_is_unattributed(self) -> None:
        gate = make_gate(['a', 'b'])
        before = _phases(gate)
        lease = AccountLease(name='gone', token='fake-token-gone', generation=0)
        decision = InvokeSlot(gate, lease).observe(_cap())
        assert decision.verdict is AccountVerdict.UNATTRIBUTED_CAP
        assert _phases(gate) == before


# ── (e) auth ────────────────────────────────────────────────────────────────


# medium: an auth failure starts the gate's background re-probe sleep.
@pytest.mark.medium
class TestAuthFailed:
    @pytest.mark.parametrize('status', [401, 403])
    async def test_auth_rejection_fails_the_account(self, status: int) -> None:
        gate = make_gate(['a', 'b'])
        decision, _slot = await _observe_once(gate, _auth(status))
        assert decision.verdict is AccountVerdict.AUTH_FAILED
        assert isinstance(decision.outcome, AuthFailed)
        assert _acct(gate, 'a').phase is AccountPhase.AUTH_FAILED

    async def test_a_capped_account_stays_capped(self) -> None:
        gate = make_gate(['a', 'b'])
        acct = _acct(gate, 'a')
        lease = gate.try_lease()
        assert lease is not None and lease.name == 'a'
        gate._transition(acct, AccountPhase.CAPPED, resets_at=None, reason='test')
        decision = InvokeSlot(gate, lease).observe(_auth(401))
        assert decision.verdict is AccountVerdict.AUTH_FAILED
        assert acct.phase is AccountPhase.CAPPED


# ── (f)/(g) not the account's verdict ───────────────────────────────────────


class TestNotAccount:
    async def test_near_cap_annotates_and_leaves_the_phase(self) -> None:
        gate = make_gate(['a', 'b'])
        decision, _slot = await _observe_once(gate, _near_cap())
        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        assert isinstance(decision.outcome, NearCap)
        acct = _acct(gate, 'a')
        assert acct.near_cap is True
        assert acct.phase is AccountPhase.AVAILABLE

    @pytest.mark.parametrize(
        ('result', 'variant'),
        [
            (_server_error(), ServerError),
            (_model_not_found(), ModelNotFound),
            (_plain_failure(), Failure),
        ],
        ids=['server-error', 'model-not-found', 'plain-failure'],
    )
    async def test_non_account_outcomes_leave_the_account_untouched(
        self, result: AgentResult, variant: type,
    ) -> None:
        gate = make_gate(['a', 'b'])
        before = _phases(gate)
        decision, _slot = await _observe_once(gate, result)
        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        assert isinstance(decision.outcome, variant)
        assert _phases(gate) == before
        assert _acct(gate, 'a').near_cap is False


# ── (f2) the probe claim is released on every verdict (C2) ──────────────────


def _probe_in_flight(gate: UsageGate, name: str):
    acct = _acct(gate, name)
    gate._transition(acct, AccountPhase.CAPPED, resets_at=None, reason='test')
    gate._transition(acct, AccountPhase.PROBING)
    return acct


class TestProbeClaimReleased:
    """B7 pins the release for SERVED and a scoped CAPPED; these pin the rest.

    Phase setup and reads go through the gate's internals until the ι seam
    (task 9857) gives them a public home.
    """

    @pytest.mark.parametrize(
        'result',
        [_near_cap(), _server_error(), _plain_failure()],
        ids=['near-cap', 'server-error', 'plain-failure'],
    )
    async def test_a_not_account_verdict_hands_the_claim_back(self, result: AgentResult) -> None:
        gate = make_gate(['a'])
        acct = _probe_in_flight(gate, 'a')
        async with gate.invoke_slot() as slot:
            assert acct.phase is AccountPhase.PROBE_IN_FLIGHT
            decision = slot.observe(result)
        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        assert acct.phase is AccountPhase.AVAILABLE

    async def test_an_unattributed_cap_still_releases_the_slots_token(self) -> None:
        gate = make_gate(['a', 'b'])
        lease = AccountLease(name='gone', token='fake-token-gone', generation=0)
        with patch.object(gate, 'release_probe_slot') as release:
            decision = InvokeSlot(gate, lease).observe(_cap())
        assert decision.verdict is AccountVerdict.UNATTRIBUTED_CAP
        release.assert_called_once_with('fake-token-gone')


# ── (f3) the Q4 stale-lease fail-safe ───────────────────────────────────────


class TestStaleLease:
    """observe on a lease whose account generation drifted: log, record, proceed.

    test_cap_retry.py::TestReportStaleLease pins the same through ``report``,
    which ο3 (task 9898) deletes.
    """

    async def test_records_lease_stale_and_still_applies_the_transition(self) -> None:
        store = make_mock_cost_store()
        gate = make_gate(['a', 'b'], cost_store=store)
        async with gate.invoke_slot() as slot:
            _acct(gate, 'a').generation += 1
            decision = slot.observe(_cap())
        assert decision.verdict is AccountVerdict.CAPPED
        assert _acct(gate, 'a').phase is AccountPhase.CAPPED
        assert 'lease_stale' in await _event_types(gate, store)

    async def test_a_current_lease_records_no_lease_stale(self) -> None:
        store = make_mock_cost_store()
        gate = make_gate(['a', 'b'], cost_store=store)
        await _observe_once(gate, _cap())
        assert 'lease_stale' not in await _event_types(gate, store)


# ── (h) cost for every verdict ──────────────────────────────────────────────


_EVERY_RESULT = [
    _ok(0.75), _cap(0.25), _auth(401, 0.05), _near_cap(0.3),
    _server_error(0.1), _model_not_found(0.0), _plain_failure(0.2),
]


# medium: an auth failure starts the gate's background re-probe sleep.
@pytest.mark.medium
class TestCostForEveryVerdict:
    @pytest.mark.parametrize('result', _EVERY_RESULT)
    async def test_cumulative_cost_grows_by_exactly_the_attempt_cost(self, result) -> None:
        gate = make_gate(['a', 'b'])
        gate.on_agent_complete(1.0)
        await _observe_once(gate, result)
        assert gate.cumulative_cost == pytest.approx(1.0 + result.cost_usd)

    async def test_unattributed_cap_cost_is_added(self) -> None:
        gate = make_gate(['a'])
        InvokeSlot(gate, None).observe(_cap(0.4))
        assert gate.cumulative_cost == pytest.approx(0.4)


# ── (i) one verdict per slot ────────────────────────────────────────────────


class TestOneObservePerSlot:
    async def test_second_observe_raises_naming_account_and_first_verdict(self) -> None:
        gate = make_gate(['a', 'b'])
        async with gate.invoke_slot() as slot:
            slot.observe(_cap())
            with pytest.raises(SlotAlreadySettled) as excinfo:
                slot.observe(_ok())
        message = str(excinfo.value)
        assert "'a'" in message
        assert AccountVerdict.CAPPED.value in message
        assert gate.cumulative_cost == pytest.approx(0.25)

    async def test_observe_after_a_pre_eta_settle_names_no_verdict(self) -> None:
        gate = make_gate(['a'])
        async with gate.invoke_slot() as slot:
            slot.confirm(0.1)
            with pytest.raises(SlotAlreadySettled) as excinfo:
                slot.observe(_ok())
        assert slot.verdict is None
        assert excinfo.value.first_verdict is None
        assert 'outside observe' in str(excinfo.value)

    async def test_decision_is_frozen(self) -> None:
        gate = make_gate(['a'])
        decision, _slot = await _observe_once(gate, _ok())
        field = 'verdict'
        with pytest.raises(AttributeError):
            setattr(decision, field, AccountVerdict.CAPPED)


# ── (j) account-less slots ──────────────────────────────────────────────────


_ACCOUNT_LESS = [
    {'backend': 'codex'},
    {'backend': 'zcode'},
    {'leases_account': False},
]


class TestAccountLessSlot:
    @pytest.mark.parametrize('slot_kw', _ACCOUNT_LESS, ids=['codex', 'zcode', 'endpoint'])
    async def test_takes_no_lease(self, slot_kw: dict) -> None:
        gate = make_gate(['a', 'b'])
        with patch.object(gate, 'before_invoke', side_effect=AssertionError('leased')):
            async with gate.invoke_slot(**slot_kw) as slot:
                assert slot.account_name == ''
                assert slot.token is None
                slot.observe(_ok())

    @pytest.mark.parametrize('slot_kw', _ACCOUNT_LESS, ids=['codex', 'zcode', 'endpoint'])
    async def test_never_parks_on_a_frozen_pool(self, slot_kw: dict) -> None:
        gate = make_gate(['a', 'b'])
        for name in ('a', 'b'):
            gate._transition(_acct(gate, name), AccountPhase.CAPPED, resets_at=None, reason='t')
        async with gate.invoke_slot(**slot_kw) as slot:
            decision = slot.observe(_ok())
        assert decision.verdict is AccountVerdict.NOT_ACCOUNT

    @pytest.mark.parametrize(
        ('slot_kw', 'result'),
        [
            ({'backend': 'codex'}, _auth(401)),
            ({'backend': 'codex'}, AgentResult(
                success=False, output='usage limit reached', cost_usd=0.15,
            )),
            ({'backend': 'zcode'}, _plain_failure()),
            ({'leases_account': False}, _auth(401)),
            ({'leases_account': False}, _cap()),
        ],
        ids=['codex-401', 'codex-cap', 'zcode-failure', 'endpoint-401', 'endpoint-cap'],
    )
    async def test_every_verdict_is_not_account(self, slot_kw: dict, result: AgentResult) -> None:
        store = make_mock_cost_store()
        gate = make_gate(['a', 'b'], cost_store=store)
        before = _phases(gate)
        decision, _slot = await _observe_once(gate, result, **slot_kw)
        assert decision.verdict is AccountVerdict.NOT_ACCOUNT
        assert decision.account_name == ''
        assert _phases(gate) == before
        events = await _event_types(gate, store)
        assert 'cap_hit' not in events
        assert 'auth_failed' not in events
        assert gate.cumulative_cost == pytest.approx(result.cost_usd)

    async def test_codex_cap_outcome_is_classified_for_its_backend(self) -> None:
        gate = make_gate(['a'])
        decision, _slot = await _observe_once(
            gate,
            AgentResult(success=False, output='usage limit reached', cost_usd=0.0),
            backend='codex',
        )
        assert isinstance(decision.outcome, CapHit)

    @pytest.mark.parametrize('slot_kw', _ACCOUNT_LESS, ids=['codex', 'zcode', 'endpoint'])
    async def test_over_the_session_budget_raises(self, slot_kw: dict) -> None:
        gate = make_gate(['a'], session_budget_usd=1.0)
        gate.on_agent_complete(2.0)
        with pytest.raises(SessionBudgetExhausted):
            async with gate.invoke_slot(**slot_kw):
                pass


# ── (k) scope derivation ────────────────────────────────────────────────────


class TestScopeDerivation:
    async def test_an_unscoped_model_derives_no_scope(self) -> None:
        gate = make_gate(['a'], scoped_cap_models=[SCOPE])
        async with gate.invoke_slot(model='opus') as slot:
            assert slot.scope is None
            slot.observe(_ok())

    async def test_the_kill_switch_derives_no_scope(self) -> None:
        gate = make_gate(['a'], scoped_cap_models=[])
        async with gate.invoke_slot(model=SCOPE) as slot:
            assert slot.scope is None
            slot.observe(_ok())

    async def test_a_scoped_model_derives_its_scope(self) -> None:
        gate = make_gate(['a'], scoped_cap_models=[SCOPE])
        async with gate.invoke_slot(model=SCOPE) as slot:
            assert slot.scope == SCOPE
            slot.observe(_ok())

    async def test_a_scoped_model_on_another_backend_derives_no_scope(self) -> None:
        gate = make_gate(['a'], scoped_cap_models=[SCOPE])
        async with gate.invoke_slot(model=SCOPE, backend='codex') as slot:
            assert slot.scope is None
            slot.observe(_ok())
