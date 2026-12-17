"""Contract tests for scope-forwarding fidelity in ``shared.testing.make_gate_mock``.

Pins that the ``invoke_slot()`` double forwards the ``scope`` it derives from
``invoke_slot(model=...)`` (against the mock's ``scoped_cap_models``, as the
real gate derives it against its config) into every gate call production
``UsageGate.invoke_slot`` / ``InvokeSlot`` forward it into —
``before_invoke``, ``report()``'s CapHit/NearCap dispatch arms (task 4234),
and ``detect_cap_hit`` (task 4969).

Without this pin, a scope-forwarding regression could silently pass through
the double: every other ``make_gate_mock``-based suite either asserts only
``assert_called_once()`` / ``assert_not_called()`` on the affected gate
methods or, where it compares exact ``call_args``, drives only unscoped
invocations — so none of them checks what ``scope`` a scoped invocation
forwards.

Unscoped invocations must still forward ``scope=None`` explicitly:
production passes the ``scope`` kwarg unconditionally, never omitting it, so
the double must match that shape rather than silently dropping the kwarg
when it happens to be falsy.
"""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.cli_result import AgentResult
from shared.invocation_outcome import (
    AuthFailed,
    CapHit,
    ModelNotFound,
    NearCap,
    auth_failure_reason,
    classify_invocation,
)
from shared.testing import make_gate_mock
from shared.usage_gate import AccountVerdict, SlotAlreadySettled

SCOPE = 'claude-fable-5'


async def test_report_cap_hit_forwards_scope_to_handle_cap_detected():
    gate = make_gate_mock(scoped_cap_models=[SCOPE])
    resets_at = datetime(2026, 7, 8, 12, 0, tzinfo=UTC)

    async with gate.invoke_slot(model=SCOPE) as slot:
        slot.report(CapHit(resets_at=resets_at, reason='cap'))

    assert gate._handle_cap_detected.call_args.kwargs['scope'] == SCOPE


async def test_report_cap_hit_forwards_none_scope_when_unscoped():
    gate = make_gate_mock()

    async with gate.invoke_slot() as slot:
        slot.report(CapHit(resets_at=None, reason='cap'))

    assert gate._handle_cap_detected.call_args.kwargs['scope'] is None


async def test_report_near_cap_forwards_scope_to_handle_near_cap_warning():
    gate = make_gate_mock(scoped_cap_models=[SCOPE])

    async with gate.invoke_slot(model=SCOPE) as slot:
        slot.report(NearCap(reason='close to limit'))

    assert gate._handle_near_cap_warning.call_args.kwargs['scope'] == SCOPE


async def test_invoke_slot_forwards_scope_to_before_invoke():
    gate = make_gate_mock(scoped_cap_models=[SCOPE])

    async with gate.invoke_slot(model=SCOPE) as slot:
        slot.confirm()

    assert gate.before_invoke.call_args.kwargs['scope'] == SCOPE


async def test_detect_cap_hit_forwards_scope_to_gate():
    gate = make_gate_mock(scoped_cap_models=[SCOPE])

    async with gate.invoke_slot(model=SCOPE) as slot:
        slot.detect_cap_hit('err', 'out')

    assert gate.detect_cap_hit.call_args.kwargs['scope'] == SCOPE


async def test_detect_cap_hit_forwards_none_scope_when_unscoped():
    gate = make_gate_mock()

    async with gate.invoke_slot() as slot:
        slot.detect_cap_hit('err', 'out')

    assert gate.detect_cap_hit.call_args.kwargs['scope'] is None


# ── The observe bridge (S20 η, D13) ─────────────────────────────────────────
#
# make_gate_mock's slot carries `observe`. Its verdict comes from the double's
# configured detect_cap_hit/report behaviour, then confirm(cost) runs, so a
# suite that configures caps through gate.detect_cap_hit and asserts today's
# per-arm gate calls keeps both. omicron-3 (task 9898) deletes the bridge with
# detect_cap_hit.

_CAP_OUTPUT = REAL_CLI_CAP_HIT_MESSAGES[0]


def _failed(output: str = _CAP_OUTPUT, cost: float = 0.4, **kw) -> AgentResult:
    return AgentResult(success=False, output=output, stderr='err', cost_usd=cost, **kw)


async def _observe(gate, result: AgentResult, **slot_kw):
    async with gate.invoke_slot(**slot_kw) as slot:
        decision = slot.observe(result)
    return decision, slot


async def test_observe_a_detected_cap_is_capped_with_the_old_cap_arm_calls():
    gate = make_gate_mock(detect_cap_hit=MagicMock(return_value=True))
    result = _failed()

    decision, slot = await _observe(gate, result)

    assert decision.verdict is AccountVerdict.CAPPED
    gate.detect_cap_hit.assert_called_once_with(
        result.stderr, result.output, 'claude', oauth_token=slot.token, scope=slot.scope,
    )
    gate.release_probe_slot.assert_called_with(slot.token)
    gate.on_agent_complete.assert_not_called()
    gate.confirm_account_ok.assert_not_called()
    slot.confirm.assert_called_once_with(result.cost_usd)


async def test_observe_an_undetected_failure_is_not_account_and_confirms():
    gate = make_gate_mock()
    result = _failed(output='something broke')

    decision, slot = await _observe(gate, result)

    assert decision.verdict is AccountVerdict.NOT_ACCOUNT
    gate.confirm_account_ok.assert_called_once_with(slot.token)
    gate.on_agent_complete.assert_called_once_with(result.cost_usd)


async def test_observe_a_success_never_consults_the_cap_detector():
    gate = make_gate_mock(detect_cap_hit=MagicMock(return_value=True))
    result = AgentResult(success=True, output='done', cost_usd=0.6)

    decision, slot = await _observe(gate, result)

    assert decision.verdict is AccountVerdict.SERVED
    gate.detect_cap_hit.assert_not_called()
    gate.confirm_account_ok.assert_called_once_with(slot.token)
    gate.on_agent_complete.assert_called_once_with(0.6)


async def test_observe_an_auth_rejection_reports_it():
    gate = make_gate_mock(detect_cap_hit=MagicMock(return_value=True))
    result = _failed(output='Error: Turn execution failed', api_error_status=401)

    decision, slot = await _observe(gate, result)

    assert decision.verdict is AccountVerdict.AUTH_FAILED
    assert isinstance(decision.outcome, AuthFailed)
    gate._handle_auth_failure.assert_called_once_with(
        auth_failure_reason(decision.outcome), slot.token,
    )
    gate.detect_cap_hit.assert_not_called()


async def test_observe_a_missing_model_is_not_account():
    gate = make_gate_mock(detect_cap_hit=MagicMock(return_value=True))

    decision, _slot = await _observe(gate, _failed(output='model not found', api_error_status=404))

    assert decision.verdict is AccountVerdict.NOT_ACCOUNT
    assert isinstance(decision.outcome, ModelNotFound)
    gate.detect_cap_hit.assert_not_called()


async def test_observe_twice_raises():
    gate = make_gate_mock()
    async with gate.invoke_slot() as slot:
        slot.observe(_failed(output='x'))
        with pytest.raises(SlotAlreadySettled):
            slot.observe(_failed(output='x'))


@pytest.mark.parametrize(
    'slot_kw', [{'leases_account': False}, {'backend': 'codex'}], ids=['endpoint', 'codex'],
)
async def test_an_account_less_double_takes_no_lease(slot_kw):
    gate = make_gate_mock(detect_cap_hit=MagicMock(return_value=True))
    result = _failed()

    decision, slot = await _observe(gate, result, **slot_kw)

    gate.before_invoke.assert_not_awaited()
    gate.check_session_budget.assert_called_once_with()
    assert slot.token is None
    assert decision.verdict is AccountVerdict.NOT_ACCOUNT
    assert decision.account_name == ''
    gate.on_agent_complete.assert_called_once_with(result.cost_usd)
    gate.confirm_account_ok.assert_not_called()
    gate.detect_cap_hit.assert_not_called()


@pytest.mark.parametrize(
    'result',
    [
        AgentResult(success=True, output='done'),
        _failed(),
        _failed(output='model not found', api_error_status=404),
        _failed(output='Error', api_error_status=403),
        _failed(output='plain'),
    ],
    ids=['ok', 'cap', 'model-not-found', 'auth', 'failure'],
)
async def test_observe_outcome_is_the_real_classification(result):
    gate = make_gate_mock()

    decision, _slot = await _observe(gate, result)

    assert decision.outcome == classify_invocation(result, strict_confirm=True)
