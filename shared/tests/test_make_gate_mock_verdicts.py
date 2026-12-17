"""Contract tests for ``shared.testing.make_gate_mock(verdicts=...)``.

``verdicts=`` is the explicit way to configure the double's observe verdicts:
one ``AccountVerdict`` per observe on an account-leasing slot, in order.  It
replaces configuring caps through ``detect_cap_hit`` (the η bridge), so a
loop suite states each attempt's verdict where the test reads it, and the
bridge can go with ο3 (task 9898).
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.cli_invoke import RetryClock, invoke_with_cap_retry
from shared.cli_result import AgentResult
from shared.invocation_outcome import classify_invocation
from shared.testing import make_gate_mock
from shared.testing_fake_clock import FakeClock
from shared.usage_gate import AccountVerdict, SlotAlreadySettled

pytestmark = pytest.mark.medium

SCOPE = 'claude-fable-5'


def _ok(cost_usd: float = 0.5) -> AgentResult:
    return AgentResult(success=True, output='done', cost_usd=cost_usd)


def _cap(cost_usd: float = 0.5) -> AgentResult:
    return AgentResult(success=False, output=REAL_CLI_CAP_HIT_MESSAGES[0], cost_usd=cost_usd)


def _auth_failed(cost_usd: float = 0.5) -> AgentResult:
    return AgentResult(success=False, output='invalid token', api_error_status=401, cost_usd=cost_usd)


async def _observe(gate: MagicMock, result: AgentResult, **slot_kwargs):
    async with gate.invoke_slot(**slot_kwargs) as slot:
        return slot.observe(result)


async def test_the_loop_retries_a_capped_verdict_and_returns_the_served_one():
    fake = FakeClock()
    gate = make_gate_mock(verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED])
    ok = _ok()
    invoke_fn = AsyncMock(side_effect=[_cap(), ok])

    got = await invoke_with_cap_retry(
        gate, 'verdicts', invoke_fn=invoke_fn, prompt='hi',
        clock=RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep),
    )

    assert invoke_fn.await_count == 2
    assert fake.sleeps == (5.0,)
    assert got is ok


async def test_observe_returns_the_classified_outcome_the_configured_verdict_and_the_slots_identity():
    gate = make_gate_mock(
        verdicts=[AccountVerdict.CAPPED], scoped_cap_models=[SCOPE], active_account_name='alpha',
    )
    result = _cap()

    decision = await _observe(gate, result, model=SCOPE)

    assert decision.outcome == classify_invocation(result, strict_confirm=True, backend='claude')
    assert decision.verdict is AccountVerdict.CAPPED
    assert decision.account_name == 'alpha'
    assert decision.scope == SCOPE


async def test_every_verdict_adds_its_cost_and_detect_cap_hit_is_never_consulted():
    gate = make_gate_mock(verdicts=[
        AccountVerdict.CAPPED, AccountVerdict.AUTH_FAILED, AccountVerdict.SERVED,
    ])

    await _observe(gate, _cap(cost_usd=0.25))
    await _observe(gate, _auth_failed(cost_usd=0.5))
    await _observe(gate, _ok(cost_usd=0.75))

    assert [c.args for c in gate.on_agent_complete.call_args_list] == [(0.25,), (0.5,), (0.75,)]
    gate.detect_cap_hit.assert_not_called()


async def test_every_leased_observe_releases_the_probe_claim_and_served_confirms_the_account():
    gate = make_gate_mock(
        verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
        before_invoke=AsyncMock(side_effect=['tok-a', 'tok-b']),
    )

    await _observe(gate, _cap())
    await _observe(gate, _ok())
    await _observe(gate, _cap(), backend='codex')

    assert [c.args for c in gate.release_probe_slot.call_args_list] == [('tok-a',), ('tok-b',)]
    assert [c.args for c in gate.confirm_account_ok.call_args_list] == [('tok-b',)]


@pytest.mark.parametrize(
    ('result', 'verdict', 'outcome_name'),
    [
        (_ok(), AccountVerdict.CAPPED, 'OK'),
        (_ok(), AccountVerdict.AUTH_FAILED, 'OK'),
        (_cap(), AccountVerdict.AUTH_FAILED, 'CapHit'),
        (_cap(), AccountVerdict.SERVED, 'CapHit'),
        (_auth_failed(), AccountVerdict.CAPPED, 'AuthFailed'),
        (AgentResult(success=False, output='boom'), AccountVerdict.CAPPED, 'Failure'),
    ],
)
async def test_a_verdict_production_cannot_reach_from_the_outcome_is_refused(
    result, verdict, outcome_name,
):
    gate = make_gate_mock(verdicts=[verdict])

    with pytest.raises(AssertionError, match=rf'{outcome_name}.*{verdict.name}'):
        await _observe(gate, result)


@pytest.mark.parametrize(
    ('result', 'verdict'),
    [
        (_cap(), AccountVerdict.CAPPED),
        (_cap(), AccountVerdict.UNATTRIBUTED_CAP),
        (_auth_failed(), AccountVerdict.AUTH_FAILED),
        (_ok(), AccountVerdict.SERVED),
        (AgentResult(success=False, output='boom'), AccountVerdict.NOT_ACCOUNT),
    ],
)
async def test_every_verdict_production_can_reach_is_accepted(result, verdict):
    gate = make_gate_mock(verdicts=[verdict])

    decision = await _observe(gate, result)

    assert decision.verdict is verdict


async def test_an_account_less_slot_answers_not_account_without_consuming_a_verdict():
    gate = make_gate_mock(verdicts=[AccountVerdict.CAPPED])

    account_less = await _observe(gate, _cap(), backend='codex')
    leased = await _observe(gate, _cap())

    assert account_less.verdict is AccountVerdict.NOT_ACCOUNT
    assert leased.verdict is AccountVerdict.CAPPED


async def test_an_observe_past_the_configured_verdicts_fails_naming_the_count_and_attempt():
    gate = make_gate_mock(verdicts=[AccountVerdict.SERVED, AccountVerdict.SERVED])
    await _observe(gate, _ok())
    await _observe(gate, _ok())

    with pytest.raises(AssertionError, match=r'attempt 3 but only 2 verdicts'):
        await _observe(gate, _ok())


def test_verdicts_and_detect_cap_hit_together_are_refused():
    with pytest.raises(ValueError, match=r'verdicts.*detect_cap_hit|detect_cap_hit.*verdicts'):
        make_gate_mock(verdicts=[AccountVerdict.SERVED], detect_cap_hit=MagicMock())


async def test_a_second_observe_on_one_slot_raises_slot_already_settled():
    gate = make_gate_mock(verdicts=[AccountVerdict.SERVED, AccountVerdict.SERVED])

    async with gate.invoke_slot() as slot:
        slot.observe(_ok())
        with pytest.raises(SlotAlreadySettled):
            slot.observe(_ok())
