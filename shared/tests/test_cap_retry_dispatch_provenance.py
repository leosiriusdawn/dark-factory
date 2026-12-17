"""shared.cli_invoke.invoke_with_cap_retry records, per dispatched attempt, whether it resumed, its session and its system-prompt digest (task 3986)."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _usage_gate_test_helpers import make_mock_cost_store

from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.cli_invoke import invoke_with_cap_retry
from shared.cli_result import AgentResult
from shared.sysprompt_digest import sysprompt_sha
from shared.testing import make_gate_mock
from shared.testing_resume_rejection import measured_resume_rejection
from shared.usage_gate import AccountVerdict

_SLEEP_PATCH = 'shared.cli_invoke.asyncio.sleep'
_SP_SHA = sysprompt_sha('SP')
CAPPED, SERVED = AccountVerdict.CAPPED, AccountVerdict.SERVED


def _succeeded(session_id: str = 'sess-ok') -> AgentResult:
    return AgentResult(
        success=True, output='done', cost_usd=1.0, turns=3, duration_ms=9000,
        session_id=session_id,
    )


def _capped(session_id: str) -> AgentResult:
    return AgentResult(
        success=False, output=REAL_CLI_CAP_HIT_MESSAGES[0], cost_usd=0.5, session_id=session_id,
    )


def _rows(cost_store: AsyncMock) -> list[dict[str, Any]]:
    return [c.kwargs for c in cost_store.save_invocation.await_args_list]


def _plain_verdict(result: AgentResult) -> AccountVerdict:
    """The verdict a result that is neither a cap nor an auth failure gets."""
    return SERVED if result.success else AccountVerdict.NOT_ACCOUNT


async def _run(
    *results: AgentResult,
    verdicts: list[AccountVerdict] | None = None,
    gated: bool = True,
    **kwargs: Any,
) -> tuple[AgentResult, AsyncMock, AsyncMock]:
    if verdicts is None:
        verdicts = [_plain_verdict(r) for r in results]
    gate = make_gate_mock(account_count=2, verdicts=verdicts) if gated else None
    cost_store = make_mock_cost_store()
    invoke_fn = AsyncMock(side_effect=list(results))
    kwargs.setdefault('prompt', 'p')
    with patch(_SLEEP_PATCH, new_callable=AsyncMock):
        result = await invoke_with_cap_retry(
            gate, 'provenance', invoke_fn=invoke_fn, cost_store=cost_store,
            system_prompt='SP', **kwargs,
        )
    return result, cost_store, invoke_fn


async def test_fresh_success_records_a_fresh_attempt_and_its_digest():
    result, cost_store, _ = await _run(_succeeded('sess-fresh'))

    assert result.resumed is False
    assert result.sysprompt_sha == _SP_SHA
    [row] = _rows(cost_store)
    assert (row['resumed'], row['session_id'], row['sysprompt_sha']) == (
        False, 'sess-fresh', _SP_SHA,
    )


_COMPOSED_SP = 'SP\n\ncomposed project instructions'


async def test_backend_stamped_digest_of_the_composed_prompt_outranks_the_callers():
    composed = AgentResult(
        success=True, output='done', session_id='sess-ok',
        sysprompt_sha=sysprompt_sha(_COMPOSED_SP),
    )

    result, cost_store, _ = await _run(composed)

    assert result.sysprompt_sha == sysprompt_sha(_COMPOSED_SP)
    [row] = _rows(cost_store)
    assert row['sysprompt_sha'] == sysprompt_sha(_COMPOSED_SP)


async def test_reported_session_id_reaches_the_store_verbatim():
    _, cost_store, _ = await _run(_succeeded(''))

    [row] = _rows(cost_store)
    assert row['session_id'] == ''


@pytest.mark.parametrize('gated', [True, False], ids=['gated', 'gateless'])
async def test_caller_armed_resume_that_succeeds_is_recorded_resumed(gated: bool):
    result, cost_store, _ = await _run(
        _succeeded('sess-crashed'), gated=gated, resume_session_id='sess-crashed',
    )

    assert result.resumed is True
    [row] = _rows(cost_store)
    assert row['resumed'] is True
    assert row['sysprompt_sha'] == _SP_SHA


async def test_loop_armed_cap_hit_resume_is_recorded_on_its_row_and_the_result():
    result, cost_store, invoke_fn = await _run(
        _capped('sess-capped'), _succeeded('sess-capped'), verdicts=[CAPPED, SERVED],
    )

    assert invoke_fn.call_args_list[1].kwargs['resume_session_id'] == 'sess-capped'
    assert result.resumed is True
    assert result.cap_hit_resume_session_ids == ('sess-capped',)
    first, second = _rows(cost_store)
    assert (first['resumed'], first['session_id']) == (False, 'sess-capped')
    assert second['resumed'] is True


async def test_rearmed_resume_the_builder_declines_is_never_recorded():
    result, cost_store, invoke_fn = await _run(
        _capped('sess-capped'), _succeeded(), verdicts=[CAPPED, SERVED],
        rebuild_prompt=AsyncMock(return_value=None),
    )

    assert invoke_fn.await_count == 1
    assert result.retry_aborted is True
    assert result.resumed is False
    assert result.cap_hit_resume_session_ids == ()
    [row] = _rows(cost_store)
    assert row['resumed'] is False


async def test_rejected_caller_resume_then_fresh_success_records_each_attempt():
    result, cost_store, _ = await _run(
        measured_resume_rejection('sess-crashed'), _succeeded(),
        resume_session_id='sess-crashed',
    )

    assert result.resumed is False
    assert result.cap_hit_resume_session_ids == ()
    assert [r['resumed'] for r in _rows(cost_store)] == [True, False]


async def test_consecutive_cap_hit_resumes_are_recorded_oldest_first():
    result, _, _ = await _run(
        _capped('c1'), _capped('c2'), _succeeded('c2'), verdicts=[CAPPED, CAPPED, SERVED],
    )

    assert result.cap_hit_resume_session_ids == ('c1', 'c2')
