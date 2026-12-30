"""A run the watchdog ended on a required MCP connect failure goes straight back to the caller (task 14083).

Such a result is fast, zero-cost and turn-less, so every classifier branch of
``invoke_with_cap_retry`` would misread it: the heuristic cap net would mark
the account capped, and the zero-output wedge guard would drop the session
and retry fresh. The caller (the orchestrator workflow) owns the recovery,
which resumes the same session, so the loop must dispatch it exactly once.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _usage_gate_test_helpers import make_gate, scripted_invoke

from shared.claude_runner import TranscriptWatch
from shared.cli_invoke import invoke_claude_agent, invoke_with_cap_retry
from shared.cli_result import AgentResult
from shared.mcp_connect_status import FailedMcpServer
from shared.testing_cli_runner import RecordingRunner, canned_claude_result, pin_claude_binary

pytestmark = pytest.mark.medium

_SESSION = '74861a60-0000-4000-8000-000000014083'
_FAILED = (FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT'),)


def _mcp_killed() -> AgentResult:
    return AgentResult(
        success=False,
        output='',
        failed_mcp_servers=_FAILED,
        cost_usd=0.0,
        turns=0,
        duration_ms=1500,
        session_id=_SESSION,
    )


async def _run(gate, invoke: scripted_invoke, **kwargs: Any) -> AgentResult:
    with patch('shared.cli_invoke.asyncio.sleep', new_callable=AsyncMock):
        return await invoke_with_cap_retry(
            gate, 'Task 14083 [simple_task]',
            prompt='do the task',
            invoke_fn=invoke,
            max_cap_retries=2,
            cap_wait_sanity_secs=5.0,
            **kwargs,
        )


async def test_a_gated_dispatch_marks_no_account_capped() -> None:
    gate = make_gate(['acct-a', 'acct-b'])
    invoke = scripted_invoke(_mcp_killed())

    result = await _run(gate, invoke)

    assert len(invoke.calls) == 1
    assert result.failed_mcp_servers == _FAILED
    assert result.success is False
    assert gate.capped_account_names == ()


async def test_a_resumed_dispatch_is_not_reset_to_a_fresh_retry() -> None:
    gate = make_gate(['acct-a'])
    invoke = scripted_invoke(_mcp_killed())

    result = await _run(
        gate, invoke, resume_session_id=_SESSION, resume_prompt='reconnect and continue',
    )

    assert len(invoke.calls) == 1
    assert invoke.calls[0]['resume_session_id'] == _SESSION
    assert result.failed_mcp_servers == _FAILED
    assert result.resume_fallbacks == 0


async def test_an_ungated_dispatch_is_made_once() -> None:
    invoke = scripted_invoke(_mcp_killed())

    result = await _run(None, invoke)

    assert len(invoke.calls) == 1
    assert result.failed_mcp_servers == _FAILED
    assert result.resume_fallbacks == 0


async def test_invoke_claude_agent_hands_the_required_servers_to_the_watch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pin_claude_binary(monkeypatch, tmp_path)
    runner = RecordingRunner(canned_claude_result())

    await invoke_claude_agent(
        prompt='p',
        system_prompt='s',
        cwd=tmp_path,
        session_id='s1',
        config_dir=tmp_path,
        required_mcp_servers=frozenset({'plan-tools'}),
        runner=runner,
    )

    [spawn] = runner.calls
    watch = spawn.kw['transcript']
    assert isinstance(watch, TranscriptWatch)
    assert watch.required_mcp_servers == frozenset({'plan-tools'})
