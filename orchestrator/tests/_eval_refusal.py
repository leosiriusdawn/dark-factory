"""AgentResult doubles of a cell's never-answered invocations, and a parseable answer beside it."""

from __future__ import annotations

import json

from shared.cli_result import AgentResult, SubprocessResult, parse_claude_output

REFUSAL_COST_USD = 0.31
REFUSAL_TEXT = "You've hit your session limit · resets 8pm"

# Measured 2026-12-20 on gate 14609: the codex child's whole stderr when it died at init.
CODEX_INIT_STDERR = 'Error: failed to initialize in-process app-server client: Permission denied'
# Carries no NON_CAP_CLI_ERROR_MARKERS text: the launch-failure tier keys on shape, not marker text.
CLAUDE_INIT_STDERR = "TypeError: Cannot read properties of undefined (reading 'mcpServers')"


def refused_agent_result(cost_usd: float = REFUSAL_COST_USD) -> AgentResult:
    return AgentResult(
        success=False,
        subtype='error',
        api_error_status=429,
        output=REFUSAL_TEXT,
        cost_usd=cost_usd,
        duration_ms=1200,
        turns=0,
    )


def answered(payload: dict, cost_usd: float = 0.0) -> AgentResult:
    return AgentResult(
        success=True,
        structured_output=payload,
        output=json.dumps(payload),
        cost_usd=cost_usd,
        duration_ms=1000,
        turns=1,
    )


def codex_launch_failure() -> AgentResult:
    """A codex child that died before any model turn: rc 1, empty stdout.

    A literal mirror of the empty-stdout arm of
    ``orchestrator/src/orchestrator/agents/invoke.py::_parse_codex_output``
    (that parser is private): no returncode, duration, usage or turns survive it.
    """
    return AgentResult(
        success=False,
        output='Agent produced no output',
        subtype='error_empty_output',
        stderr=CODEX_INIT_STDERR,
        timed_out=False,
    )


def claude_launch_failure() -> AgentResult:
    """A claude child that died before any model turn, through the real parser."""
    return parse_claude_output(SubprocessResult(
        stdout='', stderr=CLAUDE_INIT_STDERR, returncode=1, duration_ms=850,
        timed_out=False, transcript_turns=None,
    ))
