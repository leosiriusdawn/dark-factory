"""Task 4175: a session whose required per-invocation MCP server never
registered is its own failure kind.

The orchestrator stamps ``AgentResult.unregistered_mcp_servers`` after reading
the session transcript; the classifier keys on that structured field, and the
summary names the servers so a blocked task's reason says what was missing.
"""

from __future__ import annotations

import dataclasses

from shared.agent_failure import AgentFailureKind, classify_agent_failure
from shared.cli_result import AgentResult


def _unregistered(**overrides: object) -> AgentResult:
    base = AgentResult(success=False, output='x', unregistered_mcp_servers=frozenset({'plan-tools'}))
    return dataclasses.replace(base, **overrides)


def test_unregistered_server_classifies_as_its_own_kind():
    cls = classify_agent_failure(_unregistered())

    assert cls.kind is AgentFailureKind.MCP_SERVER_UNREGISTERED
    assert 'plan-tools' in cls.summary
    assert "unregistered_mcp_servers=['plan-tools']" in cls.diagnostic_detail


def test_outranks_a_productive_timeout():
    cls = classify_agent_failure(_unregistered(timed_out=True, transcript_turns=5))

    assert cls.kind is AgentFailureKind.MCP_SERVER_UNREGISTERED


def test_outranks_ending_awaiting_background():
    cls = classify_agent_failure(_unregistered(ended_awaiting_background=True))

    assert cls.kind is AgentFailureKind.MCP_SERVER_UNREGISTERED


def test_default_is_empty_and_leaves_other_kinds_and_detail_alone():
    result = AgentResult(success=False, output='', subtype='error_empty_output')
    cls = classify_agent_failure(result)

    assert result.unregistered_mcp_servers == frozenset()
    assert cls.kind is AgentFailureKind.EMPTY_OUTPUT
    assert 'unregistered_mcp_servers' not in cls.diagnostic_detail
