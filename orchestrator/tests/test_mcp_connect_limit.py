"""Tests of orchestrator.mcp_connect_limit: the Claude CLI's MCP connect limit.

TestApplyMcpStartupEnv — apply_mcp_startup_env() injects the default
MCP_TIMEOUT, copy-safe, and lets an explicit caller value win.

TestInvokeInjectsMcpStartupTimeout — _invoke_claude_with_sandbox injects
MCP_TIMEOUT into env_overrides before delegating.

TestDefaultMcpConnectLimit — the code default.

TestParseMcpConnectLimitMs — parse_mcp_connect_limit_ms() accepts a positive
integer string and refuses anything else, naming its source and the value.

TestRequireMcpConnectLimitsBelowStartupGrace — the invariant that every
role's limit plus the margin stays within the startup grace.
"""

from __future__ import annotations

import unittest.mock as um
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from shared.claude_argv import INVOCATION_COST_FLOOR_USD

import orchestrator.agents.invoke as inv_mod
from orchestrator.mcp_connect_limit import (
    DEFAULT_MCP_CONNECT_LIMIT_MS,
    MCP_CONNECT_LIMIT_GRACE_MARGIN_SECS,
    apply_mcp_startup_env,
    parse_mcp_connect_limit_ms,
    require_mcp_connect_limits_below_startup_grace,
)

_INVARIANT = 'mcp-connect-limit-below-startup-grace'


class TestApplyMcpStartupEnv:
    """apply_mcp_startup_env injects MCP_TIMEOUT, is copy-safe, and lets
    explicit caller values win."""

    def test_none_input_returns_dict_with_mcp_timeout(self):
        result = apply_mcp_startup_env(None)
        assert isinstance(result, dict)
        assert 'MCP_TIMEOUT' in result
        assert result['MCP_TIMEOUT'] == str(DEFAULT_MCP_CONNECT_LIMIT_MS)

    def test_existing_keys_are_preserved(self):
        result = apply_mcp_startup_env({'FOO': 'bar'})
        assert result['FOO'] == 'bar'
        assert 'MCP_TIMEOUT' in result

    def test_input_dict_is_not_mutated(self):
        original = {'FOO': 'bar'}
        result = apply_mcp_startup_env(original)
        assert result is not original
        assert 'MCP_TIMEOUT' not in original

    def test_explicit_mcp_timeout_wins(self):
        result = apply_mcp_startup_env({'MCP_TIMEOUT': '5'})
        assert result['MCP_TIMEOUT'] == '5'


async def _delegate_env(tmp_path: Path, env_overrides: dict[str, str] | None) -> dict:
    """Run _invoke_claude_with_sandbox on its non-sandbox path and return
    the env_overrides its patched delegate received."""
    mock_agent = AsyncMock(return_value=MagicMock())
    with um.patch('orchestrator.agents.invoke.invoke_claude_agent', mock_agent):
        await inv_mod._invoke_claude_with_sandbox(
            prompt='hello',
            system_prompt='be helpful',
            cwd=tmp_path,
            model='claude-opus-4-5',
            max_turns=1,
            max_budget_usd=INVOCATION_COST_FLOOR_USD,
            allowed_tools=None,
            disallowed_tools=None,
            mcp_config=None,
            output_schema=None,
            permission_mode='bypassPermissions',
            sandbox_modules=None,
            effort=None,
            env_overrides=env_overrides,
            runner=AsyncMock(),
        )
    mock_agent.assert_awaited_once()
    _, kwargs = mock_agent.call_args
    return kwargs.get('env_overrides', {}) or {}


class TestInvokeInjectsMcpStartupTimeout:
    """_invoke_claude_with_sandbox transforms env_overrides before delegating.

    Every case uses sandbox_modules=None, which exercises the non-sandbox
    delegate path (invoke_claude_agent).  The injection site is at the top of
    the function — before the branch — so it covers both paths by construction,
    but only the delegate path is directly observed here.
    """

    @pytest.mark.asyncio
    async def test_none_env_overrides_gets_mcp_timeout(self, tmp_path):
        env = await _delegate_env(tmp_path, None)
        assert env.get('MCP_TIMEOUT') == str(DEFAULT_MCP_CONNECT_LIMIT_MS), env

    @pytest.mark.asyncio
    async def test_existing_env_overrides_preserved_and_mcp_timeout_added(self, tmp_path):
        env = await _delegate_env(tmp_path, {'FOO': 'bar'})
        assert env.get('FOO') == 'bar', env
        assert env.get('MCP_TIMEOUT') == str(DEFAULT_MCP_CONNECT_LIMIT_MS), env

    @pytest.mark.asyncio
    async def test_explicit_mcp_timeout_reaches_delegate(self, tmp_path):
        env = await _delegate_env(tmp_path, {'MCP_TIMEOUT': '5000'})
        assert env.get('MCP_TIMEOUT') == '5000', env


class TestDefaultMcpConnectLimit:

    def test_default_is_sixty_seconds(self):
        assert DEFAULT_MCP_CONNECT_LIMIT_MS == 60_000

    def test_injected_default_is_its_string(self):
        assert apply_mcp_startup_env(None)['MCP_TIMEOUT'] == '60000'


class TestParseMcpConnectLimitMs:

    def test_none_is_the_default(self):
        assert parse_mcp_connect_limit_ms(None, source='x') == DEFAULT_MCP_CONNECT_LIMIT_MS

    def test_positive_integer_string(self):
        assert parse_mcp_connect_limit_ms('90000', source='x') == 90000

    @pytest.mark.parametrize('raw', ['abc', '', '0', '-5', '1.5'])
    def test_malformed_value_is_refused_naming_source_and_value(self, raw):
        source = "role_env_overrides['judge']"
        with pytest.raises(ValueError) as excinfo:
            parse_mcp_connect_limit_ms(raw, source=source)
        message = str(excinfo.value)
        assert source in message
        assert repr(raw) in message


class TestRequireMcpConnectLimitsBelowStartupGrace:

    def test_default_limit_at_default_grace_passes(self):
        require_mcp_connect_limits_below_startup_grace(
            {'architect': 60_000}, startup_grace_secs=120.0,
        )

    def test_long_limit_at_long_grace_passes(self):
        require_mcp_connect_limits_below_startup_grace(
            {'architect': 90_000}, startup_grace_secs=450.0,
        )

    def test_boundary_passes_and_one_ms_past_it_raises(self):
        grace = 120.0
        limit = int((grace - MCP_CONNECT_LIMIT_GRACE_MARGIN_SECS) * 1000)
        require_mcp_connect_limits_below_startup_grace(
            {'architect': limit}, startup_grace_secs=grace,
        )
        with pytest.raises(ValueError):
            require_mcp_connect_limits_below_startup_grace(
                {'architect': limit + 1}, startup_grace_secs=grace,
            )

    def test_violation_message_names_role_values_margin_and_invariant(self):
        with pytest.raises(ValueError) as excinfo:
            require_mcp_connect_limits_below_startup_grace(
                {'architect': 100_000}, startup_grace_secs=120.0,
            )
        message = str(excinfo.value)
        assert 'architect' in message
        assert '100000' in message
        assert '120' in message
        assert f'{MCP_CONNECT_LIMIT_GRACE_MARGIN_SECS:g}' in message
        assert _INVARIANT in message

    def test_one_error_names_every_violator_and_no_passing_role(self):
        with pytest.raises(ValueError) as excinfo:
            require_mcp_connect_limits_below_startup_grace(
                {'architect': 100_000, 'debugger': 95_000, 'merger': 60_000},
                startup_grace_secs=120.0,
            )
        message = str(excinfo.value)
        for fragment in (
            'architect: MCP_TIMEOUT=100000 ms',
            'debugger: MCP_TIMEOUT=95000 ms',
        ):
            assert fragment in message, (fragment, message)
        fragment = 'merger: MCP_TIMEOUT'
        assert fragment not in message, (fragment, message)
