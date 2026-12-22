"""Unit tests for _resolve_identity in server/tools.py."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

from mcp.server.fastmcp import Context
from shared.agent_identity import AgentIdentity, AgentKind

from fused_memory.server.tools import _resolve_identity

# ---------------------------------------------------------------------------
# Helpers — lightweight mock objects (no full MCP server needed)
# ---------------------------------------------------------------------------

def _make_ctx(
    client_name: str | None = 'claude-code',
    session_header: str | None = 'abc-123-session',
    *,
    has_client_params: bool = True,
    has_request: bool = True,
) -> Context[Any, Any, Any]:
    """Build a minimal Context-shaped object."""
    ctx = SimpleNamespace()

    if has_client_params and client_name is not None:
        ctx.session = SimpleNamespace(
            client_params=SimpleNamespace(
                clientInfo=SimpleNamespace(name=client_name)
            )
        )
    elif not has_client_params:
        # Stateless HTTP — no client_params at all
        ctx.session = SimpleNamespace(client_params=None)
    else:
        ctx.session = SimpleNamespace(
            client_params=SimpleNamespace(clientInfo=SimpleNamespace(name=None))
        )

    if has_request and session_header is not None:
        headers = {'mcp-session-id': session_header}
        ctx.request_context = SimpleNamespace(
            request=SimpleNamespace(headers=MagicMock(get=lambda k, d=None: headers.get(k, d)))
        )
    elif not has_request:
        # stdio transport — no request_context
        ctx.request_context = None
    else:
        ctx.request_context = SimpleNamespace(
            request=SimpleNamespace(headers=MagicMock(get=lambda k, d=None: None))
        )

    return cast(Context[Any, Any, Any], ctx)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestResolveIdentity:
    """Test identity resolution logic."""

    def test_both_explicit_returned_unchanged(self):
        """Explicit values override any context."""
        ctx = _make_ctx(client_name='claude-code', session_header='sess-xyz')
        identity, sid = _resolve_identity('my-agent', 'my-session', ctx)
        assert identity.raw == 'my-agent'
        assert sid == 'my-session'

    def test_both_none_derived_from_context(self):
        """When caller passes nothing, derive both from MCP context."""
        ctx = _make_ctx(client_name='claude-code', session_header='abc-123-session')
        identity, sid = _resolve_identity(None, None, ctx)
        assert identity.raw == 'claude-code'
        assert sid == 'abc-123-session'

    def test_mixed_explicit_agent_derived_session(self):
        """Explicit agent_id preserved, session_id derived."""
        ctx = _make_ctx(client_name='claude-code', session_header='sess-456')
        identity, sid = _resolve_identity('orchestrator-7', None, ctx)
        assert identity.raw == 'orchestrator-7'
        assert sid == 'sess-456'

    def test_mixed_derived_agent_explicit_session(self):
        """agent_id derived, explicit session_id preserved."""
        ctx = _make_ctx(client_name='dashboard', session_header='sess-789')
        identity, sid = _resolve_identity(None, 'explicit-sess', ctx)
        assert identity.raw == 'dashboard'
        assert sid == 'explicit-sess'

    def test_context_is_none(self):
        """No context at all — both stay None."""
        identity, sid = _resolve_identity(None, None, None)
        assert identity.raw is None
        assert sid is None

    def test_no_client_params_stateless(self):
        """Stateless HTTP — no client_params → agent_id stays None."""
        ctx = _make_ctx(has_client_params=False, session_header='sess-abc')
        identity, sid = _resolve_identity(None, None, ctx)
        assert identity.raw is None
        assert sid == 'sess-abc'

    def test_no_request_stdio(self):
        """stdio transport — no request → session_id stays None, agent_id still derived."""
        ctx = _make_ctx(client_name='claude-code', has_request=False)
        identity, sid = _resolve_identity(None, None, ctx)
        assert identity.raw == 'claude-code'
        assert sid is None

    def test_explicit_values_with_none_context(self):
        """Explicit values returned even when ctx is None."""
        identity, sid = _resolve_identity('my-agent', 'my-session', None)
        assert identity.raw == 'my-agent'
        assert sid == 'my-session'

    def test_returns_parsed_identity(self):
        """The resolved id arrives parsed, as an AgentIdentity."""
        identity, _ = _resolve_identity('claude-task-9', None, None)
        assert isinstance(identity, AgentIdentity)
        assert identity.kind is AgentKind.TASK_AGENT

    def test_context_derived_alias_spelling_is_recon_stage(self):
        """A clientInfo name in the alias spelling parses to RECON_STAGE (I5)."""
        ctx = _make_ctx(client_name='reconciliation-stage-1', session_header='s')
        identity, _ = _resolve_identity(None, None, ctx)
        assert identity.raw == 'reconciliation-stage-1'
        assert identity.kind is AgentKind.RECON_STAGE
        assert identity.recon_stage == '1'

    def test_explicit_agent_id_beats_recon_stage_context(self):
        """Explicit agent_id still takes precedence over a recon-stage clientInfo."""
        ctx = _make_ctx(client_name='reconciliation-stage-1', session_header='s')
        identity, _ = _resolve_identity('claude-task-9', None, ctx)
        assert identity.raw == 'claude-task-9'
        assert identity.kind is AgentKind.TASK_AGENT
