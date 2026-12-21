"""call_tool_with_retry: the per-call timeout each attempt reaches the shared session with.

Driven over a real-socket StubMcpServer whose tools handler blocks until the
test releases it, so a timeout is observed as the call failing, never by
patching the client. The session's own default and per-call override are
shared/tests/test_mcp_tool_session.py's subject.
"""

import asyncio
import threading
from collections.abc import Mapping
from typing import Any

import migrate_metadata_modules_to_files as migrate_mod
import pytest
from migrate_metadata_modules_to_files import call_tool_with_retry
from shared.mcp_session import McpCallError, McpFailureKind, McpToolSession, is_timeout_failure
from shared.testing_mcp_stub import StubMcpServer

pytestmark = [
    pytest.mark.medium,
    pytest.mark.timing(reason='a per-call timeout that expires on every attempt is the behaviour under test'),
]

_RESOLVE_TICKET_ARGUMENTS = {'ticket': 'tkt_test', 'project_root': '/p'}
# The handler's own cap: had the per-call timeout been lost, the call waits
# this long and then answers, which the test reports as a failure.
_HANDLER_WAIT_CAP_SECONDS = 5.0


def _blocking_tools(release: threading.Event):
    def tools(name: str, arguments: Mapping[str, Any]) -> Mapping[str, Any]:
        release.wait(_HANDLER_WAIT_CAP_SECONDS)
        return {'success': True}

    return tools


def _retry_against_a_blocked_server(*, session_timeout: float, call_timeout: float | None) -> McpCallError:
    """Run call_tool_with_retry against a handler that never answers in time; return what it raised."""

    async def run(url: str) -> dict:
        async with McpToolSession(url, client_name='migrate-metadata', timeout=session_timeout) as session:
            return await call_tool_with_retry(session, 'resolve_ticket', _RESOLVE_TICKET_ARGUMENTS, timeout=call_timeout)

    release = threading.Event()
    try:
        with StubMcpServer(stateful=False, tools=_blocking_tools(release)) as server:
            with pytest.raises(McpCallError) as excinfo:
                asyncio.run(run(server.url))
            release.set()
    finally:
        release.set()
    return excinfo.value


def test_a_retried_call_keeps_its_per_call_timeout_on_every_attempt(monkeypatch, capsys):
    monkeypatch.setattr(migrate_mod, 'CALL_RETRY_BACKOFF_S', 0)

    raised = _retry_against_a_blocked_server(session_timeout=30, call_timeout=0.1)

    assert raised.kind is McpFailureKind.TRANSPORT
    assert is_timeout_failure(raised)
    retries = [line for line in capsys.readouterr().err.splitlines() if '[retry] resolve_ticket attempt' in line]
    assert len(retries) == migrate_mod.CALL_RETRY_ATTEMPTS - 1


def test_an_explicit_none_timeout_keeps_the_session_default(monkeypatch, capsys):
    monkeypatch.setattr(migrate_mod, 'CALL_RETRY_BACKOFF_S', 0)

    raised = _retry_against_a_blocked_server(session_timeout=0.1, call_timeout=None)

    assert raised.kind is McpFailureKind.TRANSPORT
    assert is_timeout_failure(raised)
    retries = [line for line in capsys.readouterr().err.splitlines() if '[retry] resolve_ticket attempt' in line]
    assert len(retries) == migrate_mod.CALL_RETRY_ATTEMPTS - 1
