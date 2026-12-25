"""Tests for scripts/cgl_eta_scheduler_gate.py.

Loaded via importlib so the script (not on PYTHONPATH) can be tested
without sys.path pollution -- mirrors the pattern in
test_investigate_cross_graph_duplication.py / test_migrate_cross_graph_leak.py.

`_one` is driven over a real-socket shared.testing_mcp_stub.StubMcpServer in
STATEFUL mode, the escalation server's session contract, with a tools handler
standing in for its halt_scheduler / resume_scheduler tools. The session's
handshake and reply decoding are the shared client's, covered by shared/tests.
No live server or orchestrator harness required.
"""
from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from _fm_helpers import load_script_module
from shared.mcp_session import MCP_PROTOCOL_VERSION
from shared.testing_mcp_stub import StubAnswer, StubMcpServer
from shared.testing_sockets import refused_port

pytestmark = pytest.mark.medium

SCRIPT_PATH = Path(__file__).parent.parent / 'scripts' / 'cgl_eta_scheduler_gate.py'


_mod = load_script_module(SCRIPT_PATH, mod_name='cgl_eta_scheduler_gate')


def _scheduler_tools(name: str, arguments: Mapping[str, Any]) -> Mapping[str, Any]:
    """An escalation server's scheduler tools, answering as a clean apply does."""
    if name == 'halt_scheduler':
        return {'halted': True, 'was_paused': False}
    if name == 'resume_scheduler':
        return {'resumed': True, 'was_paused': True}
    raise AssertionError(f'unexpected tool: {name}')


def _initializes(stub: StubMcpServer) -> list[dict]:
    return [
        r.body for r in stub.requests
        if isinstance(r.body, dict) and r.body.get('method') == 'initialize'
    ]


class TestOneBestEffort:
    """`_one` is the wrapper's best-effort, non-fatal entry point: a halt/
    resume miss (JSON-RPC error, isError, unreachable server) must never
    raise out of `_one` -- it must be swallowed and reported as `False`,
    since a wrapper `trap` calls `resume` unconditionally on any exit path.
    """

    @pytest.mark.asyncio
    async def test_a_clean_resume_returns_true_over_the_shared_handshake(self):
        with StubMcpServer(stateful=True, tools=_scheduler_tools) as stub:
            result = await _mod._one('dark_factory', stub.url, 'resume_scheduler', 'x')
            initializes = _initializes(stub)
            resumes = stub.tool_call_arguments('resume_scheduler')

        assert result is True
        assert len(initializes) == 1
        assert initializes[0]['params']['protocolVersion'] == MCP_PROTOCOL_VERSION
        assert initializes[0]['params']['clientInfo']['name'] == 'cgl-sched-gate'
        assert resumes == ({'reason': 'x'},)

    @pytest.mark.asyncio
    async def test_a_clean_halt_reads_the_halted_key(self):
        """A clean `halt_scheduler` apply reads `halted` (not `resumed`)."""
        with StubMcpServer(stateful=True, tools=_scheduler_tools) as stub:
            result = await _mod._one('dark_factory', stub.url, 'halt_scheduler', 'x')

        assert result is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize('answer', [StubAnswer.IS_ERROR, StubAnswer.JSON_RPC_ERROR])
    async def test_a_tool_failure_answer_returns_false(self, answer):
        with StubMcpServer(stateful=True, answer=answer) as stub:
            result = await _mod._one('dark_factory', stub.url, 'resume_scheduler', 'x')

        assert result is False

    @pytest.mark.asyncio
    async def test_a_refused_port_returns_false(self):
        with refused_port() as port:
            result = await _mod._one(
                'dark_factory', f'http://127.0.0.1:{port}', 'resume_scheduler', 'x',
            )

        assert result is False


class TestEndpointsParsing:
    """`_endpoints()` parses $CGL_SCHED_ENDPOINTS as a comma list of
    "name=url" pairs, falling back to DEFAULT_ENDPOINTS when unset/blank."""

    def test_defaults_when_unset(self, monkeypatch):
        monkeypatch.delenv('CGL_SCHED_ENDPOINTS', raising=False)

        assert _mod._endpoints() == _mod.DEFAULT_ENDPOINTS

    def test_defaults_when_blank(self, monkeypatch):
        monkeypatch.setenv('CGL_SCHED_ENDPOINTS', '   ')

        assert _mod._endpoints() == _mod.DEFAULT_ENDPOINTS

    def test_parses_custom_comma_list(self, monkeypatch):
        monkeypatch.setenv(
            'CGL_SCHED_ENDPOINTS',
            'foo=http://127.0.0.1:9100,bar=http://127.0.0.1:9200',
        )

        assert _mod._endpoints() == {
            'foo': 'http://127.0.0.1:9100',
            'bar': 'http://127.0.0.1:9200',
        }

    def test_skips_blank_entries_and_tolerates_a_malformed_pair(self, monkeypatch):
        """A blank entry (e.g. a stray/trailing comma) is skipped outright;
        a pair with no '=' is kept with an empty url rather than raising --
        `_endpoints()` never crashes the CLI over a malformed env var."""
        monkeypatch.setenv('CGL_SCHED_ENDPOINTS', 'foo=http://127.0.0.1:9100,,bar')

        assert _mod._endpoints() == {
            'foo': 'http://127.0.0.1:9100',
            'bar': '',
        }


class TestMainAsyncBestEffort:
    """`main_async` aggregates every endpoint's `_one` result but its
    contract is best-effort: it ALWAYS returns 0, even when some (or all)
    endpoints fail, so a wrapper `trap` can call `resume` unconditionally on
    any exit path without the cleanup call itself aborting."""

    @pytest.mark.asyncio
    async def test_returns_zero_when_some_endpoints_fail(self, monkeypatch):
        monkeypatch.setattr(
            _mod, '_endpoints',
            lambda: {'reify': 'http://127.0.0.1:8100', 'dark_factory': 'http://127.0.0.1:8102'},
        )

        async def fake_one(name, url, tool, reason):
            return name == 'reify'  # one endpoint ok, one fails

        monkeypatch.setattr(_mod, '_one', fake_one)

        rc = await _mod.main_async('resume', 'x')

        assert rc == 0

    @pytest.mark.asyncio
    async def test_returns_zero_when_all_endpoints_fail(self, monkeypatch):
        monkeypatch.setattr(_mod, '_endpoints', lambda: {'reify': 'http://127.0.0.1:8100'})

        async def fake_one(name, url, tool, reason):
            return False

        monkeypatch.setattr(_mod, '_one', fake_one)

        rc = await _mod.main_async('halt', 'x')

        assert rc == 0


class TestMainAsyncOverServers:
    """`main_async` reaches every endpoint $CGL_SCHED_ENDPOINTS names."""

    @pytest.mark.asyncio
    async def test_halt_calls_halt_scheduler_on_every_endpoint(self, monkeypatch):
        with (
            StubMcpServer(stateful=True, tools=_scheduler_tools) as first,
            StubMcpServer(stateful=True, tools=_scheduler_tools) as second,
        ):
            monkeypatch.setenv('CGL_SCHED_ENDPOINTS', f'a={first.url},b={second.url}')
            rc = await _mod.main_async('halt', 'r')
            halts = (first.tool_call_arguments('halt_scheduler'), second.tool_call_arguments('halt_scheduler'))

        assert rc == 0
        assert halts == (({'reason': 'r'},), ({'reason': 'r'},))
