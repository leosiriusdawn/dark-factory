"""orchestrator.agents.mcp_prestart driven with real subprocesses: the stdlib fake stdio server and the real relay script.

The prestart exists because ZCode registers MCP tools from one snapshot taken
15 s after launch (plans/zcode-harness-probe-2026-11.md §"MCP startup
window"); these tests pin the seam that hands ZCode a server already serving.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from _fake_stdio_mcp_server import fake_server_entry

from orchestrator.agents.mcp_prestart import (
    RELAY_SCRIPT,
    McpServersNotReady,
    StdioRelay,
    prestarted_stdio_servers,
    stdio_relays,
)

pytestmark = pytest.mark.medium

SESSION_TIMEOUT_SECS = 30


def _identity(argv: list[str], env: Mapping[str, str]) -> tuple[list[str], dict[str, str]]:
    return list(argv), dict(env)


def _relay(name: str, entry: Mapping[str, Any], socket_dir: Path, index: int = 0) -> StdioRelay:
    return StdioRelay(
        name=name, command=entry['command'], args=tuple(entry.get('args') or ()),
        env=dict(entry.get('env') or {}), socket_path=socket_dir / f'{index}.sock',
    )


@pytest.fixture
def socket_dir(tmp_path) -> Path:
    directory = tmp_path / 's'
    directory.mkdir(mode=0o700)
    return directory


class _RelaySession:
    """One relay subprocess speaking newline-delimited JSON-RPC, as ZCode would to its stdio entry."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        self.proc = proc
        self._next_id = 1

    @classmethod
    async def open(cls, socket_path: Path) -> _RelaySession:
        proc = await asyncio.create_subprocess_exec(
            sys.executable, '-I', str(RELAY_SCRIPT), str(socket_path),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        return cls(proc)

    async def call(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        assert self.proc.stdin is not None and self.proc.stdout is not None
        request_id = self._next_id
        self._next_id += 1
        self.proc.stdin.write((json.dumps(
            {'jsonrpc': '2.0', 'id': request_id, 'method': method, 'params': params or {}},
        ) + '\n').encode())
        await self.proc.stdin.drain()
        while True:
            line = await asyncio.wait_for(self.proc.stdout.readline(), SESSION_TIMEOUT_SECS)
            assert line, 'the relay closed before answering'
            message = json.loads(line)
            if message.get('id') == request_id:
                return message

    async def tools(self) -> list[str]:
        await self.call('initialize', {'protocolVersion': '2025-06-18', 'capabilities': {}})
        listed = await self.call('tools/list')
        return sorted(tool['name'] for tool in listed['result']['tools'])

    async def close(self) -> int:
        assert self.proc.stdin is not None
        self.proc.stdin.close()
        return await asyncio.wait_for(self.proc.wait(), SESSION_TIMEOUT_SECS)


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


async def _gone(pid: int, within_secs: float = 10.0) -> bool:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + within_secs
    while _alive(pid):
        if loop.time() > deadline:
            return False
        await asyncio.sleep(0.05)
    return True


@pytest.mark.asyncio
class TestPrestartedStdioServers:

    async def test_the_server_is_serving_before_the_relay_connects(self, tmp_path, socket_dir):
        ready = tmp_path / 'ready'
        relay = _relay('plan-tools', fake_server_entry('plan-tools', ready, ('mark_step_done',)), socket_dir)
        async with prestarted_stdio_servers(
            [relay], wrap=_identity, cwd=tmp_path, env=dict(os.environ), ready_timeout_secs=30,
        ):
            assert (ready / 'plan-tools').is_file()
            session = await _RelaySession.open(relay.socket_path)
            assert await session.tools() == ['mark_step_done']
            assert await session.close() == 0

    async def test_a_server_that_exits_at_once_is_not_ready_with_its_rc_and_stderr(
        self, tmp_path, socket_dir,
    ):
        relay = StdioRelay(
            name='plan-tools', command=sys.executable,
            args=('-c', 'import sys; sys.stderr.write("boom\\n"); sys.exit(3)'),
            env={}, socket_path=socket_dir / '0.sock',
        )
        with pytest.raises(McpServersNotReady) as excinfo:
            async with prestarted_stdio_servers(
                [relay], wrap=_identity, cwd=tmp_path, env=dict(os.environ),
                ready_timeout_secs=30,
            ):
                pytest.fail('the context was entered without a ready server')
        assert excinfo.value.servers == frozenset({'plan-tools'})
        reason = excinfo.value.reasons['plan-tools']
        assert '3' in reason
        assert 'boom' in reason
        assert 'plan-tools' in str(excinfo.value)
        assert not relay.socket_path.exists()

    @pytest.mark.timing(reason='the readiness deadline is the behaviour under test')
    async def test_a_server_that_never_answers_is_not_ready_naming_the_deadline(
        self, tmp_path, socket_dir,
    ):
        pid_file = tmp_path / 'pid'
        relay = StdioRelay(
            name='plan-tools', command=sys.executable,
            args=('-c', f'import os, sys; open({str(pid_file)!r}, "w").write(str(os.getpid())); sys.stdin.read()'),
            env={}, socket_path=socket_dir / '0.sock',
        )
        with pytest.raises(McpServersNotReady) as excinfo:
            async with prestarted_stdio_servers(
                [relay], wrap=_identity, cwd=tmp_path, env=dict(os.environ),
                ready_timeout_secs=0.5,
            ):
                pytest.fail('the context was entered without a ready server')
        assert '0.5' in excinfo.value.reasons['plan-tools']
        assert await _gone(int(pid_file.read_text()))
        assert not relay.socket_path.exists()

    async def test_every_server_ends_and_its_socket_goes_when_the_context_exits(
        self, tmp_path, socket_dir,
    ):
        ready = tmp_path / 'ready'
        relays = [
            _relay('plan-tools', fake_server_entry('plan-tools', ready), socket_dir, 0),
            _relay('verdict-tools', fake_server_entry('verdict-tools', ready), socket_dir, 1),
        ]
        async with prestarted_stdio_servers(
            relays, wrap=_identity, cwd=tmp_path, env=dict(os.environ), ready_timeout_secs=30,
        ):
            pids = [int((ready / relay.name).read_text()) for relay in relays]
            assert all(relay.socket_path.exists() for relay in relays)
        for pid in pids:
            assert await _gone(pid)
        assert not any(relay.socket_path.exists() for relay in relays)

    async def test_a_second_connection_is_closed_without_reaching_the_server(
        self, tmp_path, socket_dir,
    ):
        ready = tmp_path / 'ready'
        relay = _relay('plan-tools', fake_server_entry('plan-tools', ready, ('mark_step_done',)), socket_dir)
        async with prestarted_stdio_servers(
            [relay], wrap=_identity, cwd=tmp_path, env=dict(os.environ), ready_timeout_secs=30,
        ):
            session = await _RelaySession.open(relay.socket_path)
            await session.call('initialize', {'protocolVersion': '2025-06-18', 'capabilities': {}})
            reader, writer = await asyncio.open_unix_connection(str(relay.socket_path))
            writer.write(b'{"jsonrpc": "2.0", "id": 99, "method": "ping"}\n')
            await writer.drain()
            assert await asyncio.wait_for(reader.read(), SESSION_TIMEOUT_SECS) == b''
            writer.close()
            listed = await session.call('tools/list')
            assert [tool['name'] for tool in listed['result']['tools']] == ['mark_step_done']
            assert await session.close() == 0

    async def test_wrap_sees_every_server_argv_and_its_overlaid_env(self, tmp_path, socket_dir):
        ready = tmp_path / 'ready'
        entry = {**fake_server_entry('plan-tools', ready), 'env': {'ENTRY_VAR': 'from-entry'}}
        relay = _relay('plan-tools', entry, socket_dir)
        seen: list[tuple[list[str], dict[str, str]]] = []

        def recording_wrap(argv: list[str], env: Mapping[str, str]) -> tuple[list[str], dict[str, str]]:
            seen.append((list(argv), dict(env)))
            return list(argv), dict(env)

        base_env = {**os.environ, 'BASE_VAR': 'from-base'}
        async with prestarted_stdio_servers(
            [relay], wrap=recording_wrap, cwd=tmp_path, env=base_env, ready_timeout_secs=30,
        ):
            pass
        [(argv, env)] = seen
        assert argv == [entry['command'], *entry['args']]
        assert env['ENTRY_VAR'] == 'from-entry'
        assert env['BASE_VAR'] == 'from-base'


class TestStdioRelays:

    def test_only_the_per_invocation_stdio_servers_are_relayed(self, tmp_path):
        ready = tmp_path / 'ready'
        config = {'mcpServers': {
            'fused-memory': {'type': 'http', 'url': 'http://localhost:8002/mcp'},
            'plan-tools': fake_server_entry('plan-tools', ready),
            'other-stdio': fake_server_entry('other-stdio', ready),
            'verdict-tools': {**fake_server_entry('verdict-tools', ready), 'env': {'K': 'v'}},
        }}
        relays = stdio_relays(config, tmp_path)
        assert [relay.name for relay in relays] == ['plan-tools', 'verdict-tools']
        assert [relay.socket_path for relay in relays] == [tmp_path / '0.sock', tmp_path / '1.sock']
        plan, verdict = relays
        assert plan.command == sys.executable
        assert plan.args == tuple(config['mcpServers']['plan-tools']['args'])
        assert dict(verdict.env) == {'K': 'v'}

    def test_a_url_per_invocation_server_is_not_relayed(self, tmp_path):
        config = {'mcpServers': {'verdict-tools': {'type': 'http', 'url': 'http://x/mcp'}}}
        assert stdio_relays(config, tmp_path) == ()

    def test_no_config_relays_nothing(self, tmp_path):
        assert stdio_relays(None, tmp_path) == ()

    def test_the_relay_entry_runs_the_relay_script_on_the_socket(self, tmp_path):
        relay = _relay('plan-tools', fake_server_entry('plan-tools', tmp_path), tmp_path)
        assert relay.relay_entry() == {
            'command': sys.executable,
            'args': ['-I', str(RELAY_SCRIPT), str(tmp_path / '0.sock')],
        }

    def test_a_socket_path_over_the_sun_path_limit_is_refused(self, tmp_path):
        deep = tmp_path / ('d' * 120)
        config = {'mcpServers': {'plan-tools': fake_server_entry('plan-tools', tmp_path)}}
        with pytest.raises(ValueError, match=str(deep)):
            stdio_relays(config, deep)
