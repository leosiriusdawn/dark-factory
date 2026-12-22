"""Start an invocation's per-invocation stdio MCP servers before the agent CLI, and hand each to it over a unix socket.

ZCode registers MCP tools from one snapshot taken a fixed 15 s after launch,
so a server it spawns itself can miss it (plans/zcode-harness-probe-2026-11.md
§"MCP startup window"). This module starts each server first, under the same
sandbox wrap the CLI gets, waits for its reply to a JSON-RPC ping, then serves
one connection on a socket. The CLI's stdio entry becomes the stdlib-only
relay script (:data:`RELAY_SCRIPT`), which pipes its stdio to that socket.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import signal
import sys
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

RELAY_SCRIPT = Path(__file__).resolve().with_name('mcp_socket_relay.py')
#: The JSON-RPC id of the readiness ping; ours alone, sent before the CLI connects.
PRESTART_PING_ID = 'dark-factory-prestart-ping'
#: AF_UNIX sun_path is 108 bytes on Linux, including its terminating NUL.
SUN_PATH_MAX = 108
STOP_GRACE_SECS = 2.0
STDERR_TAIL_BYTES = 2000
_CHUNK = 65536
_LINE_LIMIT = 1 << 24
_WINDOW_DOC = 'plans/zcode-harness-probe-2026-11.md §"MCP startup window"'

#: (argv, env) -> the (argv, env) actually spawned, e.g. a sandbox wrap.
Wrap = Callable[[list[str], Mapping[str, str]], tuple[list[str], dict[str, str]]]

logger = logging.getLogger(__name__)


def per_invocation_mcp_servers() -> frozenset[str]:
    """session_mcp_registration.py::PER_INVOCATION_MCP_SERVERS, read at call time.

    That module loads agents.roles and orchestrator.config, which agents/invoke.py
    keeps off its import path (invoke.py::_estimate_cost defers config on purpose).
    """
    from orchestrator.session_mcp_registration import PER_INVOCATION_MCP_SERVERS
    return PER_INVOCATION_MCP_SERVERS


@dataclass(frozen=True)
class StdioRelay:
    """One stdio MCP server to prestart, and the socket its relay entry connects to."""

    name: str
    command: str
    args: tuple[str, ...]
    env: Mapping[str, str]
    socket_path: Path

    def relay_entry(self) -> dict[str, Any]:
        """The stdio command and args the CLI runs in place of the server."""
        return {
            'command': sys.executable,
            'args': ['-I', str(RELAY_SCRIPT), str(self.socket_path)],
        }


def stdio_relays(mcp_config: Mapping[str, Any] | None, socket_dir: Path) -> tuple[StdioRelay, ...]:
    """One relay per per-invocation server in *mcp_config* that has a stdio command, socketed under *socket_dir*."""
    relays: list[StdioRelay] = []
    per_invocation = per_invocation_mcp_servers()
    for name, server in (mcp_config or {}).get('mcpServers', {}).items():
        if name not in per_invocation or not server.get('command'):
            continue
        if server.get('type') not in (None, 'stdio'):
            continue
        socket_path = socket_dir / f'{len(relays)}.sock'
        if len(os.fsencode(socket_path)) >= SUN_PATH_MAX:
            raise ValueError(
                f'the MCP relay socket {socket_path} is {len(os.fsencode(socket_path))} bytes, '
                f'but an AF_UNIX socket path must be under {SUN_PATH_MAX} bytes',
            )
        relays.append(StdioRelay(
            name=name,
            command=str(server['command']),
            args=tuple(str(arg) for arg in server.get('args') or ()),
            env={str(key): str(value) for key, value in (server.get('env') or {}).items()},
            socket_path=socket_path,
        ))
    return tuple(relays)


class McpServersNotReady(Exception):
    """One or more prestarted servers never answered their readiness ping."""

    def __init__(self, reasons: Mapping[str, str]) -> None:
        self.reasons: dict[str, str] = dict(reasons)
        self.servers: frozenset[str] = frozenset(self.reasons)
        detail = '; '.join(f'{name}: {reason}' for name, reason in sorted(self.reasons.items()))
        super().__init__(
            f'per-invocation MCP server(s) {sorted(self.servers)} never became ready: {detail} '
            f'(see {_WINDOW_DOC})',
        )


@dataclass
class _PrestartedServer:
    relay: StdioRelay
    proc: asyncio.subprocess.Process
    stderr_path: Path
    listener: asyncio.AbstractServer | None = None
    connected: bool = False
    pumps: list[asyncio.Task[None]] = field(default_factory=list)
    writers: list[asyncio.StreamWriter] = field(default_factory=list)

    async def serve(self) -> None:
        self.listener = await asyncio.start_unix_server(
            self._on_connection, path=str(self.relay.socket_path),
        )

    async def _on_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.connected:
            # A reconnect or a second spawn of the entry gets no tools; leave a trace of it.
            logger.warning(
                'MCP relay for %s refused a second connection on %s: one is already active',
                self.relay.name, self.relay.socket_path,
            )
            writer.close()
            return
        self.connected = True
        self.writers.append(writer)
        stdin, stdout = self.proc.stdin, self.proc.stdout
        assert stdin is not None and stdout is not None
        self.pumps = [
            asyncio.ensure_future(_pump(reader, stdin)),
            asyncio.ensure_future(_pump(stdout, writer)),
        ]
        await asyncio.gather(*self.pumps, return_exceptions=True)

    async def close(self) -> None:
        if self.listener is not None:
            self.listener.close()
        for writer in self.writers:
            writer.close()
        for pump in self.pumps:
            pump.cancel()
        await asyncio.gather(*self.pumps, return_exceptions=True)
        if self.listener is not None:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.listener.wait_closed(), STOP_GRACE_SECS)
        await _stop(self.proc)
        self.relay.socket_path.unlink(missing_ok=True)

    def stderr_tail(self) -> str:
        try:
            data = self.stderr_path.read_bytes()
        except OSError:
            return ''
        return data[-STDERR_TAIL_BYTES:].decode(errors='replace').strip()


async def _pump(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Copy *reader* into *writer* until EOF, then close *writer*."""
    try:
        while data := await reader.read(_CHUNK):
            writer.write(data)
            await writer.drain()
    except (ConnectionError, OSError):
        pass
    finally:
        writer.close()


async def _stop(proc: asyncio.subprocess.Process) -> None:
    """Close stdin, give the server a grace, then SIGTERM and SIGKILL its process group."""
    if proc.stdin is not None:
        proc.stdin.close()
    for sig in (None, signal.SIGTERM, signal.SIGKILL):
        if sig is not None:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(proc.pid, sig)
        try:
            await asyncio.wait_for(proc.wait(), STOP_GRACE_SECS)
            return
        except TimeoutError:
            continue
    await proc.wait()


async def _spawn(
    relay: StdioRelay, wrap: Wrap, cwd: Path, env: Mapping[str, str],
) -> _PrestartedServer:
    argv, spawn_env = wrap([relay.command, *relay.args], {**env, **relay.env})
    stderr_path = relay.socket_path.with_suffix('.stderr')
    with stderr_path.open('wb') as stderr_file:
        proc = await asyncio.create_subprocess_exec(
            *argv, cwd=cwd, env=spawn_env, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=stderr_file, start_new_session=True,
            limit=_LINE_LIMIT,
        )
    return _PrestartedServer(relay=relay, proc=proc, stderr_path=stderr_path)


async def _ping_answered(proc: asyncio.subprocess.Process) -> bool:
    """True once the server answers the ping (result or error: either way it is alive); False at EOF."""
    stdin, stdout = proc.stdin, proc.stdout
    assert stdin is not None and stdout is not None
    try:
        stdin.write((json.dumps(
            {'jsonrpc': '2.0', 'id': PRESTART_PING_ID, 'method': 'ping'},
        ) + '\n').encode())
        await stdin.drain()
    except (ConnectionError, OSError):
        return False
    while line := await stdout.readline():
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if (
            isinstance(message, dict) and message.get('id') == PRESTART_PING_ID
            and ('result' in message or 'error' in message)
        ):
            return True
    return False


async def _readiness_failure(server: _PrestartedServer, ready_timeout_secs: float) -> str | None:
    """None once *server* answered its ping within the deadline, else why not."""
    try:
        answered = await asyncio.wait_for(_ping_answered(server.proc), ready_timeout_secs)
    except TimeoutError:
        return f'no reply to a ping within {ready_timeout_secs:g} s'
    if not answered:
        try:
            rc: int | None = await asyncio.wait_for(server.proc.wait(), STOP_GRACE_SECS)
        except TimeoutError:
            rc = None
        return f'closed its stdout before answering a ping (exit rc={rc}); stderr: {server.stderr_tail()}'
    try:
        await server.serve()
    except OSError as exc:
        return f'could not listen on {server.relay.socket_path}: {exc}'
    return None


async def _prestart(
    relay: StdioRelay, wrap: Wrap, cwd: Path, env: Mapping[str, str],
    ready_timeout_secs: float, started: list[_PrestartedServer],
) -> str | None:
    try:
        server = await _spawn(relay, wrap, cwd, env)
    except OSError as exc:
        return f'could not be started: {exc}'
    started.append(server)
    return await _readiness_failure(server, ready_timeout_secs)


@asynccontextmanager
async def prestarted_stdio_servers(
    relays: Iterable[StdioRelay],
    *,
    wrap: Wrap,
    cwd: Path,
    env: Mapping[str, str],
    ready_timeout_secs: float,
) -> AsyncIterator[None]:
    """Every relay's server answering on its socket for the body; all ended and unlinked afterwards.

    Raises:
        McpServersNotReady: a server exited, or did not answer its ping within
            *ready_timeout_secs*. Every server started is stopped first.
    """
    relays = tuple(relays)
    started: list[_PrestartedServer] = []
    try:
        # return_exceptions: every sibling settles (and lands in *started*) before
        # one's exception is raised, so the cleanup below sees every server.
        outcomes = await asyncio.gather(*(
            _prestart(relay, wrap, cwd, env, ready_timeout_secs, started) for relay in relays
        ), return_exceptions=True)
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                raise outcome
        failures = [outcome for outcome in outcomes if not isinstance(outcome, BaseException)]
        reasons = {
            relay.name: failure for relay, failure in zip(relays, failures, strict=True)
            if failure is not None
        }
        if reasons:
            raise McpServersNotReady(reasons)
        yield
    finally:
        await asyncio.shield(asyncio.gather(*(server.close() for server in started)))
