"""A live fused-memory MCP server for one project, plus an injectable clock.

Production's ``streamable_http_app`` runs under uvicorn over a real
SqliteTaskBackend + TaskInterceptor, on 127.0.0.1, from a daemon thread that
owns its own event loop.  A client such as a real Scheduler pointed at
:attr:`LiveFusedMemory.url` takes the production HTTP path on every call.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import threading
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, TypeVar
from unittest.mock import AsyncMock

import uvicorn
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import FusedMemoryConfig as FusedMemoryServerConfig
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.ticket_store import TicketStore
from fused_memory.recon_state.event_buffer import EventBuffer
from fused_memory.server.tools import create_mcp_server

_READY_TIMEOUT_S = 60.0
_READY_POLL_S = 0.05

_T = TypeVar('_T')


class FusedMemoryNotReady(RuntimeError):
    """The live server never answered a tool call; the cause is chained when one was seen."""


@dataclass(frozen=True)
class _Stack:
    backend: SqliteTaskBackend
    event_buffer: EventBuffer
    interceptor: TaskInterceptor

    async def close(self) -> None:
        await self.interceptor.close()
        await self.event_buffer.close()
        await self.backend.close()


async def _open_stack(root: Path, state_dir: Path, server_config: FusedMemoryServerConfig) -> _Stack:
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=str(root)))
    await backend.start()
    event_buffer = EventBuffer(db_path=state_dir / 'events.db', buffer_size_threshold=100)
    await event_buffer.initialize()
    ticket_store = TicketStore(state_dir / 'tickets.db')
    await ticket_store.initialize()
    interceptor = TaskInterceptor(
        backend, None, event_buffer, server_config, ticket_store=ticket_store
    )
    return _Stack(backend, event_buffer, interceptor)


def _memory_service_stand_in() -> AsyncMock:
    memory = AsyncMock()
    memory.get_status.return_value = {}
    return memory


def _drain_pending_tasks(loop: asyncio.AbstractEventLoop) -> None:
    pending = asyncio.all_tasks(loop)
    for task in pending:
        task.cancel()
    if pending:
        loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))


class LiveFusedMemory:
    """A fused-memory MCP server for *root*, served from a thread that owns its loop.

    Every store touch goes through :meth:`run`, so aiosqlite only ever sees the
    server loop.
    """

    def __init__(self, root: Path, state_dir: Path) -> None:
        self._root = root
        self._state_dir = state_dir
        self._config = FusedMemoryServerConfig()
        self._config.taskmaster = None
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.bind(('127.0.0.1', 0))
        self.url = f'http://127.0.0.1:{self._listener.getsockname()[1]}'
        self._loop = asyncio.new_event_loop()
        self._stack: _Stack | None = None
        self._server: uvicorn.Server | None = None
        self._stopping = False
        self._serve_error: BaseException | None = None
        self._thread = threading.Thread(target=self._serve, name=f'fused-memory-{self.url}', daemon=True)

    @property
    def backend(self) -> SqliteTaskBackend:
        if self._stack is None:
            raise RuntimeError('the live fused-memory server has not started')
        return self._stack.backend

    def _serve(self) -> None:
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_until_complete(self._main())
        except BaseException as exc:
            self._serve_error = exc
        finally:
            _drain_pending_tasks(self._loop)
            self._loop.close()

    async def _main(self) -> None:
        self._stack = await _open_stack(self._root, self._state_dir, self._config)
        try:
            mcp = create_mcp_server(_memory_service_stand_in(), task_interceptor=self._stack.interceptor)
            mcp.settings.stateless_http = self._config.server.stateless_http
            mcp.settings.json_response = self._config.server.json_response
            self._server = uvicorn.Server(
                uvicorn.Config(
                    mcp.streamable_http_app(),
                    log_level='error',
                    ws='none',
                    timeout_graceful_shutdown=self._config.server.graceful_shutdown_timeout,
                )
            )
            self._server.should_exit = self._stopping
            await self._server.serve(sockets=[self._listener])
        finally:
            await self._stack.close()

    async def run(self, coro: Coroutine[Any, Any, _T]) -> _T:
        """Await *coro* on the server loop."""
        return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(coro, self._loop))

    async def start(self, probe: Callable[[], Awaitable[object]]) -> None:
        """Serve, and return once *probe* completes a real tool call."""
        self._thread.start()
        deadline = asyncio.get_running_loop().time() + _READY_TIMEOUT_S
        last_error: BaseException | None = None
        while self._thread.is_alive() and (remaining := deadline - asyncio.get_running_loop().time()) > 0:
            try:
                async with asyncio.timeout(remaining):
                    await probe()
                return
            except Exception as exc:
                last_error = exc
            await asyncio.sleep(_READY_POLL_S)
        raise FusedMemoryNotReady(
            f'fused-memory on {self.url} answered no tool call '
            f'(server thread alive={self._thread.is_alive()}, raised={self._serve_error!r})'
        ) from last_error

    def _request_exit(self) -> None:
        self._stopping = True
        if self._server is not None:
            self._server.should_exit = True

    def stop(self) -> None:
        """Ask the server loop to exit, wait (bounded) for its thread, and raise whatever ended it."""
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._request_exit)
        self._thread.join(timeout=self._config.server.graceful_shutdown_timeout + 10)
        self._listener.close()
        assert not self._thread.is_alive(), f'fused-memory serving thread for {self.url} did not stop'
        if self._serve_error is not None:
            raise self._serve_error


class FakeClock:
    """One mutable aware-UTC instant, read by the Scheduler and the runner alike."""

    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def set(self, now: datetime) -> None:
        self.now = now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)

    def timestamp(self) -> float:
        return self.now.timestamp()
