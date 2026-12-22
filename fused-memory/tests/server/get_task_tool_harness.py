"""Drive the real ``get_task`` MCP tool over a stubbed task store, for the tests of its replies."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from fastmcp import Client

from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.server.read_deadline import ReadDeadline
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.write_journal import WriteJournal

#: What the stubbed store's ``get_task`` does when awaited: raise the
#: exception, or answer as the coroutine function does.
StoreGetTask = BaseException | Callable[..., Awaitable[dict[str, Any]]]


async def call_get_task_tool(
    store_get_task: StoreGetTask,
    project_root: str | Path,
    *,
    task_id: str = '7',
    write_journal: WriteJournal | None = None,
    read_deadline: ReadDeadline | None = None,
) -> dict[str, Any]:
    """The ``get_task`` tool's structured reply for *task_id*, read through a fastmcp client.

    The server is :func:`create_mcp_server` over a spec'd ``TaskInterceptor``
    whose ``get_task`` is an ``AsyncMock`` with *store_get_task* as its side
    effect; *write_journal* and *read_deadline* are passed through to it.
    """
    interceptor = MagicMock(spec=TaskInterceptor)
    interceptor.get_task = AsyncMock(side_effect=store_get_task)
    server = create_mcp_server(
        AsyncMock(),
        task_interceptor=interceptor,
        write_journal=write_journal,
        read_deadline=read_deadline,
    )
    async with Client(server) as client:
        answer = await client.call_tool(
            'get_task', {'id': task_id, 'project_root': str(project_root)}, raise_on_error=False,
        )
    assert answer.structured_content is not None
    return answer.structured_content
