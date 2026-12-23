"""A real fused-memory task stack over a real git repository with a ``main`` branch.

SqliteTaskBackend + a TaskInterceptor with no event store
(``EventBuffer(db_path=None)``), served by ``create_mcp_server``. The project
root is :func:`_fm_git_repos._init_git_repo`'s repo, so a done write naming a
``--no-ff`` merge on ``main`` passes the real done-provenance gates and the
landed-files writer reads the real merge. ``_real_git_task_stack`` cannot serve
here: its root is an empty ``git init`` with no ``main``.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

from _fastmcp_tool_result import tool_result_dict
from _fm_git_repos import _init_git_repo
from shared.git_async import run_git

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.done_provenance import GitProbeRunner
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.recon_state.event_buffer import EventBuffer
from fused_memory.server.tools import create_mcp_server


@dataclass(frozen=True)
class LandedFilesStack:
    """The stack's repository, its project root, and the backend, interceptor and MCP server serving it."""

    repo: Path
    root: str
    backend: SqliteTaskBackend
    interceptor: TaskInterceptor
    server: Any

    async def seed(self, title: str) -> int:
        """Add a pending task titled *title* through the backend and return its id."""
        added = await self.backend.add_task(
            project_root=self.root, title=title, description=f'seeded fixture task {title}',
        )
        return int(added['id'])

    async def call(self, tool: str, **args: Any) -> dict[str, Any]:
        """Call the MCP tool *tool* for this stack's root and return the dict it answered.

        A ``project_root`` in *args* replaces the stack's own.
        """
        return tool_result_dict(
            await self.server._tool_manager.call_tool(
                tool, {'project_root': self.root, **args},
            ),
        )


@contextlib.asynccontextmanager
async def landed_files_stack(
    tmp_path: Path, *, git_runner: GitProbeRunner = run_git
) -> AsyncIterator[LandedFilesStack]:
    """Yield a ``LandedFilesStack`` over a fresh store in a seeded git repository under *tmp_path*."""
    repo = tmp_path / 'project'
    _init_git_repo(repo)
    root = str(repo.resolve())
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=root))
    await backend.start()
    event_buffer = EventBuffer(db_path=None)
    await event_buffer.initialize()
    interceptor = TaskInterceptor(backend, None, event_buffer, git_runner=git_runner)
    try:
        yield LandedFilesStack(
            repo, root, backend, interceptor,
            create_mcp_server(AsyncMock(), task_interceptor=interceptor),
        )
    finally:
        await interceptor.close()
        await backend.close()
        await event_buffer.close()
