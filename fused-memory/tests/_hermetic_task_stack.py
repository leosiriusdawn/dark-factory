"""A hermetic fused-memory task stack behind the MCP tool surface, for boundary tests.

SqliteTaskBackend + EventBuffer + TicketStore + a real TaskInterceptor, served
by ``create_mcp_server``, so a test drives the MCP tools against persisted rows
through ``HermeticTaskStack.call``. Import it as ``from _hermetic_task_stack
import hermetic_task_stack``.

The store's project root is *tmp_path*, which is not a git worktree, so for the
stack's lifetime ``fused_memory.server.tools.resolve_main_checkout`` hands every
project root back unchanged instead of refusing it.

``config.taskmaster`` is cleared, so the curator's corpus backfill never fires.
By default ``config.curator.enabled`` is False, so ``commit_planning``'s corpus
indexing and ``update_task``'s re-embed are no-ops and ``search_tasks`` answers
``ConfigurationError``; a self-built ``TaskCurator`` would embed through OpenAI
and write ``task_curator_<project_id>`` into the Qdrant at
``config.mem0.qdrant_url``, the live one under the suite's pinned config. That
config is what sets it apart from ``test_task_tools.py::real_task_stack``, a
fixture that passes no config.

A test that needs the corpus passes its own *curator* (say
``_curator_helpers.py::in_memory_corpus_curator``), which turns the curator on
and is what the interceptor uses, so nothing is built that reaches a service.
A test that reads the journal passes a *write_journal*, which the MCP server
journals to. The stack closes both on exit.

The server's memory service is an ``AsyncMock`` unless a test passes its own
*memory_service* (say ``_overtaken_claims_harness.py``'s real one), and
*known_projects* is the server's project registry, empty by default.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

from _fastmcp_tool_result import tool_result_dict

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import FusedMemoryConfig, TaskmasterConfig
from fused_memory.middleware.curator_types import CandidateTask
from fused_memory.middleware.task_curator import TaskCurator
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.ticket_store import TicketStore
from fused_memory.models.scope import resolve_project_id
from fused_memory.recon_state.event_buffer import EventBuffer
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.memory_service import MemoryService
from fused_memory.services.write_journal import WriteJournal


@dataclass(frozen=True)
class HermeticTaskStack:
    """The stack's MCP server and its parts; unpacks as ``(server, interceptor)``.

    *root* is the store's project root, *tmp_path* as text.
    """

    server: Any
    interceptor: TaskInterceptor
    backend: SqliteTaskBackend
    curator: TaskCurator | None
    root: str

    def __iter__(self) -> Iterator[Any]:
        return iter((self.server, self.interceptor))

    async def call(self, tool: str, args: dict[str, Any]) -> dict[str, Any]:
        """Call the MCP tool *tool* with *args* and return the dict it answered."""
        return tool_result_dict(await self.server._tool_manager.call_tool(tool, args))

    async def file_task(self, title: str, *, metadata: dict[str, Any] | None = None) -> str:
        """Add a pending task titled *title* to the store and, with a curator, to its corpus; its id."""
        added = await self.backend.add_task(
            project_root=self.root, title=title,
            metadata=None if metadata is None else json.dumps(metadata),
        )
        task_id = added['id']
        if self.curator is not None:
            await self.curator.record_task(task_id, CandidateTask(title=title), resolve_project_id(self.root))
        return task_id


@contextlib.asynccontextmanager
async def hermetic_task_stack(
    tmp_path: Path,
    *,
    curator: TaskCurator | None = None,
    write_journal: WriteJournal | None = None,
    memory_service: MemoryService | None = None,
    known_projects: dict[str, str] | None = None,
) -> AsyncIterator[HermeticTaskStack]:
    """Yield a ``HermeticTaskStack`` over a fresh store rooted at *tmp_path*.

    The curator is on iff *curator* is given; *write_journal*, initialised, is
    the MCP server's journal. Both are closed with the stack.
    """
    config = FusedMemoryConfig()
    # The backend enforces the transition verdict with the loaded task_status,
    # as server/main.py::_build_task_backend builds it (task 9248).
    backend = SqliteTaskBackend(
        TaskmasterConfig(project_root=str(tmp_path)), task_status=config.task_status,
    )
    await backend.start()
    event_buffer = EventBuffer(db_path=tmp_path / 'stack_eb.db', buffer_size_threshold=100)
    await event_buffer.initialize()
    ticket_store = TicketStore(tmp_path / 'stack_tickets.db')
    await ticket_store.initialize()
    config.taskmaster = None
    config.curator.enabled = curator is not None
    interceptor = TaskInterceptor(
        backend, None, event_buffer, config, ticket_store=ticket_store, curator=curator,
    )
    try:
        with patch('fused_memory.server.tools.resolve_main_checkout', _project_root_unchanged):
            yield HermeticTaskStack(
                create_mcp_server(
                    AsyncMock() if memory_service is None else memory_service,
                    task_interceptor=interceptor,
                    write_journal=write_journal,
                    known_projects=known_projects,
                ),
                interceptor, backend, curator, str(tmp_path),
            )
    finally:
        await interceptor.close()
        if curator is not None:
            await curator.close()
        if write_journal is not None:
            await write_journal.close()
        await event_buffer.close()
        await backend.close()


def _project_root_unchanged(project_root: str | Path) -> str:
    return str(project_root)
