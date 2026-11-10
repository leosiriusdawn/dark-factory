"""Boundary rows for cancel-with-children at the status choke point (task 8143).

The rows are plans/cancel-with-children-prd.md §6. Each one drives the public MCP tools and
the public interceptor and reconciler seams against a real SQLite store, a real write journal
and a real event buffer; fault and delay injection is a SqliteTaskBackend subclass built
through its public constructor, and nothing private is patched.
"""

from __future__ import annotations

import json
import subprocess
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest_asyncio

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import FusedMemoryConfig, TaskmasterConfig
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.models.reconciliation import ReconciliationEvent
from fused_memory.models.scope import resolve_project_id
from fused_memory.reconciliation.backlog_policy import BacklogPolicy
from fused_memory.reconciliation.event_buffer import EventBuffer
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.write_journal import WriteJournal

_EVENT_PEEK_LIMIT = 1000

BackendFactory = Callable[[TaskmasterConfig], SqliteTaskBackend]


def _git(root: Path, *args: str) -> str:
    done = subprocess.run(
        ['git', '-C', str(root), *args], check=True, capture_output=True, text=True,
    )
    return done.stdout.strip()


def git_main_checkout(root: Path) -> str:
    """A real main checkout, so the tool layer's project_root resolution runs unpatched."""
    root.mkdir()
    _git(root, 'init', '-q', '-b', 'main')
    _git(root, 'config', 'user.email', 'cancel-children@test')
    _git(root, 'config', 'user.name', 'cancel-children')
    (root / 'README').write_text('cancel-children fixture\n')
    _git(root, 'add', 'README')
    _git(root, 'commit', '-q', '-m', 'seed')
    return str(root.resolve())


@dataclass
class Project:
    """One project's checkout, seen through the stack's shared store."""

    root: str
    backend: SqliteTaskBackend

    @property
    def project_id(self) -> str:
        return resolve_project_id(self.root)

    def ref(self, task_id: str | int) -> str:
        return f'{self.project_id}:{task_id}'

    async def seed(
        self,
        status: str,
        title: str,
        metadata: dict[str, Any] | None = None,
        dependencies: list[str] | None = None,
    ) -> str:
        created = await self.backend.add_task(
            project_root=self.root,
            title=title,
            status=status,
            metadata=None if metadata is None else json.dumps(metadata),
        )
        task_id = str(created['id'])
        for depends_on in dependencies or ():
            await self.backend.add_dependency(task_id, depends_on, self.root)
        return task_id


@dataclass
class Stack:
    project: Project
    interceptor: TaskInterceptor
    journal: WriteJournal
    event_buffer: EventBuffer
    config: FusedMemoryConfig
    server: Any
    others: list[Project] = field(default_factory=list)

    @property
    def root(self) -> str:
        return self.project.root

    @property
    def backend(self) -> SqliteTaskBackend:
        return self.project.backend

    @property
    def project_id(self) -> str:
        return self.project.project_id

    def ref(self, task_id: str | int) -> str:
        return self.project.ref(task_id)

    async def call(self, tool: str, **args: Any) -> Any:
        return await self.server._tool_manager.call_tool(
            tool, {'project_root': self.root, **args},
        )

    async def seed(
        self,
        status: str,
        title: str,
        metadata: dict[str, Any] | None = None,
        dependencies: list[str] | None = None,
    ) -> str:
        return await self.project.seed(status, title, metadata, dependencies)

    async def read(self, task_id: str | int, project_root: str | None = None) -> dict:
        return await self.interceptor.get_task(str(task_id), project_root or self.root)

    async def journal_rows(self, operation: str) -> list[dict]:
        return [
            row for row in await self.journal.get_stored_ops_since('1970-01-01', limit=10_000)
            if row['operation'] == operation
        ]

    async def events(self, event_type: str) -> list[ReconciliationEvent]:
        buffered = await self.event_buffer.peek_buffered(self.project_id, _EVENT_PEEK_LIMIT)
        return [event for event in buffered if event.type == event_type]


StackBuilder = Callable[..., Awaitable[Stack]]


@pytest_asyncio.fixture
async def build_stack(tmp_path: Path) -> AsyncIterator[StackBuilder]:
    """Build a Stack; every one built is closed at teardown.

    ``enforce`` sets ``cancel_children.enforce`` on the stack's config; ``backend_factory``
    lets a test inject a SqliteTaskBackend subclass; ``other_projects`` adds that many more
    git checkouts served by the same store, and ``register_roots`` names every project's root
    in a BacklogPolicy through register_known_project_roots.
    """
    built: list[tuple[TaskInterceptor, WriteJournal, EventBuffer, SqliteTaskBackend]] = []

    async def build(
        *,
        enforce: bool = True,
        backend_factory: BackendFactory = SqliteTaskBackend,
        other_projects: int = 0,
        register_roots: bool = False,
    ) -> Stack:
        index = len(built)
        base = tmp_path / f'stack{index}'
        base.mkdir()
        root = git_main_checkout(base / 'proja')
        backend = backend_factory(TaskmasterConfig(project_root=root))
        await backend.start()
        others = [
            Project(git_main_checkout(base / f'proj{chr(ord("b") + n)}'), backend)
            for n in range(other_projects)
        ]
        event_buffer = EventBuffer(db_path=base / 'events.db', buffer_size_threshold=100)
        await event_buffer.initialize()
        journal = WriteJournal(base / 'wj')
        await journal.initialize()
        config = FusedMemoryConfig()
        config.cancel_children.enforce = enforce
        policy: BacklogPolicy | None = None
        if register_roots:
            policy = BacklogPolicy(event_buffer, None, hard_limit=1_000_000)
            policy.register_known_project_roots({
                project.project_id: project.root
                for project in (Project(root, backend), *others)
            })
        interceptor = TaskInterceptor(
            backend, None, event_buffer, config=config, backlog_policy=policy,
        )
        interceptor.set_write_journal(journal)
        server = create_mcp_server(AsyncMock(), task_interceptor=interceptor)
        built.append((interceptor, journal, event_buffer, backend))
        return Stack(
            project=Project(root, backend),
            interceptor=interceptor,
            journal=journal,
            event_buffer=event_buffer,
            config=config,
            server=server,
            others=others,
        )

    try:
        yield build
    finally:
        for interceptor, journal, event_buffer, backend in reversed(built):
            await interceptor.close()
            await journal.close()
            await event_buffer.close()
            await backend.close()
