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

import pytest
import pytest_asyncio
from mcp.server.fastmcp.exceptions import ToolError
from shared.cancel_dispositions import CancelDispositionEntry, ChildRow

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import FusedMemoryConfig, TaskmasterConfig
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.models.reconciliation import ReconciliationEvent
from fused_memory.models.scope import KNOWN_PROJECT_ROOTS_ENV, resolve_project_id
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


def _rows_by_id(view: dict[str, Any]) -> dict[int, dict[str, Any]]:
    return {row['id']: row for row in view['children']}


def _keep_entry(parent_ref: str) -> dict[str, Any]:
    return {
        'parent': parent_ref,
        'action': 'keep',
        'stamped_at': '2026-11-10T00:00:00+00:00',
        'stamped_by': 'tester',
        'source': 'canceller',
    }


async def _unchecked_rows(stack: Stack) -> list[dict]:
    return await stack.journal_rows('cancel_children_external_unchecked')


# get_cancel_children: the enumeration a caller decides from (PRD §4.3).


@pytest.mark.asyncio
async def test_get_cancel_children_lists_every_live_child_with_its_facts(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    superseder = await stack.seed('pending', 'S')
    spawned_int = await stack.seed(
        'pending', 'C1',
        {'spawned_from': int(parent), 'files': ['README', 'src/missing.py']},
    )
    spawned_str = await stack.seed(
        'pending', 'C1s', {'spawned_from': parent, 'escalation_id': 'esc-1-1'},
    )
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])
    both = await stack.seed(
        'in-progress', 'C1b', {'spawned_from': int(parent)}, dependencies=[parent, superseder],
    )
    await stack.seed('done', 'C3', dependencies=[parent])
    await stack.seed('pending', 'X')
    await stack.seed('pending', 'G', dependencies=[dependent])
    await stack.backend.update_task(
        dependent, stack.root,
        metadata=json.dumps({'cancel_dispositions': [_keep_entry(stack.ref(parent))]}),
        metadata_mode='merge',
    )

    view = await stack.call(
        'get_cancel_children', id=parent, superseded_by=[int(superseder), int(dependent)],
    )

    assert view['task_id'] == int(parent)
    assert view['project_id'] == stack.project_id
    assert view['status'] == 'pending'
    assert view['enforce'] is True
    assert view['superseded_by'] == [int(superseder), int(dependent)]
    rows = _rows_by_id(view)
    assert sorted(rows) == sorted(int(t) for t in (spawned_int, spawned_str, dependent, both))
    assert [row['id'] for row in view['children']] == sorted(rows)
    assert {task: rows[int(task)]['relation'] for task in (spawned_int, spawned_str, dependent, both)} == {
        spawned_int: 'spawned_from',
        spawned_str: 'spawned_from',
        dependent: 'dependent',
        both: 'both',
    }
    c1 = rows[int(spawned_int)]
    assert c1['title'] == 'C1'
    assert c1['status'] == 'pending'
    assert c1['project_id'] == stack.project_id
    assert c1['declared_files_total'] == 2
    assert c1['declared_files_missing_from_main'] == ['src/missing.py']
    assert c1['declared_files_missing_from_main_total'] == 1
    assert c1['has_live_children'] is False
    assert c1['escalation_id'] is None
    assert c1['existing_disposition'] is None
    assert rows[int(spawned_str)]['escalation_id'] == 'esc-1-1'
    assert rows[int(both)]['status'] == 'in-progress'
    c2 = rows[int(dependent)]
    assert c2['has_live_children'] is True
    assert c2['named_superseder'] is True
    assert c2['depends_on_superseder'] is False
    assert (
        CancelDispositionEntry.model_validate(c2['existing_disposition']).root
        == CancelDispositionEntry.model_validate(_keep_entry(stack.ref(parent))).root
    )
    assert rows[int(both)]['depends_on_superseder'] is True
    assert rows[int(both)]['named_superseder'] is False


@pytest.mark.asyncio
async def test_get_cancel_children_pages_past_one_lookup_page(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    children = [
        await stack.seed('pending', f'child {n}', {'spawned_from': int(parent)})
        for n in range(60)
    ]

    view = await stack.call('get_cancel_children', id=parent)

    assert sorted(_rows_by_id(view)) == sorted(int(child) for child in children)


@pytest.mark.asyncio
async def test_get_cancel_children_with_no_known_roots_is_unchecked_and_journalled(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(enforce=False)
    parent = await stack.seed('pending', 'P')

    first = await stack.call('get_cancel_children', id=parent)
    second = await stack.call('get_cancel_children', id=parent)

    assert first['external_dependents_checked'] is False
    assert second['external_dependents_checked'] is False
    assert first['enforce'] is False
    rows = await _unchecked_rows(stack)
    assert len(rows) == 2, rows
    assert json.loads(rows[0]['params'])['task_id'] == parent


@pytest.mark.asyncio
async def test_get_cancel_children_lists_an_external_dependent_in_a_registered_project(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(other_projects=1, register_roots=True)
    other = stack.others[0]
    parent = await stack.seed('pending', 'P')
    external = await other.seed('pending', 'B child', {'external_deps': [stack.ref(parent)]})
    await other.seed('pending', 'B unrelated', {'external_deps': [stack.ref(int(parent) + 99)]})

    view = await stack.call('get_cancel_children', id=parent)

    assert view['external_dependents_checked'] is True
    assert len(view['children']) == 1, view
    row = ChildRow.model_validate(view['children'][0])
    assert row.relation == 'external_dependent'
    assert row.project_id == other.project_id
    assert row.id == int(external)
    assert row.key == other.ref(external)
    assert row.title == 'B child'
    assert await _unchecked_rows(stack) == []


@pytest.mark.asyncio
async def test_get_cancel_children_falls_back_to_the_known_roots_env(
    build_stack: StackBuilder, monkeypatch: pytest.MonkeyPatch,
) -> None:
    stack = await build_stack(other_projects=1)
    other = stack.others[0]
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, f'{stack.root},{other.root}')
    parent = await stack.seed('pending', 'P')
    external = await other.seed('pending', 'B child', {'external_deps': [stack.ref(parent)]})

    view = await stack.call('get_cancel_children', id=parent)

    assert view['external_dependents_checked'] is True
    assert [row['id'] for row in view['children']] == [int(external)]
    assert await _unchecked_rows(stack) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('superseded_by', 'reason_code'),
    [('parent', 'target_is_parent'), ([], 'invalid_value')],
)
async def test_get_cancel_children_refuses_an_invalid_superseded_by(
    build_stack: StackBuilder, superseded_by: Any, reason_code: str,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    raw = [int(parent)] if superseded_by == 'parent' else superseded_by

    result = await stack.call('get_cancel_children', id=parent, superseded_by=raw)

    assert result['success'] is False, result
    assert result['error'] == 'cancel_children_invalid'
    assert result['reason_code'] == reason_code
    assert result['field'].startswith('superseded_by')


@pytest.mark.asyncio
async def test_get_cancel_children_refuses_a_non_integer_superseder(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')

    with pytest.raises(ToolError, match='superseded_by'):
        await stack.call('get_cancel_children', id=parent, superseded_by=['x'])
    in_process = await stack.interceptor.get_cancel_children(
        parent, stack.root, superseded_by=[True],
    )

    assert in_process['error'] == 'cancel_children_invalid'
    assert in_process['field'] == 'superseded_by.0'
