"""Boundary rows for cancel-with-children at the status choke point (task 8143).

The rows are plans/cancel-with-children-prd.md §6. Each one drives the public MCP tools and
the public interceptor and reconciler seams against a real SQLite store, a real write journal
and a real event buffer; fault and delay injection is a SqliteTaskBackend subclass built
through its public constructor, and nothing private is patched.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from mcp.server.fastmcp.exceptions import ToolError
from shared.cancel_dispositions import (
    CancelDispositionEntry,
    CancelDispositionEntryVariant,
    ChildDisposition,
    ChildRow,
    DispositionSource,
    FoldEntry,
    InvalidEntries,
    RepointEntry,
    co_cancelled_entry,
    entries_to_json,
    parse_entries,
    stamp_entry,
)
from shared.task_metadata import parse_metadata

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.backends.task_backend_types import StatusWriteNotPersistedResult
from fused_memory.config.reload import apply_reload
from fused_memory.config.schema import FusedMemoryConfig, TaskmasterConfig
from fused_memory.middleware.cancel_children_gate import LOOKUP_PAGE, find_all
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.ticket_store import TicketStore
from fused_memory.models.reconciliation import ReconciliationEvent
from fused_memory.models.scope import KNOWN_PROJECT_ROOTS_ENV, resolve_project_id
from fused_memory.reconciliation.backlog_policy import BacklogPolicy
from fused_memory.reconciliation.event_buffer import EventBuffer
from fused_memory.reconciliation.journal import ReconciliationJournal
from fused_memory.reconciliation.targeted import TargetedReconciler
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
    built: list[tuple[TaskInterceptor, WriteJournal, EventBuffer, SqliteTaskBackend, TicketStore]] = []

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
        ticket_store = TicketStore(base / 'tickets.db')
        await ticket_store.initialize()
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
            ticket_store=ticket_store,
        )
        interceptor.set_write_journal(journal)
        server = create_mcp_server(AsyncMock(), task_interceptor=interceptor)
        built.append((interceptor, journal, event_buffer, backend, ticket_store))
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
        for interceptor, journal, event_buffer, backend, ticket_store in reversed(built):
            await interceptor.close()
            await journal.close()
            await event_buffer.close()
            await ticket_store.close()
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
@pytest.mark.parametrize('page_size', [1, 2, 5, 6])
async def test_find_all_reads_every_match_page_by_page(
    build_stack: StackBuilder, page_size: int,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    children = [
        await stack.seed('pending', f'child {n}', {'spawned_from': int(parent)})
        for n in range(5)
    ]
    await stack.seed('pending', 'X')

    rows = await find_all(
        stack.backend, stack.root, 'spawned_from', int(parent), tag=None, page_size=page_size,
    )

    assert sorted(row['task_id'] for row in rows) == sorted(int(child) for child in children)


@pytest.mark.asyncio
async def test_find_all_refuses_a_page_size_that_cannot_advance(build_stack: StackBuilder) -> None:
    stack = await build_stack()

    with pytest.raises(ValueError, match='page_size'):
        await find_all(stack.backend, stack.root, 'spawned_from', 1, tag=None, page_size=0)


@pytest.mark.asyncio
async def test_get_cancel_children_pages_past_one_lookup_page(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    children = [
        await stack.seed('pending', f'child {n}', {'spawned_from': int(parent)})
        for n in range(LOOKUP_PAGE + 1)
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


# Pre-check refusals (PRD §4.3/§4.4, rows 1, 4-6, 27): nothing is written before a refusal.


@dataclass
class Family:
    """Row 1's tasks: P live; C1 spawned from it (int form), C2 depending on it, C3 done."""

    parent: str
    spawned: str
    dependent: str
    done: str
    superseder: str
    unrelated: str


async def _family(stack: Stack) -> Family:
    parent = await stack.seed('pending', 'P')
    return Family(
        parent=parent,
        spawned=await stack.seed('pending', 'C1', {'spawned_from': int(parent)}),
        dependent=await stack.seed('pending', 'C2', dependencies=[parent]),
        done=await stack.seed('done', 'C3', dependencies=[parent]),
        superseder=await stack.seed('pending', 'S'),
        unrelated=await stack.seed('pending', 'X'),
    )


@dataclass(frozen=True)
class StoreSnapshot:
    statuses: dict[str, str]
    edges: dict[int, list[int]]
    stamped: frozenset[str]


async def _snapshot(stack: Stack) -> StoreSnapshot:
    tasks = (await stack.backend.get_tasks(stack.root))['tasks']
    return StoreSnapshot(
        statuses={str(task['id']): task['status'] for task in tasks},
        edges=await stack.backend.get_dependency_edges(stack.root),
        stamped=frozenset(
            str(task['id']) for task in tasks
            if 'cancel_dispositions' in (task.get('metadata') or {})
        ),
    )


async def _assert_nothing_written(stack: Stack, before: StoreSnapshot, parent: str) -> None:
    assert await _snapshot(stack) == before
    assert before.stamped == frozenset()
    assert [
        event for event in await stack.events('task_status_changed')
        if event.payload.get('task_id') == parent
    ] == []


async def _cancel(stack: Stack, task_id: str, **args: Any) -> dict[str, Any]:
    return await stack.call('set_task_status', id=task_id, status='cancelled', **args)


def _assert_refusal(result: dict[str, Any], error: str, task_id: str) -> None:
    assert result['success'] is False, result
    assert result['error'] == error, result
    assert result['error_type'] == ''.join(word.capitalize() for word in error.split('_'))
    assert result['task_id'] == task_id, result
    assert isinstance(result['hint'], str) and result['hint'], result


@pytest.mark.asyncio
async def test_a_bare_cancel_of_a_parent_with_live_children_is_undispositioned(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    family = await _family(stack)
    before = await _snapshot(stack)

    result = await _cancel(stack, family.parent)

    _assert_refusal(result, 'cancel_children_undispositioned', family.parent)
    assert [(row['id'], row['relation']) for row in result['children']] == [
        (int(family.spawned), 'spawned_from'),
        (int(family.dependent), 'dependent'),
    ]
    assert result['children_total'] == 2
    assert result['undispositioned'] == [family.spawned, family.dependent]
    assert result['undispositioned_total'] == 2
    assert result['defaulted_keep'] == []
    assert result['external_dependents_checked'] is False
    assert result['skill'] == '/cancel-with-children'
    assert '\n' not in result['hint']
    for needle in ('/cancel-with-children', 'children={', "resolve_issue(action='abandon'"):
        assert needle in result['hint'], result['hint']
    await _assert_nothing_written(stack, before, family.parent)


@pytest.mark.asyncio
async def test_a_partial_map_names_only_the_children_it_leaves_out(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    family = await _family(stack)
    before = await _snapshot(stack)

    result = await _cancel(stack, family.parent, children={family.spawned: {'action': 'keep'}})

    _assert_refusal(result, 'cancel_children_undispositioned', family.parent)
    assert result['undispositioned'] == [family.dependent]
    await _assert_nothing_written(stack, before, family.parent)


@pytest.mark.asyncio
async def test_a_key_outside_the_family_is_unknown(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    family = await _family(stack)
    before = await _snapshot(stack)

    keyed = await _cancel(stack, family.parent, children={
        family.spawned: {'action': 'keep'},
        family.dependent: {'action': 'keep'},
        family.unrelated: {'action': 'keep'},
    })
    co_cancelled = await _cancel(stack, family.parent, co_cancelled=[int(family.unrelated)])

    _assert_refusal(keyed, 'cancel_children_unknown', family.parent)
    assert keyed['unknown'] == [family.unrelated]
    assert keyed['unknown_total'] == 1
    assert {row['id'] for row in keyed['children']} == {int(family.spawned), int(family.dependent)}
    _assert_refusal(co_cancelled, 'cancel_children_unknown', family.parent)
    assert co_cancelled['unknown'] == [family.unrelated]
    await _assert_nothing_written(stack, before, family.parent)


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['moot', 'fold'])
async def test_folding_or_mooting_a_child_with_live_children_is_nested(
    build_stack: StackBuilder, action: str,
) -> None:
    stack = await build_stack()
    family = await _family(stack)
    grandchild = await stack.seed('pending', 'G', dependencies=[family.spawned])
    before = await _snapshot(stack)
    disposition: dict[str, Any] = {'action': action}
    if action == 'fold':
        disposition['into'] = int(family.superseder)

    result = await _cancel(stack, family.parent, children={
        family.spawned: disposition,
        family.dependent: {'action': 'keep'},
    })

    _assert_refusal(result, 'cancel_children_nested', family.parent)
    assert result['child'] == family.spawned
    assert [(row['id'], row['relation']) for row in result['grandchildren']] == [
        (int(grandchild), 'dependent'),
    ]
    await _assert_nothing_written(stack, before, family.parent)


def _invalid_cases(family: Family, cancelled: str, cycle_target: str) -> list[tuple[dict[str, Any], str, str]]:
    keep = {'action': 'keep'}
    dependent = family.dependent
    return [
        (
            {'children': {family.spawned: keep, dependent: {'action': 'repoint', 'onto': [int(family.parent)]}}},
            'target_is_parent', f'children.{dependent}.onto',
        ),
        (
            {'children': {family.spawned: keep, dependent: {'action': 'repoint', 'onto': [int(cancelled)]}}},
            'target_cancelled', f'children.{dependent}.onto',
        ),
        (
            {'children': {family.spawned: keep, dependent: {'action': 'repoint', 'onto': [987654]}}},
            'target_not_found', f'children.{dependent}.onto',
        ),
        (
            {'children': {family.spawned: {'action': 'fold', 'into': int(family.spawned)}, dependent: keep}},
            'target_is_child', f'children.{family.spawned}.into',
        ),
        (
            {'children': {family.spawned: keep, dependent: {'action': 'repoint', 'onto': [int(cycle_target)]}}},
            'repoint_cycle', f'children.{dependent}.onto',
        ),
        ({'superseded_by': [int(family.parent)]}, 'target_is_parent', 'superseded_by'),
        (
            {'children': {family.spawned: {'action': 'defer'}, dependent: keep}},
            'unknown_action', f'children.{family.spawned}.action',
        ),
        (
            {'children': {family.spawned: {'action': 'co_cancelled'}, dependent: keep}},
            'entry_only_action', f'children.{family.spawned}.action',
        ),
        (
            {'children': {'otherproj:5': {'action': 'fold', 'into': int(family.superseder)}}},
            'external_not_repoint', 'children.otherproj:5.action',
        ),
        (
            {'children': {family.spawned: keep}, 'co_cancelled': [int(family.spawned)]},
            'co_cancelled_child', f'children.{family.spawned}',
        ),
    ]


@pytest.mark.asyncio
async def test_an_invalid_map_is_refused_with_its_field_and_reason(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    family = await _family(stack)
    cancelled = await stack.seed('cancelled', 'gone')
    cycle_target = await stack.seed('pending', 'S2', dependencies=[family.dependent])
    before = await _snapshot(stack)

    for args, reason_code, field_path in _invalid_cases(family, cancelled, cycle_target):
        result = await _cancel(stack, family.parent, **args)

        _assert_refusal(result, 'cancel_children_invalid', family.parent)
        assert (result['reason_code'], result['field']) == (reason_code, field_path), args
        assert 'value' in result
    await _assert_nothing_written(stack, before, family.parent)


@pytest.mark.asyncio
async def test_dispositions_on_a_status_other_than_cancelled_are_invalid(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    family = await _family(stack)

    result = await stack.call(
        'set_task_status', id=family.parent, status='in-progress',
        children={family.spawned: {'action': 'keep'}},
    )

    _assert_refusal(result, 'cancel_children_invalid', family.parent)
    assert result['field'] == 'status'
    assert (await stack.read(family.parent))['status'] == 'pending'


@pytest.mark.asyncio
async def test_a_refusal_is_not_recorded_for_idempotent_replay(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    family = await _family(stack)

    refused = await _cancel(stack, family.parent, client_op_id='op-refused-once')
    for child in (family.spawned, family.dependent):
        await stack.backend.set_task_status(child, 'done', stack.root)
    retried = await _cancel(stack, family.parent, client_op_id='op-refused-once')

    assert refused['error'] == 'cancel_children_undispositioned'
    assert 'error' not in retried, retried
    assert (await stack.read(family.parent))['status'] == 'cancelled'


# The two §4.11 transition-window edits to the old backstop sweep (targeted.py).

_STAMPED_AT = datetime(2026, 11, 10, tzinfo=UTC)


def _entry(disposition: dict[str, Any], parent_ref: str) -> CancelDispositionEntryVariant:
    return stamp_entry(
        ChildDisposition.model_validate(disposition).root,
        parent=parent_ref,
        stamped_at=_STAMPED_AT,
        stamped_by='tester',
        source=DispositionSource.CANCELLER,
    )


async def _stamp(stack: Stack, task_id: str, *entries: CancelDispositionEntryVariant) -> None:
    await stack.backend.update_task(
        task_id, stack.root,
        metadata=json.dumps({'cancel_dispositions': entries_to_json(entries)}),
        metadata_mode='merge',
    )


async def _sweeping_reconciler(stack: Stack, tmp_path: Path) -> TargetedReconciler:
    journal = ReconciliationJournal(tmp_path / f'recon-{stack.project_id}-{id(stack)}')
    await journal.initialize()
    reconciler = TargetedReconciler(
        AsyncMock(), stack.backend, journal, stack.config, event_buffer=stack.event_buffer,
    )
    reconciler.task_interceptor = stack.interceptor
    return reconciler


async def _reconcile_cancel(
    reconciler: TargetedReconciler,
    stack: Stack,
    task_id: str,
    cancel_cause: CancelDispositionEntryVariant | None = None,
) -> dict[str, Any]:
    return await reconciler.reconcile_task(
        task_id=task_id,
        transition='cancelled',
        project_id=stack.project_id,
        task_before=await stack.read(task_id),
        project_root=stack.root,
        cancel_cause=cancel_cause,
    )


def _sweep_actions(result: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        action for action in result['actions']
        if str(action.get('type', '')).startswith('descendant_')
    ]


@pytest.mark.asyncio
async def test_the_old_sweep_skips_children_the_canceller_dispositioned(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('cancelled', 'P')
    other_parent = await stack.seed('pending', 'Q')
    superseder = await stack.seed('pending', 'S')
    keep = await stack.seed('pending', 'C_keep', dependencies=[parent])
    repoint = await stack.seed('pending', 'C_repoint', {'spawned_from': parent})
    plain = await stack.seed('pending', 'C_plain', dependencies=[parent])
    co = await stack.seed('pending', 'C_co', dependencies=[parent])
    elsewhere = await stack.seed('pending', 'C_other_parent', dependencies=[parent])
    await _stamp(stack, keep, _entry({'action': 'keep'}, stack.ref(parent)))
    await _stamp(stack, repoint, _entry(
        {'action': 'repoint', 'onto': [int(superseder)]}, stack.ref(parent),
    ))
    await _stamp(stack, co, co_cancelled_entry(
        parent=stack.ref(parent), stamped_at=_STAMPED_AT, stamped_by='tester',
        source=DispositionSource.CANCELLER,
    ))
    await _stamp(stack, elsewhere, _entry({'action': 'keep'}, stack.ref(other_parent)))
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, parent)

    skipped = [a for a in result['actions'] if a['type'] == 'descendant_skipped_dispositioned']
    assert sorted((a['task_id'], a['parent_id'], a['action']) for a in skipped) == sorted([
        (keep, parent, 'keep'), (repoint, parent, 'repoint'),
    ])
    statuses = {task: (await stack.read(task))['status'] for task in (keep, repoint, plain, co, elsewhere)}
    assert statuses == {
        keep: 'pending', repoint: 'pending', plain: 'blocked', co: 'blocked', elsewhere: 'blocked',
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('cause', 'sweeps'),
    [('moot', False), ('fold', False), (None, True), ('keep', True)],
)
async def test_a_fold_or_moot_cause_does_not_re_enter_the_sweep(
    build_stack: StackBuilder, tmp_path: Path, cause: str | None, sweeps: bool,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('cancelled', 'P')
    superseder = await stack.seed('pending', 'S')
    child = await stack.seed('cancelled', 'C', dependencies=[parent])
    grandchild = await stack.seed('pending', 'D', dependencies=[child])
    dispositions: dict[str, dict[str, Any]] = {
        'moot': {'action': 'moot'},
        'fold': {'action': 'fold', 'into': int(superseder)},
        'keep': {'action': 'keep'},
    }
    cancel_cause = None if cause is None else _entry(dispositions[cause], stack.ref(parent))
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, child, cancel_cause)

    assert bool(_sweep_actions(result)) is sweeps, result
    assert (await stack.read(grandchild))['status'] == ('blocked' if sweeps else 'pending')


# The executor (PRD §4.5 step 3, rows 2, 3, 26): dispositions land before the parent cancels.

_CANCELLER = 'canceller-agent'


def _entries(task: dict[str, Any]) -> tuple[CancelDispositionEntryVariant, ...]:
    parsed = parse_entries((task.get('metadata') or {}).get('cancel_dispositions'))
    assert not isinstance(parsed, InvalidEntries), parsed
    return parsed


def _only_entry(task: dict[str, Any]) -> CancelDispositionEntryVariant:
    entries = _entries(task)
    assert len(entries) == 1, entries
    return entries[0]


def _assert_canceller_stamp(entry: CancelDispositionEntryVariant, parent_ref: str) -> None:
    assert entry.parent == parent_ref
    assert entry.source == DispositionSource.CANCELLER
    assert entry.stamped_by == _CANCELLER


async def _rows_for(stack: Stack, operation: str, task_id: str) -> list[dict[str, Any]]:
    return [
        json.loads(row['params']) for row in await stack.journal_rows(operation)
        if json.loads(row['params']).get('task_id') == task_id
    ]


def _schema_findings(task: dict[str, Any]) -> list[tuple[str, str]]:
    _, warnings = parse_metadata(task.get('metadata'), direction='read')
    return [
        (warning.field, warning.code) for warning in warnings
        if warning.code in {'unknown_key', 'invalid_submodel'}
    ]


@pytest.mark.asyncio
async def test_a_full_map_is_executed_before_the_parent_cancels(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    family = await _family(stack)
    superseder = int(family.superseder)
    children = {
        family.spawned: {'action': 'moot'},
        family.dependent: {'action': 'repoint', 'onto': [superseder]},
    }

    result = await _cancel(
        stack, family.parent, children=children, superseded_by=[superseder], agent_id=_CANCELLER,
    )

    assert 'error' not in result, result
    assert result['executed'] == [
        {'child': family.spawned, 'action': 'moot', 'outcome': 'cancelled'},
        {'child': family.dependent, 'action': 'repoint', 'outcome': 'repointed'},
    ]
    parent = await stack.read(family.parent)
    assert parent['status'] == 'cancelled'
    assert parent['metadata']['superseded_by'] == [superseder]
    mooted = await stack.read(family.spawned)
    assert mooted['status'] == 'cancelled'
    moot = _only_entry(mooted)
    assert moot.action == 'moot'
    _assert_canceller_stamp(moot, stack.ref(family.parent))
    repointed = await stack.read(family.dependent)
    assert repointed['status'] == 'pending'
    assert (await stack.backend.get_dependency_edges(stack.root))[int(family.dependent)] == [superseder]
    repoint = _only_entry(repointed)
    assert isinstance(repoint, RepointEntry)
    assert repoint.onto == (superseder,)
    _assert_canceller_stamp(repoint, stack.ref(family.parent))

    [parent_row] = [
        params for params in await _rows_for(stack, 'set_task_status', family.parent)
        if params['status'] == 'cancelled'
    ]
    assert parent_row['children'] == {key: {'reason': None, **value} for key, value in children.items()}
    assert parent_row['superseded_by'] == [superseder]
    assert parent_row['executed'] == result['executed']
    assert await _rows_for(stack, 'set_task_status', family.spawned)
    for operation in ('add_dependency', 'remove_dependency', 'update_task'):
        assert await _rows_for(stack, operation, family.dependent), operation
    for task in (parent, mooted, repointed):
        assert _schema_findings(task) == [], task['id']


@pytest.mark.asyncio
async def test_a_named_superseder_without_an_entry_defaults_to_keep(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    family = await _family(stack)

    result = await _cancel(
        stack, family.parent,
        children={family.spawned: {'action': 'keep'}},
        superseded_by=[int(family.dependent)],
        agent_id=_CANCELLER,
    )

    assert 'error' not in result, result
    assert result['defaulted_keep'] == [family.dependent]
    assert result['defaulted_keep_total'] == 1
    assert (await stack.read(family.parent))['status'] == 'cancelled'
    kept = _only_entry(await stack.read(family.dependent))
    assert kept.action == 'keep'
    _assert_canceller_stamp(kept, stack.ref(family.parent))
    edges = await stack.backend.get_dependency_edges(stack.root)
    assert int(family.parent) in edges[int(family.dependent)]
    assert _only_entry(await stack.read(family.spawned)).action == 'keep'


@pytest.mark.asyncio
async def test_a_fold_cancels_the_child_with_a_fold_entry(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    family = await _family(stack)

    result = await _cancel(stack, family.parent, agent_id=_CANCELLER, children={
        family.spawned: {'action': 'fold', 'into': int(family.superseder)},
        family.dependent: {'action': 'keep'},
    })

    assert 'error' not in result, result
    folded = await stack.read(family.spawned)
    assert folded['status'] == 'cancelled'
    fold = _only_entry(folded)
    assert isinstance(fold, FoldEntry)
    assert fold.into == int(family.superseder)
    _assert_canceller_stamp(fold, stack.ref(family.parent))
    assert (await stack.read(family.parent))['status'] == 'cancelled'


@pytest.mark.asyncio
async def test_a_second_parents_stamp_keeps_the_first_parents_entry(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    other_parent = await stack.seed('pending', 'Q')
    child = await stack.seed('pending', 'C', dependencies=[parent, other_parent])
    await _stamp(stack, child, _entry({'action': 'keep'}, stack.ref(other_parent)))

    result = await _cancel(stack, parent, children={child: {'action': 'keep'}}, agent_id=_CANCELLER)

    assert 'error' not in result, result
    entries = _entries(await stack.read(child))
    assert [(entry.parent, entry.action) for entry in entries] == [
        (stack.ref(other_parent), 'keep'), (stack.ref(parent), 'keep'),
    ]


@pytest.mark.asyncio
async def test_an_external_child_is_repointed_in_its_own_project(build_stack: StackBuilder) -> None:
    stack = await build_stack(other_projects=1, register_roots=True)
    other = stack.others[0]
    parent = await stack.seed('pending', 'P')
    superseder = await stack.seed('pending', 'S')
    external = await other.seed('pending', 'B child', {'external_deps': [stack.ref(parent)]})

    result = await _cancel(stack, parent, agent_id=_CANCELLER, children={
        other.ref(external): {'action': 'repoint', 'onto': [int(superseder)]},
    })

    assert 'error' not in result, result
    assert result['executed'] == [
        {'child': other.ref(external), 'action': 'repoint', 'outcome': 'repointed'},
    ]
    task = await stack.read(external, other.root)
    assert stack.ref(superseder) in task['metadata']['external_deps']
    assert stack.ref(parent) not in task['metadata']['external_deps']
    stamp = _only_entry(task)
    assert stamp.action == 'repoint'
    _assert_canceller_stamp(stamp, stack.ref(parent))
    assert (await stack.read(parent))['status'] == 'cancelled'


# Failure, race and replay (PRD §4.5 partial-failure contract, §4.6, rows 10-12 and 29).


class _ScriptedBackend(SqliteTaskBackend):
    """A real store whose child writes a test can fail, hold, or follow with one more write."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.fail_for: set[str] = set()
        self.hold_update: dict[str, asyncio.Event] = {}
        self.holding = asyncio.Event()
        self.after_update: dict[str, Callable[[], Awaitable[Any]]] = {}
        self.update_calls: Counter[str] = Counter()
        self.lose_status_for: set[str] = set()
        self.fail_read_for: set[str] = set()

    async def get_task(self, task_id: str, project_root: str, tag: str | None = None) -> dict:
        if task_id in self.fail_read_for:
            raise RuntimeError(f'injected get_task failure for task {task_id}')
        return await super().get_task(task_id, project_root, tag)

    async def _not_persisted(
        self, task_id: str, status: str, project_root: str, tag: str | None,
    ) -> StatusWriteNotPersistedResult:
        stored = await self.get_task(task_id, project_root, tag)
        return {
            'success': False,
            'error': 'status_write_not_persisted',
            'task_id': task_id,
            'requested_status': status,
            'actual_status': stored.get('status'),
        }

    async def set_task_status(
        self, task_id: str, status: str, project_root: str, tag: str | None = None,
        **kwargs: Any,
    ) -> Any:
        if task_id in self.lose_status_for:
            return await self._not_persisted(task_id, status, project_root, tag)
        return await super().set_task_status(task_id, status, project_root, tag, **kwargs)

    async def set_status_and_stamp_audit(
        self, task_id: str, status: str, project_root: str, tag: str | None = None,
        **kwargs: Any,
    ) -> Any:
        if task_id in self.lose_status_for:
            return await self._not_persisted(task_id, status, project_root, tag)
        return await super().set_status_and_stamp_audit(
            task_id, status, project_root, tag, **kwargs,
        )

    async def add_dependency(
        self, task_id: str, depends_on: str, project_root: str, tag: str | None = None,
    ) -> Any:
        if task_id in self.fail_for:
            raise RuntimeError(f'injected add_dependency failure for task {task_id}')
        return await super().add_dependency(task_id, depends_on, project_root, tag)

    async def update_task(self, task_id: str, project_root: str, *args: Any, **kwargs: Any) -> Any:
        if (held := self.hold_update.get(task_id)) is not None:
            self.holding.set()
            await held.wait()
        result = await super().update_task(task_id, project_root, *args, **kwargs)
        self.update_calls[task_id] += 1
        if (follow := self.after_update.pop(task_id, None)) is not None:
            await follow()
        return result


def _scripted(stack: Stack) -> _ScriptedBackend:
    assert isinstance(stack.backend, _ScriptedBackend)
    return stack.backend


def _keep_and_repoint(family: Family) -> dict[str, Any]:
    return {
        family.spawned: {'action': 'keep'},
        family.dependent: {'action': 'repoint', 'onto': [int(family.superseder)]},
    }


@pytest.mark.asyncio
async def test_a_failed_child_write_leaves_the_parent_live_and_a_retry_converges(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(backend_factory=_ScriptedBackend)
    backend = _scripted(stack)
    family = await _family(stack)
    call = {
        'children': _keep_and_repoint(family),
        'superseded_by': [int(family.superseder)],
        'agent_id': _CANCELLER,
    }
    backend.fail_for.add(family.dependent)

    failed = await _cancel(stack, family.parent, **call)

    _assert_refusal(failed, 'cancel_children_execution_failed', family.parent)
    assert failed['executed'] == [{'child': family.spawned, 'action': 'keep', 'outcome': 'stamped'}]
    assert failed['executed_total'] == 1
    assert (failed['failed']['child'], failed['failed']['step']) == (
        family.dependent, 'add_dependency',
    )
    assert 'injected add_dependency failure' in failed['failed']['error']
    parent = await stack.read(family.parent)
    assert parent['status'] == 'pending'
    assert 'superseded_by' not in (parent.get('metadata') or {})
    stamps_after_failure = backend.update_calls[family.spawned]

    backend.fail_for.clear()
    retried = await _cancel(stack, family.parent, **call)

    assert 'error' not in retried, retried
    assert retried['executed'] == [
        {'child': family.spawned, 'action': 'keep', 'outcome': 'unchanged'},
        {'child': family.dependent, 'action': 'repoint', 'outcome': 'repointed'},
    ]
    assert backend.update_calls[family.spawned] == stamps_after_failure
    assert (await stack.read(family.parent))['status'] == 'cancelled'
    edges = await stack.backend.get_dependency_edges(stack.root)
    assert edges[int(family.dependent)] == [int(family.superseder)]


@pytest.mark.asyncio
async def test_a_failed_child_read_stops_the_run_at_the_read_step(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(backend_factory=_ScriptedBackend)
    backend = _scripted(stack)
    family = await _family(stack)
    call = {
        'children': _keep_and_repoint(family),
        'superseded_by': [int(family.superseder)],
        'agent_id': _CANCELLER,
    }

    async def fail_the_next_childs_read() -> None:
        backend.fail_read_for.add(family.dependent)

    backend.after_update[family.spawned] = fail_the_next_childs_read

    failed = await _cancel(stack, family.parent, **call)

    _assert_refusal(failed, 'cancel_children_execution_failed', family.parent)
    assert failed['executed'] == [{'child': family.spawned, 'action': 'keep', 'outcome': 'stamped'}]
    assert (failed['failed']['child'], failed['failed']['step']) == (family.dependent, 'read')
    assert 'injected get_task failure' in failed['failed']['error']
    backend.fail_read_for.clear()
    assert (await stack.read(family.parent))['status'] == 'pending'

    retried = await _cancel(stack, family.parent, **call)

    assert 'error' not in retried, retried
    assert retried['executed'] == [
        {'child': family.spawned, 'action': 'keep', 'outcome': 'unchanged'},
        {'child': family.dependent, 'action': 'repoint', 'outcome': 'repointed'},
    ]
    assert (await stack.read(family.parent))['status'] == 'cancelled'


@pytest.mark.asyncio
async def test_a_dependent_landing_mid_run_is_refused_by_the_verifier(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(backend_factory=_ScriptedBackend)
    backend = _scripted(stack)
    family = await _family(stack)
    newcomer = await stack.seed('pending', 'D')
    children = _keep_and_repoint(family)
    backend.after_update[family.dependent] = lambda: backend.add_dependency(
        newcomer, family.parent, stack.root,
    )

    refused = await _cancel(stack, family.parent, children=children, agent_id=_CANCELLER)

    _assert_refusal(refused, 'cancel_children_undispositioned', family.parent)
    assert refused['undispositioned'] == [newcomer]
    assert [row['id'] for row in refused['children']] == [int(family.spawned), int(newcomer)]
    assert refused['executed'] == [
        {'child': family.spawned, 'action': 'keep', 'outcome': 'stamped'},
        {'child': family.dependent, 'action': 'repoint', 'outcome': 'repointed'},
    ]
    assert refused['executed_total'] == 2
    assert 'Nothing was written' not in refused['hint']
    assert 'executed' in refused['hint']
    assert (await stack.read(family.parent))['status'] == 'pending'
    assert _only_entry(await stack.read(family.spawned)).action == 'keep'
    assert _only_entry(await stack.read(family.dependent)).action == 'repoint'
    stamps = Counter(backend.update_calls)

    retried = await _cancel(
        stack, family.parent,
        children={**children, newcomer: {'action': 'keep'}}, agent_id=_CANCELLER,
    )

    assert 'error' not in retried, retried
    assert retried['executed'] == [
        {'child': family.spawned, 'action': 'keep', 'outcome': 'unchanged'},
        {'child': family.dependent, 'action': 'repoint', 'outcome': 'unchanged'},
        {'child': newcomer, 'action': 'keep', 'outcome': 'stamped'},
    ]
    for child in (family.spawned, family.dependent):
        assert backend.update_calls[child] == stamps[child], child
    assert (await stack.read(family.parent))['status'] == 'cancelled'


@pytest.mark.asyncio
async def test_a_parent_write_refused_after_execution_reports_what_was_executed(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(backend_factory=_ScriptedBackend)
    backend = _scripted(stack)
    family = await _family(stack)
    call = {
        'children': _keep_and_repoint(family),
        'superseded_by': [int(family.superseder)],
        'agent_id': _CANCELLER,
    }
    backend.lose_status_for.add(family.parent)

    lost = await _cancel(stack, family.parent, **call)

    assert lost['success'] is False, lost
    assert lost['error'] == 'status_write_not_persisted', lost
    assert lost['executed'] == [
        {'child': family.spawned, 'action': 'keep', 'outcome': 'stamped'},
        {'child': family.dependent, 'action': 'repoint', 'outcome': 'repointed'},
    ]
    assert lost['executed_total'] == 2
    assert (await stack.read(family.parent))['status'] == 'pending'
    assert _only_entry(await stack.read(family.spawned)).action == 'keep'
    edges = await stack.backend.get_dependency_edges(stack.root)
    assert edges[int(family.dependent)] == [int(family.superseder)]

    backend.lose_status_for.clear()
    retried = await _cancel(stack, family.parent, **call)

    assert 'error' not in retried, retried
    assert (await stack.read(family.parent))['status'] == 'cancelled'
    assert retried['executed'] == [
        {'child': family.spawned, 'action': 'keep', 'outcome': 'unchanged'},
        {'child': family.dependent, 'action': 'repoint', 'outcome': 'unchanged'},
    ]


@pytest.mark.asyncio
async def test_a_recorded_success_is_replayed_without_writing(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    family = await _family(stack)
    call = {
        'children': {family.spawned: {'action': 'keep'}, family.dependent: {'action': 'keep'}},
        'agent_id': _CANCELLER,
        'client_op_id': 'op-cancel-once',
    }

    first = await _cancel(stack, family.parent, **call)
    journalled = await stack.journal.get_stored_ops_since('1970-01-01', limit=10_000)
    second = await _cancel(stack, family.parent, **call)

    assert 'error' not in first, first
    assert second == first
    assert await stack.journal.get_stored_ops_since('1970-01-01', limit=10_000) == journalled


@pytest.mark.asyncio
async def test_a_concurrent_identical_retry_waits_and_replays(build_stack: StackBuilder) -> None:
    stack = await build_stack(backend_factory=_ScriptedBackend)
    backend = _scripted(stack)
    family = await _family(stack)
    release = asyncio.Event()
    backend.hold_update[family.spawned] = release
    call = {
        'children': {family.spawned: {'action': 'keep'}, family.dependent: {'action': 'keep'}},
        'agent_id': _CANCELLER,
        'client_op_id': 'op-cancel-concurrent',
    }

    first = asyncio.create_task(_cancel(stack, family.parent, **call))
    holding = asyncio.create_task(backend.holding.wait())
    await asyncio.wait({first, holding}, return_when=asyncio.FIRST_COMPLETED)
    assert holding.done(), 'the first call finished without reaching the held stamp'
    second = asyncio.create_task(_cancel(stack, family.parent, **call))
    await asyncio.sleep(0.2)
    release.set()
    first_result, second_result = await asyncio.wait_for(
        asyncio.gather(first, second), timeout=30,
    )

    assert 'error' not in first_result, first_result
    assert second_result == first_result or second_result.get('late_disposition') is True
    assert second_result.get('no_op') is not True or second_result.get('late_disposition') is True
    assert {child: backend.update_calls[child] for child in (family.spawned, family.dependent)} == {
        family.spawned: 1, family.dependent: 1,
    }
    assert (await stack.read(family.parent))['status'] == 'cancelled'


# The late path (PRD §4.9, rows 13, 14, 28): dispositions for a parent already cancelled.


@dataclass
class LateFamily:
    """Row 13's tasks: P already cancelled, C2 depending on it, C4 spawned from it."""

    parent: str
    dependent: str
    spawned: str
    superseder: str
    unrelated: str


async def _late_family(stack: Stack) -> LateFamily:
    parent = await stack.seed('pending', 'P')
    family = LateFamily(
        parent=parent,
        dependent=await stack.seed('pending', 'C2', dependencies=[parent]),
        spawned=await stack.seed('pending', 'C4', {'spawned_from': int(parent)}),
        superseder=await stack.seed('pending', 'S'),
        unrelated=await stack.seed('pending', 'X'),
    )
    await stack.backend.set_task_status(parent, 'cancelled', stack.root)
    return family


def _assert_late(result: dict[str, Any], parent: str) -> None:
    assert result['success'] is True, result
    assert result['no_op'] is True, result
    assert result['late_disposition'] is True, result
    assert result['task_id'] == parent, result


async def _write_rows(stack: Stack) -> list[dict[str, Any]]:
    """Every journalled write; the per-enumeration external-unchecked audit row is not one."""
    return [
        row for row in await stack.journal.get_stored_ops_since('1970-01-01', limit=10_000)
        if row['operation'] != 'cancel_children_external_unchecked'
    ]


def _repoint_onto(task_id: str) -> dict[str, Any]:
    return {'action': 'repoint', 'onto': [int(task_id)]}


@pytest.mark.asyncio
async def test_a_late_disposition_executes_the_subset_it_names(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    late = await _late_family(stack)

    result = await _cancel(
        stack, late.parent, children={late.dependent: _repoint_onto(late.superseder)},
        agent_id=_CANCELLER,
    )

    _assert_late(result, late.parent)
    assert result['executed'] == [
        {'child': late.dependent, 'action': 'repoint', 'outcome': 'repointed'},
    ]
    assert 'superseded_by_stamped' not in result
    edges = await stack.backend.get_dependency_edges(stack.root)
    assert edges[int(late.dependent)] == [int(late.superseder)]
    repoint = _only_entry(await stack.read(late.dependent))
    assert isinstance(repoint, RepointEntry)
    _assert_canceller_stamp(repoint, stack.ref(late.parent))
    untouched = await stack.read(late.spawned)
    assert untouched['status'] == 'pending'
    assert 'cancel_dispositions' not in (untouched.get('metadata') or {})


@pytest.mark.asyncio
async def test_a_late_superseded_by_is_stamped_on_the_parent(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    late = await _late_family(stack)

    result = await _cancel(
        stack, late.parent, superseded_by=[int(late.superseder)], agent_id=_CANCELLER,
    )

    _assert_late(result, late.parent)
    assert result['superseded_by_stamped'] is True
    assert (await stack.read(late.parent))['metadata']['superseded_by'] == [int(late.superseder)]


@pytest.mark.asyncio
async def test_a_recon_stage_late_call_stamps_children_but_not_the_terminal_parent(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    late = await _late_family(stack)

    result = await _cancel(
        stack, late.parent,
        children={late.spawned: {'action': 'keep'}},
        superseded_by=[int(late.superseder)],
        agent_id='recon-stage-2',
    )

    _assert_late(result, late.parent)
    assert result['executed'] == [{'child': late.spawned, 'action': 'keep', 'outcome': 'stamped'}]
    assert result['superseded_by_stamped'] is False
    assert 'superseded_by' not in ((await stack.read(late.parent)).get('metadata') or {})
    assert _only_entry(await stack.read(late.spawned)).action == 'keep'


@pytest.mark.asyncio
async def test_a_repeated_late_call_changes_nothing(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    late = await _late_family(stack)
    call = {
        'children': {
            late.dependent: _repoint_onto(late.superseder),
            late.spawned: {'action': 'keep'},
        },
        'agent_id': _CANCELLER,
    }

    await _cancel(stack, late.parent, **call)
    written = await _write_rows(stack)
    repeated = await _cancel(stack, late.parent, **call)

    _assert_late(repeated, late.parent)
    assert repeated['executed'] == [
        {'child': late.dependent, 'action': 'repoint', 'outcome': 'unchanged'},
        {'child': late.spawned, 'action': 'keep', 'outcome': 'unchanged'},
    ]
    assert await _write_rows(stack) == written


@pytest.mark.asyncio
async def test_a_late_call_still_refuses_unknown_nested_and_invalid(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    late = await _late_family(stack)
    grandchild = await stack.seed('pending', 'G', dependencies=[late.dependent])
    before = await _snapshot(stack)

    unknown = await _cancel(stack, late.parent, children={late.unrelated: {'action': 'keep'}})
    nested = await _cancel(stack, late.parent, children={late.dependent: {'action': 'moot'}})
    invalid = await _cancel(
        stack, late.parent, children={late.dependent: _repoint_onto(late.parent)},
    )

    _assert_refusal(unknown, 'cancel_children_unknown', late.parent)
    assert unknown['unknown'] == [late.unrelated]
    _assert_refusal(nested, 'cancel_children_nested', late.parent)
    assert [row['id'] for row in nested['grandchildren']] == [int(grandchild)]
    _assert_refusal(invalid, 'cancel_children_invalid', late.parent)
    assert invalid['reason_code'] == 'target_is_parent'
    assert await _snapshot(stack) == before


@pytest.mark.asyncio
async def test_a_late_call_does_not_hold_the_project_write_lock(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    late = await _late_family(stack)

    result, renamed = await asyncio.wait_for(
        asyncio.gather(
            _cancel(
                stack, late.parent,
                children={late.dependent: _repoint_onto(late.superseder)},
                superseded_by=[int(late.superseder)],
                agent_id=_CANCELLER,
            ),
            stack.interceptor.update_task(late.unrelated, stack.root, title='X renamed'),
        ),
        timeout=30,
    )

    _assert_late(result, late.parent)
    assert result['superseded_by_stamped'] is True
    assert 'error' not in renamed, renamed
    assert (await stack.read(late.unrelated))['title'] == 'X renamed'


@pytest.mark.asyncio
async def test_a_bare_cancel_of_a_cancelled_task_keeps_the_same_status_no_op(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    late = await _late_family(stack)

    result = await _cancel(stack, late.parent)

    assert result == {'success': True, 'no_op': True, 'task_id': late.parent}


# Comma-separated cancels and commit_planning (PRD §4.10, rows 7-9).


def _per_id(result: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {str(one['task_id']): one['result'] for one in result['results']}


@pytest.mark.asyncio
@pytest.mark.parametrize('carried', ['children', 'superseded_by', 'co_cancelled'])
async def test_dispositions_on_a_csv_cancel_are_refused(
    build_stack: StackBuilder, carried: str,
) -> None:
    stack = await build_stack()
    family = await _family(stack)
    other = await stack.seed('pending', 'Q')
    batch = f'{family.parent},{other}'
    args: dict[str, Any] = {
        'children': {'children': {family.spawned: {'action': 'keep'}}},
        'superseded_by': {'superseded_by': [int(family.superseder)]},
        'co_cancelled': {'co_cancelled': [int(family.spawned)]},
    }[carried]
    before = await _snapshot(stack)

    result = await _cancel(stack, batch, **args)

    _assert_refusal(result, 'cancel_children_invalid', batch)
    assert (result['reason_code'], result['field']) == ('csv_not_allowed', 'task_id')
    assert await _snapshot(stack) == before


@pytest.mark.asyncio
async def test_a_csv_cancel_of_a_parent_and_its_child_co_cancels_the_child(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C1', dependencies=[parent])

    result = await _cancel(stack, f'{parent},{child}', agent_id=_CANCELLER)

    assert result['success'] is True, result
    assert {task: (await stack.read(task))['status'] for task in (parent, child)} == {
        parent: 'cancelled', child: 'cancelled',
    }
    co = _only_entry(await stack.read(child))
    assert co.action == 'co_cancelled'
    _assert_canceller_stamp(co, stack.ref(parent))


@pytest.mark.asyncio
async def test_a_csv_member_with_undispositioned_children_is_refused_alone(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])
    other = await stack.seed('pending', 'Q')

    result = await _cancel(stack, f'{parent},{other}')

    assert result['success'] is False, result
    per_id = _per_id(result)
    _assert_refusal(per_id[parent], 'cancel_children_undispositioned', parent)
    assert per_id[parent]['undispositioned'] == [dependent]
    assert 'singly' in per_id[parent]['hint'], per_id[parent]['hint']
    assert (await stack.read(parent))['status'] == 'pending'
    assert (await stack.read(other))['status'] == 'cancelled'


@pytest.mark.asyncio
async def test_a_csv_cancel_is_order_independent(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C1', dependencies=[parent])

    result = await _cancel(stack, f'{child},{parent}')

    assert result['success'] is True, result
    assert _per_id(result)[parent]['already_terminal'] == [child]
    assert (await stack.read(parent))['status'] == 'cancelled'


@pytest.mark.asyncio
async def test_commit_planning_cancels_a_planned_parent_with_its_planned_child(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()

    async def birth(title: str) -> str:
        born = await stack.call(
            'submit_task', title=title, description=f'{title} body', planning_mode=True,
            agent_id=_CANCELLER,
        )
        assert born.get('status') == 'deferred', born
        return str(born['task_id'])

    parent = await birth('planned P')
    child = await birth('planned C1')
    await stack.call('add_dependency', id=child, depends_on=parent)

    result = await stack.call(
        'commit_planning', task_ids=f'{parent},{child}', target_status='cancelled',
    )

    assert result['success'] is True, result
    assert {task: (await stack.read(task))['status'] for task in (parent, child)} == {
        parent: 'cancelled', child: 'cancelled',
    }


# Observe mode, large maps and the hot-reload consumer (PRD §4.4, §4.14, rows 30-31).


async def _would_refuse_rows(stack: Stack) -> list[dict[str, Any]]:
    return await stack.journal_rows('cancel_children_would_refuse')


@pytest.mark.asyncio
async def test_observe_mode_allows_an_undispositioned_cancel_and_journals_it_once(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(enforce=False)
    parent = await stack.seed('pending', 'P')
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])

    result = await _cancel(stack, parent, agent_id=_CANCELLER)

    assert 'error' not in result, result
    assert (await stack.read(parent))['status'] == 'cancelled'
    [row] = await _would_refuse_rows(stack)
    assert row['success'] in (1, True)
    assert not row['error']
    assert row['agent_id'] == _CANCELLER
    payload = json.loads(row['params'])
    assert payload['error'] == 'cancel_children_undispositioned'
    assert payload['task_id'] == parent
    assert payload['undispositioned'] == [dependent]
    assert [child['id'] for child in payload['children']] == [int(dependent)]
    assert 'unchanged' not in payload['hint']
    assert 'executed' not in payload


@pytest.mark.asyncio
async def test_observe_mode_still_validates_and_executes_a_supplied_map(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(enforce=False)
    family = await _family(stack)

    unknown = await _cancel(stack, family.parent, children={family.unrelated: {'action': 'keep'}})
    kept = await _cancel(
        stack, family.parent, children={family.spawned: {'action': 'keep'}}, agent_id=_CANCELLER,
    )
    view = await stack.call('get_cancel_children', id=family.parent)

    _assert_refusal(unknown, 'cancel_children_unknown', family.parent)
    assert 'error' not in kept, kept
    assert _only_entry(await stack.read(family.spawned)).action == 'keep'
    assert (await stack.read(family.parent))['status'] == 'cancelled'
    assert [json.loads(row['params'])['undispositioned'] for row in await _would_refuse_rows(stack)] == [
        [family.dependent],
    ]
    assert view['enforce'] is False


@pytest.mark.asyncio
async def test_a_large_family_is_capped_in_the_refusal_but_never_in_the_map(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    children = [
        await stack.seed('pending', f'child {n}', {'spawned_from': int(parent)})
        for n in range(75)
    ]

    refused = await _cancel(stack, parent)
    accepted = await _cancel(
        stack, parent, children={child: {'action': 'keep'} for child in children},
        agent_id=_CANCELLER,
    )

    _assert_refusal(refused, 'cancel_children_undispositioned', parent)
    assert (len(refused['children']), refused['children_total']) == (50, 75)
    assert (len(refused['undispositioned']), refused['undispositioned_total']) == (50, 75)
    assert 'error' not in accepted, accepted
    assert (len(accepted['executed']), accepted['executed_total']) == (50, 75)
    assert (await stack.read(parent))['status'] == 'cancelled'
    for child in children:
        assert _only_entry(await stack.read(child)).action == 'keep', child


@pytest.mark.asyncio
async def test_a_hot_reload_turns_enforcement_on_without_a_rebuild(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(enforce=False)
    parent = await stack.seed('pending', 'P')
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])
    fresh = FusedMemoryConfig()
    fresh.cancel_children.enforce = True

    report = apply_reload(stack.config, fresh)
    result = await _cancel(stack, parent)

    assert report['applied'] == {'cancel_children.enforce': {'old': False, 'new': True}}
    _assert_refusal(result, 'cancel_children_undispositioned', parent)
    assert result['undispositioned'] == [dependent]
    assert (await stack.read(parent))['status'] == 'pending'


@pytest.mark.asyncio
async def test_a_childless_cancel_answers_as_it_always_did(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    task = await stack.seed('pending', 'lonely')

    result = await _cancel(stack, task)

    assert 'error' not in result, result
    assert not {'executed', 'defaulted_keep', 'already_terminal'} & result.keys(), result
    assert await _would_refuse_rows(stack) == []
    assert (await stack.read(task))['status'] == 'cancelled'


@pytest.mark.asyncio
async def test_an_unreadable_known_root_does_not_break_a_bare_observe_cancel(
    build_stack: StackBuilder, monkeypatch: pytest.MonkeyPatch,
) -> None:
    stack = await build_stack(enforce=False)
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, f'{stack.root},/nonexistent/stale_proj')
    parent = await stack.seed('pending', 'P')
    await stack.seed('pending', 'C2', dependencies=[parent])

    result = await _cancel(stack, parent, agent_id=_CANCELLER)

    assert 'error' not in result, result
    assert (await stack.read(parent))['status'] == 'cancelled'


@pytest.mark.asyncio
async def test_an_unreadable_known_root_does_not_break_an_executed_map(
    build_stack: StackBuilder, monkeypatch: pytest.MonkeyPatch,
) -> None:
    stack = await build_stack()
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, f'{stack.root},/nonexistent/stale_proj')
    parent = await stack.seed('pending', 'P')
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])

    result = await _cancel(
        stack, parent, children={dependent: {'action': 'moot'}}, agent_id=_CANCELLER,
    )

    assert 'error' not in result, result
    assert result['executed'] == [{'child': dependent, 'action': 'moot', 'outcome': 'cancelled'}]
    assert (await stack.read(parent))['status'] == 'cancelled'


@pytest.mark.asyncio
@pytest.mark.parametrize('pad', [' {}', '{} ', ' {} '])
async def test_a_padded_id_is_gated_like_the_bare_id(build_stack: StackBuilder, pad: str) -> None:
    stack = await build_stack()
    family = await _family(stack)

    result = await _cancel(stack, pad.format(family.parent))

    _assert_refusal(result, 'cancel_children_undispositioned', family.parent)
    assert (await stack.read(family.parent))['status'] == 'pending'


@pytest.mark.asyncio
@pytest.mark.parametrize('enforce', [True, False])
async def test_mooting_a_repointed_child_with_live_children_is_nested(
    build_stack: StackBuilder, enforce: bool,
) -> None:
    stack = await build_stack(enforce=enforce)
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C', dependencies=[parent])
    grandchild = await stack.seed('pending', 'G', dependencies=[child])
    superseder = await stack.seed('pending', 'S')
    repointed = await _cancel(
        stack, parent, children={child: {'action': 'repoint', 'onto': [int(superseder)]}},
    )
    assert 'error' not in repointed, repointed

    result = await _cancel(stack, parent, children={child: {'action': 'moot'}})

    _assert_refusal(result, 'cancel_children_nested', parent)
    assert result['child'] == child
    assert [row['id'] for row in result['grandchildren']] == [int(grandchild)]
    assert (await stack.read(child))['status'] == 'pending'



@pytest.mark.asyncio
async def test_a_phantom_root_keeps_the_readable_projects_external_dependents(
    build_stack: StackBuilder, monkeypatch: pytest.MonkeyPatch,
) -> None:
    stack = await build_stack(other_projects=1)
    other = stack.others[0]
    monkeypatch.setenv(
        KNOWN_PROJECT_ROOTS_ENV, f'{stack.root},{other.root},/nonexistent/stale_proj',
    )
    parent = await stack.seed('pending', 'P')
    superseder = await stack.seed('pending', 'S')
    external = await other.seed('pending', 'B child', {'external_deps': [stack.ref(parent)]})

    view = await stack.call('get_cancel_children', id=parent)

    assert view['external_dependents_checked'] is False
    assert [row['id'] for row in view['children']] == [int(external)]

    result = await _cancel(stack, parent, children={
        other.ref(external): {'action': 'repoint', 'onto': [int(superseder)]},
    })

    assert 'error' not in result, result
    assert result['executed'] == [
        {'child': other.ref(external), 'action': 'repoint', 'outcome': 'repointed'},
    ]
    assert (await stack.read(parent))['status'] == 'cancelled'
