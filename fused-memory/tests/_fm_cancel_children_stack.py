"""A real fused-memory stack for the cancel-with-children rows, imported by name.

The stack is a real SQLite task store, write journal, event buffer and ticket store behind
a real TaskInterceptor and the real MCP tools, over throwaway git main checkouts. Fault and
delay injection is a SqliteTaskBackend or WriteJournal subclass built through its public
constructor; nothing private is patched. Lives outside conftest.py under the convention
stated in _fm_helpers' module docstring.
"""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

from _fm_git_repos import _init_git_repo
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.cancel_dispositions import (
    CancelDispositionEntryVariant,
    ChildDisposition,
    DispositionSource,
    entries_to_json,
    stamp_entry,
)
from shared.project_layout import escalation_queue_dir

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.backends.task_backend_types import StatusWriteNotPersistedResult
from fused_memory.config.schema import FusedMemoryConfig, TaskmasterConfig
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.ticket_store import TicketStore
from fused_memory.models.reconciliation import ReconciliationEvent, ReconciliationRun, RunStatus
from fused_memory.models.scope import resolve_project_id
from fused_memory.recon_state.backlog_policy import BacklogPolicy
from fused_memory.recon_state.event_buffer import EventBuffer
from fused_memory.recon_state.journal import ReconciliationJournal
from fused_memory.reconciliation.targeted import TargetedReconciler
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.write_journal import WriteJournal

EVENT_PEEK_LIMIT = 1000
RUN_PAGE = 10_000
SETTLE_ROUND_LIMIT = 10
CHECKOUT_FILE = 'seed.txt'
"""The one file every checkout's main holds, for rows that declare a file present on main."""

STAMPED_AT = datetime(2026, 11, 10, tzinfo=UTC)
"""The stamped_at of every entry canceller_entry builds."""

BackendFactory = Callable[[TaskmasterConfig], SqliteTaskBackend]
JournalFactory = Callable[[Path], WriteJournal]


def git_main_checkout(root: Path) -> str:
    """A real main checkout, so the tool layer's project_root resolution runs unpatched."""
    _init_git_repo(root)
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
    ticket_store: TicketStore
    others: list[Project] = field(default_factory=list)
    reconciler: TargetedReconciler | None = None
    known_projects: dict[str, str] | None = None
    """The map the server's refile tools hold, by reference: a test may drop a project from it."""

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
        buffered = await self.event_buffer.peek_buffered(self.project_id, EVENT_PEEK_LIMIT)
        return [event for event in buffered if event.type == event_type]

    def pending_escalations(self) -> list[Escalation]:
        return EscalationQueue(escalation_queue_dir(self.root)).get_pending()

    async def reconcile_runs(self) -> list[ReconciliationRun]:
        """Every reconcile run the stack's backstop recorded, across all its projects."""
        if self.reconciler is None:
            return []
        return [
            run
            for known in (self.project, *self.others)
            for run in await self.reconciler.journal.get_recent_runs(known.project_id, RUN_PAGE)
        ]

    async def reconciled(self) -> list[str]:
        """The trigger_reason of every reconcile run, e.g. ``task_cancelled:<id>``."""
        return [run.trigger_reason for run in await self.reconcile_runs()]

    async def settle(self) -> None:
        """Await the interceptor's background work, and what that work spawns, until a drain
        records no new reconcile run; then require every run to have completed.

        The backstop chains: a parent's sweep late-moots a child, whose own reconcile is
        spawned inside the drain that ran the sweep. drain() only logs a task that raised, and
        reconcile_task journals a crash as 'failed', so without the completion check a backstop
        that crashed reads exactly like one that found nothing to file."""
        recorded = -1
        for _ in range(SETTLE_ROUND_LIMIT):
            await self.interceptor.drain()
            runs = await self.reconcile_runs()
            if len(runs) == recorded:
                unfinished = [
                    (run.trigger_reason, run.status) for run in runs
                    if run.status != RunStatus.completed
                ]
                assert unfinished == [], unfinished
                return
            recorded = len(runs)
        raise AssertionError(f'reconciles still being spawned after {SETTLE_ROUND_LIMIT} drains')


StackBuilder = Callable[..., Awaitable[Stack]]


def canceller_entry(disposition: dict[str, Any], parent_ref: str) -> CancelDispositionEntryVariant:
    """*disposition* as the entry a canceller named 'tester' stamps for *parent_ref*."""
    return stamp_entry(
        ChildDisposition.model_validate(disposition).root,
        parent=parent_ref,
        stamped_at=STAMPED_AT,
        stamped_by='tester',
        source=DispositionSource.CANCELLER,
    )


async def stamp_entries(stack: Stack, task_id: str, *entries: CancelDispositionEntryVariant) -> None:
    """Write *entries* as the task's cancel_dispositions straight to the store, gates bypassed."""
    await stack.backend.update_task(
        task_id, stack.root,
        metadata=json.dumps({'cancel_dispositions': entries_to_json(entries)}),
        metadata_mode='merge',
    )


STAMPED_KEYS = frozenset({'cancel_dispositions', 'cancel_reason'})
"""The metadata keys whose presence makes a task count as stamped in a StoreSnapshot."""


@dataclass(frozen=True)
class StoreSnapshot:
    """Every task's status, every dependency edge, and the ids carrying a STAMPED_KEYS key."""

    statuses: dict[str, str]
    edges: dict[int, list[int]]
    stamped: frozenset[str]


async def store_snapshot(stack: Stack) -> StoreSnapshot:
    tasks = (await stack.backend.get_tasks(stack.root))['tasks']
    return StoreSnapshot(
        statuses={str(task['id']): task['status'] for task in tasks},
        edges=await stack.backend.get_dependency_edges(stack.root),
        stamped=frozenset(
            str(task['id']) for task in tasks
            if STAMPED_KEYS & set(task.get('metadata') or {})
        ),
    )


async def assert_nothing_written(stack: Stack, before: StoreSnapshot, parent: str) -> None:
    """The store still reads *before*, nothing in it was stamped, and *parent* never moved."""
    assert await store_snapshot(stack) == before
    assert before.stamped == frozenset()
    assert [
        event for event in await stack.events('task_status_changed')
        if event.payload.get('task_id') == parent
    ] == []


class StackFactory:
    """Builds Stacks under one directory; close() closes every one it built."""

    def __init__(self, base: Path) -> None:
        self._base = base
        self._closers: list[Callable[[], Awaitable[None]]] = []
        self._built = 0

    async def build(
        self,
        *,
        backend_factory: BackendFactory = SqliteTaskBackend,
        journal_factory: JournalFactory = WriteJournal,
        other_projects: int = 0,
        register_roots: bool = False,
        backstop: bool = False,
        reason_enforce: bool = False,
        curator: bool = True,
    ) -> Stack:
        """The factories let a test inject a subclass; ``other_projects`` adds that many more
        git checkouts served by the same store, and ``register_roots`` names every project's
        root in a BacklogPolicy through register_known_project_roots and hands the same map to
        create_mcp_server as ``known_projects`` (the refile tools read it). ``backstop`` wires a
        TargetedReconciler both ways as server/main.py does, so a cancel's own post-write
        reconcile runs the backstop sweep and the sweep's writes re-enter the interceptor.
        ``reason_enforce`` sets the stack config's ``cancel_reason.enforce`` (task 8264), so
        a cancel that names no ``cancel_reason`` is refused. The default is off whatever the
        tracked config.yaml ships (on since task 14073), so a stack built with the default lets a
        reasonless cancel land; pass ``reason_enforce=True`` to model production.
        ``curator=False`` turns the curator off: its corpus lives in Qdrant, which a medium
        test may not reach, so a planning commit's best-effort indexing is then a no-op."""
        base = self._base / f'stack{self._built}'
        self._built += 1
        base.mkdir()
        root = git_main_checkout(base / 'proja')
        backend = backend_factory(TaskmasterConfig(project_root=root))
        await backend.start()
        self._closers.append(backend.close)
        others = [
            Project(git_main_checkout(base / f'proj{chr(ord("b") + n)}'), backend)
            for n in range(other_projects)
        ]
        event_buffer = EventBuffer(db_path=base / 'events.db', buffer_size_threshold=100)
        await event_buffer.initialize()
        self._closers.append(event_buffer.close)
        journal = journal_factory(base / 'wj')
        await journal.initialize()
        self._closers.append(journal.close)
        ticket_store = TicketStore(base / 'tickets.db')
        await ticket_store.initialize()
        self._closers.append(ticket_store.close)
        config = FusedMemoryConfig()
        config.cancel_reason.enforce = reason_enforce
        config.curator.enabled = curator
        project = Project(root, backend)
        policy: BacklogPolicy | None = None
        known_projects: dict[str, str] | None = None
        if register_roots:
            known_projects = {known.project_id: known.root for known in (project, *others)}
            policy = BacklogPolicy(event_buffer, None, hard_limit=1_000_000)
            policy.register_known_project_roots(known_projects)
        reconciler: TargetedReconciler | None = None
        if backstop:
            recon_journal = ReconciliationJournal(base / 'recon')
            await recon_journal.initialize()
            self._closers.append(recon_journal.close)
            reconciler = TargetedReconciler(
                AsyncMock(), backend, recon_journal, config, event_buffer=event_buffer,
                escalation_queue_factory=EscalationQueue, usage_gate=None,
            )
        interceptor = TaskInterceptor(
            backend, reconciler, event_buffer, config=config, backlog_policy=policy,
            ticket_store=ticket_store,
        )
        if reconciler is not None:
            reconciler.task_interceptor = interceptor
        interceptor.set_write_journal(journal)
        self._closers.append(interceptor.close)
        return Stack(
            project=project,
            interceptor=interceptor,
            journal=journal,
            event_buffer=event_buffer,
            config=config,
            server=create_mcp_server(
                AsyncMock(), task_interceptor=interceptor, known_projects=known_projects,
            ),
            ticket_store=ticket_store,
            others=others,
            reconciler=reconciler,
            known_projects=known_projects,
        )

    async def close(self) -> None:
        while self._closers:
            await self._closers.pop()()


class ScriptedBackend(SqliteTaskBackend):
    """A real store whose child writes a test can fail, hold, or follow with one more write."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.fail_for: set[str] = set()
        self.hold_update: dict[str, asyncio.Event] = {}
        self.holding = asyncio.Event()
        self.after_update: dict[str, Callable[[], Awaitable[Any]]] = {}
        self.update_calls: Counter[str] = Counter()
        self.lose_status_for: set[str] = set()
        self.lose_next_status: set[tuple[str, str]] = set()
        """Each (project_root, status) loses its next status write, then is disarmed."""
        self.fail_read_for: set[str] = set()
        self.fail_update_for: set[str] = set()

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

    def _loses_status(self, task_id: str, status: str, project_root: str) -> bool:
        armed = (project_root, status)
        if armed in self.lose_next_status:
            self.lose_next_status.discard(armed)
            return True
        return task_id in self.lose_status_for

    async def set_task_status(
        self, task_id: str, status: str, project_root: str, tag: str | None = None,
        **kwargs: Any,
    ) -> Any:
        if self._loses_status(task_id, status, project_root):
            return await self._not_persisted(task_id, status, project_root, tag)
        return await super().set_task_status(task_id, status, project_root, tag, **kwargs)

    async def set_status_and_stamp_audit(
        self, task_id: str, status: str, project_root: str, tag: str | None = None,
        **kwargs: Any,
    ) -> Any:
        if self._loses_status(task_id, status, project_root):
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
        if task_id in self.fail_update_for:
            raise RuntimeError(f'injected update_task failure for task {task_id}')
        if (held := self.hold_update.get(task_id)) is not None:
            self.holding.set()
            await held.wait()
        result = await super().update_task(task_id, project_root, *args, **kwargs)
        self.update_calls[task_id] += 1
        if (follow := self.after_update.pop(task_id, None)) is not None:
            await follow()
        return result


def scripted(stack: Stack) -> ScriptedBackend:
    assert isinstance(stack.backend, ScriptedBackend)
    return stack.backend


class LookupRecordingJournal(WriteJournal):
    """A real write journal that records each idempotency lookup and whether it hit."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.lookups: list[tuple[str, bool]] = []
        self._looked_up = asyncio.Event()

    async def get_idempotent_result(self, client_op_id: str) -> dict | None:
        result = await super().get_idempotent_result(client_op_id)
        self.lookups.append((client_op_id, result is not None))
        self._looked_up.set()
        return result

    def hits(self, client_op_id: str) -> list[bool]:
        """Whether each lookup of *client_op_id* hit, in the order they were made."""
        return [hit for op, hit in self.lookups if op == client_op_id]

    async def wait_for_lookups(self, client_op_id: str, count: int) -> None:
        while len(self.hits(client_op_id)) < count:
            self._looked_up.clear()
            await self._looked_up.wait()


def recording_journal(stack: Stack) -> LookupRecordingJournal:
    assert isinstance(stack.journal, LookupRecordingJournal)
    return stack.journal
