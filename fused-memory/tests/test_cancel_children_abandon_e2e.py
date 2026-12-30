"""resolve_issue(action='abandon') through a real Harness onto the real cancel-children gate
(task 8147, ζ).

Rows 20-23, 33 and 34 of plans/cancel-with-children-prd.md §6 run integrated: the escalation
server's resolve_issue on a worker thread, the Harness's pre-flight probe on the loop, the
queue's resolve callback, the Harness's abandon arm and cascade and its Scheduler's refusal
mapping, then fused-memory's gate, executor and backstop. The one substituted seam is the MCP
wire: the Harness's own Scheduler dispatches straight to the stack's tool manager, in the
JSON-RPC text-content envelope the wire carries. The project's one escalation queue serves the
abandon and the backstop's residue, as in production.

The Harness is wired without start(), as orchestrator/tests/test_abandon_preflight.py::_rig
wires it. The queue's resolve callback is hopped onto the loop, the path
Harness._on_escalation_resolved names for in-loop callers, so the abandon's work lands in the
Harness's background tasks and can be awaited rather than slept on.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_cancel_children_stack import Stack, StackFactory
from escalation.models import Escalation, ResolutionEvent
from escalation.queue import EscalationQueue
from escalation.server import create_server
from escalation.store_identity import StoreIdentity
from fastmcp import FastMCP
from fastmcp.tools.function_tool import FunctionTool
from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness
from reconciliation.orchestrator_lock_fixtures import write_orchestrator_lock
from shared.cancel_dispositions import (
    CancelDispositionEntryVariant,
    ChildRow,
    InvalidEntries,
    RepointEntry,
    parse_entries,
)
from shared.project_layout import escalation_queue_dir
from shared.task_transitions import ActorClass

pytestmark = pytest.mark.medium

_KEEP = {'action': 'keep'}


@dataclass
class _ToolBridge:
    """The MCP wire in process: every Scheduler dispatch goes to the stack's tool manager."""

    stack: Stack
    calls: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    before: dict[str, Callable[[], Awaitable[None]]] = field(default_factory=dict)
    _request_id: int = 0

    async def dispatch(self, name: str, arguments: dict, *, timeout: float = 15) -> dict:
        if (hook := self.before.pop(name, None)) is not None:
            await hook()
        self.calls.append((name, dict(arguments)))
        raw = await self.stack.server._tool_manager.call_tool(name, arguments)
        self._request_id += 1
        return {
            'jsonrpc': '2.0',
            'id': self._request_id,
            'result': {'content': [{'type': 'text', 'text': json.dumps(raw)}]},
        }

    def cancels(self) -> list[str]:
        """The task id of every set_task_status the Scheduler sent, in order."""
        return [arguments['id'] for name, arguments in self.calls if name == 'set_task_status']


@dataclass
class _Rig:
    stack: Stack
    harness: Harness
    bridge: _ToolBridge
    queue: EscalationQueue
    server: FastMCP

    def submit(self, task_id: str, *, level: int, members: Sequence[str] = ()) -> Escalation:
        record = Escalation(
            id=self.queue.make_id(task_id),
            task_id=task_id,
            agent_role='escalation-watcher-auto' if level == 2 else 'steward',
            severity='blocking',
            category='design_concern',
            summary='abandon e2e',
            level=level,
            members=list(members),
        )
        self.queue.submit(record)
        return record

    async def abandon(self, escalation_id: str, **kwargs: Any) -> dict[str, Any]:
        """resolve_issue(action='abandon') on a worker thread, then everything it set going."""
        tool = await self.server.get_tool('resolve_issue')
        assert isinstance(tool, FunctionTool)
        result = await asyncio.to_thread(
            tool.fn, escalation_id=escalation_id, resolution='superseded',
            resolution_class='actionable', action='abandon', **kwargs,
        )
        while self.harness._background_tasks:
            await asyncio.gather(*list(self.harness._background_tasks))
        await self.stack.settle()
        return result

    def record(self, escalation_id: str) -> Escalation:
        record = self.queue.get(escalation_id)
        assert record is not None, escalation_id
        return record


@pytest_asyncio.fixture
async def rig(tmp_path: Path) -> AsyncIterator[_Rig]:
    factory = StackFactory(tmp_path)
    try:
        stack = await factory.build(backstop=True)
        root = Path(stack.root)
        write_orchestrator_lock(root, f'PID {os.getpid()} started 2026-12-07T00:00:00+00:00')
        harness = Harness(OrchestratorConfig(project_root=root))
        try:
            bridge = _ToolBridge(stack)
            harness.scheduler.dispatch_tool = bridge.dispatch
            harness.scheduler.finish_startup()
            loop = asyncio.get_running_loop()
            harness._loop = loop
            queue = EscalationQueue(escalation_queue_dir(root))
            harness._escalation_queue = queue

            def resolved_on_the_loop(event: ResolutionEvent) -> None:
                loop.call_soon_threadsafe(harness._on_escalation_resolved, event)

            queue.set_resolve_callback(resolved_on_the_loop)
            server = create_server(
                queue,
                harness=harness,
                startup_sweep=False,
                store_identity=StoreIdentity(
                    kind='project', queue_dir=queue.queue_dir, project_id=stack.project_id,
                    project_root=root,
                ),
            )
            yield _Rig(stack, harness, bridge, queue, server)
        finally:
            await harness.scheduler.aclose()
    finally:
        await factory.close()


def _entries(task: dict[str, Any]) -> tuple[CancelDispositionEntryVariant, ...]:
    parsed = parse_entries((task.get('metadata') or {}).get('cancel_dispositions'))
    assert not isinstance(parsed, InvalidEntries), parsed
    return parsed


def _only_entry(task: dict[str, Any]) -> CancelDispositionEntryVariant:
    [entry] = _entries(task)
    return entry


def _rows(record: Escalation) -> list[ChildRow]:
    return [ChildRow.model_validate(row) for row in record.cancel_children or []]


async def _status_writes(stack: Stack) -> list[dict[str, Any]]:
    return [json.loads(row['params']) for row in await stack.journal_rows('set_task_status')]


async def _statuses(stack: Stack, *tasks: str) -> dict[str, str]:
    return {task: (await stack.read(task))['status'] for task in tasks}


# Row 20: the pre-flight refuses an undispositioned abandon before anything is written.


@pytest.mark.asyncio
async def test_an_undispositioned_abandon_is_refused_before_the_record_closes(rig: _Rig) -> None:
    stack = rig.stack
    parent = await stack.seed('blocked', 'P')
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])
    head = rig.submit(parent, level=2)

    result = await rig.abandon(head.id)

    assert (result['code'], result['error']) == (
        'cancel_children_undispositioned', 'cancel_children_undispositioned',
    )
    assert result['undispositioned'] == [dependent]
    assert rig.record(head.id).status == 'pending'
    assert (await stack.read(parent))['status'] == 'blocked'
    assert rig.bridge.cancels() == []
    assert [write for write in await _status_writes(stack) if write['task_id'] == parent] == []


# Row 21: an abandon carrying a map cancels the parent through the gate with it.


@pytest.mark.asyncio
async def test_an_abandon_with_a_map_cancels_through_the_gate(rig: _Rig) -> None:
    stack = rig.stack
    parent = await stack.seed('blocked', 'P')
    superseder = await stack.seed('pending', 'S')
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])
    head = rig.submit(parent, level=2)
    repoint = {'action': 'repoint', 'onto': [int(superseder)]}

    result = await rig.abandon(
        head.id, children={dependent: repoint}, superseded_by=[int(superseder)],
    )

    assert 'code' not in result, result
    archived = rig.record(head.id)
    assert archived.status == 'dismissed'
    assert archived.children is not None
    assert {key: (value['action'], value['onto']) for key, value in archived.children.items()} == {
        dependent: ('repoint', [int(superseder)]),
    }
    assert archived.superseded_by == [int(superseder)]
    cancelled = await stack.read(parent)
    assert cancelled['status'] == 'cancelled'
    assert cancelled['metadata']['superseded_by'] == [int(superseder)]
    edges = await stack.backend.get_dependency_edges(stack.root)
    assert edges[int(dependent)] == [int(superseder)]
    entry = _only_entry(await stack.read(dependent))
    assert isinstance(entry, RepointEntry)
    assert (entry.parent, entry.onto) == (stack.ref(parent), (int(superseder),))
    assert f'task_cancelled:{parent}' in await stack.reconciled()
    assert stack.pending_escalations() == []


# Row 22: a cascade's flat map is split so each parent's cancel carries only its own keys.


@dataclass(frozen=True)
class _TwoFamilies:
    parent: str
    child: str
    other: str
    other_child: str
    member_ids: tuple[str, str]
    head: Escalation


async def _two_families(rig: _Rig) -> _TwoFamilies:
    stack = rig.stack
    parent = await stack.seed('blocked', 'P')
    child = await stack.seed('pending', 'C2', dependencies=[parent])
    other = await stack.seed('blocked', 'Q')
    other_child = await stack.seed('pending', 'D1', dependencies=[other])
    member_ids = (rig.submit(parent, level=1).id, rig.submit(other, level=1).id)
    head = rig.submit(parent, level=2, members=member_ids)
    return _TwoFamilies(parent, child, other, other_child, member_ids, head)


@pytest.mark.asyncio
async def test_a_cascade_abandon_gives_each_parent_its_own_keys(rig: _Rig) -> None:
    stack = rig.stack
    family = await _two_families(rig)

    result = await rig.abandon(
        family.head.id, children={family.child: _KEEP, family.other_child: _KEEP},
    )

    assert 'code' not in result, result
    assert await _statuses(stack, family.parent, family.other) == {
        family.parent: 'cancelled', family.other: 'cancelled',
    }
    for child, parent in ((family.child, family.parent), (family.other_child, family.other)):
        kept = _only_entry(await stack.read(child))
        assert (kept.action, kept.parent) == ('keep', stack.ref(parent)), child
    reconciled = await stack.reconciled()
    for parent in (family.parent, family.other):
        assert f'task_cancelled:{parent}' in reconciled, reconciled
    assert stack.pending_escalations() == []


@pytest.mark.asyncio
async def test_a_cascade_key_outside_every_family_is_refused_before_any_record_closes(
    rig: _Rig,
) -> None:
    stack = rig.stack
    family = await _two_families(rig)
    unrelated = await stack.seed('pending', 'X')

    result = await rig.abandon(family.head.id, children={
        family.child: _KEEP, family.other_child: _KEEP, unrelated: _KEEP,
    })

    assert result['code'] == 'cancel_children_unknown'
    assert result['unknown'] == [unrelated]
    for escalation_id in (family.head.id, *family.member_ids):
        assert rig.record(escalation_id).status == 'pending', escalation_id
    assert await _statuses(stack, family.parent, family.other) == {
        family.parent: 'blocked', family.other: 'blocked',
    }
    assert rig.bridge.cancels() == []


# Row 23: a dependent landing between the pre-flight and the harness's write is re-filed.


@pytest.mark.asyncio
async def test_a_dependent_landing_after_the_preflight_is_refiled_for_a_human(rig: _Rig) -> None:
    stack = rig.stack
    parent = await stack.seed('blocked', 'P')
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])
    latecomer = await stack.seed('pending', 'D')
    head = rig.submit(parent, level=2)

    async def land_the_latecomer() -> None:
        added = await stack.call('add_dependency', id=latecomer, depends_on=parent)
        assert 'error' not in added, added

    rig.bridge.before['set_task_status'] = land_the_latecomer

    result = await rig.abandon(head.id, children={dependent: _KEEP})

    assert 'code' not in result, result
    assert (await stack.read(parent))['status'] == 'blocked'
    [refiled] = stack.pending_escalations()
    assert (refiled.task_id, refiled.level, refiled.category) == (parent, 2, 'scope_violation')
    assert refiled.agent_role.startswith('harness-'), refiled.agent_role
    assert refiled.suggested_action == '/cancel-with-children'
    assert latecomer in {str(row.id) for row in _rows(refiled)}


# Row 33: abandoning the residue record of an already-cancelled parent is refused.


@pytest.mark.asyncio
async def test_abandoning_the_residue_record_of_a_cancelled_parent_is_refused(rig: _Rig) -> None:
    stack = rig.stack
    assert stack.reconciler is not None
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C2', {'spawned_from': parent})
    await stack.backend.set_task_status(parent, 'cancelled', stack.root, actor=ActorClass.HUMAN)
    await stack.reconciler.reconcile_task(
        task_id=parent, transition='cancelled', project_id=stack.project_id,
        project_root=stack.root, task_before=await stack.read(parent),
    )
    [residue] = stack.pending_escalations()

    result = await rig.abandon(residue.id, children={child: _KEEP})

    assert (result['code'], result['status']) == ('cancel_children_parent_terminal', 'cancelled')
    assert rig.record(residue.id).status == 'pending'
    assert 'cancel_dispositions' not in ((await stack.read(child)).get('metadata') or {})


# Row 34: a cascade member that is the head's child is cancelled before its parent.


@pytest.mark.asyncio
async def test_a_cascade_member_on_a_child_lands_before_its_parent(rig: _Rig) -> None:
    stack = rig.stack
    parent = await stack.seed('blocked', 'P')
    member_child = await stack.seed('blocked', 'C1', {'spawned_from': parent})
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])
    member = rig.submit(member_child, level=1)
    head = rig.submit(parent, level=2, members=[member.id])

    result = await rig.abandon(head.id, children={dependent: _KEEP})

    assert 'code' not in result, result
    assert await _statuses(stack, parent, member_child) == {
        parent: 'cancelled', member_child: 'cancelled',
    }
    cancels = [
        write['task_id'] for write in await _status_writes(stack)
        if write['status'] == 'cancelled' and write['task_id'] in {parent, member_child}
    ]
    assert cancels == [member_child, parent]
    assert 'cancel_dispositions' not in ((await stack.read(member_child)).get('metadata') or {})
    kept = _only_entry(await stack.read(dependent))
    assert (kept.action, kept.parent) == ('keep', stack.ref(parent))
    reconciled = await stack.reconciled()
    for cancelled in (member_child, parent):
        assert f'task_cancelled:{cancelled}' in reconciled, reconciled
    assert stack.pending_escalations() == []
