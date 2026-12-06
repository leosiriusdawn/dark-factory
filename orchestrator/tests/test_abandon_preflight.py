"""An abandon's pre-flight, through the real server and a real Harness's probe.

Contract: plans/cancel-with-children-prd.md §4.12 step 2 (rows 20, 22 and 33, and the
fail-closed cancel_children_unverified refusal). resolve_issue runs off the loop, as
FastMCP's threadpool runs a sync tool, so the probe can wait on the orchestrator loop.
The server seam with a stub probe is escalation/tests/test_resolve_issue_cancel_children.py.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _orch_helpers import wait_responsive, wire_scheduler_liveness_mock
from escalation.abandon_children import AbandonDispositions, Refused, ViewUnavailable
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from escalation.server import create_server
from escalation.store_identity import StoreIdentity
from fastmcp import FastMCP
from fastmcp.tools.function_tool import FunctionTool
from shared.cancel_dispositions import (
    CancelChildrenRefusalCode,
    CancelChildrenView,
    ChildRelation,
    ChildRow,
)
from shared.task_statuses import TaskStatus

from orchestrator.harness import Harness

pytestmark = pytest.mark.medium

PROJECT = 'dark_factory'
P, Q, C2, D1, UNLISTED = 5100, 5200, 5101, 5201, 5999


def _row(task_id: int) -> ChildRow:
    return ChildRow(
        id=task_id,
        project_id=PROJECT,
        title=f'child {task_id}',
        status=TaskStatus.PENDING,
        relation=ChildRelation.DEPENDENT,
        declared_files_total=0,
        declared_files_missing_from_main=(),
        declared_files_missing_from_main_total=0,
        depends_on_superseder=False,
        named_superseder=False,
        has_live_children=False,
    )


def _view(
    task_id: int, *rows: ChildRow, status: TaskStatus = TaskStatus.BLOCKED, enforce: bool = True,
) -> CancelChildrenView:
    return CancelChildrenView(
        task_id=task_id,
        project_id=PROJECT,
        status=status,
        children=rows,
        external_dependents_checked=True,
        enforce=enforce,
    )


@pytest.fixture
def harness(tmp_path: Path, mock_orch_config) -> Harness:
    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.OverrideStore'),
        patch('orchestrator.harness.Scheduler'),
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        return Harness(mock_orch_config)


@dataclass
class _Rig:
    """A real Harness's probe and resolve callback behind a real server over a real queue."""

    queue: EscalationQueue
    server: FastMCP
    get_cancel_children: AsyncMock
    set_task_status: AsyncMock
    written: asyncio.Event

    def submit(self, task_id: int, *, level: int, members: Sequence[str] = ()) -> Escalation:
        record = Escalation(
            id=self.queue.make_id(str(task_id)),
            task_id=str(task_id),
            agent_role='escalation-watcher-auto' if level == 2 else 'steward',
            severity='blocking',
            category='design_concern',
            summary='abandon pre-flight test',
            level=level,
            members=list(members),
        )
        self.queue.submit(record)
        return record

    async def abandon(self, escalation_id: str, **kwargs: Any) -> dict[str, Any]:
        """resolve_issue(action='abandon') on a worker thread, as FastMCP runs it."""
        tool = await self.server.get_tool('resolve_issue')
        assert isinstance(tool, FunctionTool)
        return await asyncio.to_thread(
            tool.fn, escalation_id=escalation_id, resolution='superseded by 30',
            resolution_class='actionable', action='abandon', **kwargs,
        )

    def status(self, escalation_id: str) -> str:
        record = self.queue.get(escalation_id)
        assert record is not None
        return record.status


_ViewAnswer = CancelChildrenView | ViewUnavailable | Callable[[], Awaitable[Any]]


def _rig(harness: Harness, tmp_path: Path, views: dict[int, _ViewAnswer]) -> _Rig:
    """Wire *harness* to the running loop; get_cancel_children answers *views* by task id."""
    harness._loop = asyncio.get_running_loop()
    queue = EscalationQueue(tmp_path / 'esc')
    harness._escalation_queue = queue
    queue.set_resolve_callback(harness._on_escalation_resolved)
    written = asyncio.Event()

    async def _answer(
        task_id: int, *, superseded_by: Sequence[int] | None,
    ) -> object:
        view = views[task_id]
        if isinstance(view, CancelChildrenView | ViewUnavailable):
            return view
        return await view()

    async def _write(*_args: Any, **_kwargs: Any) -> None:
        written.set()

    get_cancel_children = AsyncMock(side_effect=_answer)
    set_task_status = AsyncMock(side_effect=_write)
    scheduler = MagicMock()
    wire_scheduler_liveness_mock(scheduler)
    scheduler.get_status = AsyncMock(return_value='blocked')
    scheduler.get_cancel_children = get_cancel_children
    scheduler.set_task_status = set_task_status
    harness.scheduler = scheduler
    server = create_server(
        queue,
        harness=harness,
        startup_sweep=False,
        store_identity=StoreIdentity(
            kind='project', queue_dir=queue.queue_dir, project_id=PROJECT,
            project_root=tmp_path,
        ),
    )
    return _Rig(queue, server, get_cancel_children, set_task_status, written)


@pytest.mark.asyncio
class TestRefusedBeforeAnyWrite:
    async def test_an_undispositioned_live_child_refuses_under_enforce(self, harness, tmp_path):
        rig = _rig(harness, tmp_path, {P: _view(P, _row(C2))})
        head = rig.submit(P, level=2)

        result = await rig.abandon(head.id)

        assert result['code'] == CancelChildrenRefusalCode.UNDISPOSITIONED.value
        assert result['error'] == CancelChildrenRefusalCode.UNDISPOSITIONED.value
        assert result['undispositioned'] == [str(C2)]
        assert rig.status(head.id) == 'pending'
        rig.set_task_status.assert_not_awaited()

    async def test_a_key_no_cascade_task_lists_is_unknown(self, harness, tmp_path):
        rig = _rig(harness, tmp_path, {P: _view(P, _row(C2)), Q: _view(Q, _row(D1))})
        member_p = rig.submit(P, level=1)
        member_q = rig.submit(Q, level=1)
        head = rig.submit(P, level=2, members=[member_p.id, member_q.id])

        result = await rig.abandon(
            head.id,
            children={
                str(C2): {'action': 'keep'},
                str(D1): {'action': 'keep'},
                str(UNLISTED): {'action': 'keep'},
            },
        )

        assert result['code'] == CancelChildrenRefusalCode.UNKNOWN.value
        assert result['unknown'] == [str(UNLISTED)]
        assert rig.status(head.id) == 'pending'
        assert rig.status(member_q.id) == 'pending'
        rig.set_task_status.assert_not_awaited()

    async def test_a_parent_already_cancelled_refuses_its_dispositions(self, harness, tmp_path):
        rig = _rig(harness, tmp_path, {P: _view(P, status=TaskStatus.CANCELLED)})
        head = rig.submit(P, level=2)

        result = await rig.abandon(head.id, children={str(C2): {'action': 'keep'}})

        assert result['code'] == CancelChildrenRefusalCode.PARENT_TERMINAL.value
        assert result['status'] == TaskStatus.CANCELLED.value
        assert rig.status(head.id) == 'pending'
        rig.set_task_status.assert_not_awaited()

    async def test_the_probe_reads_each_view_with_the_superseders(self, harness, tmp_path):
        rig = _rig(harness, tmp_path, {P: _view(P, _row(C2))})
        head = rig.submit(P, level=2)

        await rig.abandon(head.id, superseded_by=[30])

        [call] = rig.get_cancel_children.await_args_list
        assert call.args == (P,)
        assert list(call.kwargs['superseded_by']) == [30]


@pytest.mark.asyncio
class TestObserveMode:
    async def test_an_undispositioned_child_is_reported_and_the_parent_cancelled(
        self, harness, tmp_path,
    ):
        rig = _rig(harness, tmp_path, {P: _view(P, _row(C2), enforce=False)})
        head = rig.submit(P, level=2)

        result = await rig.abandon(head.id)

        assert 'code' not in result
        would_refuse = result['cancel_children_would_refuse']
        assert would_refuse['error'] == CancelChildrenRefusalCode.UNDISPOSITIONED.value
        assert would_refuse['undispositioned'] == [str(C2)]
        assert rig.status(head.id) == 'dismissed'
        await wait_responsive(rig.written.wait(), label="the observe-mode parent's cancel")
        rig.set_task_status.assert_awaited_once_with(str(P), 'cancelled')


@pytest.mark.asyncio
class TestFailsClosed:
    async def test_a_view_that_never_arrives_is_unverified(
        self, harness, tmp_path, monkeypatch,
    ):
        monkeypatch.setattr('orchestrator.abandon_cascade.PREFLIGHT_TIMEOUT_SECS', 0.05)
        never = asyncio.Event()
        rig = _rig(harness, tmp_path, {P: never.wait})
        head = rig.submit(P, level=2)

        result = await rig.abandon(head.id)

        assert result['code'] == CancelChildrenRefusalCode.UNVERIFIED.value
        assert result['task_id'] == str(P)
        assert rig.status(head.id) == 'pending'
        rig.set_task_status.assert_not_awaited()

    async def test_an_unreadable_view_is_unverified(self, harness, tmp_path):
        rig = _rig(harness, tmp_path, {P: ViewUnavailable(P, 'fused-memory down')})
        head = rig.submit(P, level=2)

        result = await rig.abandon(head.id)

        assert result['code'] == CancelChildrenRefusalCode.UNVERIFIED.value
        assert rig.status(head.id) == 'pending'

    async def test_a_call_on_the_loop_thread_refuses_without_blocking(self, harness, tmp_path):
        rig = _rig(harness, tmp_path, {P: _view(P)})

        verdict = harness.cancel_children_blocker([str(P)], AbandonDispositions())

        assert isinstance(verdict, Refused)
        assert verdict.payload['error'] == CancelChildrenRefusalCode.UNVERIFIED.value
        assert 'called on the orchestrator loop' in verdict.payload['reason']
        rig.get_cancel_children.assert_not_awaited()


def test_a_harness_without_a_loop_is_unverified(harness):
    harness._loop = None

    verdict = harness.cancel_children_blocker([str(P)], AbandonDispositions())

    assert isinstance(verdict, Refused)
    assert verdict.payload['error'] == CancelChildrenRefusalCode.UNVERIFIED.value
