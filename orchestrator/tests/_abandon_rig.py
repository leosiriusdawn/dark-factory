"""A real Harness's probe and resolve callback behind a real escalation server over a real queue.

Tests call resolve_issue through fastmcp.Client, the way an agent calls it, so FastMCP's
argument validation runs and its threadpool runs the sync tool off the loop, where the
Harness's pre-flight probe can wait on the orchestrator loop.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from _orch_helpers import wire_scheduler_liveness_mock
from escalation.abandon_children import ViewUnavailable
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from escalation.server import create_server
from escalation.store_identity import StoreIdentity
from fastmcp import Client, FastMCP
from shared.cancel_dispositions import CancelChildrenView
from shared.testing_cancel_children import PROJECT

from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness

__all__ = ['AbandonRig', 'ViewAnswer', 'build_abandon_harness', 'wire_abandon_rig']


def build_abandon_harness(config: OrchestratorConfig) -> Harness:
    """A Harness built from *config* with its MCP, override, scheduler and briefing parts mocked."""
    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.OverrideStore'),
        patch('orchestrator.harness.Scheduler'),
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        return Harness(config)


@dataclass
class AbandonRig:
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

    async def resolve(self, escalation_id: str, **arguments: Any) -> dict[str, Any]:
        """resolve_issue through the MCP client; the tool's structured result."""
        async with Client(self.server) as client:
            result = await client.call_tool(
                'resolve_issue', {'escalation_id': escalation_id, **arguments},
            )
        assert result.structured_content is not None
        return result.structured_content

    async def abandon(self, escalation_id: str, **kwargs: Any) -> dict[str, Any]:
        arguments: dict[str, Any] = {
            'resolution': 'superseded by 30',
            'resolution_class': 'actionable',
            'action': 'abandon',
        }
        return await self.resolve(escalation_id, **{**arguments, **kwargs})

    def status(self, escalation_id: str) -> str:
        record = self.queue.get(escalation_id)
        assert record is not None
        return record.status


ViewAnswer = CancelChildrenView | ViewUnavailable | Callable[[], Awaitable[Any]]


def wire_abandon_rig(harness: Harness, tmp_path: Path, views: dict[int, ViewAnswer]) -> AbandonRig:
    """Wire *harness* to the running loop; get_cancel_children answers *views* by task id."""
    # Bypasses Harness.start(): wires only the loop, the queue and its resolve callback.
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
    scheduler.cancel_call_timeout = MagicMock(return_value=5.0)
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
    return AbandonRig(queue, server, get_cancel_children, set_task_status, written)
