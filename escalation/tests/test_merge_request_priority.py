"""``merge_request`` queues a submitted request at its task's tier (task 10118).

The MCP door hands the live scheduler's tier lookup to the enqueue, so the
merge_queued row it writes carries the task's ``tier`` and ``pinned`` instead
of null.
"""
from __future__ import annotations

import asyncio
import types
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _merge_tool_calls import call_merge_request
from shared.task_read import TaskFound

from escalation.queue import EscalationQueue
from escalation.server import create_server

try:
    from orchestrator.config import OrchestratorConfig  # type: ignore[reportMissingImports]
    from orchestrator.event_store import EventStore, EventType
    from orchestrator.merge_lane.worker import InFlightMergeRegistry
    from orchestrator.task_priority import TaskPriority
    _ORCHESTRATOR_AVAILABLE = True
except ImportError:
    _ORCHESTRATOR_AVAILABLE = False
    OrchestratorConfig: Any = None  # type: ignore[assignment,misc]
    EventStore: Any = None  # type: ignore[assignment,misc]
    EventType: Any = None  # type: ignore[assignment,misc]
    InFlightMergeRegistry: Any = None  # type: ignore[assignment,misc]
    TaskPriority: Any = None  # type: ignore[assignment,misc]


pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        not _ORCHESTRATOR_AVAILABLE, reason='orchestrator package not installed'
    ),
    pytest.mark.medium,
]


async def test_a_submitted_request_is_queued_at_its_tasks_tier(tmp_path: Path) -> None:
    harness = types.SimpleNamespace(
        git_ops=types.SimpleNamespace(
            resolve_branch_sha=AsyncMock(return_value=None),
            is_ancestor=AsyncMock(return_value=False),
            find_inflight_merge_worktree=AsyncMock(return_value=None),
        ),
        scheduler=types.SimpleNamespace(
            read_task=AsyncMock(return_value=TaskFound({'metadata': {}})),
            task_priority=lambda task_id: TaskPriority(
                tier='critical', pinned=False, base_tier='critical',
            ),
        ),
    )
    store = EventStore(tmp_path / 'events.db', 'run-10118')
    server = create_server(
        EscalationQueue(tmp_path / 'esc'),
        merge_queue=asyncio.Queue(),
        orch_config=OrchestratorConfig(project_root=tmp_path / 'repo'),
        event_store=store,
        harness=harness,
        merge_inflight_registry=InFlightMergeRegistry(),
    )

    await asyncio.wait_for(
        call_merge_request(
            server, task_id='10118', branch='10118',
            worktree=str(tmp_path / 'wt'), wait_secs=0,
        ),
        timeout=5.0,
    )

    [queued] = store.fetch_events_by_type_all_runs(EventType.merge_queued, task_id='10118')
    assert queued['data']['tier'] == 'critical'
    assert queued['data']['pinned'] is False
