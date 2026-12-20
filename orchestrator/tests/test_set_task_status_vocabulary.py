"""A status outside the TaskStatus vocabulary never reaches the wire.

The status write is typed ``TaskStatus``, and it also parses at runtime for
callers pyright cannot see (an untyped ``scheduler`` attribute, an ``Any``
closure, a mock). These tests drive a real ``Scheduler`` through its public
``mcp_session=`` seam with a session double that records set_task_status calls.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest
from _orch_helpers import HermeticMcpSession
from shared.task_statuses import TaskStatus

from orchestrator.config import OrchestratorConfig
from orchestrator.scheduler import Scheduler


class _RecordingSession(HermeticMcpSession):
    """Records each set_task_status call's arguments and lands it; other tools use the base."""

    def __init__(self) -> None:
        super().__init__()
        self.status_writes: list[dict] = []

    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        if name != 'set_task_status':
            return await super().call_tool(name, arguments, timeout=timeout)
        self.status_writes.append(arguments)
        return self._envelope(json.dumps({'id': arguments['id'], 'status': arguments['status']}))


def _scheduler(tmp_path: Path, session: _RecordingSession) -> Scheduler:
    return Scheduler(OrchestratorConfig(project_root=tmp_path), mcp_session=session)


async def _untyped_caller_writes(scheduler, status):
    await scheduler.set_task_status('42', status)


async def _untyped_caller_clears_then_writes(scheduler, status):
    await scheduler.clear_claim_then_set_status('42', status)


@pytest.mark.asyncio
async def test_a_misspelt_status_raises_before_dispatch(tmp_path: Path) -> None:
    session = _RecordingSession()
    scheduler = _scheduler(tmp_path, session)

    with pytest.raises(ValueError, match='in_progress'):
        await _untyped_caller_writes(scheduler, 'in_progress')

    assert session.status_writes == []


@pytest.mark.asyncio
async def test_clear_claim_then_set_status_refuses_a_misspelt_status(tmp_path: Path) -> None:
    session = _RecordingSession()
    scheduler = _scheduler(tmp_path, session)

    with pytest.raises(ValueError, match='in_progress'):
        await _untyped_caller_clears_then_writes(scheduler, 'in_progress')

    assert session.status_writes == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('status', 'wire_value'),
    [('pending', 'pending'), (TaskStatus.MERGE_DEFERRED, 'merge-deferred')],
    ids=['plain-str', 'member'],
)
async def test_a_valid_status_reaches_the_wire_as_its_plain_value(
    tmp_path: Path, status: str, wire_value: str,
) -> None:
    session = _RecordingSession()
    scheduler = _scheduler(tmp_path, session)

    await _untyped_caller_writes(scheduler, status)

    [arguments] = session.status_writes
    assert arguments['status'] == wire_value
    assert f'"status": "{wire_value}"' in json.dumps(arguments)
