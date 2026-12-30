"""The ``evict_workflow`` MCP tool: the operator's restart-free release-and-retry of a live workflow (task 5153).

The tool is a thin wrapper over ``Harness.operator_evict_workflow``, which
returns a plain dict; the tool adds only the standalone-mode and
empty-reason arms.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _tool_calls import call_tool
from fastmcp import Client

from escalation.queue import EscalationQueue
from escalation.server import _ESCALATION_SERVER_TOOL_NAMES, create_server

pytestmark = pytest.mark.medium

TID = '42'
EVICTED: dict[str, Any] = {
    'task_id': TID,
    'evicted': True,
    'target': 'pending',
    'cleared_by': 'soft',
    'modules': ['lib'],
    'refusal': None,
    'observed_status': 'in-progress',
    'culprit': 'workflow-42/body at x.py:1 in run',
}


class _FakeHarness:
    def __init__(self) -> None:
        self.operator_evict_workflow = AsyncMock(return_value=EVICTED)


def _server(tmp_path: Path, harness: _FakeHarness | None):
    return create_server(EscalationQueue(tmp_path / 'esc'), harness=harness, startup_sweep=False)


@pytest.mark.asyncio
async def test_standalone_mode_evicts_nothing(tmp_path: Path):
    result = await call_tool(_server(tmp_path, None), 'evict_workflow', task_id=TID, reason='unwedge fleet')

    assert result['evicted'] is False
    assert 'standalone' in result['error']


@pytest.mark.asyncio
@pytest.mark.parametrize('reason', ['', '   '])
async def test_an_empty_reason_is_refused_before_the_harness(tmp_path: Path, reason: str):
    harness = _FakeHarness()

    result = await call_tool(_server(tmp_path, harness), 'evict_workflow', task_id=TID, reason=reason)

    assert result['evicted'] is False
    assert 'reason is required' in result['error']
    harness.operator_evict_workflow.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_default_target_is_pending_and_the_reason_is_stripped(tmp_path: Path):
    harness = _FakeHarness()

    result = await call_tool(_server(tmp_path, harness), 'evict_workflow', task_id=TID, reason='  unwedge fleet ')

    harness.operator_evict_workflow.assert_awaited_once_with(TID, target='pending', reason='unwedge fleet')
    assert result == EVICTED


@pytest.mark.asyncio
async def test_a_given_target_is_passed_through(tmp_path: Path):
    harness = _FakeHarness()

    await call_tool(
        _server(tmp_path, harness), 'evict_workflow', task_id=TID, reason='park it', target='infra-hold',
    )

    harness.operator_evict_workflow.assert_awaited_once_with(TID, target='infra-hold', reason='park it')


@pytest.mark.asyncio
async def test_the_tool_is_registered_and_named(tmp_path: Path):
    assert 'evict_workflow' in _ESCALATION_SERVER_TOOL_NAMES
    async with Client(_server(tmp_path, _FakeHarness())) as client:
        live = {tool.name for tool in await client.list_tools()}
    assert 'evict_workflow' in live
