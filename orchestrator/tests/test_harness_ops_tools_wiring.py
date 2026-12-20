"""The harness serves the operator tools on its escalation server.

``Harness._start_escalation_server`` composes
``orchestrator/src/orchestrator/mcp/ops_tools.py::register_ops_tools`` onto
the server ``create_server`` returns. The ops-tool tests build their server
through ``_escalation_server_factory.py::dark_factory_server`` and cannot see
the harness's own composition; this is the guard that fails if the harness
stops serving the tools, or stops wiring them to itself.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _escalation_server_capture import composed_escalation_server, create_server_kwargs
from fastmcp import Client, FastMCP

from orchestrator.harness import Harness

pytestmark = pytest.mark.medium

_OPS_TOOL_NAMES = frozenset({
    'release_workflow',
    'halt_merge_queue',
    'unhalt_merge_queue',
    'get_merge_halt_status',
    'halt_scheduler',
    'resume_scheduler',
    'reload_config',
    'clear_verify_host_quarantine',
    'get_task_runtime_state',
    'claim_warm_worktree',
    'release_warm_worktree',
})


def _build_harness(mock_orch_config) -> Harness:
    mock_orch_config.max_concurrent_tasks = 2
    mock_orch_config.fused_memory.project_id = 'test-project'
    mock_orch_config.escalation.host = '127.0.0.1'
    mock_orch_config.escalation.port = 0

    with patch('orchestrator.harness.McpLifecycle'), \
         patch('orchestrator.harness.Scheduler'), \
         patch('orchestrator.harness.BriefingAssembler'):
        h = Harness(mock_orch_config)
    h.review_checkpoint = None
    return h


async def _served_answer(server: FastMCP, name: str, **arguments: Any) -> Any:
    """*name*'s answer as a client is served it, over an in-memory MCP session."""
    async with Client(server) as client:
        result = await client.call_tool(name, arguments)
    return result.structured_content


@pytest.mark.asyncio
async def test_the_served_server_lists_the_operator_tools(mock_orch_config) -> None:
    server = await composed_escalation_server(_build_harness(mock_orch_config))

    names = {tool.name for tool in await server.list_tools()}

    assert names >= _OPS_TOOL_NAMES, f'missing: {sorted(_OPS_TOOL_NAMES - names)}'


@pytest.mark.asyncio
async def test_release_workflow_on_an_idle_task_reads_the_harness(
    mock_orch_config,
) -> None:
    h = _build_harness(mock_orch_config)
    h.scheduler.get_status = AsyncMock(return_value='pending')
    server = await composed_escalation_server(h)

    result = await _served_answer(server, 'release_workflow', task_id='77', timeout_secs=1)

    assert result == {'released': False, 'was_active': False, 'slot_cleared': True, 'parked': None}
    h.scheduler.get_status.assert_awaited_once_with('77')


@pytest.mark.asyncio
async def test_get_merge_halt_status_answers_from_the_harness(
    mock_orch_config,
) -> None:
    server = await composed_escalation_server(_build_harness(mock_orch_config))

    assert await _served_answer(server, 'get_merge_halt_status') == {'wired': False}


@pytest.mark.asyncio
async def test_the_operator_tools_are_declared_to_create_server(mock_orch_config) -> None:
    """So the server's uuid-prefix guard forwards on ambiguity for them, as for its own tools."""
    kwargs = await create_server_kwargs(_build_harness(mock_orch_config))

    assert kwargs.get('composed_tool_names') == _OPS_TOOL_NAMES
