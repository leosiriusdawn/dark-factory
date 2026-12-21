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
from _escalation_server_capture import composed_escalation_server
from fastmcp import Client, FastMCP
from shared.uuid_prefix_guard import UuidPrefixGuardMiddleware

from orchestrator.harness import Harness
from orchestrator.mcp.ops_tools import OPS_TOOL_NAMES

pytestmark = pytest.mark.medium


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

    assert names >= OPS_TOOL_NAMES, f'missing: {sorted(OPS_TOOL_NAMES - names)}'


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
async def test_the_served_servers_prefix_guard_forwards_for_every_tool_it_serves(
    mock_orch_config,
) -> None:
    """PRD uuid-prefix-resolution C3, on the server the harness composes.

    Every tool the harness serves forwards on ambiguity, including those a
    registrar composes after ``create_server`` returns. A tool moved out of
    ``create_server`` without being declared to it fails here.
    """
    server = await composed_escalation_server(_build_harness(mock_orch_config))
    guards = [m for m in server.middleware if isinstance(m, UuidPrefixGuardMiddleware)]

    assert len(guards) == 1
    served = {tool.name for tool in await server.list_tools()}
    assert guards[0].forward_on_ambiguity_tools == served
