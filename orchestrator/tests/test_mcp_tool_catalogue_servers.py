"""shared.mcp_tool_catalogue equals what the live servers serve (PRD §5 contract 1, rows 1-2).

``plans/tool-surface-slimming-prd.md``: the catalogue is checked-in data, so a
tool added to or removed from either server must fail here, naming the tool and
the module to edit. The escalation side is the server dispatched roles connect
to: ``escalation.server.create_server`` plus the orchestrator's operator tools,
built by ``_escalation_server_factory.dark_factory_server``. The fused-memory
build copies ``fused-memory/tests/_fused_memory_tool_surface.py::registered_fused_memory_tools``,
which orchestrator tests cannot import.
"""
from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _escalation_server_factory import dark_factory_server
from escalation.queue import EscalationQueue
from fastmcp import FastMCP
from fused_memory.server.tools import create_mcp_server
from mcp.server.fastmcp import FastMCP as SdkFastMCP
from shared.mcp_tool_catalogue import MCP_TOOL_CATALOGUE, McpServer

# In-process servers over an sqlite escalation queue on tmp_path.
pytestmark = [pytest.mark.medium, pytest.mark.asyncio]


def _fused_memory_server() -> SdkFastMCP:
    svc = AsyncMock()
    svc.durable_queue = None
    return create_mcp_server(svc)


def _escalation_server(tmp_path: Path) -> FastMCP:
    return dark_factory_server(EscalationQueue(tmp_path / 'q'), startup_sweep=False)


async def _served(server: FastMCP | SdkFastMCP) -> set[str]:
    return {t.name for t in await server.list_tools()}


async def test_fused_memory_catalogue_equals_served_tools() -> None:
    drift = MCP_TOOL_CATALOGUE.drift(
        McpServer.FUSED_MEMORY, await _served(_fused_memory_server()),
    )
    assert drift is None, str(drift)


async def test_escalation_catalogue_equals_composed_server_tools(tmp_path: Path) -> None:
    drift = MCP_TOOL_CATALOGUE.drift(
        McpServer.ESCALATION, await _served(_escalation_server(tmp_path)),
    )
    assert drift is None, str(drift)


async def test_a_new_fused_memory_tool_is_reported_unlisted() -> None:
    server = _fused_memory_server()

    @server.tool()
    def probe_extra_tool() -> str:
        return 'probe'

    drift = MCP_TOOL_CATALOGUE.drift(McpServer.FUSED_MEMORY, await _served(server))
    assert drift is not None
    assert drift.unlisted == ('probe_extra_tool',)
    assert 'probe_extra_tool' in str(drift)


async def test_a_removed_escalation_tool_is_reported_stale(tmp_path: Path) -> None:
    server = _escalation_server(tmp_path)
    server.local_provider.remove_tool('stamp_triage')
    drift = MCP_TOOL_CATALOGUE.drift(McpServer.ESCALATION, await _served(server))
    assert drift is not None
    assert drift.stale == ('stamp_triage',)
    assert 'stamp_triage' in str(drift)
