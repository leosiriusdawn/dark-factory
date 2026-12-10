"""The set_task_status MCP tool accepts every TaskStatus member as a status."""

from unittest.mock import AsyncMock

import pytest
from shared.task_statuses import TaskStatus

from fused_memory.server.tools import create_mcp_server

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]


@pytest.fixture(autouse=True)
def passthrough_main_checkout(monkeypatch):
    monkeypatch.setattr('fused_memory.server.tools.resolve_main_checkout', lambda p: str(p))


@pytest.mark.asyncio
@pytest.mark.parametrize('status', list(TaskStatus), ids=lambda s: s.value)
async def test_every_status_member_reaches_the_interceptor(status: TaskStatus):
    interceptor = AsyncMock()
    interceptor.set_task_status = AsyncMock(return_value={'success': True})
    server = create_mcp_server(AsyncMock(), task_interceptor=interceptor)

    result = await server._tool_manager.call_tool(
        'set_task_status',
        {'id': '1', 'project_root': '/project', 'status': status.value},
    )

    assert 'Invalid status' not in str(result.get('error', ''))
    interceptor.set_task_status.assert_called_once()


@pytest.mark.asyncio
async def test_a_non_member_is_rejected_before_the_interceptor():
    interceptor = AsyncMock()
    server = create_mcp_server(AsyncMock(), task_interceptor=interceptor)

    result = await server._tool_manager.call_tool(
        'set_task_status',
        {'id': '1', 'project_root': '/project', 'status': 'infrahold'},
    )

    assert result['error_type'] == 'ValidationError'
    interceptor.set_task_status.assert_not_called()
