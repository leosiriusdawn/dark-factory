"""B8 through the real get_task MCP tool: a renamed not-found error keeps its declared wire code.

A store that raises a subclass of ``TaskNotFoundError`` under another class
name must still answer ``error_type='TaskNotFoundError'``, and a consumer that
routes on that code must still read the reply as an absent task (PRD
``plans/review-all-s14-shared-leaves-prd.md`` decision 9, B8; task 6719).
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest
from _fm_git_repos import _init_git_repo
from shared.mcp_envelope import McpErrorType
from shared.task_read import TaskAbsent, parse_get_task_result

from fused_memory.backends.task_backend_errors import TaskNotFoundError
from server.get_task_tool_harness import call_get_task_tool

pytestmark = pytest.mark.medium


class RenamedAbsence(TaskNotFoundError):
    """A different class name and no declaration of its own."""


@pytest.mark.asyncio
async def test_a_not_found_store_error_answers_its_wire_code(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    exc = TaskNotFoundError('42')

    reply = await call_get_task_tool(exc, tmp_path, task_id='42')

    assert reply == {'error': str(exc), 'error_type': 'TaskNotFoundError'}


@pytest.mark.asyncio
async def test_a_renamed_not_found_error_keeps_the_declared_code(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    exc = RenamedAbsence('42')

    reply = await call_get_task_tool(exc, tmp_path, task_id='42')

    assert reply == {'error': str(exc), 'error_type': 'TaskNotFoundError'}
    assert reply['error_type'] == McpErrorType.TASK_NOT_FOUND


@pytest.mark.asyncio
async def test_a_consumer_reads_the_renamed_error_reply_as_absent(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    reply = await call_get_task_tool(RenamedAbsence('42'), tmp_path, task_id='42')
    body = {
        'jsonrpc': '2.0',
        'id': 1,
        'result': {'content': [{'type': 'text', 'text': json.dumps(reply)}]},
    }

    assert parse_get_task_result(body) == TaskAbsent()


@pytest.mark.asyncio
async def test_an_undeclared_error_keeps_its_class_name(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)

    reply = await call_get_task_tool(RuntimeError('boom'), tmp_path, task_id='42')

    assert reply == {'error': 'boom', 'error_type': 'RuntimeError'}
