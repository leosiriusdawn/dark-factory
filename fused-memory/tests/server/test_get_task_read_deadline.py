"""get_task answers a stalled read with ReadDeadlineExceeded, before the MCP client gives up (task 5913)."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _fm_git_repos import _init_git_repo
from fastmcp import Client

from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.task_text_write_guard import text_fp_of
from fused_memory.server.read_deadline import ReadDeadline
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.write_journal import WriteJournal
from fused_memory.utils.stage_trace import mark_stage

pytestmark = pytest.mark.medium

TASK = {'id': 7, 'title': 'traced read', 'description': 'what', 'details': 'how', 'status': 'pending'}


async def call_get_task(
    get_task: Callable[..., Awaitable[dict[str, Any]]],
    project_root: str,
    deadline: ReadDeadline,
    write_journal: WriteJournal | None = None,
) -> dict[str, Any]:
    interceptor = MagicMock(spec=TaskInterceptor)
    interceptor.get_task = AsyncMock(side_effect=get_task)
    server = create_mcp_server(
        AsyncMock(),
        task_interceptor=interceptor,
        write_journal=write_journal,
        read_deadline=deadline,
    )
    async with Client(server) as client:
        answer = await client.call_tool(
            'get_task', {'id': '7', 'project_root': project_root}, raise_on_error=False,
        )
    assert answer.structured_content is not None
    return answer.structured_content


@pytest.mark.timing(reason='the get_task read deadline expiring is the behaviour under test')
@pytest.mark.asyncio
async def test_a_stalled_store_read_answers_read_deadline_exceeded_naming_the_stage(tmp_path):
    _init_git_repo(tmp_path)

    async def stalled_read(**_: Any) -> dict[str, Any]:
        with mark_stage('task_store.read_row'):
            await asyncio.Event().wait()
        raise AssertionError('the stalled read was never meant to finish')

    reply = await call_get_task(
        stalled_read, str(tmp_path), ReadDeadline(deadline_s=1.0, retry_after_s=2.0),
    )

    assert reply['error_type'] == 'ReadDeadlineExceeded'
    assert reply['operation'] == 'get_task'
    assert reply['stage'] == 'task_store.read_row'
    assert reply['deadline_s'] == 1.0
    assert reply['retry_safe'] is True
    assert reply['retry_after_s'] == 2.0
    assert 'resolve_project_root' in [done['stage'] for done in reply['completed_stages']]


@pytest.mark.timing(reason='the get_task read deadline expiring is the behaviour under test')
@pytest.mark.asyncio
async def test_a_stalled_journal_write_answers_read_deadline_exceeded_naming_journal_log(tmp_path):
    _init_git_repo(tmp_path)

    async def prompt_read(**_: Any) -> dict[str, Any]:
        return dict(TASK)

    async def stalled_log_write_op(**_: Any) -> None:
        await asyncio.Event().wait()

    journal = MagicMock(spec=WriteJournal)
    journal.log_write_op = AsyncMock(side_effect=stalled_log_write_op)

    reply = await call_get_task(
        prompt_read, str(tmp_path), ReadDeadline(deadline_s=1.0, retry_after_s=2.0), journal,
    )

    assert reply['error_type'] == 'ReadDeadlineExceeded'
    assert reply['stage'] == 'journal_log'
    assert [done['stage'] for done in reply['completed_stages']] == [
        'resolve_project_root',
        'task_store',
    ]


@pytest.mark.asyncio
async def test_a_healthy_read_is_answered_with_the_task(tmp_path):
    _init_git_repo(tmp_path)

    async def prompt_read(**_: Any) -> dict[str, Any]:
        return dict(TASK)

    reply = await call_get_task(
        prompt_read, str(tmp_path), ReadDeadline(deadline_s=30.0, retry_after_s=2.0),
    )

    assert {key: reply[key] for key in TASK} == TASK
    assert reply['project_root'] == str(tmp_path.resolve())
    assert reply['task_text_fp'] == text_fp_of(TASK)
