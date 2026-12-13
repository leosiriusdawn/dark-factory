"""get_task answers a stalled read with ReadDeadlineExceeded, before the MCP client gives up (task 5913)."""
from __future__ import annotations

import asyncio
import os
import shlex
import shutil
from collections.abc import Awaitable, Callable, Coroutine
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _fm_git_repos import _init_git_repo
from fastmcp import Client
from shared.testing_held_loop_clock import held_loop_clock, step_held_loop_clock

from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.task_text_write_guard import text_fp_of
from fused_memory.server.read_deadline import ReadDeadline
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.write_journal import WriteJournal
from fused_memory.utils.stage_trace import mark_stage

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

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


async def reply_once_stalled(
    read: Coroutine[Any, Any, dict[str, Any]],
    stalled: asyncio.Event,
    deadline: ReadDeadline,
) -> dict[str, Any]:
    """Await *read* with its deadline counted only from the moment its fake signals *stalled*."""
    with held_loop_clock():
        reading = asyncio.ensure_future(read)
        stall_reached = asyncio.ensure_future(stalled.wait())
        await asyncio.wait({reading, stall_reached}, return_when=asyncio.FIRST_COMPLETED)
        if not stall_reached.done():
            stall_reached.cancel()
            return reading.result()
        await step_held_loop_clock(deadline.deadline_s)
        return await reading


async def stalled_store_read_reply(project_root: str, deadline_s: float = 1.0) -> dict[str, Any]:
    stalled = asyncio.Event()

    async def stalled_read(**_: Any) -> dict[str, Any]:
        with mark_stage('task_store.read_row'):
            stalled.set()
            await asyncio.Event().wait()
        raise AssertionError('the stalled read was never meant to finish')

    deadline = ReadDeadline(deadline_s=deadline_s, retry_after_s=2.0)
    return await reply_once_stalled(call_get_task(stalled_read, project_root, deadline), stalled, deadline)


def slow_git_on_path(monkeypatch: pytest.MonkeyPatch, bin_dir: Path, delay_s: float) -> None:
    real_git = shutil.which('git')
    assert real_git is not None
    bin_dir.mkdir(parents=True, exist_ok=True)
    shim = bin_dir / 'git'
    shim.write_text(f'#!/bin/sh\nsleep {shlex.quote(str(delay_s))}\nexec {shlex.quote(real_git)} "$@"\n')
    shim.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')


@pytest.mark.timing(reason='the get_task read deadline expiring is the behaviour under test')
@pytest.mark.asyncio
async def test_a_stalled_store_read_answers_read_deadline_exceeded_naming_the_stage(tmp_path):
    _init_git_repo(tmp_path)

    reply = await stalled_store_read_reply(str(tmp_path))

    assert reply['error_type'] == 'ReadDeadlineExceeded'
    assert reply['operation'] == 'get_task'
    assert reply['stage'] == 'task_store.read_row'
    assert reply['deadline_s'] == 1.0
    assert reply['retry_safe'] is True
    assert reply['retry_after_s'] == 2.0
    assert 'resolve_project_root' in [done['stage'] for done in reply['completed_stages']]
    assert reply['loop_overshoot_s'] == 0.0


@pytest.mark.timing(
    reason='a real slow git stands in for a starved host; on the held clock its length cannot change the verdict',
)
@pytest.mark.asyncio
async def test_a_slow_git_resolve_cannot_move_where_the_stalled_read_deadline_expires(
    tmp_path, monkeypatch,
):
    """Guards this file's harness, not get_task: reply_once_stalled counts the deadline from the fake's stall, so a return to a wall-clock deadline fails here every run instead of flaking under load (task 13814)."""
    _init_git_repo(tmp_path / 'repo')
    slow_git_on_path(monkeypatch, tmp_path / 'bin', delay_s=0.1)

    reply = await stalled_store_read_reply(str(tmp_path / 'repo'), deadline_s=0.05)

    assert reply['stage'] == 'task_store.read_row'
    assert 'resolve_project_root' in [done['stage'] for done in reply['completed_stages']]
    assert reply['loop_overshoot_s'] == 0.0


@pytest.mark.timing(reason='the get_task read deadline expiring is the behaviour under test')
@pytest.mark.asyncio
async def test_a_stalled_journal_write_answers_read_deadline_exceeded_naming_journal_log(tmp_path):
    _init_git_repo(tmp_path)

    async def prompt_read(**_: Any) -> dict[str, Any]:
        return dict(TASK)

    stalled = asyncio.Event()

    async def stalled_log_write_op(**_: Any) -> None:
        stalled.set()
        await asyncio.Event().wait()

    journal = MagicMock(spec=WriteJournal)
    journal.log_write_op = AsyncMock(side_effect=stalled_log_write_op)

    deadline = ReadDeadline(deadline_s=1.0, retry_after_s=2.0)
    reply = await reply_once_stalled(
        call_get_task(prompt_read, str(tmp_path), deadline, journal), stalled, deadline,
    )

    assert reply['error_type'] == 'ReadDeadlineExceeded'
    assert reply['stage'] == 'journal_log'
    assert [done['stage'] for done in reply['completed_stages']] == [
        'resolve_project_root',
        'task_store',
    ]
    assert reply['loop_overshoot_s'] == 0.0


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
