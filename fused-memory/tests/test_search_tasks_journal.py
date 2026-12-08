"""Every search_tasks call leaves one journal row: boundary row B19 of
plans/fused-recall-relations-and-routes-prd.md (C4), end to end through the MCP tool."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _curator_helpers import KeyedEmbedder, in_memory_corpus_curator, keyed_embedder, make_config
from mcp.server.fastmcp import FastMCP

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.curator_types import CandidateTask
from fused_memory.middleware.task_curator import TaskCurator
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.models.scope import resolve_project_id
from fused_memory.reconciliation.event_buffer import EventBuffer
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.write_journal import WriteJournal

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_KEYWORD = 'kwTask'


@dataclass
class JournalledStack:
    server: FastMCP
    interceptor: TaskInterceptor
    backend: SqliteTaskBackend
    curator: TaskCurator
    embedder: KeyedEmbedder
    journal: WriteJournal
    root: str

    async def file(self, title: str, *, metadata: dict[str, Any] | None = None) -> str:
        added = await self.backend.add_task(
            project_root=self.root, title=f'{title} {_KEYWORD}',
            metadata=None if metadata is None else json.dumps(metadata),
        )
        task_id = added['id']
        await self.curator.record_task(
            task_id, CandidateTask(title=f'{title} {_KEYWORD}'), resolve_project_id(self.root),
        )
        return task_id

    async def search_tasks(self, **arguments: Any) -> dict[str, Any]:
        return await self.server._tool_manager.call_tool(
            'search_tasks', {'project_root': self.root, **arguments},
        )

    async def rows(self) -> list[dict[str, Any]]:
        """The stored search_tasks journal rows, params and result_summary decoded."""
        return [
            {
                **row,
                'params': json.loads(row['params']),
                'result_summary': json.loads(row['result_summary']) if row['result_summary'] else None,
            }
            for row in await self.journal.get_stored_ops_since('', kind='read')
            if row['operation'] == 'search_tasks'
        ]


@asynccontextmanager
async def _journalled_stack(tmp_path: Path) -> AsyncIterator[JournalledStack]:
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=str(tmp_path)))
    await backend.start()
    buffer = EventBuffer(db_path=tmp_path / 'eb.db', buffer_size_threshold=100)
    await buffer.initialize()
    journal = WriteJournal(tmp_path / 'wj')
    await journal.initialize()
    embedder = keyed_embedder({_KEYWORD: [1.0]})
    curator = in_memory_corpus_curator(embedder)
    config = make_config()
    config.taskmaster = None
    config.curator.enabled = True
    interceptor = TaskInterceptor(backend, AsyncMock(), buffer, config=config, curator=curator)
    try:
        with patch('fused_memory.server.tools.resolve_main_checkout', str):
            yield JournalledStack(
                create_mcp_server(AsyncMock(), interceptor, journal),
                interceptor, backend, curator, embedder, journal, str(tmp_path),
            )
    finally:
        await interceptor.close()
        await curator.close()
        await journal.close()
        await buffer.close()
        await backend.close()


async def test_b19_similar_to_leaves_out_the_task_and_its_child_and_journals_one_row(tmp_path):
    async with _journalled_stack(tmp_path) as stack:
        origin = await stack.file('origin')
        child = await stack.file('child', metadata={'spawned_from': origin})
        other_a = await stack.file('other a')
        other_b = await stack.file('other b')
        stack.embedder.exhaust()

        reply = await stack.search_tasks(
            similar_to=origin, caller_agent_id='claude-task-9-architect', caller_task_id='9',
        )
        rows = await stack.rows()

    assert {hit['task_id'] for hit in reply['results']} == {other_a, other_b}
    assert not {origin, child} & {hit['task_id'] for hit in reply['results']}
    [row] = rows
    assert row['success'] == 1
    assert row['params'] == {
        'mode': 'similar_to', 'similar_to': origin, 'limit': 10, 'score_threshold': 0.3,
        'caller_agent_id': 'claude-task-9-architect', 'caller_task_id': '9',
    }
    logged = row['result_summary']['results']
    assert {hit['task_id'] for hit in logged} == {other_a, other_b}
    assert all(hit['status'] == 'pending' and isinstance(hit['score'], float) for hit in logged)


async def test_a_query_search_journals_one_row_with_its_query(tmp_path):
    async with _journalled_stack(tmp_path) as stack:
        filed = await stack.file('parser bug')

        reply = await stack.search_tasks(query=f'parser {_KEYWORD}')
        rows = await stack.rows()

    assert [hit['task_id'] for hit in reply['results']] == [filed]
    [row] = rows
    assert (row['params']['mode'], row['params']['query']) == ('query', f'parser {_KEYWORD}')
    assert row['success'] == 1


async def test_a_refused_call_journals_one_failed_row(tmp_path):
    async with _journalled_stack(tmp_path) as stack:
        reply = await stack.search_tasks(query='q', similar_to='3')
        rows = await stack.rows()

    assert reply['error_type'] == 'ValidationError'
    [row] = rows
    assert row['success'] == 0
    assert row['error'] == reply['error']
    assert row['result_summary']['error_type'] == 'ValidationError'


async def test_no_stored_vector_journals_its_error_type(tmp_path):
    async with _journalled_stack(tmp_path) as stack:
        await stack.file('filed')

        reply = await stack.search_tasks(similar_to='999')
        rows = await stack.rows()

    assert reply['error_type'] == 'NoStoredVector'
    [row] = rows
    assert row['result_summary']['error_type'] == 'NoStoredVector'
    assert row['success'] == 0


async def test_a_raising_interceptor_answers_an_error_and_journals_one_failed_row(tmp_path):
    async with _journalled_stack(tmp_path) as stack:
        with patch.object(stack.interceptor, 'similar_tasks', AsyncMock(side_effect=RuntimeError('corpus on fire'))):
            reply = await stack.search_tasks(similar_to='5')
        rows = await stack.rows()

    assert 'error' in reply
    [row] = rows
    assert row['success'] == 0
    assert 'corpus on fire' in row['error']


async def test_an_unattributed_call_journals_no_caller_keys(tmp_path):
    async with _journalled_stack(tmp_path) as stack:
        await stack.search_tasks(query=_KEYWORD)
        rows = await stack.rows()

    [row] = rows
    assert not {'caller_agent_id', 'caller_task_id'} & set(row['params'])
