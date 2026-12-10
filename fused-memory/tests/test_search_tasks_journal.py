"""Every search_tasks call leaves one journal row: boundary row B19 of
plans/fused-recall-relations-and-routes-prd.md (C4), end to end through the MCP tool."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _curator_helpers import (
    KeyedEmbedder,
    exhaustible_embedder,
    in_memory_corpus_curator,
    keyed_embedder,
    make_config,
)
from _hermetic_task_stack import HermeticTaskStack, hermetic_task_stack

from fused_memory.middleware.task_curator import TaskCurator
from fused_memory.services.write_journal import WriteJournal

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_KEYWORD = 'kwTask'


@dataclass
class JournalledStack:
    stack: HermeticTaskStack
    embedder: KeyedEmbedder
    journal: WriteJournal

    @property
    def interceptor(self):
        return self.stack.interceptor

    async def file(self, title: str, *, metadata: dict[str, Any] | None = None) -> str:
        return await self.stack.file_task(f'{title} {_KEYWORD}', metadata=metadata)

    async def search_tasks(self, **arguments: Any) -> dict[str, Any]:
        return await self.stack.call('search_tasks', {'project_root': self.stack.root, **arguments})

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
async def _journalled_stack(tmp_path: Path, curator: TaskCurator | None = None) -> AsyncIterator[JournalledStack]:
    """A hermetic stack journalling to a fresh WriteJournal; its curator embeds by keyword unless *curator* is given."""
    embedder = keyed_embedder({_KEYWORD: [1.0]})
    journal = WriteJournal(tmp_path / 'wj')
    await journal.initialize()
    async with hermetic_task_stack(
        tmp_path, curator=curator or in_memory_corpus_curator(embedder), write_journal=journal,
    ) as stack:
        yield JournalledStack(stack, embedder, journal)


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
        'mode': 'similar_to', 'similar_to': origin, 'limit': 10, 'limit_requested': 10, 'score_threshold': 0.3,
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


async def test_an_invalid_project_root_journals_one_failed_row_with_no_project(tmp_path):
    async with _journalled_stack(tmp_path) as stack:
        reply = await stack.stack.call('search_tasks', {'project_root': 'relative/root', 'query': _KEYWORD})
        rows = await stack.rows()

    assert 'error' in reply
    [row] = rows
    assert row['success'] == 0
    assert row['project_id'] is None
    assert row['error'] == reply['error']


async def test_a_degraded_reply_journals_one_row_saying_so(tmp_path):
    config = make_config()
    config.mem0.qdrant_url = 'http://127.0.0.1:9'
    unreachable = TaskCurator(config=config, taskmaster=None, embedder=exhaustible_embedder(), qdrant_client=None)
    async with _journalled_stack(tmp_path, unreachable) as stack:
        reply = await stack.search_tasks(similar_to='1')
        rows = await stack.rows()

    assert reply['degraded'] is True
    [row] = rows
    assert row['success'] == 0
    assert row['result_summary']['degraded'] is True
    assert row['result_summary']['error_type'] == reply['error_type']


async def test_a_clamped_limit_journals_the_limit_the_search_ran_with(tmp_path):
    async with _journalled_stack(tmp_path) as stack:
        await stack.search_tasks(query=_KEYWORD, limit=500)
        rows = await stack.rows()

    [row] = rows
    assert (row['params']['limit'], row['params']['limit_requested']) == (100, 500)


async def test_get_task_facts_is_counted_and_never_stored(tmp_path):
    async with _journalled_stack(tmp_path) as stack:
        task_id = await stack.file('counted')
        reply = await stack.stack.call('get_task_facts', {
            'refs': [task_id], 'project_id': 'dark_factory', 'caller_agent_id': 'claude-task-9-architect',
        })
        stored = await stack.journal.get_stored_ops_since('', kind='read')

    with sqlite3.connect(stack.journal.db_path) as conn:
        counted = conn.execute(
            "SELECT SUM(count) FROM read_op_counts WHERE operation = 'get_task_facts'"
        ).fetchone()[0]
    assert 'tasks' in reply
    assert counted == 1
    assert not [row for row in stored if row['operation'] == 'get_task_facts']
