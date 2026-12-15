"""The get_task_facts tool, boundary row B18 of plans/fused-recall-relations-and-routes-prd.md (C4)."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest
from _fused_memory_tool_surface import FUSED_MEMORY_TOOL_PREFIX, registered_fused_memory_tools
from _task_facts_store import TaskFactsStore
from mcp.server.fastmcp import FastMCP

from server.task_facts_harness import served, task_facts_store_fixture, without_read_at

PROJECT = 'dark_factory'

store = task_facts_store_fixture(PROJECT)


async def _get_task_facts(server: FastMCP, refs: list[Any], project_id: str = PROJECT) -> dict[str, Any]:
    return await server._tool_manager.call_tool('get_task_facts', {'refs': refs, 'project_id': project_id})


@pytest.mark.asyncio
async def test_b18_every_ref_has_one_entry_found_missing_or_unregistered(store: TaskFactsStore):
    done = await store.add('Ship the fix')
    store.merge(done, 'abc123def')
    server, _ = served(store, AsyncMock())

    reply = await _get_task_facts(server, [done, '4242', 'nowhere:3'])

    assert without_read_at(reply) == {'tasks': [
        {
            'ref': f'{PROJECT}:{done}', 'lookup': 'found', 'status': 'done', 'title': 'Ship the fix',
            'waits_on': [], 'finished': {'how': 'merged', 'commit': 'abc123def'},
        },
        {'ref': f'{PROJECT}:4242', 'lookup': 'no_such_task'},
        {'ref': 'nowhere:3', 'lookup': 'could_not_check', 'reason': 'project not registered'},
    ]}


@pytest.mark.asyncio
async def test_a_qualified_ref_to_the_stores_own_project_is_found(store: TaskFactsStore):
    task_id = await store.add('Wire the reply')
    server, _ = served(store, AsyncMock())

    reply = await _get_task_facts(server, [f'{PROJECT}:{task_id}'])

    [entry] = reply['tasks']
    assert (entry['ref'], entry['lookup'], entry['status']) == (f'{PROJECT}:{task_id}', 'found', 'pending')


@pytest.mark.asyncio
async def test_more_than_the_bound_is_a_validation_error_that_reads_nothing(store: TaskFactsStore):
    server, interceptor = served(store, AsyncMock())

    reply = await _get_task_facts(server, [str(n) for n in range(1, 102)])

    assert reply['error_type'] == 'ValidationError'
    assert '100' in reply['error']
    assert interceptor.get_task_facts.await_count == 0


@pytest.mark.asyncio
async def test_a_malformed_ref_is_a_validation_error_naming_it(store: TaskFactsStore):
    server, interceptor = served(store, AsyncMock())

    reply = await _get_task_facts(server, ['7', '15.2'])

    assert reply['error_type'] == 'ValidationError'
    assert '15.2' in reply['error']
    assert interceptor.get_task_facts.await_count == 0


@pytest.mark.asyncio
async def test_an_invalid_project_id_answers_as_search_does(store: TaskFactsStore):
    server, _ = served(store, AsyncMock())

    reply = await _get_task_facts(server, ['1'], project_id='bad;project')
    searched = await server._tool_manager.call_tool('search', {'query': 'q', 'project_id': 'bad;project'})

    assert 'error' in reply
    assert reply == searched


@pytest.mark.asyncio
async def test_no_refs_give_an_empty_task_list(store: TaskFactsStore):
    server, _ = served(store, AsyncMock())

    assert without_read_at(await _get_task_facts(server, [])) == {'tasks': []}


def test_the_tool_requires_refs_and_project_id_and_takes_caller_identity():
    tool = registered_fused_memory_tools()[f'{FUSED_MEMORY_TOOL_PREFIX}get_task_facts']

    assert sorted(tool.inputSchema.get('required', [])) == ['project_id', 'refs']
    assert set(tool.inputSchema['properties']) == {'refs', 'project_id', 'caller_agent_id', 'caller_task_id'}


@pytest.mark.asyncio
async def test_an_int_ref_is_a_bare_id(store: TaskFactsStore):
    task_id = await store.add('Count the dependencies')
    server, _ = served(store, AsyncMock())

    reply = await _get_task_facts(server, [int(task_id), 4242])

    assert [(entry['ref'], entry['lookup']) for entry in reply['tasks']] == [
        (f'{PROJECT}:{task_id}', 'found'), (f'{PROJECT}:4242', 'no_such_task'),
    ]


@pytest.mark.asyncio
async def test_caller_identity_is_accepted_and_changes_nothing_in_the_reply(store: TaskFactsStore):
    task_id = await store.add('Attribute the read')
    server, _ = served(store, AsyncMock())

    attributed = await server._tool_manager.call_tool('get_task_facts', {
        'refs': [task_id], 'project_id': PROJECT,
        'caller_agent_id': 'claude-task-12463-implementer', 'caller_task_id': '12463',
    })
    unattributed = await _get_task_facts(server, [task_id])

    assert without_read_at(attributed) == without_read_at(unattributed)
    assert attributed['tasks'][0]['lookup'] == 'found'
