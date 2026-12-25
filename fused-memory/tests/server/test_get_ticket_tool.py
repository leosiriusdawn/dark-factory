"""Behaviour tests for the get_ticket MCP tool (task 5255).

get_ticket is the durable read path for one ticket row by id: window-free and
project-agnostic, it returns the row verbatim, ``candidate_json`` included, so
a ticket's full submitted payload stays readable after the restart sweep that
re-parks it for replay (or, past the replay bound, fails it).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _fastmcp_tool_result import tool_result_dict
from _hermetic_task_stack import hermetic_task_stack
from shared.declared_scope import DECLARED_SCOPE_METADATA_KEY

from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.ticket_store import TicketStore
from fused_memory.recon_state.event_buffer import EventBuffer
from fused_memory.server.tools import create_mcp_server

_ABSENT_TICKET = 'tkt_0RSY04GQ884D1NFRRFXH5BVVE8'


async def _call_get_ticket(interceptor: Any, ticket_id: str) -> dict[str, Any]:
    server = create_mcp_server(AsyncMock(), task_interceptor=interceptor)
    return tool_result_dict(
        await server._tool_manager.call_tool('get_ticket', {'ticket_id': ticket_id}),
    )


def _submitted_blob() -> dict[str, Any]:
    return {
        'kwargs': {
            'title': 'Recover the lost ticket-janitor finding ' + 'x' * 240,
            'description': 'A standalone description of the follow-up work.',
            'priority': 'low',
        },
        'metadata': {
            'spawned_from': '6798',
            'escalation_id': 'esc-6798-1',
            'suggestion_hash': '0123456789abcdef',
            'files': ['skills/escalation-watcher-auto/SKILL.md'],
        },
    }


@pytest.mark.asyncio
async def test_candidate_json_survives_a_restart_replay_park_and_reads_back_through_get_ticket(
    tmp_path: Path,
):
    tickets_db = tmp_path / 'tickets.db'
    blob = _submitted_blob()

    first_run = TicketStore(tickets_db)
    await first_run.initialize()
    try:
        ticket_id = await first_run.submit(project_id='dark_factory', candidate_json=json.dumps(blob))
    finally:
        await first_run.close()

    second_run = TicketStore(tickets_db)
    await second_run.initialize()
    event_buffer = EventBuffer(db_path=tmp_path / 'eb.db', buffer_size_threshold=100)
    await event_buffer.initialize()
    interceptor = TaskInterceptor(None, None, event_buffer, ticket_store=second_run)
    try:
        await interceptor.start()
        answer = await _call_get_ticket(interceptor, ticket_id)
    finally:
        await interceptor.close()
        await event_buffer.close()

    assert answer['status'] == 'awaiting_curation', answer
    assert answer['reason'] == 'curation-replay: server_restart', answer
    assert answer['task_id'] is None, answer
    assert json.loads(answer['candidate_json']) == blob


@pytest.mark.asyncio
async def test_an_unknown_ticket_answers_not_found(tmp_path: Path):
    store = TicketStore(tmp_path / 'tickets.db')
    await store.initialize()
    interceptor = TaskInterceptor(None, None, EventBuffer(db_path=None), ticket_store=store)
    try:
        answer = await _call_get_ticket(interceptor, _ABSENT_TICKET)
    finally:
        await interceptor.close()

    assert answer == {'error': 'not_found', 'ticket_id': _ABSENT_TICKET}


@pytest.mark.asyncio
@pytest.mark.parametrize('bad_id', ['abc', '42'])
async def test_a_non_ticket_id_is_a_validation_error_and_reads_nothing(bad_id: str):
    interceptor = AsyncMock()
    interceptor.get_ticket_row = AsyncMock(return_value=None)

    answer = await _call_get_ticket(interceptor, bad_id)

    assert answer.get('error_type') == 'ValidationError', answer
    interceptor.get_ticket_row.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_missing_ticket_store_is_not_reported_as_absence():
    interceptor = TaskInterceptor(None, None, EventBuffer(db_path=None))

    answer = await _call_get_ticket(interceptor, _ABSENT_TICKET)

    assert answer.get('error_type') == 'TicketStoreNotConfiguredError', answer
    assert answer.get('error') != 'not_found', answer


_SERVER_STAMPED_KEYS = (DECLARED_SCOPE_METADATA_KEY, '_causation_id')


@pytest.mark.asyncio
async def test_candidate_metadata_is_post_stamp_and_resubmits_once_stamped_keys_are_dropped(
    tmp_path: Path,
):
    title = 'Recover the lost ticket-janitor finding'
    description = 'A standalone description of the follow-up work.'
    async with hermetic_task_stack(tmp_path) as stack:
        submitted = await stack.call('submit_task', {
            'project_root': stack.root,
            'title': title,
            'description': description,
            'metadata': {
                'files': ['skills/escalation-watcher-auto/SKILL.md'],
                'source': 'agent-followup',
                'spawned_from': '6798',
                '_causation_id': 'run-5255',
            },
        })
        assert 'ticket' in submitted, submitted
        row = await stack.call('get_ticket', {'ticket_id': submitted['ticket']})
        meta = json.loads(row['candidate_json'])['metadata']
        assert set(_SERVER_STAMPED_KEYS) <= set(meta), meta

        verbatim = await stack.call('submit_task', {
            'project_root': stack.root, 'title': title, 'description': description,
            'metadata': meta,
        })
        assert verbatim.get('error_type') == 'DeclaredScopeWriteAuthorityError', verbatim
        assert 'ticket' not in verbatim, verbatim

        refile_metadata = {
            **{k: v for k, v in meta.items() if k not in _SERVER_STAMPED_KEYS},
            'source': 'watcher-ticket-failure-refile',
            'spawn_context': 'watcher_ticket_failure_refile',
            'spawned_from': '6798',
            'escalation_id': 'esc-6798-1',
            'suggestion_hash': '0123456789abcdef',
        }
        refiled = await stack.call('submit_task', {
            'project_root': stack.root, 'title': title, 'description': description,
            'metadata': refile_metadata,
        })
        assert 'ticket' in refiled, refiled
