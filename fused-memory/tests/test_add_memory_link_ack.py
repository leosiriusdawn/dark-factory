"""add_memory's typed ``link`` ack: ``child`` iff the write's kind is a child kind (task 6183).

Asserts on the returned dict, never on its prose. Harness as in
``tests/server/test_add_memory_topic_ordinal.py``.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from server.write_triage_harness import (
    configure_pass_through_add_memory,
    configure_triage_config,
)

from fused_memory.server.grouped_read import CHILD_KINDS
from fused_memory.server.tools import create_mcp_server

_PARENT_ID = '11111111-1111-4111-8111-111111111111'


async def _write(metadata: dict | None) -> tuple[dict, AsyncMock]:
    mock_service = AsyncMock()
    configure_triage_config(mock_service, enabled=False, near_dup_guard_enabled=False)
    configure_pass_through_add_memory(mock_service)
    mock_service.search.return_value = []
    server = create_mcp_server(mock_service)
    ack = await server._tool_manager.call_tool(
        'add_memory',
        {
            'content': 'A note that adds to an existing memory.',
            'category': 'observations_and_summaries',
            'agent_id': 'claude-interactive',
            'project_id': 'dark_factory',
            'metadata': metadata,
        },
    )
    return ack, mock_service


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', sorted(CHILD_KINDS))
async def test_a_child_kind_with_parent_id_acks_child(kind):
    ack, _ = await _write({'parent_id': _PARENT_ID, 'kind': kind})
    assert ack['link']['status'] == 'child'
    assert ack['link']['reason']


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'extra',
    [{}, {'kind': 'correction'}, {'kind': 'peer'}, {'kind': ['amendment']}],
    ids=['no-kind', 'correction', 'peer', 'unhashable-kind'],
)
async def test_parent_id_without_a_child_kind_acks_inert(extra):
    ack, _ = await _write({'parent_id': _PARENT_ID, **extra})
    assert ack['link']['status'] == 'inert'
    assert ack['link']['reason']


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'metadata',
    [{'parent_id': '', 'kind': 'amendment'}, {'parent_id': 123, 'kind': 'sighting'}],
    ids=['empty-parent-id', 'non-str-parent-id'],
)
async def test_a_child_kind_with_a_malformed_parent_id_acks_inert(metadata):
    ack, mock_service = await _write(dict(metadata))
    assert ack['link']['status'] == 'inert'
    assert ack['link']['reason']
    stored = mock_service.add_memory.await_args.kwargs['metadata']
    assert stored['parent_id'] == metadata['parent_id']
    assert stored['kind'] == metadata['kind']
    assert 'link' not in stored


@pytest.mark.asyncio
async def test_an_inert_link_is_stored_unchanged():
    _, mock_service = await _write({'parent_id': _PARENT_ID})
    stored = mock_service.add_memory.await_args.kwargs['metadata']
    assert stored['parent_id'] == _PARENT_ID
    assert 'kind' not in stored
    assert 'link' not in stored


@pytest.mark.asyncio
@pytest.mark.parametrize('metadata', [None, {}, {'kind': 'amendment'}])
async def test_a_write_without_parent_id_has_no_link_field(metadata):
    ack, _ = await _write(metadata)
    assert 'link' not in ack
