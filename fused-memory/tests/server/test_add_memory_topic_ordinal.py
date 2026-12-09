"""Tool-level tests for the server-assigned topic ordinal on add_memory (task 5483).

Harness: an ``AsyncMock`` memory service wired through ``create_mcp_server``,
invoked via ``server._tool_manager.call_tool('add_memory', {...})``, its
config, search hits and ``add_memory`` result built by
``tests/server/write_triage_harness.py``. Triage is ON unless a case says
otherwise, because ``fused-memory/config/config.yaml`` enables it.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from fused_memory.server.grouped_read import PARENT_ID_KEY
from fused_memory.server.tools import create_mcp_server
from fused_memory.server.topic_ordinal import (
    TOPIC_ORDINAL_ACK_KEY,
    TOPIC_ORDINAL_METADATA_KEY,
    TopicOrdinalUnavailableReason,
)
from server.write_triage_harness import (
    TOPIC_MATCH_CONTENT,
    configure_pass_through_add_memory,
    configure_reject_guard_config,
    configure_triage_config,
    search_candidate,
    topic_cluster,
)

_PROJECT_ID = 'dark_factory'
_TOPIC = 'pytest-xdist-serial-override'
_CONTENT = search_candidate().content


def _members(count: int) -> list[dict]:
    return [
        {
            'id': f'member-{i}',
            'created_at': f'2026-12-09T00:00:{i:02d}+00:00',
            'metadata': {'topic': _TOPIC},
        }
        for i in range(count)
    ]


def _service(*, members: int = 25) -> AsyncMock:
    mock_service = AsyncMock()
    configure_triage_config(mock_service, enabled=True)
    configure_pass_through_add_memory(mock_service)
    mock_service.search.return_value = []
    mock_service.get_memories_by_metadata.return_value = _members(members)
    return mock_service


async def _call(server, **overrides) -> dict:
    args = {
        'content': _CONTENT,
        'category': 'procedural_knowledge',
        'agent_id': 'claude-interactive',
        'project_id': _PROJECT_ID,
        'metadata': {'topic': _TOPIC},
    }
    args.update(overrides)
    return await server._tool_manager.call_tool('add_memory', args)


def _persisted_metadata(mock_service: AsyncMock) -> dict:
    return mock_service.add_memory.await_args.kwargs['metadata'] or {}


class TestTopicWritesAreNumbered:
    @pytest.mark.asyncio
    async def test_a_topic_write_is_stamped_above_its_live_members_and_acks_it(self):
        mock_service = _service(members=25)
        server = create_mcp_server(mock_service)

        ack = await _call(server)

        persisted = _persisted_metadata(mock_service)
        assert persisted[TOPIC_ORDINAL_METADATA_KEY] == 26
        assert persisted['topic'] == _TOPIC
        assert ack[TOPIC_ORDINAL_ACK_KEY] == {
            'topic': _TOPIC, 'ordinal': 26, 'members_before': 25,
        }
        mock_service.get_memories_by_metadata.assert_awaited_once()
        read = mock_service.get_memories_by_metadata.await_args.kwargs
        assert read['project_id'] == _PROJECT_ID
        assert read['filters'] == {'topic': _TOPIC}

    @pytest.mark.asyncio
    async def test_a_triage_attach_keeps_the_stamp(self):
        mock_service = _service(members=25)
        mock_service.search.return_value = [search_candidate('canonical-A', 0.97)]
        server = create_mcp_server(mock_service)

        await _call(server)

        persisted = _persisted_metadata(mock_service)
        assert persisted[PARENT_ID_KEY] == 'canonical-A'
        assert persisted[TOPIC_ORDINAL_METADATA_KEY] == 26

    @pytest.mark.asyncio
    async def test_the_standalone_fallback_after_a_failed_attach_keeps_the_stamp(self):
        mock_service = _service(members=25)
        mock_service.search.return_value = [search_candidate('canonical-A', 0.97)]
        landed = configure_pass_through_add_memory(mock_service)
        mock_service.add_memory.side_effect = [RuntimeError('attach write failed'), landed]
        server = create_mcp_server(mock_service)

        ack = await _call(server)

        assert mock_service.add_memory.await_count == 2
        fallback = mock_service.add_memory.await_args_list[1].kwargs['metadata']
        assert fallback[TOPIC_ORDINAL_METADATA_KEY] == 26
        assert PARENT_ID_KEY not in fallback
        assert ack[TOPIC_ORDINAL_ACK_KEY]['ordinal'] == 26

    @pytest.mark.asyncio
    async def test_sequential_writes_on_one_server_are_numbered_apart(self):
        mock_service = _service(members=25)
        server = create_mcp_server(mock_service)

        first = await _call(server)
        second = await _call(server)

        assert first[TOPIC_ORDINAL_ACK_KEY]['ordinal'] == 26
        assert second[TOPIC_ORDINAL_ACK_KEY]['ordinal'] == 27


class TestWritesOutsideATopicAreNotNumbered:
    @pytest.mark.asyncio
    async def test_a_write_without_a_topic_reads_nothing_and_stamps_nothing(self):
        mock_service = _service()
        server = create_mcp_server(mock_service)

        ack = await _call(server, metadata={'source': 'notes'})

        mock_service.get_memories_by_metadata.assert_not_awaited()
        assert TOPIC_ORDINAL_ACK_KEY not in ack
        assert TOPIC_ORDINAL_METADATA_KEY not in _persisted_metadata(mock_service)

    @pytest.mark.asyncio
    async def test_a_topic_write_that_never_reaches_mem0_reads_nothing_and_stamps_nothing(
        self,
    ):
        mock_service = _service()
        server = create_mcp_server(mock_service)

        ack = await _call(server, category='decisions_and_rationale')

        mock_service.add_memory.assert_awaited_once()
        mock_service.get_memories_by_metadata.assert_not_awaited()
        assert TOPIC_ORDINAL_ACK_KEY not in ack
        assert TOPIC_ORDINAL_METADATA_KEY not in _persisted_metadata(mock_service)

    @pytest.mark.asyncio
    async def test_a_rejected_write_allocates_nothing(self):
        mock_service = AsyncMock()
        configure_reject_guard_config(
            mock_service,
            near_dup_guard_enabled=True,
            near_dup_threshold=0.92,
            topic_clusters=[topic_cluster()],
        )
        configure_pass_through_add_memory(mock_service)
        mock_service.search.return_value = []
        mock_service.get_memories_by_metadata.return_value = _members(25)
        server = create_mcp_server(mock_service)

        result = await _call(server, content=TOPIC_MATCH_CONTENT)

        assert result.get('error_type') == 'ProceduralKnowledgeKnownTopicClusterWriteRejected'
        mock_service.get_memories_by_metadata.assert_not_awaited()
        mock_service.add_memory.assert_not_awaited()


class TestTheOrdinalIsServerOwned:
    @pytest.mark.asyncio
    async def test_a_caller_supplied_ordinal_on_a_topic_write_is_replaced(self):
        mock_service = _service(members=25)
        server = create_mcp_server(mock_service)

        await _call(server, metadata={'topic': _TOPIC, TOPIC_ORDINAL_METADATA_KEY: 999})

        assert _persisted_metadata(mock_service)[TOPIC_ORDINAL_METADATA_KEY] == 26

    @pytest.mark.asyncio
    async def test_a_caller_supplied_ordinal_without_a_topic_is_discarded(self):
        mock_service = _service()
        server = create_mcp_server(mock_service)

        await _call(server, metadata={'source': 'notes', TOPIC_ORDINAL_METADATA_KEY: 999})

        assert TOPIC_ORDINAL_METADATA_KEY not in _persisted_metadata(mock_service)


class TestAnUnreadableTopicStillWrites:
    @pytest.mark.asyncio
    async def test_a_failed_membership_read_lands_the_write_unnumbered(self):
        mock_service = _service()
        mock_service.get_memories_by_metadata.side_effect = RuntimeError('qdrant unavailable')
        server = create_mcp_server(mock_service)

        ack = await _call(server)

        mock_service.add_memory.assert_awaited_once()
        assert TOPIC_ORDINAL_METADATA_KEY not in _persisted_metadata(mock_service)
        assert ack[TOPIC_ORDINAL_ACK_KEY] == {
            'topic': _TOPIC, 'unavailable': TopicOrdinalUnavailableReason.READ_FAILED.value,
        }
