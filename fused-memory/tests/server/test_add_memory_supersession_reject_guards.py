"""A superseding add_memory passes the reject guards that run when write triage is off.

A correction declared with ``metadata.supersedes`` restates the record it
retires, so the near-duplicate and topic-cluster guards would bounce it for
the very resemblance that makes it a correction. Triage already stores such a
write (``write_triage.declares_supersession``); these pin the same policy on
the triage-off path, which a parent's refused content amend sends agents down
(``content_amend_contract.PARENT_CONTENT_FROZEN_NOTE``).
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from fused_memory.server.tools import create_mcp_server
from server.write_triage_harness import (
    TOPIC_MATCH_CONTENT,
    configure_pass_through_add_memory,
    configure_reject_guard_config,
    search_candidate,
    topic_cluster,
)

_PROJECT_ID = 'dark_factory'
_SUPERSEDED = '05ba0405-0000-4000-8000-000000000001'


def _guarded_service(*, topic_clusters: list | None = None) -> AsyncMock:
    service = AsyncMock()
    configure_reject_guard_config(
        service, near_dup_guard_enabled=True, near_dup_threshold=0.92,
        topic_clusters=topic_clusters,
    )
    service.search.return_value = [search_candidate(id_=_SUPERSEDED, score=0.97)]
    configure_pass_through_add_memory(service)
    return service


async def _add(service: AsyncMock, content: str, category: str, metadata: dict | None) -> dict:
    arguments: dict[str, object] = {
        'content': content,
        'category': category,
        'agent_id': 'claude-interactive',
        'project_id': _PROJECT_ID,
    }
    if metadata is not None:
        arguments['metadata'] = metadata
    return await create_mcp_server(service)._tool_manager.call_tool('add_memory', arguments)


@pytest.mark.asyncio
async def test_a_superseding_write_passes_the_cosine_guard_that_blocks_its_plain_twin():
    service = _guarded_service()

    blocked = await _add(service, 'a corrected restatement', 'procedural_knowledge', None)
    superseding = await _add(
        service, 'a corrected restatement', 'procedural_knowledge', {'supersedes': [_SUPERSEDED]},
    )

    assert blocked.get('error_type') == 'ProceduralKnowledgeNearDuplicateWriteRejected'
    assert 'error_type' not in superseding, superseding
    service.add_memory.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize('category', ['procedural_knowledge', 'preferences_and_norms'])
async def test_a_superseding_write_passes_the_topic_cluster_guard_that_blocks_its_plain_twin(
    category,
):
    service = _guarded_service(topic_clusters=[topic_cluster()])

    blocked = await _add(service, TOPIC_MATCH_CONTENT, category, None)
    superseding = await _add(service, TOPIC_MATCH_CONTENT, category, {'supersedes': [_SUPERSEDED]})

    assert blocked.get('error_type') == 'ProceduralKnowledgeKnownTopicClusterWriteRejected'
    assert 'error_type' not in superseding, superseding
    service.add_memory.assert_awaited_once()
