"""A project's first corpus write arriving from several concurrent TaskCurator.record_task calls.

commit_planning indexes a committed batch with one record_task per task, all
in flight together (task 4141). On a project that has no corpus yet, every one
of those calls is a first writer of the same collection, so each must land
rather than lose a race to create it.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from _curator_helpers import closing_curator, exhaustible_embedder, in_memory_corpus_curator
from qdrant_client import AsyncQdrantClient

from fused_memory.middleware.curator_types import CandidateTask


class _RoundTripQdrant(AsyncQdrantClient):
    """An in-memory client whose ``collection_exists`` suspends after it answers.

    A networked client suspends on the round-trip of every request, so a
    sibling task can run between the existence check and the create that
    follows it. The in-memory client never suspends there; this one does.
    """

    async def collection_exists(self, collection_name: str, **kwargs: Any) -> bool:
        exists = await super().collection_exists(collection_name, **kwargs)
        await asyncio.sleep(0)
        return exists


@pytest.mark.asyncio
async def test_concurrent_first_writes_to_a_fresh_corpus_all_land() -> None:
    curator = in_memory_corpus_curator(
        exhaustible_embedder(), qdrant_client=_RoundTripQdrant(location=':memory:'),
    )
    async with closing_curator(curator):
        await asyncio.gather(*(
            curator.record_task(str(i), CandidateTask(title=f'Task {i}', description='d'), 'proj')
            for i in range(3)
        ))

        hits = await curator.search_corpus('Task', 'proj')

    assert {hit['task_id'] for hit in hits} == {'0', '1', '2'}
