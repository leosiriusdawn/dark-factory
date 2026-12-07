"""Mem0Backend's payload-only writes (tasks 3088, 4898).

``set_payload``, ``delete_payload`` and ``overwrite_payload`` serve
``update_memory``'s metadata-only arm. They advance ``updated_at`` as mem0's
own update does, but never re-embed and never append a mem0 history row.
These tests run against a real in-memory Qdrant, so the stored payload is
pinned, not a mocked call shape.
"""

import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from qdrant_client import AsyncQdrantClient
from qdrant_client import models as qmodels

from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.models.scope import Scope

PROJECT = 'p'
SCOPE = Scope(project_id=PROJECT)
POINT_ID = str(uuid.uuid5(uuid.NAMESPACE_URL, 'mem0-payload-writes/point'))
VECTOR = [1.0, 0.5, 0.0]
STALE_UPDATED_AT = '2026-01-02T00:00:00+00:00'
ORIGINAL_PAYLOAD = {
    'data': 'original',
    'hash': 'h',
    'created_at': '2026-01-01T00:00:00+00:00',
    'updated_at': STALE_UPDATED_AT,
    'user_id': 'p',
    'category': 'procedural_knowledge',
    'topic': 'old-topic',
    'kind': 'canonical',
}


def _collection(config) -> str:
    return SCOPE.mem0_collection_name(config.mem0.collection_prefix)


@pytest_asyncio.fixture
async def qdrant(mock_config):
    client = AsyncQdrantClient(location=':memory:')
    await client.create_collection(
        _collection(mock_config),
        vectors_config=qmodels.VectorParams(size=3, distance=qmodels.Distance.COSINE),
    )
    await client.upsert(
        _collection(mock_config),
        points=[qmodels.PointStruct(id=POINT_ID, vector=VECTOR, payload=dict(ORIGINAL_PAYLOAD))],
    )
    yield client
    await client.close()


@pytest.fixture
def backend(mock_config, qdrant):
    """A Mem0Backend bound to the in-memory Qdrant (it has no public injection seam).

    The mem0 instance is stubbed only to fence off the live Qdrant that
    ``mock_config``'s YAML-sourced ``mem0.qdrant_url`` names.
    """
    bound = Mem0Backend(mock_config)
    with (
        patch.object(bound, '_get_async_qdrant', AsyncMock(return_value=qdrant)),
        patch.object(bound, '_get_instance', AsyncMock()),
    ):
        yield bound


async def _stored(client, config) -> qmodels.Record:
    [record] = await client.retrieve(
        _collection(config), ids=[POINT_ID], with_payload=True, with_vectors=True,
    )
    return record


def _assert_stamped_within(payload: dict, before: datetime, after: datetime) -> None:
    stamped = datetime.fromisoformat(payload['updated_at'])
    assert stamped.tzinfo is not None, f'updated_at must be timezone-aware, got {payload["updated_at"]!r}'
    assert before <= stamped <= after, (
        f'updated_at must advance to the write time; got {payload["updated_at"]!r}, '
        f'expected within [{before.isoformat()}, {after.isoformat()}]'
    )


@pytest.mark.asyncio
async def test_set_payload_merges_and_advances_updated_at(backend, qdrant, mock_config):
    stored_vector = (await _stored(qdrant, mock_config)).vector

    before = datetime.now(UTC)
    await backend.set_payload(POINT_ID, {'topic': 'new'}, SCOPE)
    after = datetime.now(UTC)

    record = await _stored(qdrant, mock_config)
    payload = record.payload
    assert payload is not None
    assert payload['topic'] == 'new'
    for key in ('kind', 'category', 'created_at', 'data'):
        assert payload[key] == ORIGINAL_PAYLOAD[key]
    assert record.vector == stored_vector
    _assert_stamped_within(payload, before, after)


@pytest.mark.asyncio
async def test_delete_payload_removes_exactly_the_keys_and_advances_updated_at(
    backend, qdrant, mock_config,
):
    stored_vector = (await _stored(qdrant, mock_config)).vector

    before = datetime.now(UTC)
    await backend.delete_payload(POINT_ID, ['topic'], SCOPE)
    after = datetime.now(UTC)

    record = await _stored(qdrant, mock_config)
    payload = record.payload
    assert payload is not None
    assert 'topic' not in payload
    for key in ('kind', 'category', 'created_at', 'data'):
        assert payload[key] == ORIGINAL_PAYLOAD[key]
    assert record.vector == stored_vector
    _assert_stamped_within(payload, before, after)


@pytest.mark.asyncio
async def test_overwrite_payload_replaces_and_supersedes_a_stale_updated_at(
    backend, qdrant, mock_config,
):
    stored_vector = (await _stored(qdrant, mock_config)).vector
    replacement = {key: value for key, value in ORIGINAL_PAYLOAD.items() if key != 'kind'}
    replacement['topic'] = 'new'

    before = datetime.now(UTC)
    await backend.overwrite_payload(POINT_ID, replacement, SCOPE)
    after = datetime.now(UTC)

    record = await _stored(qdrant, mock_config)
    payload = record.payload
    assert payload is not None
    assert 'kind' not in payload
    assert payload['topic'] == 'new'
    assert payload['created_at'] == ORIGINAL_PAYLOAD['created_at']
    assert record.vector == stored_vector
    _assert_stamped_within(payload, before, after)


class _TimingOutClient:
    """Every payload-write method raises, so no test pins which one a primitive calls."""

    def __init__(self) -> None:
        for method in ('set_payload', 'delete_payload', 'overwrite_payload', 'batch_update_points'):
            setattr(self, method, AsyncMock(side_effect=TimeoutError))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('method', 'args'),
    [
        ('set_payload', ({'topic': 't'},)),
        ('delete_payload', (['topic'],)),
        ('overwrite_payload', ({'topic': 't'},)),
    ],
)
async def test_timeout_propagates(mock_config, method, args):
    """A write timeout must PROPAGATE, never be swallowed into a falsy return
    — the house posture on this backend, shared by every read and write."""
    backend = Mem0Backend(mock_config)

    with (
        patch.object(backend, '_get_async_qdrant', AsyncMock(return_value=_TimingOutClient())),
        pytest.raises(TimeoutError),
    ):
        await getattr(backend, method)(POINT_ID, *args, SCOPE)
