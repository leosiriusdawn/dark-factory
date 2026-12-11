"""The three-outcome width probes and the C0 inventory reads (task 6800, PRD C2)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from _graph_access_fake import FakeGraphAccess
from qdrant_client.models import Distance, VectorParams
from redis.exceptions import ResponseError

from fused_memory.config.schema import QueueConfig
from fused_memory.embedder.width_probes import (
    PROBE_SERVER_TIMEOUT_MS,
    FalkorQdrantInventory,
    ProbeOutcome,
    WidthProbeResult,
    is_vector_dimension_mismatch,
    probe_collection_width,
    probe_graph_width,
)

T = 4321
WIDTH = 768
_MISMATCH = 'Vector dimension mismatch, expected 1536 but got 768'


def _raw_graph(ro_query: AsyncMock | None = None) -> MagicMock:
    raw = MagicMock()
    raw.ro_query = ro_query or AsyncMock(return_value=SimpleNamespace(result_set=[[3]]))
    return raw


def _probe_calls(raw: MagicMock) -> list[tuple[str, dict, int]]:
    return [(call.args[0], call.args[1], call.kwargs['timeout']) for call in raw.ro_query.await_args_list]


class TestProbeGraphWidth:
    @pytest.mark.asyncio
    async def test_an_absent_graph_is_ok_and_never_queried(self):
        raw = _raw_graph()
        access = FakeGraphAccess({'g': raw}, listing=['other'])

        result = await probe_graph_width(access, 'g', width=WIDTH, server_timeout_ms=T)

        assert result == WidthProbeResult(ProbeOutcome.OK)
        raw.ro_query.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_two_typed_probes_run_with_a_zero_vector_param_and_the_server_timeout(self):
        raw = _raw_graph()

        result = await probe_graph_width(FakeGraphAccess({'g': raw}), 'g', width=WIDTH, server_timeout_ms=T)

        assert result.outcome is ProbeOutcome.OK
        calls = _probe_calls(raw)
        assert len(calls) == 2
        (name_cypher, name_params, name_timeout), (fact_cypher, fact_params, fact_timeout) = calls
        assert 'n:Entity' in name_cypher and 'name_embedding IS NOT NULL' in name_cypher
        assert '()-[r:RELATES_TO]->()' in fact_cypher and 'fact_embedding IS NOT NULL' in fact_cypher
        for cypher, params, timeout in calls:
            assert 'vec.euclideanDistance(' in cypher
            assert 'vecf32($zeros)' in cypher
            assert params == {'zeros': [0.0] * WIDTH}
            assert timeout == T

    @pytest.mark.asyncio
    @pytest.mark.parametrize('failing_probe', [0, 1])
    async def test_a_dimension_mismatch_from_either_probe_is_a_mismatch_with_no_live_width(self, failing_probe):
        answers: list[object] = [SimpleNamespace(result_set=[[1]]), SimpleNamespace(result_set=[[1]])]
        answers[failing_probe] = ResponseError(_MISMATCH)
        raw = _raw_graph(AsyncMock(side_effect=answers))

        result = await probe_graph_width(FakeGraphAccess({'g': raw}), 'g', width=WIDTH, server_timeout_ms=T)

        assert result == WidthProbeResult(ProbeOutcome.MISMATCH, live=None)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('error', 'named_text'),
        [
            # await_within re-raises a TimeoutError with the budget's own text, naming the op.
            (TimeoutError('slow'), 'embedder_width_probe timed out'),
            (ConnectionError('refused'), 'refused'),
            (ResponseError('Query timed out'), 'Query timed out'),
        ],
    )
    async def test_any_other_failure_is_unknown_naming_the_exception(self, error, named_text):
        raw = _raw_graph(AsyncMock(side_effect=error))

        result = await probe_graph_width(FakeGraphAccess({'g': raw}), 'g', width=WIDTH, server_timeout_ms=T)

        assert result.outcome is ProbeOutcome.UNKNOWN
        assert result.cause is not None
        assert type(error).__name__ in result.cause
        assert named_text in result.cause

    def test_the_server_timeout_sits_below_the_default_read_budget(self):
        assert QueueConfig().backend_read_timeout_seconds > PROBE_SERVER_TIMEOUT_MS / 1000


class TestIsVectorDimensionMismatch:
    def test_only_the_measured_response_error_prefix_matches(self):
        assert is_vector_dimension_mismatch(ResponseError(_MISMATCH))
        assert not is_vector_dimension_mismatch(ResponseError('Invalid graph operation on empty key'))
        assert not is_vector_dimension_mismatch(RuntimeError(_MISMATCH))


def _qdrant(*, exists: bool = True, vectors: object = None, error: Exception | None = None) -> MagicMock:
    client = MagicMock()
    client.collection_exists = AsyncMock(return_value=exists, side_effect=error)
    info = SimpleNamespace(config=SimpleNamespace(params=SimpleNamespace(vectors=vectors)))
    client.get_collection = AsyncMock(return_value=info)
    return client


class TestProbeCollectionWidth:
    @pytest.mark.asyncio
    async def test_an_absent_collection_is_ok(self):
        client = _qdrant(exists=False)

        assert await probe_collection_width(client, 'c', width=WIDTH) == WidthProbeResult(ProbeOutcome.OK)
        client.get_collection.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_collection_at_the_width_is_ok(self):
        client = _qdrant(vectors=VectorParams(size=WIDTH, distance=Distance.COSINE))

        assert (await probe_collection_width(client, 'c', width=WIDTH)).outcome is ProbeOutcome.OK

    @pytest.mark.asyncio
    async def test_a_collection_at_another_width_is_a_mismatch_with_its_size(self):
        client = _qdrant(vectors=VectorParams(size=1536, distance=Distance.COSINE))

        assert await probe_collection_width(client, 'c', width=WIDTH) == WidthProbeResult(
            ProbeOutcome.MISMATCH, live=1536,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'client',
        [
            _qdrant(vectors={'text': VectorParams(size=WIDTH, distance=Distance.COSINE)}),
            _qdrant(vectors=SimpleNamespace(size='768')),
            _qdrant(error=ConnectionError('refused')),
        ],
        ids=['named-vectors', 'non-int-size', 'read-failure'],
    )
    async def test_an_unreadable_width_is_unknown_with_a_cause(self, client):
        result = await probe_collection_width(client, 'c', width=WIDTH)

        assert result.outcome is ProbeOutcome.UNKNOWN
        assert result.cause


class TestInventory:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('rows', 'expected'),
        [([[], []], False), ([[[1]], []], True), ([[], [[1]]], True)],
        ids=['none', 'a-name-vector', 'a-fact-vector'],
    )
    async def test_graph_has_vectors_issues_one_bounded_existence_read_per_property(self, rows, expected):
        raw = _raw_graph(AsyncMock(side_effect=[SimpleNamespace(result_set=r) for r in rows]))
        inventory = FalkorQdrantInventory(FakeGraphAccess({'g': raw}), MagicMock(), server_timeout_ms=T)

        assert await inventory.graph_has_vectors('g') is expected
        for call in raw.ro_query.await_args_list:
            assert 'IS NOT NULL' in call.args[0]
            assert call.args[0].endswith('RETURN 1 LIMIT 1')
            assert call.kwargs['timeout'] == T

    @pytest.mark.asyncio
    async def test_the_existence_reads_match_only_what_the_typed_probes_read(self):
        raw = _raw_graph(AsyncMock(return_value=SimpleNamespace(result_set=[])))
        inventory = FalkorQdrantInventory(FakeGraphAccess({'g': raw}), MagicMock(), server_timeout_ms=T)

        await inventory.graph_has_vectors('g')

        name_read, fact_read = (call.args[0] for call in raw.ro_query.await_args_list)
        assert name_read.startswith('MATCH (n:Entity) WHERE n.name_embedding IS NOT NULL')
        assert fact_read.startswith('MATCH ()-[r:RELATES_TO]->() WHERE r.fact_embedding IS NOT NULL')

    @pytest.mark.asyncio
    async def test_the_listings_and_the_point_count(self):
        qdrant = MagicMock()
        qdrant.get_collections = AsyncMock(
            return_value=SimpleNamespace(collections=[SimpleNamespace(name='a'), SimpleNamespace(name='b')]),
        )
        qdrant.count = AsyncMock(return_value=SimpleNamespace(count=7))
        inventory = FalkorQdrantInventory(FakeGraphAccess({'g': _raw_graph()}), qdrant, server_timeout_ms=T)

        assert await inventory.list_graphs() == ['g']
        assert await inventory.list_collections() == ['a', 'b']
        assert await inventory.collection_point_count('a') == 7
        qdrant.count.assert_awaited_once_with('a', exact=False)
