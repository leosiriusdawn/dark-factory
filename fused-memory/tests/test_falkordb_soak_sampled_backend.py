"""fused-memory/scripts/_falkordb_soak_sampled_backend.py: the graphiti backend the soak scripts drive (task 14521).

Unit tests only: the sample's JSON form, the embedder that answers only the
sample's texts, the LLM and cross-encoder doubles that refuse every call, and
the backend factory wiring them over one driver. No server is reached.
"""

import json
import os

import pytest
from _falkordb_soak_fixtures import GRAPH, sample, sampled_backend_module, vector
from graphiti_core import Graphiti

from fused_memory.backends.graphiti_client import GraphitiBackend, _MultiTenantFalkorDriver

_mod = sampled_backend_module


class TestSampleJson:
    def test_a_sample_round_trips_through_json(self) -> None:
        original = sample(3, 2)

        assert _mod.Sample.from_json(json.loads(json.dumps(original.to_json()))) == original


class TestRefusingDoubles:
    @pytest.mark.asyncio
    async def test_the_embedder_returns_the_sampled_vector_for_a_sampled_text(self) -> None:
        embedder = _mod.SampledVectorEmbedder(sample())

        assert await embedder.create('fact number 2') == list(vector(102))
        assert await embedder.create(['entity name 1']) == list(vector(1))
        assert await embedder.create_batch(['entity name 0', 'fact number 3']) == [
            list(vector(0)), list(vector(103))]

    @pytest.mark.asyncio
    async def test_the_embedder_refuses_an_unsampled_text_naming_it(self) -> None:
        embedder = _mod.SampledVectorEmbedder(sample())

        with pytest.raises(_mod.UnsampledText, match='an invented query'):
            await embedder.create('an invented query')

    @pytest.mark.asyncio
    async def test_the_llm_double_refuses_every_generate_call(self) -> None:
        from graphiti_core.prompts.models import Message

        llm = _mod.RefusingLLMClient()

        with pytest.raises(_mod.LLMCallRefused):
            await llm.generate_response([Message(role='user', content='extract entities')])

    @pytest.mark.asyncio
    async def test_the_cross_encoder_double_refuses_ranking(self) -> None:
        with pytest.raises(_mod.LLMCallRefused):
            await _mod.RefusingCrossEncoder().rank('query', ['passage'])


class FakeClient:
    """Stands in for the falkordb client; building the backend must not touch it."""

    def __getattr__(self, name: str):
        raise AssertionError(f'the backend factory reached the client ({name})')


class TestSampledBackend:
    @pytest.mark.asyncio
    async def test_backend_and_graphiti_share_one_driver_over_the_client_with_the_doubles(self) -> None:
        client = FakeClient()

        backend, graphiti = _mod.sampled_backend(client, sample())

        assert isinstance(backend, GraphitiBackend)
        assert isinstance(graphiti, Graphiti)
        assert backend.client is graphiti
        assert isinstance(graphiti.driver, _MultiTenantFalkorDriver)
        assert backend._require_driver() is graphiti.driver
        assert graphiti.driver.client is client
        assert graphiti.driver._database == GRAPH
        assert backend.registered_graph_ids == frozenset({GRAPH})
        assert await graphiti.embedder.create('entity name 2') == list(vector(2))
        with pytest.raises(_mod.LLMCallRefused):
            await graphiti.llm_client.generate_response([])
        with pytest.raises(_mod.LLMCallRefused):
            await graphiti.cross_encoder.rank('query', ['passage'])

    @pytest.mark.parametrize(('preset', 'expected'), [(None, 'false'), ('true', 'true')])
    def test_building_one_turns_graphiti_telemetry_off_unless_already_set(
            self, monkeypatch: pytest.MonkeyPatch, preset: str | None, expected: str) -> None:
        if preset is None:
            monkeypatch.delenv(_mod.GRAPHITI_TELEMETRY_ENV, raising=False)
        else:
            monkeypatch.setenv(_mod.GRAPHITI_TELEMETRY_ENV, preset)

        _mod.sampled_backend(FakeClient(), sample())

        assert _mod.GRAPHITI_TELEMETRY_ENV == 'GRAPHITI_TELEMETRY_ENABLED'
        assert os.environ[_mod.GRAPHITI_TELEMETRY_ENV] == expected

