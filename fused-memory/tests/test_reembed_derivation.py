"""Derivation parity (B1, B2, B3 and the curator): the engine embeds what each writer embedded.

Every side runs against one recording mock endpoint, and the assertions compare the
``input`` strings that reached ``/embeddings``.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from _embedding_parity import (
    embedding_inputs,
    graphiti_bulk_fact_inputs,
    graphiti_bulk_name_inputs,
    graphiti_generate_fact_inputs,
    graphiti_generate_name_inputs,
    inputs_sent_by,
)
from _mock_openai_server import MockOpenAIServer, mock_openai_server
from _stub_qdrant_server import stub_qdrant_server
from mem0 import AsyncMemory

from fused_memory.config.schema import FusedMemoryConfig, OpenAIProviderConfig
from fused_memory.maintenance.reembed import derivation
from fused_memory.maintenance.reembed.spec import EmbedderSpec, SpecClient
from fused_memory.middleware.curator_types import embedding_text
from fused_memory.middleware.task_curator import TaskCurator

pytestmark = pytest.mark.medium

WIDTH = 8
_B3_COLLECTION = '_test_reembed_b3'


@pytest.fixture
def endpoint() -> Iterator[MockOpenAIServer]:
    with mock_openai_server() as server:
        server.embedding_len = WIDTH
        yield server


@pytest.fixture
def config(mock_config, endpoint, monkeypatch) -> FusedMemoryConfig:
    monkeypatch.setattr('mem0.memory.main.capture_event', lambda *a, **kw: None)
    monkeypatch.setattr('mem0.memory.main.MEM0_TELEMETRY', False)
    config = mock_config.model_copy(deep=True)
    config.embedder.dimensions = WIDTH
    config.embedder.providers.openai = OpenAIProviderConfig(
        api_key='test-key', api_url=endpoint.base_url,
    )
    assert config.llm.providers.openai is not None
    config.llm.providers.openai.api_url = endpoint.base_url
    return config


async def _engine_inputs(
    config: FusedMemoryConfig, endpoint: MockOpenAIServer, texts: list[str],
) -> list[str]:
    spec = EmbedderSpec(model=config.embedder.model, base_url=endpoint.base_url, dims=WIDTH)
    async with SpecClient(spec, api_key='test-key') as client:
        return await inputs_sent_by(endpoint, client.embed(texts))


class TestGraphParity:
    @pytest.mark.asyncio
    async def test_b1_a_newline_free_name_is_embedded_as_graphiti_embeds_it(
        self, config, endpoint,
    ):
        name = 'Leo Example'

        bulk = await graphiti_bulk_name_inputs(config, endpoint, [name])
        generate = await graphiti_generate_name_inputs(config, endpoint, [name])
        engine = await _engine_inputs(config, endpoint, [derivation.graph_text(name)])

        assert bulk == generate == [derivation.graph_text(name)] == engine

    @pytest.mark.asyncio
    async def test_b2_a_newline_free_fact_is_embedded_as_graphiti_embeds_it(
        self, config, endpoint,
    ):
        fact = 'Leo maintains the dark factory.'

        bulk = await graphiti_bulk_fact_inputs(config, endpoint, [fact])
        generate = await graphiti_generate_fact_inputs(config, endpoint, [fact])
        engine = await _engine_inputs(config, endpoint, [derivation.graph_text(fact)])

        assert bulk == generate == [derivation.graph_text(fact)] == engine

    @pytest.mark.asyncio
    async def test_a_newline_bearing_name_or_fact_follows_the_bulk_path_raw(
        self, config, endpoint,
    ):
        name = 'line one\nline two'
        fact = 'fact one\nfact two'

        bulk = [
            *await graphiti_bulk_name_inputs(config, endpoint, [name]),
            *await graphiti_bulk_fact_inputs(config, endpoint, [fact]),
        ]
        engine = await _engine_inputs(
            config, endpoint, [derivation.graph_text(name), derivation.graph_text(fact)],
        )

        assert engine == bulk == [name, fact]


class TestMem0Parity:
    @pytest.mark.asyncio
    async def test_b3_the_engine_embeds_mem0s_own_derivation_of_the_stored_text(
        self, config, endpoint, tmp_path: Path,
    ):
        text = 'first line\nsecond line\n\nfourth line'
        provider = config.embedder.providers.openai
        assert provider is not None
        memory = AsyncMemory.from_config({
            'version': 'v1.1',
            'history_db_path': str(tmp_path / 'history.db'),
            'llm': {'provider': 'openai', 'config': {
                'api_key': provider.api_key,
                'openai_base_url': endpoint.base_url,
            }},
            'vector_store': {'provider': 'qdrant', 'config': {
                'path': str(tmp_path / 'qdrant'),
                'collection_name': _B3_COLLECTION,
                'embedding_model_dims': WIDTH,
            }},
            'embedder': {'provider': 'openai', 'config': {
                'model': config.embedder.model,
                'api_key': provider.api_key,
                'openai_base_url': endpoint.base_url,
                'embedding_dims': WIDTH,
            }},
        })

        mem0_inputs = await inputs_sent_by(
            endpoint, memory.add(text, user_id='reembed-b3', infer=False),
        )
        stored = memory.vector_store.list(filters={'user_id': 'reembed-b3'})[0]
        data = stored[0].payload['data']
        engine = await _engine_inputs(config, endpoint, [derivation.mem0_text(data)])

        assert data == text
        assert mem0_inputs == [derivation.mem0_text(data)] == engine


class TestCuratorParity:
    @pytest.mark.asyncio
    async def test_the_engine_embeds_what_the_curator_backfill_embedded(self, config, endpoint):
        task = {
            'id': '42',
            'title': '   A padded title  ',
            'description': 'What the task does.',
            'metadata': {'files': ['fused-memory/a.py', 'fused-memory/b.py']},
        }
        with stub_qdrant_server() as stub:
            config.mem0.qdrant_url = stub.url
            curator = TaskCurator(config)
            try:
                before = len(endpoint.requests_to('/embeddings'))
                await curator.backfill_corpus([task], 'p')
                curator_inputs = embedding_inputs(endpoint.requests_to('/embeddings')[before:])
            finally:
                await curator.close()

        assert curator_inputs == [derivation.curator_text(task)]

    def test_an_untitled_task_has_no_curator_text(self):
        assert derivation.curator_text({'id': '1', 'title': '   ', 'description': 'd'}) is None

    def test_top_level_files_to_modify_beats_metadata_files(self):
        task = {
            'id': '9', 'title': 't', 'files_to_modify': ['top.py'],
            'metadata': {'files': ['meta.py']},
        }

        assert derivation.curator_text(task) == embedding_text('t', '', ['top.py'], subject='9')
