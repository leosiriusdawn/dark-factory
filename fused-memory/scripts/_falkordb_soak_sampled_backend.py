"""The graphiti backend the FalkorDB soak scripts drive: it embeds only a recorded sample and reaches no LLM.

falkordb_soak_workload.py and falkordb_soak_probes.py both import this module,
and never each other (task 14521). ``sampled_backend`` wires production's own
driver class (graphiti_client._MultiTenantFalkorDriver) over the soak client
into a GraphitiBackend and a Graphiti that share it. Queries embed through the
sample's stored vectors, and the LLM and cross-encoder are doubles that refuse
every call. Building one turns graphiti's telemetry off unless the environment
already says otherwise. SEARCH_RESULTS is the one top-N both scripts' searches
ask for, so the probes' result overlap measures the lists the workload times.

A script imports this module beside itself::

    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from _falkordb_soak_sampled_backend import ...
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from typing import Any

from graphiti_core import Graphiti
from graphiti_core.cross_encoder.client import CrossEncoderClient
from graphiti_core.embedder import EmbedderClient
from graphiti_core.llm_client.client import LLMClient

from fused_memory.backends.graphiti_client import GraphitiBackend, _MultiTenantFalkorDriver
from fused_memory.config.schema import FusedMemoryConfig

#: The top-N of every soak search, timed (workload) and compared (probes); the re-soak PRD's open question 1.
SEARCH_RESULTS = 10
GRAPHITI_TELEMETRY_ENV = 'GRAPHITI_TELEMETRY_ENABLED'


@dataclass(frozen=True)
class SampledEntity:
    uuid: str
    name: str
    name_embedding: tuple[float, ...]


@dataclass(frozen=True)
class SampledEdge:
    uuid: str
    fact: str
    fact_embedding: tuple[float, ...]
    source_uuid: str
    target_uuid: str


@dataclass(frozen=True)
class Sample:
    graph: str
    seed: int
    entities: tuple[SampledEntity, ...]
    edges: tuple[SampledEdge, ...]

    def to_json(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> Sample:
        return cls(
            graph=data['graph'],
            seed=data['seed'],
            entities=tuple(SampledEntity(e['uuid'], e['name'], tuple(e['name_embedding']))
                           for e in data['entities']),
            edges=tuple(SampledEdge(e['uuid'], e['fact'], tuple(e['fact_embedding']), e['source_uuid'],
                                    e['target_uuid']) for e in data['edges']),
        )


class UnsampledText(LookupError):
    pass


class SampledVectorEmbedder(EmbedderClient):
    """Embeds exactly the sample's entity names and edge facts, to the vectors stored with them."""

    def __init__(self, sample: Sample) -> None:
        self._vectors: dict[str, tuple[float, ...]] = {}
        for text, vector in [*((e.name, e.name_embedding) for e in sample.entities),
                             *((e.fact, e.fact_embedding) for e in sample.edges)]:
            self._vectors.setdefault(self._key(text), vector)

    @staticmethod
    def _key(text: str) -> str:
        return text.replace('\n', ' ')

    def _vector(self, text: str) -> list[float]:
        vector = self._vectors.get(self._key(text))
        if vector is None:
            raise UnsampledText(f'no sampled vector for text {text!r}; the soak embeds only sampled texts')
        return list(vector)

    async def create(self, input_data: Any) -> list[float]:
        if isinstance(input_data, str):
            return self._vector(input_data)
        texts = list(input_data)
        if len(texts) != 1 or not isinstance(texts[0], str):
            raise UnsampledText(f'the soak embedder takes one text, got {texts!r}')
        return self._vector(texts[0])

    async def create_batch(self, input_data_list: list[str]) -> list[list[float]]:
        return [self._vector(text) for text in input_data_list]


class LLMCallRefused(RuntimeError):
    pass


class RefusingLLMClient(LLMClient):
    def __init__(self) -> None:
        super().__init__(None)

    async def _generate_response(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        raise LLMCallRefused('the soak workload reaches no LLM')

    async def generate_response(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        raise LLMCallRefused('the soak workload reaches no LLM')


class RefusingCrossEncoder(CrossEncoderClient):
    async def rank(self, query: str, passages: list[str]) -> list[tuple[str, float]]:
        raise LLMCallRefused('the soak workload reaches no cross-encoder')


def sampled_backend(client: Any, sample: Sample) -> tuple[GraphitiBackend, Graphiti]:
    """A GraphitiBackend and a Graphiti over one driver on *client*, embedding only *sample*'s texts.

    The backend owns the driver: ``backend.close()`` releases it. Graphiti's
    telemetry is off unless GRAPHITI_TELEMETRY_ENABLED is already set.
    """
    os.environ.setdefault(GRAPHITI_TELEMETRY_ENV, 'false')
    driver = _MultiTenantFalkorDriver(falkor_db=client, database=sample.graph)
    embedder = SampledVectorEmbedder(sample)
    llm, cross_encoder = RefusingLLMClient(), RefusingCrossEncoder()
    backend = GraphitiBackend.with_driver(FusedMemoryConfig(), driver, registered_graph_ids=(sample.graph,),
                                          llm_client=llm, embedder=embedder, cross_encoder=cross_encoder)
    graphiti = Graphiti(graph_driver=driver, llm_client=llm, embedder=embedder, cross_encoder=cross_encoder)
    backend.client = graphiti
    return backend, graphiti
