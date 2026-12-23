"""The strings Graphiti's own embedding paths send, recorded at the HTTP layer.

Each helper runs graphiti_core's code through ``backends/graphiti_client.py::build_embedder``
against a recording ``_mock_openai_server`` and returns the ``input`` strings of the
``/embeddings`` requests that call sent. The mock has no clear(), so each helper slices
the recorded requests by count before and after its call.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import Any

from _mock_openai_server import MockOpenAIServer
from graphiti_core.edges import EntityEdge, create_entity_edge_embeddings
from graphiti_core.embedder import EmbedderClient
from graphiti_core.nodes import EntityNode, create_entity_node_embeddings

from fused_memory.backends.graphiti_client import build_embedder
from fused_memory.config.schema import FusedMemoryConfig

GROUP_ID = '_test_reembed'


def embedding_inputs(requests: Sequence[dict[str, Any]]) -> list[str]:
    """Every input string the recorded ``/embeddings`` requests carried, in order."""
    inputs: list[str] = []
    for request in requests:
        sent = request['json_body']['input']
        inputs.extend([sent] if isinstance(sent, str) else sent)
    return inputs


async def inputs_sent_by(server: MockOpenAIServer, call: Awaitable[object]) -> list[str]:
    """The input strings the ``/embeddings`` requests made while awaiting *call* carried."""
    before = len(server.requests_to('/embeddings'))
    await call
    return embedding_inputs(server.requests_to('/embeddings')[before:])


def _graphiti_embedder(config: FusedMemoryConfig) -> EmbedderClient:
    embedder = build_embedder(config)
    if embedder is None:
        raise ValueError('the config carries no openai embedder api_key')
    return embedder


def _entity(name: str) -> EntityNode:
    return EntityNode(name=name, group_id=GROUP_ID, labels=['Entity'])


def _edge(fact: str) -> EntityEdge:
    return EntityEdge(
        group_id=GROUP_ID, source_node_uuid='s', target_node_uuid='t',
        created_at=datetime.now(UTC), name='RELATES_TO', fact=fact,
    )


async def _each(items: Sequence[Any], embed: Callable[[Any], Awaitable[object]]) -> None:
    for item in items:
        await embed(item)


async def graphiti_bulk_name_inputs(
    config: FusedMemoryConfig, server: MockOpenAIServer, names: Sequence[str],
) -> list[str]:
    """What ``create_entity_node_embeddings`` (add_episode's bulk path) sends for *names*."""
    embedder = _graphiti_embedder(config)
    nodes = [_entity(name) for name in names]
    return await inputs_sent_by(server, create_entity_node_embeddings(embedder, nodes))


async def graphiti_generate_name_inputs(
    config: FusedMemoryConfig, server: MockOpenAIServer, names: Sequence[str],
) -> list[str]:
    """What ``EntityNode.generate_name_embedding`` sends for *names*."""
    embedder = _graphiti_embedder(config)
    nodes = [_entity(name) for name in names]
    return await inputs_sent_by(
        server, _each(nodes, lambda node: node.generate_name_embedding(embedder)),
    )


async def graphiti_bulk_fact_inputs(
    config: FusedMemoryConfig, server: MockOpenAIServer, facts: Sequence[str],
) -> list[str]:
    """What ``create_entity_edge_embeddings`` (add_episode's bulk path) sends for *facts*."""
    embedder = _graphiti_embedder(config)
    edges = [_edge(fact) for fact in facts]
    return await inputs_sent_by(server, create_entity_edge_embeddings(embedder, edges))


async def graphiti_generate_fact_inputs(
    config: FusedMemoryConfig, server: MockOpenAIServer, facts: Sequence[str],
) -> list[str]:
    """What ``EntityEdge.generate_embedding`` sends for *facts*."""
    embedder = _graphiti_embedder(config)
    edges = [_edge(fact) for fact in facts]
    return await inputs_sent_by(
        server, _each(edges, lambda edge: edge.generate_embedding(embedder)),
    )
