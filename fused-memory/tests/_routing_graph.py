"""A raw falkordb-shaped graph that routes each read by its Cypher, and builders over it.

``RoutingGraph`` sits below a REAL ``GraphitiBackend``: the backend's own reads
reach it through ``_graph_access_fake.FakeGraphAccess``, so a test over it sees
exactly what the real backend read produced. ``backend_over`` and
``service_over`` wrap the conftest ``make_backend`` / ``build_memory_service``
factories (pass those fixtures in). ``name_graph`` answers only the node-name
read. ``entity_edge`` builds the graphiti_core ``EntityEdge`` a ``client.search``
double answers with.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

from _graph_access_fake import FakeGraphAccess
from graphiti_core.edges import EntityEdge

Rows = list[list[Any]]

NODE_NAME_READ = 'n.uuid IN $uuids'


class RoutingGraph:
    """Answers each ``ro_query`` by the first route whose needle is in its Cypher.

    Every read is recorded as ``(cypher, params)``. A read no route claims is
    an AssertionError, and so is any write-budget ``query``, so a test cannot
    pass on a query it did not expect.
    """

    def __init__(self, routes: Sequence[tuple[str, Callable[[dict[str, Any]], Rows]]]):
        self._routes = list(routes)
        self.reads: list[tuple[str, dict[str, Any]]] = []

    async def ro_query(self, cypher: str, params: dict[str, Any] | None = None):
        bound = params or {}
        self.reads.append((cypher, bound))
        for needle, respond in self._routes:
            if needle in cypher:
                result = MagicMock()
                result.header = []
                result.result_set = respond(bound)
                return result
        raise AssertionError(f'no route for read: {cypher}')

    async def query(self, cypher: str, params: dict[str, Any] | None = None):
        raise AssertionError(f'a read path issued a write-budget query: {cypher}')

    def reads_matching(self, needle: str) -> list[tuple[str, dict[str, Any]]]:
        return [read for read in self.reads if needle in read[0]]


def name_graph(names: Mapping[str, str]) -> RoutingGraph:
    """A graph whose one route answers the node-name read with ``[uuid, name]`` for each known uuid."""
    return RoutingGraph([
        (NODE_NAME_READ, lambda params: [
            [uuid, names[uuid]] for uuid in params['uuids'] if uuid in names
        ]),
    ])


def entity_edge(
    uuid: str,
    source: str,
    target: str,
    *,
    group: str,
    fact: str | None = None,
    invalid_at: datetime | None = None,
    episodes: Sequence[str] = (),
):
    return EntityEdge(
        uuid=uuid, group_id=group, source_node_uuid=source, target_node_uuid=target,
        created_at=datetime(2026, 11, 1, tzinfo=UTC), name='RELATES',
        fact=f'fact {uuid}' if fact is None else fact,
        episodes=list(episodes), invalid_at=invalid_at,
    )


def backend_over(mock_config, make_backend, graph, *, group: str):
    return make_backend(mock_config, graph_access=FakeGraphAccess({group: graph}))


def service_over(mock_config, make_backend, build_memory_service, graph, *, group: str):
    backend = backend_over(mock_config, make_backend, graph, group=group)
    svc = build_memory_service(mock_config, graphiti=backend)
    return svc, backend
