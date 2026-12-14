"""The one home of what a graphiti RELATES_TO edge's stored properties mean.

The active-edge invariant comes from one retirement-marker list, rendered in
the three forms its readers need: ``active_edge_filter()`` (graphiti
SearchFilters, for reads through graphiti's search), ``ACTIVE_EDGE_PREDICATE``
(the same filter compiled to a Cypher predicate over the edge alias ``e``) and
``edge_is_active`` (for edges already read into Python).

The relocation rule says what survives when an edge is re-created on other
endpoints: every stored property, except the named exceptions declared here.
In-graph, ``relocation_set_clause`` carries the old edge's properties with
``+=`` and re-asserts the endpoint ids from the new edge's own endpoints.
Between graphs, ``cross_graph_property_map`` strips the properties a parameter
map cannot carry, and the copy re-asserts them.
"""

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any

from graphiti_core.driver.driver import GraphProvider
from graphiti_core.search.search_filters import (
    ComparisonOperator,
    DateFilter,
    SearchFilters,
    edge_search_filter_query_constructor,
)

# An edge is ACTIVE iff every retirement marker IS NULL, and `invalid_at` is
# the only one (Leo's ruling A on esc-4714-9, task 4714).
#
# `expired_at` is deliberately not a marker. `update_edge(clear_invalid_at=True)`
# clears `invalid_at` only, so an edge with `expired_at` set and `invalid_at`
# NULL is a restored, active edge. No fused-memory code reads that shape. Its
# only reader is graphiti_core's self-expiry guard in
# `graphiti_core/utils/maintenance/edge_operations.py::resolve_extracted_edge`
# (`if resolved_edge.expired_at is None:`), which applies only when the edge is
# re-resolved as an LLM duplicate of a new fact: a kept `expired_at` stops that
# guard from expiring the restored edge again.
#
# Every read answering "what is currently true?" applies this invariant: reads
# through graphiti's own search pass `active_edge_filter()`, Cypher written
# against RELATES_TO interpolates `ACTIVE_EDGE_PREDICATE`, and Python holding
# an edge asks `edge_is_active`. Maintenance, audit, and uuid-keyed paths
# deliberately do NOT — they must see retired edges;
# `graphiti_client.py::GraphitiBackend.count_foreign_relationships` most
# emphatically so.
RETIREMENT_MARKERS: tuple[str, ...] = ('invalid_at',)


def active_edge_filter() -> SearchFilters:
    """The active-edge invariant as graphiti SearchFilters, for reads through graphiti's own search."""
    return SearchFilters.model_validate({
        marker: [[DateFilter(comparison_operator=ComparisonOperator.is_null)]]
        for marker in RETIREMENT_MARKERS
    })


def _compile_active_edge_predicate() -> str:
    [predicate], params = edge_search_filter_query_constructor(
        active_edge_filter(), GraphProvider.FALKORDB,
    )
    if params:
        raise RuntimeError(f'the active-edge predicate must bind no parameters, got {params!r}')
    return predicate


ACTIVE_EDGE_PREDICATE = _compile_active_edge_predicate()


def edge_is_active(edge: Any) -> bool:
    """Whether *edge* (an EntityEdge, or anything carrying its attributes) carries no retirement marker."""
    return all(getattr(edge, marker, None) is None for marker in RETIREMENT_MARKERS)


# graphiti_core's FalkorDB save flattens `source_uuid`/`target_uuid` onto the
# edge; fused-memory stamps the `*_node_uuid` pair. All four name an endpoint,
# so a relocated edge takes them from its own endpoints, never from the old edge.
_ENDPOINT_OF_REASSERTED_PROPERTY: Mapping[str, str] = MappingProxyType({
    'source_uuid': 'startNode',
    'target_uuid': 'endNode',
    'source_node_uuid': 'startNode',
    'target_node_uuid': 'endNode',
})
RELOCATION_REASSERTED_PROPERTIES: tuple[str, ...] = tuple(_ENDPOINT_OF_REASSERTED_PROPERTY)


# `fact_embedding` is deliberately not re-asserted in-graph: `+=` already keeps
# it a Vectorf32 that the vector index returns, and `vecf32()` over a Vectorf32
# errors (both measured on FalkorDB 4.18).
def relocation_set_clause(*, new: str, old: str, overrides: Mapping[str, str]) -> str:
    """The SET clause relocating the edge *old* onto the freshly CREATEd edge *new*, in the same query.

    *overrides* maps a property to the Cypher expression it takes instead of the
    carried value, applied in order after the carry.

    Raises:
        ValueError: an override names a property in RELOCATION_REASSERTED_PROPERTIES.
    """
    for prop in overrides:
        if prop in _ENDPOINT_OF_REASSERTED_PROPERTY:
            raise ValueError(
                f'relocation override {prop!r} names an endpoint id: endpoint ids always '
                f"come from the relocated edge's own endpoints"
            )
    assignments = [f'{new} += properties({old})']
    assignments += [
        f'{new}.{prop} = {endpoint}({new}).uuid'
        for prop, endpoint in _ENDPOINT_OF_REASSERTED_PROPERTY.items()
    ]
    assignments += [f'{new}.{prop} = {expression}' for prop, expression in overrides.items()]
    return 'SET ' + ', '.join(assignments)


def reminted_uuid_overrides(*, old: str, new_uuid: str) -> dict[str, str]:
    """The overrides of a relocation that gives the edge the fresh uuid *new_uuid*.

    `superseded_edge_uuid` keeps the ORIGINAL stamp when *old* already carries
    one, else names *old*'s uuid. A relocation that keeps the uuid passes no
    uuid override, and `+=` carries any existing stamp unchanged.
    """
    return {
        'uuid': new_uuid,
        'superseded_edge_uuid': f'coalesce({old}.superseded_edge_uuid, {old}.uuid)',
    }


CROSS_GRAPH_REASSERTED_PROPERTIES: tuple[str, ...] = ('fact_embedding',)


def cross_graph_property_map(properties: Mapping[str, Any]) -> dict[str, Any]:
    """*properties* without CROSS_GRAPH_REASSERTED_PROPERTIES, for a copy into another graph.

    A cross-graph copy cannot carry those in a parameter map: the client
    decodes a vector to a lossy List.
    `maintenance/cross_graph_move.py::cross_graph_embedding_reassert` re-asserts
    them on the copy.
    """
    return {
        prop: value
        for prop, value in properties.items()
        if prop not in CROSS_GRAPH_REASSERTED_PROPERTIES
    }
