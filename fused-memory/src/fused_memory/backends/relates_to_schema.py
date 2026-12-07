"""The one home of what a graphiti RELATES_TO edge's stored properties mean.

The active-edge invariant comes from one retirement-marker list, rendered in
the three forms its readers need: ``active_edge_filter()`` (graphiti
SearchFilters, for reads through graphiti's search), ``ACTIVE_EDGE_PREDICATE``
(the same filter compiled to a Cypher predicate over the edge alias ``e``) and
``edge_is_active`` (for edges already read into Python).
"""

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
