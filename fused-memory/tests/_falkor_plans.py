"""Pin the FalkorDB plan shape of the Cypher graphiti issues.

``spy_on_traffic`` captures the Cypher a live driver issues and the records
each query returned (``spy_on_queries`` and ``spy_on_replies`` take one side
of it), ``explain`` asks FalkorDB how it
would plan one captured query, ``profile`` runs a captured query under
GRAPH.PROFILE, ``non_leaf_scans`` reads the structured plan for scans that
re-execute once per input row, ``scan_operators`` lists every scan the plan
runs, and ``peak_records_produced`` reads the most records any operator of a
profiled plan produced. ``match_pattern`` and ``anchors_on_a_labelled_node``
are their static, connection-free counterparts: they read the Cypher text
itself for the pattern FalkorDB plans its scans from.
``projects_whole_property_map`` reads it for a ``properties(...)`` projection,
which carries every stored embedding vector into the reply.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

from _query_recorder import IssuedQuery
from falkordb.asyncio.graph import AsyncGraph
from falkordb.execution_plan import ExecutionPlan, Operation
from graphiti_core.driver.driver import GraphDriver


@dataclass(frozen=True)
class DriverTraffic:
    """What a spied driver sent and got back, one entry per query, in issue order."""

    queries: list[IssuedQuery] = field(default_factory=list)
    replies: list[list[dict[str, Any]]] = field(default_factory=list)


def spy_on_traffic(driver: GraphDriver) -> DriverTraffic:
    """Record every query *driver* issues, and the records it returned, while still executing it.

    A query is recorded before it runs, so one that raises is still seen. Each
    reply is copied as it arrives: graphiti's record parsers pop keys from the
    records they are handed. graphiti's driver answers an index that already
    exists with ``None``, recorded here as no records.
    """
    traffic = DriverTraffic()
    execute = driver.execute_query

    async def spy(cypher: str, **params: Any):
        traffic.queries.append(IssuedQuery(cypher, params))
        result = await execute(cypher, **params)
        records = [] if result is None else result[0]
        traffic.replies.append(copy.deepcopy(list(records)))
        return result

    driver.execute_query = spy  # pyright: ignore[reportAttributeAccessIssue]
    return traffic


def spy_on_queries(driver: GraphDriver) -> list[IssuedQuery]:
    """Record every query *driver* issues while still executing it."""
    return spy_on_traffic(driver).queries


def spy_on_replies(driver: GraphDriver) -> list[list[dict[str, Any]]]:
    """Record the records of every query *driver* issues while still executing it."""
    return spy_on_traffic(driver).replies


def _server_params(query: IssuedQuery) -> dict[str, Any]:
    """*query*'s params as FalkorDB takes them: graphiti's driver-side routing_ hint dropped."""
    return {key: value for key, value in query.params.items() if key != 'routing_'}


async def explain(graph: AsyncGraph, query: IssuedQuery) -> ExecutionPlan:
    return await graph.explain(query.cypher, _server_params(query))


async def profile(graph: AsyncGraph, query: IssuedQuery) -> ExecutionPlan:
    """Run *query* under GRAPH.PROFILE: its plan, with the records each operator produced."""
    return await graph.profile(query.cypher, _server_params(query))


def _operations(plan: ExecutionPlan) -> Iterator[Operation]:
    pending = [plan.structured_plan]
    while pending:
        operation = pending.pop()
        yield operation
        pending.extend(operation.children)


def non_leaf_scans(plan: ExecutionPlan) -> list[str]:
    """Scan operators that have children; each is re-executed once per input row."""
    return [
        operation.name
        for operation in _operations(plan)
        if operation.name.endswith('Scan') and operation.children
    ]


def scan_operators(plan: ExecutionPlan) -> list[str]:
    """Every scan operator in *plan*, leaf or not."""
    return [operation.name for operation in _operations(plan) if operation.name.endswith('Scan')]


def peak_records_produced(plan: ExecutionPlan) -> int:
    """The most records any one operator of a profiled *plan* produced."""
    return max(operation.records_produced for operation in _operations(plan))


def match_pattern(cypher: str) -> str:
    """The text between MATCH and the first WITH, from which FalkorDB plans its scans."""
    return cypher.split('MATCH', 1)[1].split('WITH', 1)[0]


def anchors_on_a_labelled_node(pattern: str) -> bool:
    """A labelled node such as ``(n:Entity)`` makes FalkorDB scan that label first."""
    return re.search(r'\(\s*\w*\s*:', pattern) is not None


def projects_whole_property_map(cypher: str) -> bool:
    """``properties(e)`` or ``properties(n)`` returns every stored property, embeddings included."""
    return re.search(r'\bproperties\s*\(', cypher) is not None
