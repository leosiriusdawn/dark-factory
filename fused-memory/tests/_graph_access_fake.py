"""Test doubles for the bounded Cypher egress (``fused_memory/backends/graph_access.py``).

``FakeGraphAccess`` is the injected provider a test hands to
``GraphitiBackend.with_driver(..., graph_access=...)`` (or to
``make_backend(..., graph_access=...)``). It wraps the same raw graph doubles
``make_graph_mock`` builds in the production ``BudgetedGraph``, so the budget
under test is the real one. ``HangingRawGraph`` is the raw graph that never
answers, for proving a call is budgeted, and ``with_backend_budgets`` gives a
config the tiny budgets such a proof waits on. ``fake_falkordb`` is the
FalkorDB connection a real driver runs over, answering from the same mapping.

They live here rather than in ``conftest.py`` for the reason
``_graphiti_fake.py`` gives: a uniquely named ``tests/_*.py`` module cannot
collide with a sibling subproject's ``conftest`` when root-level pytest loads
several of them in one process.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from falkordb.asyncio import FalkorDB

from fused_memory.backends.graph_access import BudgetedGraph, GraphAccess, GraphHandle
from fused_memory.config.schema import FusedMemoryConfig, QueueConfig

_DEFAULT_READ_BUDGET_S: float = QueueConfig.model_fields['backend_read_timeout_seconds'].default
_DEFAULT_WRITE_BUDGET_S: float = QueueConfig.model_fields['backend_write_timeout_seconds'].default


def wired_graph(graphs: Mapping[str, Any], name: str) -> Any:
    """*graphs*' graph for *name*, or a KeyError naming it and every wired name."""
    if name not in graphs:
        raise KeyError(f'no graph wired for {name!r}; wired: {sorted(graphs)}')
    return graphs[name]


def listed_names(graphs: Mapping[str, Any], listing: tuple[str, ...] | None) -> list[str]:
    """*listing* verbatim when one is given, else *graphs*' wired names, sorted."""
    return sorted(graphs) if listing is None else list(listing)


def fake_falkordb(
    graphs: Mapping[str, Any] | None = None, *, listing: Iterable[str] | None = None,
) -> MagicMock:
    """A FalkorDB connection double over *graphs*, specced on the real connection.

    ``select_graph(name)`` answers ``wired_graph(graphs, name)`` and
    ``list_graphs()`` answers ``listed_names(graphs, listing)``. Every other
    coroutine method, ``aclose`` included, is awaitable.
    """
    wired: Mapping[str, Any] = {} if graphs is None else graphs
    names = None if listing is None else tuple(listing)
    falkor = MagicMock(spec=FalkorDB)
    falkor.select_graph.side_effect = lambda name: wired_graph(wired, name)
    falkor.list_graphs = AsyncMock(side_effect=lambda: listed_names(wired, names))
    return falkor


def with_backend_budgets(
    config: FusedMemoryConfig, *, read_s: float, write_s: float,
) -> FusedMemoryConfig:
    """*config* with its backend read and write budgets replaced, left unvalidated."""
    return config.model_copy(update={
        'queue': config.queue.model_copy(update={
            'backend_read_timeout_seconds': read_s,
            'backend_write_timeout_seconds': write_s,
        }),
    })


class FakeGraphAccess(GraphAccess):
    """A provider over a fixed mapping of group id to raw graph double.

    ``list_graphs()`` answers ``listed_names(graphs, listing)``.
    ``requested_group_ids`` records every id ``graph()`` was asked for, in
    order, including one that is not wired.
    """

    def __init__(
        self,
        graphs: Mapping[str, Any],
        *,
        listing: Iterable[str] | None = None,
        read_budget_s: float = _DEFAULT_READ_BUDGET_S,
        write_budget_s: float = _DEFAULT_WRITE_BUDGET_S,
    ) -> None:
        self._graphs = dict(graphs)
        self._listing = None if listing is None else tuple(listing)
        self._requested: list[str] = []
        self._read_budget_s = read_budget_s
        self._write_budget_s = write_budget_s

    @property
    def requested_group_ids(self) -> tuple[str, ...]:
        return tuple(self._requested)

    def graph(self, group_id: str) -> GraphHandle:
        self._requested.append(group_id)
        return BudgetedGraph(
            wired_graph(self._graphs, group_id),
            name=group_id,
            read_budget_s=self._read_budget_s,
            write_budget_s=self._write_budget_s,
        )

    async def list_graphs(self) -> list[str]:
        return listed_names(self._graphs, self._listing)


async def wait_forever(*_args: Any, **_kwargs: Any) -> None:
    await asyncio.Event().wait()


class HangingRawGraph:
    """A raw falkordb-shaped graph whose every call waits forever."""

    async def query(self, *_args: Any) -> None:
        await wait_forever()

    async def ro_query(self, *_args: Any, **_kwargs: Any) -> None:
        await wait_forever()

    async def execute_command(self, *_args: Any) -> None:
        await wait_forever()

    async def delete(self, *_args: Any) -> None:
        await wait_forever()
