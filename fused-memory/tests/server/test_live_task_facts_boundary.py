"""Boundary rows of plans/live-task-facts-at-recall-prd.md's Boundary-test sketch that no leaf joined; full row index: plans/live-task-facts-at-recall-prd.evidence/OMEGA-2026-12-09.md."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest
from _routing_graph import NODE_NAME_READ, RoutingGraph, entity_edge, service_over
from _task_facts_store import TaskFactsStore
from mcp.server.fastmcp import FastMCP

from server.task_facts_harness import served, task_facts_store_fixture

pytestmark = [pytest.mark.whole_tree_guard]

PROJECT = 'dark_factory'

store = task_facts_store_fixture(PROJECT)


def _name_graph(names: dict[str, str]) -> RoutingGraph:
    return RoutingGraph([
        (NODE_NAME_READ, lambda params: [
            [uuid, names[uuid]] for uuid in params['uuids'] if uuid in names
        ]),
    ])


async def _graph_search(
    store: TaskFactsStore, graph: RoutingGraph, hits: list, *, mock_config, make_backend, build_memory_service,
) -> dict[str, Any]:
    service, backend = service_over(mock_config, make_backend, build_memory_service, graph, group=PROJECT)
    backend.client.search = AsyncMock(return_value=hits)
    server, _interceptor = served(store, service)
    return await _call_search(server)


async def _call_search(server: FastMCP) -> dict[str, Any]:
    return await server._tool_manager.call_tool(
        'search', {'query': 'the wiring', 'project_id': PROJECT, 'stores': ['graphiti']},
    )


class TestSearchReplyOverTheGraph:
    @pytest.mark.asyncio
    async def test_b2_a_graph_hit_on_a_task_node_names_it_and_binds_it_structurally(
        self, store: TaskFactsStore, mock_config, make_backend, build_memory_service,
    ):
        task_id = await store.add('Wire the reply')
        store.merge(task_id, 'c0ffee1234')
        graph = _name_graph({'n-task': f'Task {task_id}', 'n-r': 'Redis'})
        hits = [entity_edge('e1', 'n-task', 'n-r', group=PROJECT, fact='Leo reviewed the wiring')]

        reply = await _graph_search(
            store, graph, hits,
            mock_config=mock_config, make_backend=make_backend, build_memory_service=build_memory_service,
        )

        (result,) = reply['results']
        assert result['id'] == 'e1'
        assert result['entities'] == [f'Task {task_id}', 'Redis']
        assert reply['task_facts']['tasks'] == [{
            'ref': f'{PROJECT}:{task_id}', 'binding': 'structural', 'result_ids': ['e1'],
            'lookup': 'found', 'status': 'done', 'title': 'Wire the reply',
            'waits_on': [], 'finished': {'how': 'merged', 'commit': 'c0ffee1234'},
        }]

    @pytest.mark.asyncio
    async def test_b5_an_unregistered_project_could_not_be_checked_and_a_missing_id_has_no_such_task(
        self, store: TaskFactsStore, mock_config, make_backend, build_memory_service,
    ):
        graph = _name_graph({'n-far': 'nowhere:5', 'n-r': 'Redis', 'n-q': 'Queue'})
        hits = [
            entity_edge('e1', 'n-far', 'n-r', group=PROJECT, fact='Mirrors an upstream fix'),
            entity_edge('e2', 'n-r', 'n-q', group=PROJECT, fact='Task 999999 was filed'),
        ]

        reply = await _graph_search(
            store, graph, hits,
            mock_config=mock_config, make_backend=make_backend, build_memory_service=build_memory_service,
        )

        assert reply['task_facts']['tasks'] == [
            {
                'ref': 'nowhere:5', 'binding': 'structural', 'result_ids': ['e1'],
                'lookup': 'could_not_check', 'reason': 'project not registered',
            },
            {
                'ref': f'{PROJECT}:999999', 'binding': 'mentioned', 'result_ids': ['e2'],
                'lookup': 'no_such_task',
            },
        ]
