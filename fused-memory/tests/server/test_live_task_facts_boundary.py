"""Boundary rows of plans/live-task-facts-at-recall-prd.md's Boundary-test sketch that no leaf joined; full row index: plans/live-task-facts-at-recall-prd.evidence/OMEGA-2026-12-09.md."""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _routing_graph import RoutingGraph, entity_edge, name_graph, service_over
from _task_facts_store import TaskFactsStore
from mcp.server.fastmcp import FastMCP
from orchestrator.agents.memory_recall import render_entity_block

from fused_memory.services.memory_reads import SearchResults
from server.task_facts_harness import served, task_facts_store_fixture
from server.write_triage_harness import (
    configure_pass_through_add_memory,
    configure_triage_config,
    search_candidate,
)

pytestmark = [pytest.mark.whole_tree_guard]

PROJECT = 'dark_factory'

store = task_facts_store_fixture(PROJECT)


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
        graph = name_graph({'n-task': f'Task {task_id}', 'n-r': 'Redis'})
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
            'links': [{'result_id': 'e1', 'binding': 'structural', 'relation': None, 'reading': None}],
            'lookup': 'found', 'status': 'done', 'title': 'Wire the reply',
            'waits_on': [], 'finished': {'how': 'merged', 'commit': 'c0ffee1234'},
        }]

    @pytest.mark.asyncio
    async def test_b5_an_unregistered_project_could_not_be_checked_and_a_missing_id_has_no_such_task(
        self, store: TaskFactsStore, mock_config, make_backend, build_memory_service,
    ):
        graph = name_graph({'n-far': 'nowhere:5', 'n-r': 'Redis', 'n-q': 'Queue'})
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
                'links': [{'result_id': 'e1', 'binding': 'structural', 'relation': None, 'reading': None}],
                'lookup': 'could_not_check', 'reason': 'project not registered',
            },
            {
                'ref': f'{PROJECT}:999999', 'binding': 'mentioned', 'result_ids': ['e2'],
                'links': [{'result_id': 'e2', 'binding': 'mentioned', 'relation': None, 'reading': None}],
                'lookup': 'no_such_task',
            },
        ]


_DATED_FACTS = {
    'e-reviewed': ('was reviewed.', '2026-09-02T10:00:00+00:00'),
    'e-merged': ('was merged.', '2026-09-14T07:58:01.179808+00:00'),
    'e-filed': ('was filed.', '2026-08-30T09:00:00+00:00'),
}


class TestEntityReplyIntoTheBriefing:
    @pytest.mark.asyncio
    async def test_b9_dated_edges_reach_the_briefing_newest_first(
        self, store: TaskFactsStore, mock_config, make_backend, build_memory_service,
    ):
        task_id = await store.add('Date the graph edges')
        store.merge(task_id, 'da7ed0e5')
        name = f'Task {task_id}'
        graph = RoutingGraph([
            ('{name: $name}', lambda _p: [['n-task', name, 'Carries its history as edges.', ['Entity']]]),
            ('RELATES_TO', lambda _p: [
                [uuid, f'{name} {fact}', 'RELATES', valid_at, None]
                for uuid, (fact, valid_at) in _DATED_FACTS.items()
            ]),
        ])
        service, _backend = service_over(mock_config, make_backend, build_memory_service, graph, group=PROJECT)
        server, _interceptor = served(store, service)

        reply = await server._tool_manager.call_tool('get_entity', {'name': name, 'project_id': PROJECT})

        assert {edge['uuid']: edge['temporal']['valid_at'] for edge in reply['edges']} == {
            uuid: valid_at for uuid, (_fact, valid_at) in _DATED_FACTS.items()
        }
        first = reply['task_facts']['tasks'][0]
        assert (first['ref'], first['binding'], first['lookup'], first['status']) == (
            f'{PROJECT}:{task_id}', 'structural', 'found', 'done',
        )

        block = render_entity_block(json.loads(json.dumps(reply)), name)

        assert [line for line in block.splitlines() if line.startswith(f'- {name} was ')] == [
            f'- {name} was merged. (2026-09-14)',
            f'- {name} was reviewed. (2026-09-02)',
            f'- {name} was filed. (2026-08-30)',
        ]


_BELOW_EVERY_BAND = 0.5


class TestMachineReadersGetPlainResults:
    @pytest.mark.parametrize(('triage_on', 'near_dup_on'), [
        pytest.param(False, True, id='near_duplicate_guard'),
        pytest.param(True, False, id='write_triage'),
    ])
    @pytest.mark.asyncio
    async def test_b13_a_machine_readers_search_hits_are_never_joined_to_task_facts(
        self, store: TaskFactsStore, triage_on: bool, near_dup_on: bool,
    ):
        task_id = await store.add('Keep readers plain', status='done')
        service = AsyncMock()
        configure_triage_config(service, enabled=triage_on, near_dup_guard_enabled=near_dup_on)
        configure_pass_through_add_memory(service)
        service.search.return_value = SearchResults([
            search_candidate(content=f'Task {task_id} remains pending', score=_BELOW_EVERY_BAND),
        ])
        server, interceptor = served(store, service)

        reply = await server._tool_manager.call_tool('add_memory', {
            'content': 'Leo prefers small commits', 'category': 'procedural_knowledge',
            'agent_id': 'claude-task-10088', 'project_id': PROJECT,
        })

        service.search.assert_awaited()
        service.add_memory.assert_awaited_once()
        assert 'error_type' not in reply, reply
        assert 'task_facts' not in reply
        interceptor.get_task_facts.assert_not_awaited()
