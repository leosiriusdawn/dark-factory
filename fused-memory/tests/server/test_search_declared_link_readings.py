"""A reader sees a declared relation's live reading through the MCP tools (plans/fused-recall-relations-and-routes-prd.md C3, rows B2 and B9 to B13).

A real task store, a real ``MemoryService`` over the Mem0 notes double or a
routed graph, a real ``WriteJournal`` where the journal row is read, and the
orchestrator's own parser and renderer over the reply. B2 writes through a
graph backend over ``FakeGraphitiClient`` and runs the queued write
(``tests/_declared_link_graph_writes.py``), then reads through a routed graph
sharing the same declared link registry. B12 parses and renders a reply with
plan 1's reader, loaded from the blob main shipped just before β
(``PLAN_ONE_READER_COMMIT``), because a running orchestrator may still be on it.
"""

from __future__ import annotations

import importlib.util
import json
import logging
import subprocess
import sys
import uuid
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _declared_link_graph_writes import graph_write_service, run_enqueued_write
from _routing_graph import backend_over, entity_edge, name_graph
from _task_facts_store import TaskFactsStore
from mcp.server.fastmcp import FastMCP
from orchestrator.agents.live_task_status import render_live_task_status
from orchestrator.agents.memory_recall import reported_task_facts

from fused_memory.server.tools import create_mcp_server
from fused_memory.services import memory_reads
from fused_memory.services.declared_link_registry import DeclaredLinkRegistry
from fused_memory.services.write_journal import WriteJournal
from fused_memory.utils.canonical_labels import Referent
from fused_memory.utils.referent_resolution import DeclaredLink, Relation
from server.journal_rows import search_rows
from server.notes_store_harness import NotesStore
from server.task_facts_harness import task_facts_store_fixture

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

PROJECT = 'dark_factory'
UNREADABLE = 'declared link registry could not be read: '

store = task_facts_store_fixture(PROJECT)


@pytest_asyncio.fixture
async def journal(tmp_path):
    opened = WriteJournal(tmp_path / 'declared_link_readings_wj')
    await opened.initialize()
    yield opened
    await opened.close()


def _server(store: TaskFactsStore, service: Any, journal: WriteJournal | None = None) -> FastMCP:
    interceptor = AsyncMock()
    interceptor.get_task_facts = AsyncMock(side_effect=store.backend.get_task_facts)
    return create_mcp_server(
        service, task_interceptor=interceptor, write_journal=journal, known_projects=store.known_projects,
    )


async def _call(server: FastMCP, tool: str, **arguments: Any) -> dict[str, Any]:
    return await server._tool_manager.call_tool(tool, {'project_id': PROJECT, **arguments})


def _entry(reply: dict[str, Any], task_id: str) -> dict[str, Any]:
    [entry] = [entry for entry in reply['task_facts']['tasks'] if entry['ref'] == f'{PROJECT}:{task_id}']
    return entry


class TestB9ADeclaredFixReadsLive:
    @pytest.mark.asyncio
    async def test_the_reading_follows_the_task_and_the_note_never_changes(
        self, store: TaskFactsStore, mock_config, build_memory_service, journal,
    ):
        task_id = await store.add('Unpark the merge lane')
        service = build_memory_service(mock_config, mem0=NotesStore(), write_journal=journal)
        server = _server(store, service, journal)

        written = await _call(
            server, 'add_memory',
            content='The merge lane stays parked behind verify.',
            category='observations_and_summaries', agent_id='claude-task-12465',
            entities=[{'id': int(task_id), 'relation': 'fix'}],
        )
        assert 'error' not in written, written
        [memory_id] = written['memory_ids']
        fix = {'result_id': memory_id, 'binding': 'structural', 'relation': 'fix'}
        assert _entry(written, task_id)['links'] == [{**fix, 'reading': 'fix not landed'}]

        before = await _call(server, 'search', query='merge lane', stores=['mem0'])
        store.merge(task_id, 'c0ffee1234')
        after = await _call(server, 'search', query='merge lane', stores=['mem0'])

        assert _entry(before, task_id)['links'] == [{**fix, 'reading': 'fix not landed'}]
        assert _entry(after, task_id)['links'] == [{**fix, 'reading': 'fix landed'}]
        assert [r['content'] for r in after['results']] == [r['content'] for r in before['results']]
        facts = reported_task_facts(after)
        assert facts is not None
        rendered = render_live_task_status(facts, project_id=PROJECT, own_task_id=None)
        assert '(declared fix: fix landed)' in rendered, rendered
        first_search, _ = await search_rows(journal)
        assert first_search['result_summary']['readings'] == {'fix not landed': 1}


async def _write_note(server: FastMCP, content: str, **arguments: Any) -> str:
    written = await _call(
        server, 'add_memory', content=content, category='observations_and_summaries',
        agent_id='claude-task-12467', **arguments,
    )
    assert 'error' not in written, written
    [memory_id] = written['memory_ids']
    return memory_id


class TestB10ABlockerOnACancelledTask:
    @pytest.mark.asyncio
    async def test_reads_blocker_withdrawn_in_the_reply_and_the_briefing(
        self, store: TaskFactsStore, mock_config, build_memory_service, journal,
    ):
        task_id = await store.add('Unpark the merge lane', status='cancelled')
        server = _server(store, build_memory_service(mock_config, mem0=NotesStore(), write_journal=journal), journal)
        memory_id = await _write_note(
            server, 'The merge lane stays parked behind verify.',
            entities=[{'id': int(task_id), 'relation': 'blocker'}],
        )

        reply = await _call(server, 'search', query='merge lane', stores=['mem0'])

        assert _entry(reply, task_id)['links'] == [
            {'result_id': memory_id, 'binding': 'structural', 'relation': 'blocker', 'reading': 'blocker withdrawn'},
        ]
        facts = reported_task_facts(reply)
        assert facts is not None
        rendered = render_live_task_status(facts, project_id=PROJECT, own_task_id=None)
        assert '(declared blocker: blocker withdrawn)' in rendered, rendered


class TestB11PerResultTies:
    @pytest.mark.asyncio
    async def test_a_declared_and_a_mentioned_result_each_keep_their_own_tie(
        self, store: TaskFactsStore, mock_config, build_memory_service, journal,
    ):
        task_id = await store.add('Unpark the merge lane')
        server = _server(store, build_memory_service(mock_config, mem0=NotesStore(), write_journal=journal), journal)
        declared = await _write_note(
            server, 'The merge lane stays parked behind verify.',
            entities=[{'id': int(task_id), 'relation': 'fix'}],
        )
        mentioned = await _write_note(server, f'Task {task_id} is pending')

        reply = await _call(server, 'search', query='merge lane', stores=['mem0'])

        entry = _entry(reply, task_id)
        assert entry['binding'] == 'structural'
        assert entry['links'] == [
            {'result_id': declared, 'binding': 'structural', 'relation': 'fix', 'reading': 'fix not landed'},
            {'result_id': mentioned, 'binding': 'mentioned', 'relation': None, 'reading': None},
        ]
        assert [link['result_id'] for link in entry['links']] == [
            result_id for result_id in entry['result_ids'] if result_id in {declared, mentioned}
        ]


async def _graph_search(store: TaskFactsStore, service: Any, backend: Any) -> dict[str, Any]:
    backend.client.search = AsyncMock(return_value=[
        entity_edge('e1', 'n-task', 'n-r', group=PROJECT, fact='Leo reviewed the wiring', episodes=['ep1']),
    ])
    return await _call(_server(store, service), 'search', query='the wiring', stores=['graphiti'])


class TestB13AGraphHitsDeclaredLinks:
    @pytest.mark.asyncio
    async def test_an_unreadable_registry_keeps_the_structural_binding_and_says_so(
        self, store: TaskFactsStore, mock_config, make_backend, build_memory_service, tmp_path,
    ):
        task_id = await store.add('Wire the reply')
        registry = DeclaredLinkRegistry(data_dir=tmp_path / 'declared')
        await registry.initialize()
        await registry.close()
        backend = backend_over(mock_config, make_backend, name_graph({'n-task': f'Task {task_id}', 'n-r': 'Redis'}), group=PROJECT)
        service = build_memory_service(mock_config, graphiti=backend, declared_link_registry=registry)

        reply = await _graph_search(store, service, backend)

        entry = _entry(reply, task_id)
        assert entry['binding'] == 'structural'
        assert entry['links'] == [{'result_id': 'e1', 'binding': 'structural', 'relation': None, 'reading': None}]
        assert reply['task_facts']['declared_links_unavailable'].startswith(UNREADABLE)

    @pytest.mark.asyncio
    async def test_no_registry_wired_is_named_in_the_reply_without_a_warning(
        self, store: TaskFactsStore, mock_config, make_backend, build_memory_service, caplog,
    ):
        task_id = await store.add('Wire the reply')
        backend = backend_over(mock_config, make_backend, name_graph({'n-task': f'Task {task_id}', 'n-r': 'Redis'}), group=PROJECT)
        service = build_memory_service(mock_config, graphiti=backend)

        with caplog.at_level(logging.WARNING, logger=memory_reads.__name__):
            reply = await _graph_search(store, service, backend)

        assert _entry(reply, task_id)['binding'] == 'structural'
        assert reply['task_facts']['declared_links_unavailable'] == f'{UNREADABLE}declared link registry not open'
        assert [r for r in caplog.records if r.name == memory_reads.__name__] == []

    @pytest.mark.asyncio
    async def test_a_readable_registry_gives_the_graph_hit_its_reading(
        self, store: TaskFactsStore, mock_config, make_backend, build_memory_service, tmp_path,
    ):
        task_id = await store.add('Hold the lane')
        store.merge(task_id, 'c0ffee1234')
        registry = DeclaredLinkRegistry(data_dir=tmp_path / 'declared')
        await registry.initialize()
        try:
            await registry.record(
                'ep1', [DeclaredLink(Referent(number=task_id), Relation.BLOCKER)], project_id=PROJECT,
            )
            backend = backend_over(
                mock_config, make_backend, name_graph({'n-task': 'Leo', 'n-r': 'Redis'}), group=PROJECT,
            )
            service = build_memory_service(mock_config, graphiti=backend, declared_link_registry=registry)

            reply = await _graph_search(store, service, backend)
        finally:
            await registry.close()

        assert _entry(reply, task_id)['links'] == [
            {'result_id': 'e1', 'binding': 'structural', 'relation': 'blocker', 'reading': 'blocker cleared'},
        ]
        assert 'declared_links_unavailable' not in reply['task_facts']


class TestB2AGraphWritesLinkReachesItsFacts:
    @pytest.mark.asyncio
    async def test_the_minted_episode_is_the_key_the_search_resolves(
        self, store: TaskFactsStore, mock_config, make_backend, build_memory_service,
        make_backend_over_fake_graphiti, journal, tmp_path,
    ):
        task_id = await store.add('Hold the lane')
        registry = DeclaredLinkRegistry(data_dir=tmp_path / 'declared')
        await registry.initialize()
        try:
            writer, fake = graph_write_service(
                build_memory_service, mock_config, journal, registry, make_backend_over_fake_graphiti,
            )
            written = await _call(
                _server(store, writer, journal), 'add_memory',
                content='Leo chose to keep the merge lane parked overnight.',
                category='decisions_and_rationale', agent_id='claude-task-12467',
                entities=[{'id': int(task_id), 'relation': 'blocker'}],
            )
            assert 'error' not in written, written
            episode_uuid, _ = await run_enqueued_write(writer, fake)
            assert await registry.links_for_episodes([episode_uuid]) == {
                episode_uuid: (DeclaredLink(Referent(number=task_id, project_id=PROJECT), Relation.BLOCKER),),
            }

            backend = backend_over(
                mock_config, make_backend, name_graph({'n-task': 'Leo', 'n-r': 'Redis'}), group=PROJECT,
            )
            backend.client.search = AsyncMock(return_value=[
                entity_edge('e1', 'n-task', 'n-r', group=PROJECT, fact='Leo parked the lane', episodes=[episode_uuid]),
            ])
            reader = build_memory_service(mock_config, graphiti=backend, declared_link_registry=registry)
            reply = await _call(_server(store, reader), 'search', query='the lane', stores=['graphiti'])
        finally:
            await registry.close()

        assert _entry(reply, task_id)['links'] == [
            {'result_id': 'e1', 'binding': 'structural', 'relation': 'blocker', 'reading': 'blocker open'},
        ]
        assert 'declared_links_unavailable' not in reply['task_facts']


PLAN_ONE_READER_COMMIT = '281752502fad2bc36d13cb1103df976b51ffe179'
PLAN_ONE_READER_PATH = 'orchestrator/src/orchestrator/agents/live_task_status.py'
CHECKOUT_ROOT = Path(__file__).resolve().parents[3]


def _plan_ones_reader(tmp_path: Path) -> ModuleType:
    """The orchestrator's task_facts reader as main last shipped it before β, loaded from its pinned blob."""
    blob = subprocess.run(
        ['git', '-C', str(CHECKOUT_ROOT), 'show', f'{PLAN_ONE_READER_COMMIT}:{PLAN_ONE_READER_PATH}'],
        capture_output=True, text=True, check=True,
    ).stdout
    source = tmp_path / 'plan_one_live_task_status.py'
    source.write_text(blob)
    name = f'plan_one_live_task_status_{uuid.uuid4().hex}'
    spec = importlib.util.spec_from_file_location(name, source)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        del sys.modules[name]
    return module


class TestB12PlanOnesReaderReadsANewReply:
    @pytest.mark.asyncio
    async def test_a_reply_carrying_links_parses_and_renders_without_them(
        self, store: TaskFactsStore, mock_config, build_memory_service, journal, tmp_path,
    ):
        old_reader = _plan_ones_reader(tmp_path)
        task_id = await store.add('Unpark the merge lane')
        server = _server(store, build_memory_service(mock_config, mem0=NotesStore(), write_journal=journal), journal)
        await _write_note(
            server, 'The merge lane stays parked behind verify.',
            entities=[{'id': int(task_id), 'relation': 'fix'}],
        )

        reply = json.loads(json.dumps(await _call(server, 'search', query='merge lane', stores=['mem0'])))
        assert _entry(reply, task_id)['links'], 'the reply carries no links; this row tests nothing'

        facts = old_reader.parse_task_facts(reply['task_facts'])
        assert isinstance(facts, old_reader.LiveTaskFacts), facts
        rendered = old_reader.render_live_task_status(facts, project_id=PROJECT, own_task_id=None)
        assert f'- pending: {task_id} "Unpark the merge lane"' in rendered.splitlines(), rendered
        assert '(declared' not in rendered
