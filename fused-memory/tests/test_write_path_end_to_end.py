"""Boundary row 20 of plans/review-all-s26-memory-service-write-path-and-graph-client-prd.md.

``add_memory`` runs end to end: the real SQLite durable queue, ``start()``, the
typed executor, the episode-identity reconciler under ``identity_lock``, the
write journal and the response. The journal rows the tests read are written by
the real queue worker, not seeded (INV-13). The file's own AST check finds in
it none of the private-name shapes that check covers: attribute reads, imports,
keywords, whole-string dotted patch targets, and attributes named by a string
argument to setattr/getattr/delattr/hasattr or patch.object. A name built at
run time, such as an f-string patch target, is outside it.
"""

from __future__ import annotations

import ast
import functools
import json
import logging
import re
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NamedTuple
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _ast_guard import parse_python_module
from _fm_helpers import mock_memory_backends
from _fm_polling import poll_until
from _graph_access_fake import FakeGraphAccess
from graphiti_core import Graphiti
from graphiti_core.graphiti import AddEpisodeResults
from graphiti_core.nodes import EntityNode, EpisodeType, EpisodicNode

from fused_memory.backends.llm_clients import wrapped_llm_clients
from fused_memory.backends.sdk_client_lifecycle import close_wrapped_sdk_clients
from fused_memory.models.enums import SourceStore
from fused_memory.models.memory import (
    AddMemoryResponse,
    Mem0WriteState,
    render_add_memory_message,
)
from fused_memory.services.episode_identity import ReconcileStats
from fused_memory.services.memory_service import MemoryService
from fused_memory.services.write_journal import WriteJournal

pytestmark = pytest.mark.medium

FUSED_MEMORY_DOTTED_PATH = re.compile(r'fused_memory(\.[A-Za-z_]\w*)+')


class PrivateNameHit(NamedTuple):
    lineno: int
    col_offset: int
    kind: str
    name: str


def is_private_name(name: str) -> bool:
    is_dunder = name.startswith('__') and name.endswith('__')
    return name.startswith('_') and not is_dunder


def is_private_fused_memory_path(path: str) -> bool:
    segments = path.split('.')
    return segments[0] == 'fused_memory' and any(map(is_private_name, segments))


def private_attribute_hits(node: ast.AST) -> Iterator[PrivateNameHit]:
    if isinstance(node, ast.Attribute) and is_private_name(node.attr):
        yield PrivateNameHit(node.lineno, node.col_offset, 'attribute', node.attr)


def private_import_hits(node: ast.AST) -> Iterator[PrivateNameHit]:
    """Private fused_memory module segments, and private names imported from any module.

    A tests/_*.py helper module's own underscore is its collision-avoidance
    convention (see _ast_guard's docstring), not privacy, so only fused_memory
    module paths are checked.
    """
    if isinstance(node, ast.Import):
        module_paths = [alias.name for alias in node.names]
        imported_names: list[str] = []
    elif isinstance(node, ast.ImportFrom):
        module_paths = [node.module or '']
        imported_names = [alias.name for alias in node.names]
    else:
        return
    for path in filter(is_private_fused_memory_path, module_paths):
        yield PrivateNameHit(node.lineno, node.col_offset, 'module path', path)
    for name in filter(is_private_name, imported_names):
        yield PrivateNameHit(node.lineno, node.col_offset, 'imported name', name)


def private_keyword_hits(node: ast.AST) -> Iterator[PrivateNameHit]:
    if isinstance(node, ast.keyword) and node.arg is not None and is_private_name(node.arg):
        yield PrivateNameHit(node.lineno, node.col_offset, 'keyword', node.arg)


def private_patch_target_hits(node: ast.AST) -> Iterator[PrivateNameHit]:
    if (
        isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and FUSED_MEMORY_DOTTED_PATH.fullmatch(node.value)
        and is_private_fused_memory_path(node.value)
    ):
        yield PrivateNameHit(node.lineno, node.col_offset, 'patch target', node.value)


ATTRIBUTE_BY_NAME_ACCESSORS = frozenset({'setattr', 'getattr', 'delattr', 'hasattr'})


def callee_name(func: ast.expr) -> str | None:
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def is_patch_object(func: ast.expr) -> bool:
    return (
        isinstance(func, ast.Attribute)
        and func.attr == 'object'
        and callee_name(func.value) == 'patch'
    )


def private_attribute_by_name_hits(node: ast.AST) -> Iterator[PrivateNameHit]:
    """``setattr(x, '_a', v)``, ``monkeypatch.setattr(x, '_a', v)``, ``getattr(x, '_a')``, ``patch.object(X, '_a')``."""
    if not isinstance(node, ast.Call) or len(node.args) < 2:
        return
    names_an_attribute = (
        callee_name(node.func) in ATTRIBUTE_BY_NAME_ACCESSORS or is_patch_object(node.func)
    )
    attribute = node.args[1]
    if (
        names_an_attribute
        and isinstance(attribute, ast.Constant)
        and isinstance(attribute.value, str)
        and is_private_name(attribute.value)
    ):
        yield PrivateNameHit(
            attribute.lineno, attribute.col_offset, 'attribute by name', attribute.value,
        )


PRIVATE_NAME_RULES = (
    private_attribute_hits,
    private_import_hits,
    private_keyword_hits,
    private_patch_target_hits,
    private_attribute_by_name_hits,
)


def private_name_references(tree: ast.Module) -> list[str]:
    hits = sorted(
        hit
        for node in ast.walk(tree)
        for rule in PRIVATE_NAME_RULES
        for hit in rule(node)
    )
    return [f'line {hit.lineno}: {hit.kind} {hit.name}' for hit in hits]

SEEDED_PRIVATE_SHAPES = """\
svc._write_journal
from fused_memory.services.memory_service import _rrf_score
from fused_memory.backends._x import y
svc.add_memory(content='c', _source='x')
'fused_memory.services.memory_service._edge_provenance'
monkeypatch.setattr(backend, '_client_for', f)
getattr(svc, '_write_journal')
patch.object(MemoryService, '_execute_graphiti_write')
"""

PUBLIC_TWINS = """\
svc.write_journal
from fused_memory.services.memory_service import MemoryService
from _graph_access_fake import FakeGraphAccess
add_memory(content='c')
'fused_memory.services.memory_service.MemoryService'
monkeypatch.setattr(backend, 'initialize', f)
getattr(svc, 'write_journal')
patch.object(MemoryService, 'add_memory')
"""


def test_the_check_flags_every_private_name_shape():
    assert private_name_references(ast.parse(SEEDED_PRIVATE_SHAPES)) == [
        'line 1: attribute _write_journal',
        'line 2: imported name _rrf_score',
        'line 3: module path fused_memory.backends._x',
        'line 4: keyword _source',
        'line 5: patch target fused_memory.services.memory_service._edge_provenance',
        'line 6: attribute by name _client_for',
        'line 7: attribute by name _write_journal',
        'line 8: attribute by name _execute_graphiti_write',
    ]
    assert private_name_references(ast.parse(PUBLIC_TWINS)) == []


def test_this_file_references_no_private_name():
    assert private_name_references(parse_python_module(Path(__file__))) == []


GROUP = 'write_path_e2e'
CAUSATION = 'write-path-e2e'
CONTENT = 'The write path journals one add_memory and lands both of its legs.'
EPISODE_UUID = 'episode-write-path'
NODE_UUID = 'node-write-path'
NODE_NAME = 'Write Path'


@dataclass(frozen=True)
class GraphResult:
    result_set: list[list[Any]]
    header: list[Any] = field(default_factory=list)


class GraphCall(NamedTuple):
    params: Mapping[str, Any]
    lock_held: bool


@dataclass
class RecordingGraph:
    """A raw falkordb-shaped graph that records whether GROUP's identity lock was held at each call.

    It answers the exact-name read for NODE_NAME with one node, and every
    other call with no rows.
    """

    lock_held: Callable[[], bool] = lambda: False
    calls: list[GraphCall] = field(default_factory=list)

    async def query(self, cypher: str, params: Mapping[str, Any] | None = None) -> GraphResult:
        return self.answer(params or {})

    async def ro_query(self, cypher: str, params: Mapping[str, Any] | None = None) -> GraphResult:
        return self.answer(params or {})

    def answer(self, params: Mapping[str, Any]) -> GraphResult:
        self.calls.append(GraphCall(params, self.lock_held()))
        if params.get('name') == NODE_NAME:
            return GraphResult([[NODE_UUID, NODE_NAME, None, ['Entity']]])
        return GraphResult([])


async def extracted_one_entity(self: Graphiti, **kwargs: Any) -> AddEpisodeResults:
    """graphiti_core's add_episode, minus the LLM: one episode, one entity node, no edges."""
    return AddEpisodeResults(
        episode=EpisodicNode(
            uuid=EPISODE_UUID,
            name=kwargs['name'],
            group_id=GROUP,
            source=EpisodeType.text,
            source_description=kwargs['source_description'],
            content=kwargs['episode_body'],
            valid_at=datetime.now(UTC),
        ),
        episodic_edges=[],
        nodes=[EntityNode(uuid=NODE_UUID, name=NODE_NAME, group_id=GROUP)],
        edges=[],
        communities=[],
        community_edges=[],
    )


@dataclass(frozen=True)
class JournalRows:
    write_op: Mapping[str, Any]
    backend_ops: tuple[Mapping[str, Any], ...]

    def backend_op_keys(self) -> set[tuple[str, str, int]]:
        return {(op['backend'], op['operation'], op['success']) for op in self.backend_ops}


@dataclass(frozen=True)
class LandedDualWrite:
    response: AddMemoryResponse
    before_start: JournalRows
    landed: JournalRows
    reconcile_stats: tuple[ReconcileStats, ...]
    graph_calls: tuple[GraphCall, ...]
    requested_group_ids: tuple[str, ...]
    referent_sources: Mapping[str, int]


async def sole_write_op_id(journal: WriteJournal) -> str:
    ops = await journal.get_ops_by_causation(CAUSATION)
    (write_op_id,) = [op['id'] for op in ops if op['layer'] == 'write_op']
    return write_op_id


async def journal_rows(journal: WriteJournal, write_op_id: str) -> JournalRows:
    write_op = await journal.get_write_op(write_op_id)
    assert write_op is not None
    backend_ops = await journal.get_backend_ops_for_write_op(write_op_id)
    return JournalRows(write_op, tuple(backend_ops))


async def terminal_rows(journal: WriteJournal, write_op_id: str) -> JournalRows | None:
    rows = await journal_rows(journal, write_op_id)
    return rows if rows.write_op['terminal_status'] is not None else None


def reconcile_stats_logged(records: list[logging.LogRecord]) -> tuple[ReconcileStats, ...]:
    return tuple(
        arg
        for record in records
        if isinstance(record.args, tuple)
        for arg in record.args
        if isinstance(arg, ReconcileStats)
    )


@pytest_asyncio.fixture
async def landed_dual_write(
    mock_config, tmp_path, build_memory_service, make_wired_backend, monkeypatch, caplog,
) -> AsyncIterator[LandedDualWrite]:
    graph = RecordingGraph()
    access = FakeGraphAccess({GROUP: graph})
    backend = make_wired_backend(mock_config, graph_access=access).backend
    graph.lock_held = functools.partial(backend.identity_lock_held, GROUP)
    monkeypatch.setattr(Graphiti, 'add_episode', extracted_one_entity)
    backend_initialize = AsyncMock()
    monkeypatch.setattr(backend, 'initialize', backend_initialize)
    journal = WriteJournal(tmp_path / 'wj')
    await journal.initialize()
    service = build_memory_service(
        mock_config,
        graphiti=backend,
        mem0=mock_memory_backends()['mem0'],
        write_journal=journal,
        known_projects={GROUP: str(tmp_path)},
    )
    try:
        await service.initialize()
        with caplog.at_level(logging.DEBUG, logger=MemoryService.__module__):
            response = await service.add_memory(
                content=CONTENT,
                category='entities_and_relations',
                project_id=GROUP,
                dual_write=True,
                causation_id=CAUSATION,
            )
            write_op_id = await sole_write_op_id(journal)
            before_start = await journal_rows(journal, write_op_id)
            await service.start()
            landed = await poll_until(functools.partial(terminal_rows, journal, write_op_id))
        yield LandedDualWrite(
            response=response,
            before_start=before_start,
            landed=landed,
            reconcile_stats=reconcile_stats_logged(caplog.records),
            graph_calls=tuple(graph.calls),
            requested_group_ids=access.requested_group_ids,
            referent_sources=service.identity.counts.referent_sources,
        )
    finally:
        await service.close()
        await journal.close()
        injected = backend_initialize.await_args
        llm_client = injected.kwargs.get('llm_client') if injected else None
        await close_wrapped_sdk_clients(wrapped_llm_clients(llm_client))


@pytest.mark.asyncio
async def test_the_response_is_honest(landed_dual_write: LandedDualWrite):
    response = landed_dual_write.response
    assert response.stores_written == [SourceStore.mem0]
    assert response.stores_queued == [SourceStore.graphiti]
    assert response.stores_pending_retry == []
    assert response.mem0_write_state is Mem0WriteState.LANDED
    assert response.message == render_add_memory_message(
        stores_written=[SourceStore.mem0], stores_queued=[SourceStore.graphiti],
    )


@pytest.mark.asyncio
async def test_the_enqueue_row_and_its_terminal_outcome_share_one_write_op_id(
    landed_dual_write: LandedDualWrite,
):
    landed = landed_dual_write.landed
    assert landed.write_op['operation'] == 'add_memory'
    assert landed.write_op['success'] == 1
    summary = json.loads(landed.write_op['result_summary'])
    assert summary['stores_queued'] == ['graphiti']
    assert summary['stores'] == ['mem0']
    assert landed.write_op['terminal_status'] == 'completed'
    assert landed.write_op['terminal_error'] is None
    assert {('mem0', 'add', 1), ('graphiti', 'add_episode', 1)} <= landed.backend_op_keys()


@pytest.mark.asyncio
async def test_the_rows_were_written_by_the_worker_start_launched(
    landed_dual_write: LandedDualWrite,
):
    before_start = landed_dual_write.before_start
    assert before_start.write_op['terminal_status'] is None
    assert not any(op['backend'] == 'graphiti' for op in before_start.backend_ops)
    assert ('mem0', 'add', 1) in before_start.backend_op_keys()
    landed = landed_dual_write.landed
    assert landed.write_op['terminal_status'] == 'completed'
    assert ('graphiti', 'add_episode', 1) in landed.backend_op_keys()


@pytest.mark.asyncio
async def test_the_reconciler_ran_under_the_identity_lock(landed_dual_write: LandedDualWrite):
    (stats,) = landed_dual_write.reconcile_stats
    assert stats.errors == []
    assert stats.nodes_resolved == 1
    calls = landed_dual_write.graph_calls
    assert calls
    assert all(call.lock_held for call in calls)
    assert any(call.params.get('name') == NODE_NAME for call in calls)
    assert set(landed_dual_write.requested_group_ids) == {GROUP}
    assert sum(landed_dual_write.referent_sources.values()) == 1
