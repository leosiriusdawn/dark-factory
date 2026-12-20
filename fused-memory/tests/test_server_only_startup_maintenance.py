"""Graph startup maintenance runs only in the server (PRD ε rows 15-16).

plans/fm-cross-process-identity-exclusion-prd.md ε (R3, D10): opening a
MemoryService writes nothing to the graph. The index provisioning sweep and
the startup identity scan, whose dup-uuid edge repair writes, run only from
``MemoryService.run_startup_maintenance()``, which only ``run_server`` calls.
That maintenance provisions before it scans, and a failure in either half is
logged, never raised.

The maintenance tests run a REAL ``GraphitiBackend`` over :class:`RecordingGraph`,
so what they observe is the statements the graph was sent, not which private
methods ran. Row 16, the 6293 tripwire, lives with the other openings in
``tests/test_maintenance_utils.py::TestEachOpeningOnARealService``.
"""

from __future__ import annotations

import ast
import logging
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _falkor_index_doubles import LIVE_HEADER, rows_for
from _graph_access_fake import FakeGraphAccess, fake_falkordb
from _identity_hold_children import holding
from _json_event_records import json_event_records
from _offline_graphiti import connect_offline
from _run_server_ast import run_server_ast
from _served_queue import serve_queue_folder

from fused_memory.backends import graphiti_client
from fused_memory.backends.falkor_indices import expected_index_set, plan_index_statements
from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.backends.identity_holds import default_namespace, hold_name
from fused_memory.maintenance._utils import maintenance_service
from fused_memory.models.scope import KNOWN_PROJECT_ROOTS_ENV

#: The dup-uuid edge repair's detection read, and its per-edge write.
_DUP_UUID_DETECTION = 'collect(ID(e))'
_DUP_UUID_REPAIR = 'SET e.uuid'


class RecordingGraph:
    """A raw FalkorDB graph that records every statement and answers by cypher text.

    Every index is missing, the dup-uuid detection finds one duplicated pair,
    every other read finds nothing (so the dup-name alarm stays quiet) and a
    write returns an empty result. A statement containing :attr:`fail_on`
    raises instead, after it is recorded. ``log`` holds every statement in the
    order sent. Its methods take ``*args, **kwargs`` beyond the params because
    ``BudgetedGraph`` passes ``timeout=``.
    """

    def __init__(self) -> None:
        self.writes: list[str] = []
        self.reads: list[str] = []
        self.log: list[str] = []
        self.fail_on: str | None = None

    def _record(self, cypher: str) -> None:
        self.log.append(cypher)
        if self.fail_on is not None and self.fail_on in cypher:
            raise ConnectionError(f'injected failure on a statement containing {self.fail_on!r}')

    @staticmethod
    def _result(rows: list, header: list | None = None) -> MagicMock:
        result = MagicMock()
        result.result_set = rows
        result.header = [] if header is None else header
        return result

    async def ro_query(self, cypher: str, params: Any = None, *args: Any, **kwargs: Any) -> MagicMock:
        self.reads.append(cypher)
        self._record(cypher)
        if 'db.indexes' in cypher:
            return self._result(rows_for(set()), LIVE_HEADER)
        if _DUP_UUID_DETECTION in cypher:
            return self._result([['dup', [1, 2]]])
        return self._result([])

    async def query(self, cypher: str, params: Any = None, *args: Any, **kwargs: Any) -> MagicMock:
        self.writes.append(cypher)
        self._record(cypher)
        return self._result([])

    def repair_writes(self) -> list[str]:
        """The dup-uuid repair's SETs among the writes, in order."""
        return [w for w in self.writes if _DUP_UUID_REPAIR in w]

    def index_writes(self) -> list[str]:
        """Every write but the dup-uuid repair's: provisioning's index CREATEs, in order."""
        return [w for w in self.writes if _DUP_UUID_REPAIR not in w]


def _index_plan() -> list[str]:
    """The CREATE statements provisioning issues against a graph with no index."""
    return [statement for statement, _specs in plan_index_statements(expected_index_set())]


@pytest.fixture
def offline_registered_graph(monkeypatch, tmp_path, mock_config):
    """A config whose derived registry is {'g'}, the recorder every real driver reaches g through, and the connection.

    Returned as ``(config, recorder, falkor)``, *falkor* being the FalkorDB
    connection double whose ``list_graphs`` the graph listing awaits. The
    registry comes from ``KNOWN_PROJECT_ROOTS_ENV``, so GraphitiBackend's own
    D5 derivation runs. The empty OpenAI key skips the Responses preflight,
    and the Graphiti class is a double.
    """
    config = mock_config
    config.taskmaster = None
    root = tmp_path / 'g'
    root.mkdir()
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, str(root))
    config.llm.providers.openai.api_key = ''
    monkeypatch.setattr(graphiti_client, 'Graphiti', MagicMock(return_value=AsyncMock()))
    recorder = RecordingGraph()
    falkor = connect_offline(monkeypatch, fake_falkordb({'g': recorder}))
    return config, recorder, falkor


async def _open_and_maintain(config, build_memory_service) -> None:
    """Open a MemoryService over a real GraphitiBackend, run its startup maintenance, and close it."""
    service = build_memory_service(config, graphiti=GraphitiBackend(config))
    try:
        await service.initialize()
        await service.run_startup_maintenance()
    finally:
        await service.close()


class TestOnlyTheServerMaintainsTheGraph:
    """Row 15: an operator opening writes nothing; run_startup_maintenance provisions and repairs."""

    @pytest.mark.asyncio
    async def test_a_full_opening_writes_nothing_to_the_graph(self, offline_registered_graph):
        config, recorder, _falkor = offline_registered_graph
        # A FULL opening requires a folder a server has served (PRD ζ). The
        # stamp is written to the queue's sqlite store only, never the graph.
        await serve_queue_folder(config.queue.data_dir)

        async with maintenance_service(config=config) as (_, service):
            assert service is not None

        assert recorder.writes == [], 'a FULL operator opening wrote the graph'

    @pytest.mark.asyncio
    async def test_run_startup_maintenance_provisions_and_scans(
        self, offline_registered_graph, build_memory_service,
    ):
        config, recorder, _falkor = offline_registered_graph
        backend = GraphitiBackend(config)
        assert backend.registered_graph_ids == frozenset({'g'})
        service = build_memory_service(config, graphiti=backend)
        try:
            await service.initialize()
            assert recorder.log == [], 'initialize() sent the graph a statement'

            await service.run_startup_maintenance()
        finally:
            await service.close()

        assert recorder.index_writes() == _index_plan()
        assert len(recorder.repair_writes()) == 1
        assert any(_DUP_UUID_DETECTION in r for r in recorder.reads)

    @pytest.mark.asyncio
    async def test_provisioning_precedes_the_identity_scan(
        self, offline_registered_graph, build_memory_service,
    ):
        config, recorder, _falkor = offline_registered_graph

        await _open_and_maintain(config, build_memory_service)

        plan = set(_index_plan())
        creates = [i for i, statement in enumerate(recorder.log) if statement in plan]
        detections = [i for i, statement in enumerate(recorder.log) if _DUP_UUID_DETECTION in statement]
        assert creates, recorder.log
        assert detections, recorder.log
        assert max(creates) < min(detections), recorder.log

    @pytest.mark.asyncio
    async def test_refuses_before_initialize(self, mock_config):
        backend = GraphitiBackend(mock_config)

        with pytest.raises(RuntimeError, match='initialize'):
            await backend.run_startup_maintenance()

    @pytest.mark.timing(
        reason='the skip path is IdentityLockBusy after acquire_timeout_seconds; the child '
        'holds g throughout, so expiry is certain',
    )
    @pytest.mark.medium
    @pytest.mark.asyncio
    async def test_a_graph_held_by_another_process_is_skipped_and_its_holder_named(
        self, mock_config, make_backend, build_memory_service, caplog,
    ):
        """Row 15c: the dup-uuid repair takes each graph's INTERACTIVE identity lock.

        A real child process holds g, so g's repair is skipped and the
        warning names that child; h is still repaired. Provisioning writes may
        reach g, because index provisioning has its own lock.
        """
        mock_config.identity_lock.acquire_timeout_seconds = 0.2
        rec_g, rec_h = RecordingGraph(), RecordingGraph()
        backend = make_backend(
            mock_config,
            registered_graph_ids={'g', 'h'},
            graph_access=FakeGraphAccess({'g': rec_g, 'h': rec_h}),
        )
        service = build_memory_service(mock_config, graphiti=backend)

        with (
            caplog.at_level(logging.INFO, logger=graphiti_client.__name__),
            holding(hold_name(default_namespace(), 'g')) as holder,
        ):
            await service.run_startup_maintenance()

        assert rec_g.repair_writes() == []
        assert len(rec_h.repair_writes()) == 1
        skipped = json_event_records(caplog, 'startup_identity_repair_skipped', level=logging.WARNING)
        assert len(skipped) == 1, skipped
        assert skipped[0]['group'] == 'g'
        assert skipped[0]['holder_pid'] == holder.pid
        complete = [
            r.getMessage() for r in caplog.records
            if r.getMessage().startswith('startup identity scan complete')
        ]
        assert len(complete) == 1, complete
        assert 'graphs_skipped=1' in complete[0]


class TestStartupMaintenanceIsNeverAStartupGate:
    """A failure in either half is logged, never raised, and a provisioning failure still lets the scan run."""

    @pytest.mark.asyncio
    async def test_a_failed_index_read_still_repairs_and_does_not_raise(
        self, offline_registered_graph, build_memory_service,
    ):
        config, recorder, _falkor = offline_registered_graph
        recorder.fail_on = 'db.indexes'

        await _open_and_maintain(config, build_memory_service)  # must not raise

        assert recorder.index_writes() == []
        assert len(recorder.repair_writes()) == 1

    @pytest.mark.asyncio
    async def test_a_failed_dup_uuid_detection_does_not_raise(
        self, offline_registered_graph, build_memory_service,
    ):
        config, recorder, _falkor = offline_registered_graph
        recorder.fail_on = _DUP_UUID_DETECTION

        await _open_and_maintain(config, build_memory_service)  # must not raise

        assert recorder.index_writes() == _index_plan()
        assert recorder.repair_writes() == []

    @pytest.mark.asyncio
    async def test_a_failed_graph_listing_does_not_raise_and_the_scan_still_lists(
        self, offline_registered_graph, build_memory_service,
    ):
        """Both halves enumerate the registered graphs; a listing failure in the first still lets the second try."""
        config, recorder, falkor = offline_registered_graph
        service = build_memory_service(config, graphiti=GraphitiBackend(config))
        try:
            await service.initialize()
            listed_before = falkor.list_graphs.call_count
            falkor.list_graphs.side_effect = ConnectionError('FalkorDB unreachable')

            await service.run_startup_maintenance()  # must not raise

            assert falkor.list_graphs.call_count - listed_before == 2
        finally:
            await service.close()
        assert recorder.log == []


def _is_await_of_memory_service(stmt: ast.stmt, method: str) -> bool:
    """Is *stmt* the bare statement ``await memory_service.<method>()``?"""
    if not (isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Await)):
        return False
    call = stmt.value.value
    return (
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and call.func.attr == method
        and isinstance(call.func.value, ast.Name)
        and call.func.value.id == 'memory_service'
    )


def _top_level_index(body: list[ast.stmt], method: str) -> int:
    found = [i for i, stmt in enumerate(body) if _is_await_of_memory_service(stmt, method)]
    assert len(found) == 1, (
        f'expected one top-level `await memory_service.{method}()` in run_server, found {len(found)}'
    )
    return found[0]


def test_run_server_runs_startup_maintenance_right_after_initialize():
    """D10: the server maintains the graph as the statement after initialize(), not in start().

    Reconciliation, the interceptor and the summary rebuild all start after
    initialize() and before start(), so immediate adjacency places the
    maintenance ahead of every one of them.
    """
    body = run_server_ast().body
    opened = _top_level_index(body, 'initialize')
    started = _top_level_index(body, 'start')

    following = body[opened + 1]
    assert _is_await_of_memory_service(following, 'run_startup_maintenance'), (
        'the statement after `await memory_service.initialize()` is '
        f'{ast.unparse(following)!r}, not `await memory_service.run_startup_maintenance()`'
    )
    assert opened + 1 < started, (
        f'run_startup_maintenance must precede {ast.unparse(body[started])!r}'
    )
