"""Graph startup maintenance runs only in the server (PRD ε rows 15-16).

plans/fm-cross-process-identity-exclusion-prd.md ε (R3, D10): opening a
MemoryService writes nothing to the graph. The index provisioning sweep and
the startup identity scan, whose dup-uuid edge repair writes, run only from
``MemoryService.run_startup_maintenance()``, which only ``run_server`` calls.

Every test here runs a REAL ``GraphitiBackend`` over :class:`RecordingGraph`,
so what it observes is the statements the graph was sent, not which private
methods ran. Row 16, the 6293 tripwire, lives with the other openings in
``tests/test_maintenance_utils.py::TestEachOpeningOnARealService``.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _falkor_index_doubles import LIVE_HEADER, rows_for
from _graph_access_fake import fake_falkordb
from _offline_graphiti import connect_offline

from fused_memory.backends import graphiti_client
from fused_memory.backends.falkor_indices import expected_index_set, plan_index_statements
from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.maintenance._utils import maintenance_service
from fused_memory.models.scope import KNOWN_PROJECT_ROOTS_ENV

#: The dup-uuid edge repair's detection read, and its per-edge write.
_DUP_UUID_DETECTION = 'collect(ID(e))'
_DUP_UUID_REPAIR = 'SET e.uuid'


class RecordingGraph:
    """A raw FalkorDB graph that records every statement and answers by cypher text.

    Every index is missing, the dup-uuid detection finds one duplicated pair,
    every other read finds nothing (so the dup-name alarm stays quiet) and a
    write returns an empty result. Its methods take ``*args, **kwargs`` beyond
    the params because ``BudgetedGraph`` passes ``timeout=``.
    """

    def __init__(self) -> None:
        self.writes: list[str] = []
        self.reads: list[str] = []

    @staticmethod
    def _result(rows: list, header: list | None = None) -> MagicMock:
        result = MagicMock()
        result.result_set = rows
        result.header = [] if header is None else header
        return result

    async def ro_query(self, cypher: str, params: Any = None, *args: Any, **kwargs: Any) -> MagicMock:
        self.reads.append(cypher)
        if 'db.indexes' in cypher:
            return self._result(rows_for(set()), LIVE_HEADER)
        if _DUP_UUID_DETECTION in cypher:
            return self._result([['dup', [1, 2]]])
        return self._result([])

    async def query(self, cypher: str, params: Any = None, *args: Any, **kwargs: Any) -> MagicMock:
        self.writes.append(cypher)
        return self._result([])

    def repair_writes(self) -> list[str]:
        """The dup-uuid repair's SETs among the writes, in order."""
        return [w for w in self.writes if _DUP_UUID_REPAIR in w]


def _index_plan() -> list[str]:
    """The CREATE statements provisioning issues against a graph with no index."""
    return [statement for statement, _specs in plan_index_statements(expected_index_set())]


@pytest.fixture
def offline_registered_graph(monkeypatch, tmp_path, mock_config):
    """A config whose derived registry is {'g'}, and the recorder every real driver reaches g through.

    The registry comes from ``KNOWN_PROJECT_ROOTS_ENV``, so GraphitiBackend's
    own D5 derivation runs. The empty OpenAI key skips the Responses
    preflight, and the Graphiti class is a double, as in
    tests/test_startup_identity_scan.py's initialize tests.
    """
    config = mock_config
    config.taskmaster = None
    root = tmp_path / 'g'
    root.mkdir()
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, str(root))
    config.llm.providers.openai.api_key = ''
    monkeypatch.setattr(graphiti_client, 'Graphiti', MagicMock(return_value=AsyncMock()))
    recorder = RecordingGraph()
    connect_offline(monkeypatch, fake_falkordb({'g': recorder}))
    return config, recorder


class TestOnlyTheServerMaintainsTheGraph:
    """Row 15: an operator opening writes nothing; run_startup_maintenance provisions and repairs."""

    @pytest.mark.asyncio
    async def test_a_full_opening_writes_nothing_to_the_graph(self, offline_registered_graph):
        config, recorder = offline_registered_graph

        async with maintenance_service(config=config) as (_, service):
            assert service is not None

        assert recorder.writes == [], 'a FULL operator opening wrote the graph'

    @pytest.mark.asyncio
    async def test_run_startup_maintenance_provisions_and_scans(
        self, offline_registered_graph, build_memory_service,
    ):
        config, recorder = offline_registered_graph
        backend = GraphitiBackend(config)
        assert backend.registered_graph_ids == frozenset({'g'})
        service = build_memory_service(config, graphiti=backend)
        try:
            await service.initialize()
            assert recorder.writes == [], 'initialize() wrote the graph'

            await service.run_startup_maintenance()
        finally:
            await service.close()

        index_writes = [w for w in recorder.writes if _DUP_UUID_REPAIR not in w]
        assert index_writes == _index_plan()
        assert len(recorder.repair_writes()) == 1
        assert any(_DUP_UUID_DETECTION in r for r in recorder.reads)
