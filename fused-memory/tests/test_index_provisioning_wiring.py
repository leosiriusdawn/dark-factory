"""Unit tests for γ's FalkorDB index-provisioning wiring (task 3708).

What this module pins
---------------------
The WIRING of β's ``GraphitiBackend.ensure_indices`` into the two places PRD D6
(docs/prds/falkordb-index-provisioning.md) names — the startup sweep and the
first write to a graph — and the D5 registry that scopes both: which graphs are
provisioned, when, under which lock, and what a provisioning failure does (and
does not) do to the write that triggered it.

HAZARD compliance: every test here is mock-driven.  No live FalkorDB, and no
``FalkorDriver`` / ``_MultiTenantFalkorDriver`` construction or
``GraphitiBackend.initialize()`` call anywhere — ``FalkorDriver.__init__``
fire-and-forgets index creation when an event loop is running, and
``initialize()``'s identity scan REPAIR-writes every graph on the server.  The
live lane lives in ``tests/test_index_provisioning_wiring_integration.py``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Set as AbstractSet
from unittest.mock import AsyncMock, MagicMock

import pytest
import redis.exceptions
from _falkor_index_doubles import (
    EMPTY_KEY_ERROR,
    LIVE_HEADER,
    TRAP_PRESENT,
    StatefulGraph,
    rows_for,
    statements_read,
    statements_written,
)
from _graph_access_fake import FakeGraphAccess
from shared.testing_virtual_clock import virtual_clock_test

from fused_memory.backends.falkor_indices import (
    IndexSpec,
    expected_index_set,
    plan_index_statements,
)
from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.models.scope import KNOWN_PROJECT_ROOTS_ENV

_LOGGER = 'fused_memory.backends.graphiti_client'


def _plan_for(present: AbstractSet[IndexSpec]) -> list[str]:
    """The statements β issues against a graph that already carries *present*."""
    return [statement for statement, _specs in plan_index_statements(expected_index_set() - present)]


def _backend_over_reg_a(make_backend, config, graph) -> GraphitiBackend:
    """A backend whose one registered, existing graph is *graph*, as ``reg_a``."""
    return make_backend(
        config, registered_graph_ids={'reg_a'}, graph_access=FakeGraphAccess({'reg_a': graph}),
    )


class TestRegisteredGraphIds:
    """PRD D5: the provisioning scope is the project registry, not a graph name."""

    @pytest.fixture
    def roots(self, tmp_path):
        """Three project roots with no manifest, so their ids derive from basenames."""
        made = {name: tmp_path / name for name in ('Primary-Root', 'Alpha-Proj', 'beta')}
        for path in made.values():
            path.mkdir()
        return made

    def test_default_registry_is_taskmaster_root_plus_known_project_roots_env(
        self, mock_config, roots, monkeypatch,
    ):
        monkeypatch.setenv(
            KNOWN_PROJECT_ROOTS_ENV, f"{roots['Alpha-Proj']},{roots['beta']}",
        )
        config = mock_config.model_copy(deep=True)
        config.taskmaster = TaskmasterConfig(project_root=str(roots['Primary-Root']))

        registered = GraphitiBackend(config).registered_graph_ids

        assert registered == frozenset({'primary_root', 'alpha_proj', 'beta'})
        assert isinstance(registered, frozenset)

    def test_without_a_taskmaster_section_the_registry_is_the_env_roots_only(
        self, mock_config, roots, monkeypatch,
    ):
        monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, str(roots['Alpha-Proj']))
        config = mock_config.model_copy(deep=True)
        config.taskmaster = None

        assert GraphitiBackend(config).registered_graph_ids == frozenset({'alpha_proj'})

    def test_an_injected_registry_wins_over_the_environment_and_is_canonicalized(
        self, mock_config, roots, monkeypatch,
    ):
        monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, str(roots['Alpha-Proj']))

        backend = GraphitiBackend(mock_config, registered_graph_ids=['My-Project'])

        assert backend.registered_graph_ids == frozenset({'my_project'})

    def test_a_registry_root_named_after_a_falkordb_stopword_is_refused_with_an_error(
        self, mock_config, roots, tmp_path, monkeypatch, caplog,
    ):
        """FalkorDB#3348: a stopword graph's IN-list reads would crash the server."""
        stopword_root = tmp_path / 'It'
        stopword_root.mkdir()
        monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, f"{stopword_root},{roots['beta']}")
        config = mock_config.model_copy(deep=True)
        config.taskmaster = TaskmasterConfig(project_root=str(roots['Primary-Root']))

        with caplog.at_level(logging.ERROR, logger=_LOGGER):
            registered = GraphitiBackend(config).registered_graph_ids

        assert registered == frozenset({'primary_root', 'beta'})
        refusals = [
            r for r in caplog.records
            if r.name == _LOGGER and r.levelno == logging.ERROR
            and "'it'" in r.getMessage() and 'FalkorDB#3348' in r.getMessage()
        ]
        assert len(refusals) == 1, 'the refused stopword id must be named in one ERROR'

    def test_an_injected_registry_also_refuses_stopword_ids(self, mock_config, caplog):
        with caplog.at_level(logging.ERROR, logger=_LOGGER):
            backend = GraphitiBackend(mock_config, registered_graph_ids=['On', 'reg_a'])

        assert backend.registered_graph_ids == frozenset({'reg_a'})
        assert any(
            r.name == _LOGGER and r.levelno == logging.ERROR and "'on'" in r.getMessage()
            for r in caplog.records
        ), 'the canonical stopword id must be named in an ERROR'


class TestStartupSweep:
    """PRD D6, startup half: provision every registered graph that already exists."""

    @pytest.mark.asyncio
    async def test_only_registered_existing_graphs_are_provisioned(
        self, mock_config, make_backend, make_graph_mock,
    ):
        graphs = {'reg_a': make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)}
        access = FakeGraphAccess(graphs, listing=['unreg_probe', 'reg_a', 'default_db'])
        backend = make_backend(
            mock_config, registered_graph_ids={'reg_a', 'reg_absent'}, graph_access=access,
        )

        await backend.provision_registered_graphs()

        assert statements_written(graphs['reg_a']) == _plan_for(TRAP_PRESENT)
        # A registered but ABSENT graph is left to its first write (D6); an
        # unregistered one is never touched, whatever its name looks like (D5).
        assert set(access.requested_group_ids) == {'reg_a'}

    @pytest.mark.asyncio
    async def test_a_registered_graph_named_after_a_stopword_is_never_provisioned(
        self, mock_config, make_backend, make_graph_mock,
    ):
        """FalkorDB#3348: indexing a stopword graph arms a server-wide crash."""
        g_no = make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)
        g_a = make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)
        access = FakeGraphAccess({'no': g_no, 'reg_a': g_a})
        backend = make_backend(
            mock_config, registered_graph_ids={'no', 'reg_a'}, graph_access=access,
        )

        await backend.provision_registered_graphs()

        assert statements_written(g_no) == []
        g_no.ro_query.assert_not_awaited()
        assert statements_written(g_a) == _plan_for(TRAP_PRESENT)
        assert set(access.requested_group_ids) == {'reg_a'}

    @pytest.mark.asyncio
    async def test_the_sweep_lists_graphs_through_the_injected_provider(
        self, mock_config, make_backend, make_graph_mock,
    ):
        graph = make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)
        other = make_graph_mock([], header=LIVE_HEADER)
        backend = make_backend(
            mock_config,
            registered_graph_ids={'reg_a'},
            graph_access=FakeGraphAccess({'reg_a': graph, 'unreg_probe': other}),
        )

        await backend.provision_registered_graphs()

        assert statements_written(graph) == _plan_for(TRAP_PRESENT)
        assert statements_written(other) == []

    @pytest.mark.asyncio
    async def test_one_graph_raising_does_not_stop_the_sweep(
        self, mock_config, make_backend, make_graph_mock, caplog,
    ):
        broken = make_graph_mock([], header=LIVE_HEADER)
        broken.ro_query = AsyncMock(side_effect=redis.exceptions.ConnectionError('down'))
        graphs = {
            'reg_a': broken,
            'reg_b': make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER),
        }
        backend = make_backend(
            mock_config,
            registered_graph_ids={'reg_a', 'reg_b'},
            graph_access=FakeGraphAccess(graphs, listing=['reg_a', 'reg_b']),
        )

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            await backend.provision_registered_graphs()

        assert statements_written(graphs['reg_b']) == _plan_for(TRAP_PRESENT)
        assert any(
            r.name == _LOGGER and r.levelno == logging.WARNING and 'reg_a' in r.getMessage()
            for r in caplog.records
        ), 'a graph whose provisioning raised must be named in a WARNING'

    @virtual_clock_test
    async def test_a_hung_falkordb_delays_the_sweep_by_one_budget_not_one_per_graph(
        self, mock_config, make_backend, make_graph_mock, caplog,
    ):
        config = mock_config.model_copy(deep=True)
        config.queue.backend_read_timeout_seconds = budget = 0.1
        names = [f'reg_{i}' for i in range(10)]
        never = asyncio.Event()

        async def _hung_read(*args, **kwargs):
            await never.wait()

        graphs = {name: make_graph_mock([], header=LIVE_HEADER) for name in names}
        for graph in graphs.values():
            graph.ro_query = AsyncMock(side_effect=_hung_read)
        backend = make_backend(
            config,
            registered_graph_ids=names,
            graph_access=FakeGraphAccess(graphs, listing=names),
        )

        loop = asyncio.get_running_loop()
        started = loop.time()
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            await asyncio.wait_for(backend.provision_registered_graphs(), budget * 3)

        assert loop.time() - started == pytest.approx(budget)
        assert any(
            r.name == _LOGGER and r.levelno == logging.WARNING and 'sweep' in r.getMessage()
            for r in caplog.records
        ), 'a sweep cut short by its budget must say so'

    @pytest.mark.asyncio
    async def test_a_graph_whose_provisioning_raised_is_retried_on_the_next_sweep(
        self, mock_config, make_backend, make_graph_mock,
    ):
        graph = make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)
        healthy_read = graph.ro_query.side_effect('CALL db.indexes()')
        graph.ro_query.side_effect = [redis.exceptions.ConnectionError('blip'), healthy_read]
        backend = _backend_over_reg_a(make_backend, mock_config, graph)

        await backend.provision_registered_graphs()
        assert statements_written(graph) == []

        await backend.provision_registered_graphs()
        assert statements_written(graph) == _plan_for(TRAP_PRESENT)

    @pytest.mark.asyncio
    async def test_a_returned_run_is_cached_even_with_per_statement_failures(
        self, mock_config, make_backend, make_graph_mock,
    ):
        """β already WARNs per rejected statement; δ's detector owns the gap (INV-4)."""
        graph = make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)
        doomed = _plan_for(TRAP_PRESENT)[0]

        async def _query(statement, *args, **kwargs):
            if statement == doomed:
                raise RuntimeError('mock-rejection')
            return MagicMock(result_set=[], header=LIVE_HEADER)

        graph.query = AsyncMock(side_effect=_query)
        backend = _backend_over_reg_a(make_backend, mock_config, graph)

        await backend.provision_registered_graphs()
        reads_after_first = len(statements_read(graph))
        await backend.provision_registered_graphs()

        assert reads_after_first == 1
        assert len(statements_read(graph)) == reads_after_first

    @pytest.mark.asyncio
    async def test_a_second_sweep_over_provisioned_graphs_reads_nothing(
        self, mock_config, make_backend, make_graph_mock,
    ):
        """INV-3: the in-process cache skips only redundant WORK."""
        graph = make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)
        backend = _backend_over_reg_a(make_backend, mock_config, graph)

        await backend.provision_registered_graphs()
        reads, writes = list(statements_read(graph)), list(statements_written(graph))
        await backend.provision_registered_graphs()

        assert writes == _plan_for(TRAP_PRESENT)
        assert statements_read(graph) == reads
        assert statements_written(graph) == writes

    @pytest.mark.asyncio
    async def test_a_sweep_over_fully_provisioned_graphs_claims_nothing(
        self, mock_config, make_backend, make_graph_mock, caplog,
    ):
        """INV-2: a sweep that changed nothing must not emit a line read as "provisioned"."""
        graph = make_graph_mock(rows_for(expected_index_set()), header=LIVE_HEADER)
        backend = _backend_over_reg_a(make_backend, mock_config, graph)

        with caplog.at_level(logging.DEBUG, logger=_LOGGER):
            await backend.provision_registered_graphs()

        assert statements_read(graph) == ['CALL db.indexes()'], 'the graph must have been examined'
        assert [
            r for r in caplog.records if r.name == _LOGGER and r.levelno >= logging.INFO
        ] == []


class TestFirstWriteProvisioning:
    """PRD D6, first-write half: a registered graph is provisioned before its first write.

    Only the graphiti_core client is stubbed (via ``backend._client_for`` on a
    ``make_backend`` backend), so the real ``add_episode`` /
    ``ensure_entity_node`` / ``_mint_entity_node`` bodies run.
    """

    UPSTREAM_RESULT = object()

    def _wire(
        self, make_backend, config, graph, *, listing: list[str], group_id: str = 'reg',
    ) -> tuple[GraphitiBackend, list[str]]:
        """A backend registering ``reg`` and serving *graph* as *group_id*, upstream stubbed; and the shared event log."""
        events: list[str] = []

        async def _upstream(**kwargs):
            events.append('upstream')
            return self.UPSTREAM_RESULT

        backend = make_backend(
            config,
            registered_graph_ids={'reg'},
            graph_access=FakeGraphAccess({group_id: graph}, listing=listing),
        )
        client = MagicMock()
        client.add_episode = AsyncMock(side_effect=_upstream)
        backend._client_for = MagicMock(return_value=client)

        if isinstance(graph.query, AsyncMock):
            respond = graph.query.side_effect

            def _query(statement, *args, **kwargs):
                events.append(statement)
                return respond(statement, *args, **kwargs)

            graph.query = AsyncMock(side_effect=_query)
        return backend, events

    @staticmethod
    async def _write(backend, group_id='reg'):
        return await backend.add_episode(name='n', content='c', group_id=group_id)

    @pytest.mark.asyncio
    async def test_first_add_episode_on_a_registered_absent_graph_provisions_before_the_write(
        self, mock_config, make_backend, make_graph_mock,
    ):
        graph = make_graph_mock([], header=LIVE_HEADER)
        graph.ro_query = AsyncMock(side_effect=EMPTY_KEY_ERROR)
        backend, events = self._wire(make_backend, mock_config, graph, listing=[])

        result = await self._write(backend)

        assert events == _plan_for(set()) + ['upstream']
        assert statements_read(graph) == ['CALL db.indexes()'], 'no readiness poll (INV-7)'
        assert result is self.UPSTREAM_RESULT

    @pytest.mark.asyncio
    async def test_add_episode_on_an_unregistered_graph_touches_no_index_state(
        self, mock_config, make_backend, make_graph_mock,
    ):
        graph = make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)
        backend, events = self._wire(
            make_backend, mock_config, graph, listing=['unreg'], group_id='unreg',
        )

        await self._write(backend, group_id='unreg')

        graph.ro_query.assert_not_awaited()
        graph.query.assert_not_awaited()
        assert events == ['upstream']

    @pytest.mark.asyncio
    async def test_two_concurrent_first_writes_issue_the_plan_once(
        self, mock_config, make_backend,
    ):
        graph = StatefulGraph(TRAP_PRESENT)
        backend, _ = self._wire(make_backend, mock_config, graph, listing=['reg'])

        await asyncio.gather(self._write(backend), self._write(backend))

        assert graph.issued == _plan_for(TRAP_PRESENT)

    @pytest.mark.asyncio
    async def test_first_write_under_the_callers_identity_lock_does_not_deadlock(
        self, mock_config, make_backend, make_graph_mock,
    ):
        """The ``MemoryService._execute_graphiti_write`` shape: the caller already holds it."""
        graph = make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)
        backend, events = self._wire(make_backend, mock_config, graph, listing=['reg'])

        async with backend._identity_lock_for('reg'):
            await asyncio.wait_for(self._write(backend), 5)

        assert events == _plan_for(TRAP_PRESENT) + ['upstream']

    @pytest.mark.asyncio
    async def test_a_provisioning_failure_never_fails_the_write_and_is_retried(
        self, mock_config, make_backend, make_graph_mock, caplog,
    ):
        graph = make_graph_mock([], header=LIVE_HEADER)
        graph.ro_query = AsyncMock(side_effect=redis.exceptions.ConnectionError('down'))
        backend, _ = self._wire(make_backend, mock_config, graph, listing=['reg'])

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            result = await self._write(backend)

        assert result is self.UPSTREAM_RESULT
        assert any(
            r.name == _LOGGER and r.levelno == logging.WARNING and "'reg'" in r.getMessage()
            for r in caplog.records
        ), 'the failed provisioning must be named in a WARNING'
        assert graph.ro_query.await_count == 1

        await self._write(backend)

        assert graph.ro_query.await_count == 2, 'an uncached graph must be retried'

    @virtual_clock_test
    async def test_a_hung_provisioning_read_leaves_the_write_its_budget_and_releases_the_lock(
        self, mock_config, make_backend, make_graph_mock,
    ):
        """Provisioning runs inside the durable queue's whole-write ``wait_for``.

        So the write is driven under that same outer budget here: a provisioning
        bound equal to the write budget would let the outer one cancel the write.
        """
        config = mock_config.model_copy(deep=True)
        config.queue.backend_read_timeout_seconds = provision_budget = 0.05
        config.queue.backend_write_timeout_seconds = 0.5
        config.queue.write_timeout_seconds = 0.5
        write_budget = config.queue.write_timeout_seconds
        graph = make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)
        healthy_read = graph.ro_query.side_effect
        never = asyncio.Event()
        reads = 0

        async def _ro_query(statement, *args, **kwargs):
            nonlocal reads
            reads += 1
            if reads == 1:
                await never.wait()
            return healthy_read(statement, *args, **kwargs)

        graph.ro_query = AsyncMock(side_effect=_ro_query)
        backend, events = self._wire(make_backend, config, graph, listing=['reg'])

        loop = asyncio.get_running_loop()
        started = loop.time()
        await asyncio.wait_for(self._write(backend), write_budget)
        assert loop.time() - started == pytest.approx(provision_budget)
        assert events == ['upstream'], 'the write must proceed past a hung provisioning read'

        await asyncio.wait_for(self._write(backend), write_budget)
        assert events == ['upstream', *_plan_for(TRAP_PRESENT), 'upstream']

    @pytest.mark.asyncio
    async def test_later_writes_skip_provisioning_once_cached(
        self, mock_config, make_backend, make_graph_mock,
    ):
        graph = make_graph_mock(rows_for(TRAP_PRESENT), header=LIVE_HEADER)
        backend, _ = self._wire(make_backend, mock_config, graph, listing=['reg'])

        await self._write(backend)
        await self._write(backend)
        await self._write(backend)

        assert statements_read(graph) == ['CALL db.indexes()']
        assert statements_written(graph) == _plan_for(TRAP_PRESENT)

    @pytest.mark.asyncio
    async def test_ensure_entity_node_on_a_registered_absent_graph_provisions_before_its_resolve_read(
        self, mock_config, make_backend, make_graph_mock,
    ):
        """Every read of a never-written key raises until a write creates it, so
        provisioning must run before the resolve read, not merely before the mint."""
        graph = make_graph_mock([], header=LIVE_HEADER)

        async def _ro_query(statement, *args, **kwargs):
            if graph.query.await_count == 0:
                raise EMPTY_KEY_ERROR
            return MagicMock(result_set=[], header=[])  # the resolve read: no such node

        graph.ro_query = AsyncMock(side_effect=_ro_query)
        backend, _ = self._wire(make_backend, mock_config, graph, listing=[])
        assert backend.client is not None
        backend.client.embedder.create = AsyncMock(return_value=[0.1])
        backend.update_node_embedding = AsyncMock()

        await backend.ensure_entity_node('Some Entity', group_id='reg')

        writes = statements_written(graph)
        mint_at = next(i for i, w in enumerate(writes) if w.startswith('CREATE (n:Entity'))
        assert writes[:mint_at] == _plan_for(set())

    @pytest.mark.asyncio
    async def test_mint_entity_node_on_a_registered_absent_graph_provisions_before_minting(
        self, mock_config, make_backend, make_graph_mock,
    ):
        """The MCP mint path reaches ``_mint_entity_node`` without passing
        through ``ensure_entity_node``'s own provisioning (task 5003)."""
        graph = make_graph_mock([], header=LIVE_HEADER)

        async def _ro_query(statement, *args, **kwargs):
            if 'db.indexes' in statement:
                raise EMPTY_KEY_ERROR
            return MagicMock(result_set=[], header=[])

        graph.ro_query = AsyncMock(side_effect=_ro_query)
        backend, _ = self._wire(make_backend, mock_config, graph, listing=[])
        assert backend.client is not None
        backend.client.embedder.create = AsyncMock(return_value=[0.1])
        backend.update_node_embedding = AsyncMock()

        await backend._mint_entity_node('Some Entity', group_id='reg')

        writes = statements_written(graph)
        mint_at = next(i for i, w in enumerate(writes) if w.startswith('CREATE (n:Entity'))
        assert writes[:mint_at] == _plan_for(set())
        assert not any(
            'MATCH (n:Entity {name: $name})' in read for read in statements_read(graph)
        ), 'the mint primitive issues no exact-name read'
