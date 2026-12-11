"""The server's startup width sweep and the get_status blocks it feeds (task 6800, PRD C0 + C2)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml
from _graph_access_fake import FakeGraphAccess
from qdrant_client.models import Distance, VectorParams
from shared.project_layout import KNOWN_PROJECT_ROOTS_ENV

from fused_memory.config.embedder_scope import EmbedderScopeConfig, ExcludedContainerPattern
from fused_memory.config.schema import (
    EmbedderConfig,
    FusedMemoryConfig,
    Mem0BackendConfig,
)
from fused_memory.embedder.endpoint_probe import EmbedderEndpointProbe
from fused_memory.embedder.scope import ProjectRegistry, ScopeRules
from fused_memory.embedder.status import embedder_identity_status
from fused_memory.embedder.width import ContainerFamily
from fused_memory.embedder.width_guard import EmbedderWidthGuard, UnknownBackoff
from fused_memory.embedder.width_probes import ProbeOutcome, WidthProbeResult
from fused_memory.embedder.width_sweep import SweepStatus, WidthSweep
from fused_memory.models.scope import ORCHESTRATOR_CONFIG_NAME

WIDTH = 768
ROOTED = 'alpha_proj'
BACKOFF = UnknownBackoff(base_s=10.0, cap_s=40.0)

IN_SCOPE = {
    (ContainerFamily.GRAPH, ROOTED),
    (ContainerFamily.QDRANT_MEM0, f'fused_{ROOTED}'),
    (ContainerFamily.QDRANT_CURATOR, f'task_curator_{ROOTED}'),
}
EXCLUDED_GRAPH = 'test_fixture_graph'
EXCLUDED_COLLECTION = 'task_curator_test_x'
LEFTOVER_GRAPH = 'stray_graph'
LEFTOVER_COLLECTION = 'stray_collection'

OK = WidthProbeResult(ProbeOutcome.OK)
MISMATCH = WidthProbeResult(ProbeOutcome.MISMATCH, live=1536)
UNKNOWN = WidthProbeResult(ProbeOutcome.UNKNOWN, cause='TimeoutError: slow')


def _project_root(parent: Path, dirname: str, project_id: str) -> Path:
    root = parent / dirname
    root.mkdir()
    (root / ORCHESTRATOR_CONFIG_NAME).write_text(yaml.safe_dump({'project_id': project_id}))
    return root


@pytest.fixture
def registry(tmp_path) -> ProjectRegistry:
    return ProjectRegistry(primary_root=str(_project_root(tmp_path, 'alpha-checkout', ROOTED)))


@pytest.fixture
def config() -> FusedMemoryConfig:
    return FusedMemoryConfig(
        mem0=Mem0BackendConfig(collection_prefix='fused'),
        embedder=EmbedderConfig(dimensions=WIDTH),
        embedder_scope=EmbedderScopeConfig(
            excluded=[
                ExcludedContainerPattern(pattern='task_curator_test_*', reason='test pollution'),
                ExcludedContainerPattern(pattern='test_*', reason='test fixtures'),
            ],
        ),
    )


@pytest.fixture
def guard(config, registry) -> EmbedderWidthGuard:
    return EmbedderWidthGuard(
        ScopeRules.from_config(config, registry), configured_width=WIDTH, backoff=BACKOFF,
    )


@dataclass
class FakeInventory:
    graphs: dict[str, bool] = field(default_factory=lambda: {
        ROOTED: False, EXCLUDED_GRAPH: True, LEFTOVER_GRAPH: True,
    })
    collections: dict[str, int] = field(default_factory=lambda: {
        f'fused_{ROOTED}': 3, f'task_curator_{ROOTED}': 2, EXCLUDED_COLLECTION: 1, LEFTOVER_COLLECTION: 5,
    })
    listing_failures: int = 0
    listing_calls: int = 0

    async def list_graphs(self) -> list[str]:
        self.listing_calls += 1
        if self.listing_calls <= self.listing_failures:
            raise ConnectionError('falkordb refused the connection')
        return sorted(self.graphs)

    async def graph_has_vectors(self, name: str) -> bool:
        return self.graphs[name]

    async def list_collections(self) -> list[str]:
        return sorted(self.collections)

    async def collection_point_count(self, name: str) -> int:
        return self.collections[name]


class FakeProbes:
    """One probe per container, answering ``answers.get(name, OK)``; it waits on ``gate`` when one is set."""

    def __init__(self, answers: dict[str, WidthProbeResult] | None = None, gate: asyncio.Event | None = None):
        self.answers = answers or {}
        self.gate = gate
        self.probed: list[tuple[ContainerFamily, str]] = []
        self.finished: list[tuple[ContainerFamily, str]] = []

    def probe_for(self, family: ContainerFamily, name: str):
        async def probe() -> WidthProbeResult:
            self.probed.append((family, name))
            if self.gate is not None:
                await self.gate.wait()
            self.finished.append((family, name))
            return self.answers.get(name, OK)
        return probe


class RecordingSleep:
    """Stands in for asyncio.sleep: records each delay and the sweep's status block at that moment."""

    def __init__(self) -> None:
        self.delays: list[float] = []
        self.blocks: list[dict[str, Any]] = []
        self.sweep: WidthSweep | None = None

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)
        assert self.sweep is not None
        self.blocks.append(self.sweep.status_block())


def _sweep(guard, registry, *, inventory=None, probes=None, sleep=None) -> WidthSweep:
    return WidthSweep(
        guard, registry,
        inventory=inventory or FakeInventory(),
        probe_for=(probes or FakeProbes()).probe_for,
        sleep=sleep or RecordingSleep(),
    )


async def _finished(sweep: WidthSweep) -> WidthSweep:
    sweep.start()
    await sweep.wait()
    return sweep


class TestSweepCoverage:
    @pytest.mark.asyncio
    async def test_the_sweep_classifies_with_the_guards_own_rules(self, registry):
        extra_config = FusedMemoryConfig(
            mem0=Mem0BackendConfig(collection_prefix='fused'),
            embedder_scope=EmbedderScopeConfig(extra_projects=[LEFTOVER_GRAPH]),
        )
        guard = EmbedderWidthGuard(ScopeRules.from_config(extra_config, registry), configured_width=WIDTH)
        probes = FakeProbes()

        await _finished(_sweep(guard, registry, probes=probes))

        assert (ContainerFamily.GRAPH, LEFTOVER_GRAPH) in probes.probed

    @pytest.mark.asyncio
    async def test_start_returns_before_any_probe_finishes(self, guard, registry):
        gate = asyncio.Event()
        probes = FakeProbes(gate=gate)
        sweep = _sweep(guard, registry, probes=probes)

        sweep.start()
        await asyncio.sleep(0)

        assert probes.finished == []
        assert sweep.status_block()['status'] == SweepStatus.PENDING
        gate.set()
        await sweep.wait()
        assert set(probes.finished) == IN_SCOPE

    @pytest.mark.asyncio
    async def test_the_guard_holds_a_verdict_for_every_in_scope_container_and_nothing_else(
        self, guard, registry,
    ):
        probes = FakeProbes()

        await _finished(_sweep(guard, registry, probes=probes))

        assert {(v.family, v.container) for v in guard.cached_result()} == IN_SCOPE
        probed_names = {name for _, name in probes.probed}
        assert probed_names.isdisjoint({EXCLUDED_GRAPH, EXCLUDED_COLLECTION, LEFTOVER_GRAPH, LEFTOVER_COLLECTION})

    @pytest.mark.asyncio
    async def test_start_is_idempotent(self, guard, registry):
        probes = FakeProbes()
        sweep = _sweep(guard, registry, probes=probes)

        sweep.start()
        sweep.start()
        await sweep.wait()

        assert sorted(probes.probed) == sorted(IN_SCOPE)

    @pytest.mark.asyncio
    async def test_wait_before_start_is_an_error(self, guard, registry):
        with pytest.raises(RuntimeError):
            await _sweep(guard, registry).wait()


class TestStatusBlock:
    @pytest.mark.asyncio
    async def test_a_pending_block_names_the_registry_and_no_verdicts(self, guard, registry):
        block = _sweep(guard, registry).status_block()

        assert block['status'] == SweepStatus.PENDING
        assert block['registry'] == registry.as_status()
        assert block['containers'] == []

    @pytest.mark.asyncio
    async def test_a_finished_block_reports_verdicts_exclusions_and_unclassified(
        self, guard, registry,
    ):
        sweep = await _finished(_sweep(guard, registry))

        block = sweep.status_block()

        assert set(block) == {'status', 'registry', 'containers', 'excluded', 'unclassified', 'cause'}
        assert block['status'] == SweepStatus.OK
        assert block['registry'] == registry.as_status()
        assert block['cause'] is None
        assert sorted(block['containers'], key=lambda c: c['container']) == sorted(
            (verdict.as_status() for verdict in guard.cached_result()), key=lambda c: c['container'],
        )
        assert {c['outcome'] for c in block['containers']} == {'ok'}
        assert sorted(block['excluded'], key=lambda e: e['container']) == [
            {'container': EXCLUDED_COLLECTION, 'store': 'qdrant', 'pattern': 'task_curator_test_*',
             'reason': 'test pollution'},
            {'container': EXCLUDED_GRAPH, 'store': 'falkordb', 'pattern': 'test_*', 'reason': 'test fixtures'},
        ]
        assert {(u['container'], u['store']) for u in block['unclassified']} == {
            (LEFTOVER_GRAPH, 'falkordb'), (LEFTOVER_COLLECTION, 'qdrant'),
        }
        assert all(u['cause'] for u in block['unclassified'])

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('answers', 'expected'), [
        ({}, SweepStatus.OK),
        ({f'fused_{ROOTED}': UNKNOWN}, SweepStatus.UNKNOWN),
        ({ROOTED: MISMATCH}, SweepStatus.MISMATCH),
        ({ROOTED: MISMATCH, f'task_curator_{ROOTED}': UNKNOWN}, SweepStatus.MISMATCH),
    ])
    async def test_overall_status_is_the_worst_verdict(self, guard, registry, answers, expected):
        sweep = await _finished(_sweep(guard, registry, probes=FakeProbes(answers)))

        assert sweep.status_block()['status'] == expected

    @pytest.mark.asyncio
    async def test_unclassified_containers_are_reported_without_turning_status_to_mismatch(
        self, guard, registry,
    ):
        sweep = await _finished(_sweep(guard, registry))

        block = sweep.status_block()

        assert block['unclassified']
        assert block['status'] == SweepStatus.OK

    @pytest.mark.asyncio
    async def test_the_block_reads_the_guards_current_verdicts(self, config, registry):
        now = [1000.0]
        guard = EmbedderWidthGuard(
            ScopeRules.from_config(config, registry), configured_width=WIDTH, backoff=BACKOFF,
            clock=lambda: now[0],
        )
        collection = f'fused_{ROOTED}'
        sweep = await _finished(_sweep(guard, registry, probes=FakeProbes({collection: UNKNOWN})))
        assert sweep.status_block()['status'] == SweepStatus.UNKNOWN

        now[0] += BACKOFF.delay(1)
        await guard.check(
            ContainerFamily.QDRANT_MEM0, collection,
            FakeProbes().probe_for(ContainerFamily.QDRANT_MEM0, collection),
        )

        assert sweep.status_block()['status'] == SweepStatus.OK


class TestInventoryFailure:
    @pytest.mark.asyncio
    async def test_a_failed_inventory_read_is_unknown_with_a_structured_cause_and_retried_on_backoff(
        self, guard, registry,
    ):
        inventory = FakeInventory(listing_failures=2)
        probes = FakeProbes()
        sleep = RecordingSleep()
        sweep = _sweep(guard, registry, inventory=inventory, probes=probes, sleep=sleep)
        sleep.sweep = sweep

        await _finished(sweep)

        assert sleep.delays == [BACKOFF.delay(1), BACKOFF.delay(2)]
        for block in sleep.blocks:
            assert block['status'] == SweepStatus.UNKNOWN
            assert block['cause'] == {
                'stage': 'inventory',
                'error_type': 'ConnectionError',
                'error': 'falkordb refused the connection',
            }
        final = sweep.status_block()
        assert final['status'] == SweepStatus.OK
        assert final['cause'] is None
        assert set(probes.finished) == IN_SCOPE

    @pytest.mark.asyncio
    async def test_a_failed_inventory_read_probes_nothing(self, guard, registry):
        inventory = FakeInventory(listing_failures=1)
        probes = FakeProbes()
        sleep = RecordingSleep()
        sweep = _sweep(guard, registry, inventory=inventory, probes=probes, sleep=sleep)
        sleep.sweep = sweep

        await _finished(sweep)

        assert len(sleep.blocks) == 1
        assert sleep.blocks[0]['containers'] == []


class TestOverStores:
    @pytest.mark.asyncio
    async def test_the_store_sweep_probes_over_the_given_graph_access_and_qdrant_client(
        self, guard, registry,
    ):
        raw = MagicMock()
        raw.ro_query = AsyncMock(return_value=SimpleNamespace(result_set=[[3]]))
        graph_access = FakeGraphAccess({ROOTED: raw}, listing=[ROOTED])
        qdrant = _qdrant_double({f'fused_{ROOTED}': WIDTH, f'task_curator_{ROOTED}': 1536})

        sweep = await _finished(WidthSweep.over_stores(guard, registry, graph_access, qdrant))

        outcomes = {(v.family, v.container): v.outcome for v in guard.cached_result()}
        assert outcomes == {
            (ContainerFamily.GRAPH, ROOTED): ProbeOutcome.OK,
            (ContainerFamily.QDRANT_MEM0, f'fused_{ROOTED}'): ProbeOutcome.OK,
            (ContainerFamily.QDRANT_CURATOR, f'task_curator_{ROOTED}'): ProbeOutcome.MISMATCH,
        }
        assert sweep.status_block()['status'] == SweepStatus.MISMATCH
        raw.ro_query.assert_awaited()

    @pytest.mark.asyncio
    async def test_aclose_closes_the_qdrant_client_it_owns(self, guard, registry):
        qdrant = _qdrant_double({})
        sweep = WidthSweep.over_stores(guard, registry, FakeGraphAccess({}, listing=[]), qdrant)
        sweep.start()

        await sweep.aclose()

        qdrant.close.assert_awaited_once()


def _qdrant_double(sizes: dict[str, int]) -> AsyncMock:
    client = AsyncMock()
    client.get_collections.return_value = SimpleNamespace(
        collections=[SimpleNamespace(name=name) for name in sizes],
    )
    client.count.return_value = SimpleNamespace(count=1)
    client.collection_exists.side_effect = lambda name: name in sizes

    async def get_collection(name: str) -> SimpleNamespace:
        vectors = VectorParams(size=sizes[name], distance=Distance.COSINE)
        return SimpleNamespace(config=SimpleNamespace(params=SimpleNamespace(vectors=vectors)))

    client.get_collection.side_effect = get_collection
    return client


class TestEmbedderIdentityStatus:
    @pytest.mark.asyncio
    async def test_with_a_sweep_the_registry_and_width_guard_blocks_join_the_embedder_block(
        self, guard, config, registry,
    ):
        sweep = await _finished(_sweep(guard, registry))
        probe = EmbedderEndpointProbe(config.embedder)

        status = embedder_identity_status(config, probe, sweep)

        assert status['embedder']['scope']['registry'] == registry.as_status()
        assert status['embedder']['width_guard'] == sweep.status_block()
        assert status['embedder']['status'] == probe.status_block()['status']

    def test_without_a_sweep_the_block_is_the_endpoint_probe_alone(self, config):
        probe = EmbedderEndpointProbe(config.embedder)

        status = embedder_identity_status(config, probe)

        assert status['embedder'] == probe.status_block()


class TestLiveRegistryShape:
    def test_a_registry_from_project_root_and_known_roots_round_trips(self, tmp_path, monkeypatch):
        primary = _project_root(tmp_path, 'primary', ROOTED)
        extras = [_project_root(tmp_path, f'extra{i}', f'extra_{i}') for i in range(3)]
        monkeypatch.setenv('PROJECT_ROOT', str(primary))
        monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, ','.join(str(root) for root in extras))

        registry = ProjectRegistry.from_environment(FusedMemoryConfig().taskmaster)
        status = registry.as_status()

        assert status == {'primary_root': str(primary), 'extra_roots': [str(root) for root in extras]}
        assert ProjectRegistry.from_status(status) == registry
        assert ProjectRegistry.from_status(status).projects() == registry.projects()
