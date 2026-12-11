"""C0, the in-scope enumerator: which vector containers the embedder identity covers (task 6800)."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import pytest
import yaml
from shared.project_layout import KNOWN_PROJECT_ROOTS_ENV

from fused_memory.config.embedder_scope import EmbedderScopeConfig, ExcludedContainerPattern
from fused_memory.config.schema import FusedMemoryConfig, Mem0BackendConfig, TaskmasterConfig
from fused_memory.embedder.scope import (
    CuratorCollection,
    EmbedderScope,
    ExcludedContainer,
    ProjectRegistry,
    ScopeRules,
    UnclassifiedContainer,
    in_scope,
)
from fused_memory.embedder.width import ContainerFamily, Store
from fused_memory.models.scope import ORCHESTRATOR_CONFIG_NAME, configured_known_projects_map

ROOTED = 'alpha_proj'
SECOND_ROOTED = 'test_rooted'
PHANTOM = 'gone_proj'
EXTRA = 'extra_proj'
UNREGISTERED = 'stranger'


def _project_root(parent: Path, dirname: str, project_id: str) -> Path:
    root = parent / dirname
    root.mkdir()
    (root / ORCHESTRATOR_CONFIG_NAME).write_text(yaml.safe_dump({'project_id': project_id}))
    return root


@pytest.fixture
def registry(tmp_path) -> ProjectRegistry:
    rooted = _project_root(tmp_path, 'alpha-checkout', ROOTED)
    second = _project_root(tmp_path, 'second-checkout', SECOND_ROOTED)
    phantom = tmp_path / PHANTOM
    return ProjectRegistry(primary_root=str(rooted), extra_roots=(str(second), str(phantom)))


@pytest.fixture
def config() -> FusedMemoryConfig:
    return FusedMemoryConfig(
        mem0=Mem0BackendConfig(collection_prefix='fused'),
        embedder_scope=EmbedderScopeConfig(
            extra_projects=[EXTRA],
            excluded=[
                ExcludedContainerPattern(pattern='_probe*', reason='probe graphs'),
                ExcludedContainerPattern(pattern='task_curator_test_*', reason='test pollution'),
                ExcludedContainerPattern(pattern='test_*', reason='test fixtures'),
            ],
        ),
    )


@dataclass
class FakeInventory:
    graphs: dict[str, bool | Exception] = field(default_factory=dict)
    collections: dict[str, int | Exception] = field(default_factory=dict)
    calls: list[tuple[str, str | None]] = field(default_factory=list)

    async def list_graphs(self) -> list[str]:
        self.calls.append(('list_graphs', None))
        return sorted(self.graphs)

    async def graph_has_vectors(self, name: str) -> bool:
        self.calls.append(('graph_has_vectors', name))
        answer = self.graphs[name]
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def list_collections(self) -> list[str]:
        self.calls.append(('list_collections', None))
        return sorted(self.collections)

    async def collection_point_count(self, name: str) -> int:
        self.calls.append(('collection_point_count', name))
        answer = self.collections[name]
        if isinstance(answer, Exception):
            raise answer
        return answer

    def probed(self) -> set[str]:
        return {name for kind, name in self.calls if name is not None}


class TestProjectRegistry:
    def test_from_environment_projects_to_the_configured_known_projects_map(self, tmp_path, monkeypatch):
        primary = _project_root(tmp_path, 'primary', ROOTED)
        extra = _project_root(tmp_path, 'extra', SECOND_ROOTED)
        monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, f'{extra},{tmp_path / PHANTOM}')
        taskmaster = TaskmasterConfig(project_root=str(primary))

        registry = ProjectRegistry.from_environment(taskmaster)

        assert registry.projects() == configured_known_projects_map(taskmaster)

    def test_status_round_trips(self, registry):
        status = registry.as_status()

        assert status['primary_root'] == registry.primary_root
        assert status['extra_roots'] == list(registry.extra_roots)
        assert ProjectRegistry.from_status(status) == registry


async def _scope(config, registry, inventory) -> EmbedderScope:
    return await in_scope(ScopeRules.from_config(config, registry), inventory)


class TestGraphClassification:
    @pytest.mark.asyncio
    async def test_a_rooted_registry_graph_is_in_scope_even_without_vectors(self, config, registry):
        inventory = FakeInventory(graphs={ROOTED: False})

        scope = await _scope(config, registry, inventory)

        assert scope.graphs == (ROOTED,)
        assert ROOTED not in inventory.probed()

    @pytest.mark.asyncio
    async def test_an_extra_projects_graph_is_in_scope(self, config, registry):
        scope = await _scope(config, registry, FakeInventory(graphs={EXTRA: False}))

        assert scope.graphs == (EXTRA,)

    @pytest.mark.asyncio
    async def test_a_phantom_roots_graph_is_unclassified(self, config, registry):
        scope = await _scope(config, registry, FakeInventory(graphs={PHANTOM: True}))

        assert scope.graphs == ()
        assert [(u.container, u.store) for u in scope.unclassified] == [(PHANTOM, Store.FALKORDB)]

    @pytest.mark.asyncio
    async def test_an_empty_phantom_roots_graph_is_omitted(self, config, registry):
        inventory = FakeInventory(graphs={PHANTOM: False})

        scope = await _scope(config, registry, inventory)

        assert scope.unclassified == ()
        assert PHANTOM in inventory.probed()

    @pytest.mark.asyncio
    async def test_a_phantom_roots_graph_whose_read_fails_is_unclassified_with_both_causes(self, config, registry):
        scope = await _scope(config, registry, FakeInventory(graphs={PHANTOM: TimeoutError('slow read')}))

        (unclassified,) = scope.unclassified
        assert 'not a directory' in unclassified.cause
        assert 'slow read' in unclassified.cause

    @pytest.mark.asyncio
    async def test_an_excluded_graph_is_reported_and_never_read(self, config, registry):
        inventory = FakeInventory(graphs={'_probe_x': True})

        scope = await _scope(config, registry, inventory)

        assert scope.excluded == (
            ExcludedContainer(container='_probe_x', store=Store.FALKORDB, pattern='_probe*', reason='probe graphs'),
        )
        assert '_probe_x' not in inventory.probed()

    @pytest.mark.asyncio
    async def test_a_leftover_graph_with_vectors_is_unclassified_and_one_without_is_omitted(
        self, config, registry,
    ):
        scope = await _scope(config, registry, FakeInventory(graphs={'orphan_a': True, 'orphan_b': False}))

        assert [u.container for u in scope.unclassified] == ['orphan_a']
        assert 'orphan_b' not in scope.as_status().__repr__()

    @pytest.mark.asyncio
    async def test_a_leftover_graph_whose_read_fails_is_unclassified_with_the_cause(self, config, registry):
        scope = await _scope(
            config, registry, FakeInventory(graphs={'orphan_a': TimeoutError('slow read')}),
        )

        (unclassified,) = scope.unclassified
        assert unclassified.container == 'orphan_a'
        assert 'TimeoutError' in unclassified.cause
        assert 'slow read' in unclassified.cause


class TestCollectionClassification:
    @pytest.mark.asyncio
    async def test_every_mem0_prefix_collection_is_in_scope_even_empty(self, config, registry):
        inventory = FakeInventory(collections={'fused_alpha_proj': 0, f'fused_{PHANTOM}': 0, 'fused_x': 3})

        scope = await _scope(config, registry, inventory)

        assert scope.qdrant_mem0 == ('fused_alpha_proj', f'fused_{PHANTOM}', 'fused_x')
        assert inventory.probed() == set()

    @pytest.mark.asyncio
    async def test_a_rooted_curator_collection_is_in_scope_with_its_root(self, config, registry):
        scope = await _scope(config, registry, FakeInventory(collections={f'task_curator_{ROOTED}': 0}))

        assert scope.qdrant_curator == (
            CuratorCollection(
                collection=f'task_curator_{ROOTED}', project_id=ROOTED,
                project_root=registry.projects()[ROOTED],
            ),
        )

    @pytest.mark.asyncio
    async def test_a_phantom_curator_collection_is_unclassified(self, config, registry):
        scope = await _scope(config, registry, FakeInventory(collections={f'task_curator_{PHANTOM}': 5}))

        assert [(u.container, u.store) for u in scope.unclassified] == [
            (f'task_curator_{PHANTOM}', Store.QDRANT),
        ]

    @pytest.mark.asyncio
    async def test_an_empty_phantom_curator_collection_is_omitted(self, config, registry):
        inventory = FakeInventory(collections={f'task_curator_{PHANTOM}': 0})

        scope = await _scope(config, registry, inventory)

        assert scope.unclassified == ()
        assert f'task_curator_{PHANTOM}' in inventory.probed()

    @pytest.mark.asyncio
    async def test_excluded_beats_unrooted(self, config, registry):
        scope = await _scope(config, registry, FakeInventory(collections={'task_curator_test_x': 9}))

        assert [e.container for e in scope.excluded] == ['task_curator_test_x']
        assert scope.unrooted_curator == ()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('project_id', [UNREGISTERED, EXTRA])
    async def test_an_unrooted_curator_collection(self, config, registry, project_id):
        scope = await _scope(config, registry, FakeInventory(collections={f'task_curator_{project_id}': 4}))

        assert scope.unrooted_curator == (f'task_curator_{project_id}',)

    @pytest.mark.asyncio
    async def test_a_leftover_collection_with_points_is_unclassified_and_an_empty_one_omitted(
        self, config, registry,
    ):
        scope = await _scope(config, registry, FakeInventory(collections={'stray_a': 1, 'stray_b': 0}))

        assert [u.container for u in scope.unclassified] == ['stray_a']
        assert 'stray_b' not in repr(scope)


class TestPrecedence:
    @pytest.mark.asyncio
    async def test_a_registry_id_matching_an_excluded_pattern_stays_in_scope(self, config, registry):
        inventory = FakeInventory(
            graphs={SECOND_ROOTED: True}, collections={f'task_curator_{SECOND_ROOTED}': 2},
        )

        scope = await _scope(config, registry, inventory)

        assert scope.graphs == (SECOND_ROOTED,)
        assert [c.collection for c in scope.qdrant_curator] == [f'task_curator_{SECOND_ROOTED}']
        assert scope.excluded == ()


class TestScopeRules:
    @pytest.mark.parametrize(
        ('family', 'name', 'expected'),
        [
            (ContainerFamily.GRAPH, ROOTED, True),
            (ContainerFamily.GRAPH, EXTRA, True),
            (ContainerFamily.GRAPH, SECOND_ROOTED, True),
            (ContainerFamily.GRAPH, PHANTOM, False),
            (ContainerFamily.GRAPH, '_probe_x', False),
            (ContainerFamily.GRAPH, UNREGISTERED, False),
            (ContainerFamily.QDRANT_MEM0, 'fused_anything', True),
            (ContainerFamily.QDRANT_MEM0, 'other_anything', False),
            (ContainerFamily.QDRANT_CURATOR, f'task_curator_{ROOTED}', True),
            (ContainerFamily.QDRANT_CURATOR, f'task_curator_{PHANTOM}', False),
            (ContainerFamily.QDRANT_CURATOR, f'task_curator_{EXTRA}', False),
            (ContainerFamily.QDRANT_CURATOR, 'task_curator_test_x', False),
            (ContainerFamily.QDRANT_CURATOR, f'task_curator_{UNREGISTERED}', False),
        ],
    )
    def test_is_in_scope_agrees_with_the_classification(self, config, registry, family, name, expected):
        assert ScopeRules.from_config(config, registry).is_in_scope(family, name) is expected


class TestEmbedderScopeStatus:
    def test_as_status_lists_every_field(self):
        scope = EmbedderScope(
            qdrant_mem0=('fused_a',),
            qdrant_curator=(CuratorCollection(collection='task_curator_a', project_id='a', project_root='/r/a'),),
            graphs=('a',),
            excluded=(ExcludedContainer(container='_probe_x', store=Store.FALKORDB, pattern='_probe*', reason='p'),),
            unrooted_curator=('task_curator_b',),
            unclassified=(UnclassifiedContainer(container='stray', store=Store.QDRANT, cause='1 point'),),
        )

        assert scope.as_status() == {
            'qdrant_mem0': ['fused_a'],
            'qdrant_curator': [{'collection': 'task_curator_a', 'project_id': 'a', 'project_root': '/r/a'}],
            'graphs': ['a'],
            'excluded': [{'container': '_probe_x', 'store': 'falkordb', 'pattern': '_probe*', 'reason': 'p'}],
            'unrooted_curator': ['task_curator_b'],
            'unclassified': [{'container': 'stray', 'store': 'qdrant', 'cause': '1 point'}],
        }

    def test_in_scope_containers(self):
        scope = EmbedderScope(
            qdrant_mem0=('fused_a',),
            qdrant_curator=(CuratorCollection(collection='task_curator_a', project_id='a', project_root='/r/a'),),
            graphs=('a',),
            excluded=(),
            unrooted_curator=('task_curator_b',),
            unclassified=(),
        )

        assert scope.in_scope_containers() == (
            (ContainerFamily.QDRANT_MEM0, 'fused_a'),
            (ContainerFamily.QDRANT_CURATOR, 'task_curator_a'),
            (ContainerFamily.GRAPH, 'a'),
        )
