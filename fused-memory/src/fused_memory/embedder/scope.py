"""C0: the one definition of which vector containers the embedder identity covers.

A container is a FalkorDB graph or a Qdrant collection. It is vector-bearing when it can hold
embeddings written with the configured embedder; in-scope containers are named, never discovered
by reading their vectors.

The rule, in precedence order (the first that applies wins):

1. In scope, by name:
   - a graph named by a rooted registry project id, or by an ``embedder_scope.extra_projects`` id;
   - every ``<mem0 collection_prefix>_*`` collection;
   - ``task_curator_<id>`` for a rooted registry id.
2. Unclassified, because a phantom registry root (``models/scope.py::is_phantom_project_root``)
   cannot vouch for it: the graph and the ``task_curator_<id>`` collection of a phantom root's id.
   Its ``<prefix>_<id>`` collection stays in scope by rule 1.
3. Excluded: the name matches an ``embedder_scope.excluded`` pattern, which carries its reason.
4. Unrooted curator: any other ``task_curator_<id>``. An ``extra_projects`` id lands here too,
   because it has no root to derive task text from, so its curator collection is derived data.
5. Leftover: anything else. A leftover is a container only when it holds a vector (a graph, by one
   bounded existence read) or a point (a collection); it is then unclassified. A leftover whose
   read fails is unclassified with the failure as its cause. An empty leftover is omitted.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Protocol

from fused_memory.config.embedder_scope import EmbedderScopeConfig
from fused_memory.config.schema import FusedMemoryConfig, TaskmasterConfig
from fused_memory.embedder.width import ContainerFamily, Store
from fused_memory.models.scope import (
    build_known_projects_map,
    configured_primary_root,
    is_phantom_project_root,
    known_project_roots_from_env,
)

CURATOR_COLLECTION_PREFIX = 'task_curator_'


@dataclass(frozen=True)
class ProjectRegistry:
    """The project roots the server serves: its primary root plus the known extra roots."""

    primary_root: str
    extra_roots: tuple[str, ...] = ()

    @classmethod
    def from_environment(cls, taskmaster: TaskmasterConfig | None) -> ProjectRegistry:
        return cls(
            primary_root=configured_primary_root(taskmaster),
            extra_roots=tuple(known_project_roots_from_env()),
        )

    def projects(self) -> dict[str, str]:
        """``{project_id: project_root}``, resolved exactly as every registry consumer resolves it."""
        return build_known_projects_map(self.primary_root, list(self.extra_roots))

    def as_status(self) -> dict[str, Any]:
        return {'primary_root': self.primary_root, 'extra_roots': list(self.extra_roots)}

    @classmethod
    def from_status(cls, status: Mapping[str, Any]) -> ProjectRegistry:
        return cls(primary_root=status['primary_root'], extra_roots=tuple(status['extra_roots']))


class ScopeKind(StrEnum):
    IN_SCOPE = 'in_scope'
    UNCLASSIFIED = 'unclassified'
    EXCLUDED = 'excluded'
    UNROOTED_CURATOR = 'unrooted_curator'
    LEFTOVER = 'leftover'


@dataclass(frozen=True)
class Classification:
    """Where one container name falls under the rule, with whatever the outcome needs to report."""

    kind: ScopeKind
    family: ContainerFamily | None = None
    project_id: str | None = None
    project_root: str | None = None
    pattern: str | None = None
    reason: str | None = None
    cause: str | None = None


@dataclass(frozen=True)
class CuratorCollection:
    collection: str
    project_id: str
    project_root: str


@dataclass(frozen=True)
class ExcludedContainer:
    container: str
    store: Store
    pattern: str
    reason: str


@dataclass(frozen=True)
class UnclassifiedContainer:
    container: str
    store: Store
    cause: str


@dataclass(frozen=True)
class ScopeRules:
    """The classification rule bound to one config and one resolved registry; pure once built."""

    mem0_collection_prefix: str
    rooted_projects: Mapping[str, str]
    phantom_projects: Mapping[str, str]
    extra_projects: frozenset[str]
    exclusions: EmbedderScopeConfig = field(repr=False)

    @classmethod
    def from_config(cls, config: FusedMemoryConfig, registry: ProjectRegistry) -> ScopeRules:
        projects = registry.projects()
        return cls(
            mem0_collection_prefix=config.mem0.collection_prefix,
            rooted_projects={pid: root for pid, root in projects.items() if not is_phantom_project_root(root)},
            phantom_projects={pid: root for pid, root in projects.items() if is_phantom_project_root(root)},
            extra_projects=frozenset(config.embedder_scope.extra_projects),
            exclusions=config.embedder_scope,
        )

    def is_in_scope(self, family: ContainerFamily, name: str) -> bool:
        if family is ContainerFamily.GRAPH:
            return self.classify_graph(name).kind is ScopeKind.IN_SCOPE
        classification = self.classify_collection(name)
        return classification.kind is ScopeKind.IN_SCOPE and classification.family is family

    def classify_graph(self, name: str) -> Classification:
        if name in self.rooted_projects or name in self.extra_projects:
            return Classification(ScopeKind.IN_SCOPE, family=ContainerFamily.GRAPH, project_id=name)
        if name in self.phantom_projects:
            return self._phantom(name)
        return self._excluded_or(name, Classification(ScopeKind.LEFTOVER))

    def classify_collection(self, name: str) -> Classification:
        if name.startswith(f'{self.mem0_collection_prefix}_'):
            return Classification(ScopeKind.IN_SCOPE, family=ContainerFamily.QDRANT_MEM0)
        if not name.startswith(CURATOR_COLLECTION_PREFIX):
            return self._excluded_or(name, Classification(ScopeKind.LEFTOVER))
        project_id = name.removeprefix(CURATOR_COLLECTION_PREFIX)
        if project_id in self.rooted_projects:
            return Classification(
                ScopeKind.IN_SCOPE, family=ContainerFamily.QDRANT_CURATOR,
                project_id=project_id, project_root=self.rooted_projects[project_id],
            )
        if project_id in self.phantom_projects:
            return self._phantom(project_id)
        return self._excluded_or(name, Classification(ScopeKind.UNROOTED_CURATOR, project_id=project_id))

    def _phantom(self, project_id: str) -> Classification:
        root = self.phantom_projects[project_id]
        return Classification(
            ScopeKind.UNCLASSIFIED, project_id=project_id, project_root=root,
            cause=f'registry root {root!r} of project {project_id!r} is not a directory on this host',
        )

    def _excluded_or(self, name: str, otherwise: Classification) -> Classification:
        exclusion = self.exclusions.exclusion_for(name)
        if exclusion is None:
            return otherwise
        return Classification(ScopeKind.EXCLUDED, pattern=exclusion.pattern, reason=exclusion.reason)


@dataclass(frozen=True)
class EmbedderScope:
    qdrant_mem0: tuple[str, ...]
    qdrant_curator: tuple[CuratorCollection, ...]
    graphs: tuple[str, ...]
    excluded: tuple[ExcludedContainer, ...]
    unrooted_curator: tuple[str, ...]
    unclassified: tuple[UnclassifiedContainer, ...]

    def in_scope_containers(self) -> tuple[tuple[ContainerFamily, str], ...]:
        return (
            *((ContainerFamily.QDRANT_MEM0, name) for name in self.qdrant_mem0),
            *((ContainerFamily.QDRANT_CURATOR, curator.collection) for curator in self.qdrant_curator),
            *((ContainerFamily.GRAPH, name) for name in self.graphs),
        )

    def as_status(self) -> dict[str, Any]:
        return {
            'qdrant_mem0': list(self.qdrant_mem0),
            'qdrant_curator': [
                {'collection': c.collection, 'project_id': c.project_id, 'project_root': c.project_root}
                for c in self.qdrant_curator
            ],
            'graphs': list(self.graphs),
            'excluded': [
                {'container': e.container, 'store': str(e.store), 'pattern': e.pattern, 'reason': e.reason}
                for e in self.excluded
            ],
            'unrooted_curator': list(self.unrooted_curator),
            'unclassified': [
                {'container': u.container, 'store': str(u.store), 'cause': u.cause} for u in self.unclassified
            ],
        }


class StoreInventory(Protocol):
    """The store reads C0 needs; it calls the content reads only for leftovers."""

    async def list_graphs(self) -> list[str]: ...

    async def graph_has_vectors(self, name: str) -> bool: ...

    async def list_collections(self) -> list[str]: ...

    async def collection_point_count(self, name: str) -> int: ...


@dataclass
class _ScopeBuilder:
    qdrant_mem0: list[str] = field(default_factory=list)
    qdrant_curator: list[CuratorCollection] = field(default_factory=list)
    graphs: list[str] = field(default_factory=list)
    excluded: list[ExcludedContainer] = field(default_factory=list)
    unrooted_curator: list[str] = field(default_factory=list)
    unclassified: list[UnclassifiedContainer] = field(default_factory=list)

    def add(self, name: str, store: Store, classification: Classification) -> None:
        match classification.kind:
            case ScopeKind.IN_SCOPE if classification.family is ContainerFamily.GRAPH:
                self.graphs.append(name)
            case ScopeKind.IN_SCOPE if classification.family is ContainerFamily.QDRANT_MEM0:
                self.qdrant_mem0.append(name)
            case ScopeKind.IN_SCOPE:
                assert classification.project_id is not None and classification.project_root is not None
                self.qdrant_curator.append(
                    CuratorCollection(name, classification.project_id, classification.project_root),
                )
            case ScopeKind.EXCLUDED:
                assert classification.pattern is not None and classification.reason is not None
                self.excluded.append(ExcludedContainer(name, store, classification.pattern, classification.reason))
            case ScopeKind.UNROOTED_CURATOR:
                self.unrooted_curator.append(name)
            case ScopeKind.UNCLASSIFIED:
                assert classification.cause is not None
                self.unclassified.append(UnclassifiedContainer(name, store, classification.cause))
            case ScopeKind.LEFTOVER:
                raise ValueError(f'leftover {name!r} must be resolved by a content read first')

    def build(self) -> EmbedderScope:
        return EmbedderScope(
            qdrant_mem0=tuple(self.qdrant_mem0),
            qdrant_curator=tuple(self.qdrant_curator),
            graphs=tuple(self.graphs),
            excluded=tuple(self.excluded),
            unrooted_curator=tuple(self.unrooted_curator),
            unclassified=tuple(self.unclassified),
        )


async def _resolve_leftover(
    classification: Classification, holds_content: Callable[[], Awaitable[bool]],
) -> Classification | None:
    """A leftover holding content is unclassified, as is one whose read fails; an empty one is omitted."""
    if classification.kind is not ScopeKind.LEFTOVER:
        return classification
    try:
        if not await holds_content():
            return None
    except Exception as exc:  # noqa: BLE001 -- a failed read fails closed, as unclassified
        return Classification(ScopeKind.UNCLASSIFIED, cause=f'content read failed: {type(exc).__name__}: {exc}')
    return Classification(ScopeKind.UNCLASSIFIED, cause='leftover holding vectors outside every scope')


async def in_scope(
    config: FusedMemoryConfig, registry: ProjectRegistry, inventory: StoreInventory,
) -> EmbedderScope:
    """Classify every container the stores list; content is read only for leftovers."""
    rules = await asyncio.to_thread(ScopeRules.from_config, config, registry)
    builder = _ScopeBuilder()
    for name in await inventory.list_graphs():
        graph_classification = await _resolve_leftover(
            rules.classify_graph(name), lambda name=name: inventory.graph_has_vectors(name),
        )
        if graph_classification is not None:
            builder.add(name, Store.FALKORDB, graph_classification)
    for name in await inventory.list_collections():
        collection_classification = await _resolve_leftover(
            rules.classify_collection(name), lambda name=name: _holds_points(inventory, name),
        )
        if collection_classification is not None:
            builder.add(name, Store.QDRANT, collection_classification)
    return builder.build()


async def _holds_points(inventory: StoreInventory, name: str) -> bool:
    return await inventory.collection_point_count(name) > 0
