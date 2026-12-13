"""C0: the one definition of which vector containers the embedder identity covers.

A container is a FalkorDB graph or a Qdrant collection. It is vector-bearing when it can hold
embeddings written with the configured embedder; in-scope containers are named, never discovered
by reading their vectors.

The rule, in precedence order (the first that applies wins):

1. In scope, by name:
   - a graph named by a rooted registry project id, or by an ``embedder_scope.extra_projects`` id;
   - every ``<mem0 collection_prefix>_*`` collection;
   - ``task_curator_<id>`` for a rooted registry id.
2. Unvouched, because a phantom registry root (``models/scope.py::is_phantom_project_root``)
   cannot vouch for it: the graph and the ``task_curator_<id>`` collection of a phantom root's id.
   Its ``<prefix>_<id>`` collection stays in scope by rule 1.
3. Excluded: the name matches an ``embedder_scope.excluded`` pattern, which carries its reason.
4. Unrooted curator: any other ``task_curator_<id>``. An ``extra_projects`` id lands here too,
   because it has no root to derive task text from, so its curator collection is derived data.
5. Unvouched, as a leftover: anything else.

An unvouched name is a container only when it holds a vector (a graph, by one bounded existence
read) or a point (a collection); it is then unclassified. One whose read fails is unclassified
with the failure as its cause. An empty one is omitted.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, ClassVar, Protocol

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


@dataclass(frozen=True)
class InScopeGraph:
    family: ClassVar[ContainerFamily] = ContainerFamily.GRAPH


@dataclass(frozen=True)
class InScopeMem0Collection:
    family: ClassVar[ContainerFamily] = ContainerFamily.QDRANT_MEM0


@dataclass(frozen=True)
class InScopeCuratorCollection:
    project_id: str
    project_root: str
    family: ClassVar[ContainerFamily] = ContainerFamily.QDRANT_CURATOR


@dataclass(frozen=True)
class Excluded:
    pattern: str
    reason: str


@dataclass(frozen=True)
class UnrootedCurator:
    pass


@dataclass(frozen=True)
class Unvouched:
    """No rule vouches for the name; its content decides whether it is unclassified or omitted."""

    cause: str


@dataclass(frozen=True)
class Unclassified:
    cause: str


_IN_SCOPE = (InScopeGraph, InScopeMem0Collection, InScopeCuratorCollection)

Placement = InScopeGraph | InScopeMem0Collection | InScopeCuratorCollection | Excluded | UnrootedCurator | Unclassified
"""Where a container lands in the scope report."""

Classification = Placement | Unvouched
"""Where a container name falls under the rule, before any content is read."""

_LEFTOVER = Unvouched('outside every scope')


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
    scope_config: EmbedderScopeConfig = field(repr=False)

    @classmethod
    def from_config(cls, config: FusedMemoryConfig, registry: ProjectRegistry) -> ScopeRules:
        projects = registry.projects()
        return cls(
            mem0_collection_prefix=config.mem0.collection_prefix,
            rooted_projects={pid: root for pid, root in projects.items() if not is_phantom_project_root(root)},
            phantom_projects={pid: root for pid, root in projects.items() if is_phantom_project_root(root)},
            scope_config=config.embedder_scope,
        )

    def is_in_scope(self, family: ContainerFamily, name: str) -> bool:
        if family is ContainerFamily.GRAPH:
            classification = self.classify_graph(name)
        else:
            classification = self.classify_collection(name)
        return isinstance(classification, _IN_SCOPE) and classification.family is family

    def classify_graph(self, name: str) -> Classification:
        if name in self.rooted_projects or name in self.scope_config.extra_projects:
            return InScopeGraph()
        if name in self.phantom_projects:
            return self._phantom(name)
        return self._excluded_or(name, _LEFTOVER)

    def is_unvouched_graph(self, name: str) -> bool:
        """No rule vouches for graph *name*: a leftover or a phantom root's (rules 2 and 5)."""
        return isinstance(self.classify_graph(name), Unvouched)

    def classify_collection(self, name: str) -> Classification:
        if name.startswith(f'{self.mem0_collection_prefix}_'):
            return InScopeMem0Collection()
        if not name.startswith(CURATOR_COLLECTION_PREFIX):
            return self._excluded_or(name, _LEFTOVER)
        project_id = name.removeprefix(CURATOR_COLLECTION_PREFIX)
        if project_id in self.rooted_projects:
            return InScopeCuratorCollection(project_id, self.rooted_projects[project_id])
        if project_id in self.phantom_projects:
            return self._phantom(project_id)
        return self._excluded_or(name, UnrootedCurator())

    def _phantom(self, project_id: str) -> Unvouched:
        root = self.phantom_projects[project_id]
        return Unvouched(f'registry root {root!r} of project {project_id!r} is not a directory on this host')

    def _excluded_or(self, name: str, otherwise: Classification) -> Classification:
        exclusion = self.scope_config.exclusion_for(name)
        if exclusion is None:
            return otherwise
        return Excluded(exclusion.pattern, exclusion.reason)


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
    """The store reads C0 needs; it calls the content reads only for unvouched names."""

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

    def add(self, name: str, store: Store, placement: Placement) -> None:
        match placement:
            case InScopeGraph():
                self.graphs.append(name)
            case InScopeMem0Collection():
                self.qdrant_mem0.append(name)
            case InScopeCuratorCollection(project_id=project_id, project_root=project_root):
                self.qdrant_curator.append(CuratorCollection(name, project_id, project_root))
            case Excluded(pattern=pattern, reason=reason):
                self.excluded.append(ExcludedContainer(name, store, pattern, reason))
            case UnrootedCurator():
                self.unrooted_curator.append(name)
            case Unclassified(cause=cause):
                self.unclassified.append(UnclassifiedContainer(name, store, cause))

    def build(self) -> EmbedderScope:
        return EmbedderScope(
            qdrant_mem0=tuple(self.qdrant_mem0),
            qdrant_curator=tuple(self.qdrant_curator),
            graphs=tuple(self.graphs),
            excluded=tuple(self.excluded),
            unrooted_curator=tuple(self.unrooted_curator),
            unclassified=tuple(self.unclassified),
        )


async def _place(
    classification: Classification, holds_content: Callable[[], Awaitable[bool]],
) -> Placement | None:
    """An unvouched container holding content is unclassified, as is one whose read fails; an empty one is omitted."""
    if not isinstance(classification, Unvouched):
        return classification
    try:
        if not await holds_content():
            return None
    except Exception as exc:  # a failed read fails closed, as unclassified
        return Unclassified(f'{classification.cause}; content read failed: {type(exc).__name__}: {exc}')
    return Unclassified(f'{classification.cause}; it holds content')


async def in_scope(rules: ScopeRules, inventory: StoreInventory) -> EmbedderScope:
    """Classify every container the stores list under *rules*; content is read only for unvouched names."""
    builder = _ScopeBuilder()
    for name in await inventory.list_graphs():
        graph_placement = await _place(
            rules.classify_graph(name), lambda name=name: inventory.graph_has_vectors(name),
        )
        if graph_placement is not None:
            builder.add(name, Store.FALKORDB, graph_placement)
    for name in await inventory.list_collections():
        collection_placement = await _place(
            rules.classify_collection(name), lambda name=name: _holds_points(inventory, name),
        )
        if collection_placement is not None:
            builder.add(name, Store.QDRANT, collection_placement)
    return builder.build()


async def _holds_points(inventory: StoreInventory, name: str) -> bool:
    return await inventory.collection_point_count(name) > 0
