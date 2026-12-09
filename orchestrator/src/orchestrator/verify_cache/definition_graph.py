"""The whole-tree half of the verify cache's closure rule (PRD A7.5): the definition graph and the closure.

`build_graph` models every `.py` blob of one tree, reusing the part store's cached models by blob id, and
reads the import roots the tree itself declares (the root pyproject's `[tool.pyright] extraPaths`). The graph
is a frozen value; imports are resolved on demand. It is built and read only in a lane command's own process,
never on an event-loop thread (INV-8), and each tree's graph is built from that tree (I18).
"""

from __future__ import annotations

import asyncio
import posixpath
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import Protocol

from orchestrator.verify_cache.graph_parts import PartStore
from orchestrator.verify_cache.source_model import (
    RULE_VERSION,
    ImportBinding,
    Place,
    SourceModel,
    fallback_places,
    model,
)

_PYPROJECT = 'pyproject.toml'


class TreeReader(Protocol):
    """Synchronous reads of a git tree: its blob listing and blob contents, None when the read failed."""

    def tree_entries(self, commit: str) -> Mapping[str, str] | None: ...

    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None: ...


class GraphBuildError(RuntimeError):
    """The graph could not be built or read: an unreadable tree, a missing blob, or a call on an event loop."""


@dataclass(frozen=True)
class GraphFile:
    path: str
    oid: str
    model: SourceModel


@dataclass(frozen=True)
class Target:
    """Where an import leads: a name defined in a file, or the module file itself when `name` is None."""

    path: str
    name: str | None


@dataclass(frozen=True)
class DefinitionGraph:
    tree: str
    rule_version: int
    files: Mapping[str, GraphFile]
    import_roots: tuple[str, ...]
    _directories: frozenset[str] = field(init=False, compare=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'files', MappingProxyType(dict(sorted(self.files.items()))))
        directories = {parent for path in self.files for parent in _ancestors(path)}
        object.__setattr__(self, '_directories', frozenset(directories))

    def fallback_places(self) -> tuple[Place, ...]:
        return tuple(sorted(place for f in self.files.values() for place in fallback_places(f.model, f.path)))

    def resolve(self, path: str, binding: ImportBinding, rest: tuple[str, ...]) -> Target | None:
        """Where *binding* in the file at *path*, read through attribute chain *rest*, leads; None outside the tree."""
        base = self._base(path, binding)
        if base is None:
            return None
        statement_module = _join(base, *_parts(binding.module))
        if binding.imported is not None:
            submodule = _join(statement_module, binding.imported)
            if not self._is_module(submodule):
                return self._target(statement_module, binding.imported)
            location = submodule
        elif binding.alias:
            location = statement_module
        else:
            location = _join(base, binding.module.split('.')[0])
        for component in rest:
            if not self._is_module(_join(location, component)):
                return self._target(location, component)
            location = _join(location, component)
        return self._target(location, None)

    def _base(self, path: str, binding: ImportBinding) -> str | None:
        """The directory the import's own module is found under, or None when it is no module of the tree."""
        if binding.level:
            package = posixpath.dirname(path)
            for _ in range(binding.level - 1):
                package = posixpath.dirname(package)
            return package
        parts = _parts(binding.module)
        candidates = [*self._own_directories(path), '', *self.import_roots]
        for found in (self._module_file, self._is_module):
            for candidate in candidates:
                if found(_join(candidate, *parts)):
                    return candidate
        return None

    def _own_directories(self, path: str) -> list[str]:
        """A file under no import root also imports from its own directory and each ancestor, nearest first."""
        if any(path.startswith(f'{root}/') for root in self.import_roots):
            return []
        return [directory for directory in _ancestors(path) if directory]

    def _module_file(self, location: str) -> str | None:
        for candidate in (f'{location}.py', _join(location, '__init__.py')):
            if candidate in self.files:
                return candidate
        return None

    def _is_module(self, location: str) -> bool:
        """A module file, or a directory of the tree (a namespace package)."""
        return self._module_file(location) is not None or location in self._directories

    def _target(self, location: str, name: str | None) -> Target | None:
        module_file = self._module_file(location)
        return None if module_file is None else Target(module_file, name)


def _ancestors(path: str) -> list[str]:
    """The directories enclosing *path*, nearest first, ending with the repository root ''."""
    found = []
    directory = posixpath.dirname(path)
    while directory:
        found.append(directory)
        directory = posixpath.dirname(directory)
    return [*found, '']


def _parts(module: str) -> list[str]:
    return [part for part in module.split('.') if part]


def _join(*parts: str) -> str:
    return '/'.join(part for part in parts if part)


def build_graph(tree: str, reader: TreeReader, store: PartStore, *, now: datetime) -> DefinitionGraph:
    """The graph of *tree*: every `.py` blob's model (from *store* where cached) and the declared import roots."""
    _refuse_on_loop_thread('build_graph')
    entries = reader.tree_entries(tree)
    if entries is None:
        raise GraphBuildError(f'cannot list tree {tree}')
    python = {path: oid for path, oid in entries.items() if path.endswith('.py')}
    pyproject_oid = entries.get(_PYPROJECT)
    cached = store.load(sorted(set(python.values())), now)
    wanted = sorted(set(python.values()) - set(cached) | ({pyproject_oid} if pyproject_oid else set()))
    blobs = reader.blobs(wanted) if wanted else {}
    if blobs is None:
        raise GraphBuildError(f'cannot read blobs of tree {tree}')
    fresh: dict[str, SourceModel] = {}
    for path, oid in sorted(python.items()):
        if oid in cached or oid in fresh:
            continue
        if oid not in blobs:
            raise GraphBuildError(f'tree {tree}: blob {oid} of {path} was not returned')
        fresh[oid] = model(blobs[oid])
    store.save(fresh, now)
    store.prune(now)
    models = {**cached, **fresh}
    return DefinitionGraph(
        tree=tree,
        rule_version=RULE_VERSION,
        files={path: GraphFile(path, oid, models[oid]) for path, oid in python.items()},
        import_roots=_import_roots(tree, blobs.get(pyproject_oid) if pyproject_oid else None),
    )


def _import_roots(tree: str, pyproject: bytes | None) -> tuple[str, ...]:
    """The root pyproject's `[tool.pyright] extraPaths`, in declared order; none when it declares none."""
    if pyproject is None:
        return ()
    try:
        document = tomllib.loads(pyproject.decode())
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise GraphBuildError(f'tree {tree}: {_PYPROJECT} does not parse: {exc}') from exc
    tool = document.get('tool', {})
    pyright = tool.get('pyright', {}) if isinstance(tool, dict) else {}
    paths = pyright.get('extraPaths', []) if isinstance(pyright, dict) else []
    if not isinstance(paths, list) or not all(isinstance(path, str) for path in paths):
        raise GraphBuildError(f'tree {tree}: {_PYPROJECT} [tool.pyright] extraPaths must be a list of strings')
    return tuple(path.strip('/') for path in paths)


def _refuse_on_loop_thread(what: str) -> None:
    """INV-8: the graph is built and read in a lane command's own process, never on an event-loop thread."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise GraphBuildError(f'{what} called on an event-loop thread (INV-8): run it in the lane process or a worker thread')
