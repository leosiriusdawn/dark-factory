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
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from functools import cached_property
from types import MappingProxyType
from typing import Protocol

from orchestrator.verify_cache.graph_parts import PartCache
from orchestrator.verify_cache.source_model import (
    MODULE_QUALNAME,
    RULE_VERSION,
    FallbackReason,
    ImportBinding,
    Place,
    SourceModel,
    StarImport,
    Statement,
    StatementKind,
    digest_of_values,
    fallback_places,
    model,
)

_PYPROJECT = 'pyproject.toml'


class TreeReader(Protocol):
    """Synchronous reads of a git tree: its blob listing and blob contents, None when the read failed."""

    def tree_entries(self, commit: str) -> Mapping[str, str] | None: ...

    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None: ...


class GraphBuildError(RuntimeError):
    """The graph could not be built or read: an unreadable tree, a missing blob, a call on an event loop, or a
    start set naming a scope that is not a function."""


@dataclass(frozen=True)
class GraphFile:
    path: str
    oid: str
    model: SourceModel

    @cached_property
    def import_surface(self) -> str:
        """The digest of the file with every function body cut; its blob oid when it does not parse."""
        if self.model.syntax_error:
            return self.oid
        return digest_of_values(*(statement.digest for statement in self.model.statements))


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
    _loaded: dict[str, tuple[str, ...]] = field(init=False, compare=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'files', MappingProxyType(dict(sorted(self.files.items()))))
        directories = {parent for path in self.files for parent in _ancestors(path)}
        object.__setattr__(self, '_directories', frozenset(directories))
        object.__setattr__(self, '_loaded', {})

    def loaded_files(self, path: str) -> tuple[str, ...]:
        """The graph files the runtime imports of the graph file at *path* load, resolved once per graph."""
        found = self._loaded.get(path)
        if found is None:
            found = tuple(_loaded_files(self, path))
            self._loaded[path] = found
        return found

    def fallback_places(self) -> tuple[Place, ...]:
        return tuple(sorted(place for f in self.files.values() for place in fallback_places(f.model, f.path)))

    def resolve(self, path: str, binding: ImportBinding, rest: tuple[str, ...]) -> Target | None:
        """Where *binding* in the file at *path*, read through attribute chain *rest*, leads; None outside the tree."""
        located = self.locate(path, binding, rest)
        return None if located is None else located[0]

    def locate(
        self, path: str, binding: ImportBinding, rest: tuple[str, ...]
    ) -> tuple[Target, tuple[str, ...]] | None:
        """`resolve`'s target with the part of *rest* still to be read off the target's name.

        A name read off a package is the package's own binding when its file binds it, and its submodule only
        otherwise, as CPython reads the attribute before importing the submodule.
        """
        base = self._base(path, binding.module, binding.level)
        if base is None:
            return None
        if (bound_module := binding.bound_module) is not None:
            location = _join(base, *_parts(bound_module))
        elif binding.imported is not None:
            location = _join(base, *_parts(binding.module))
            rest = (binding.imported, *rest)
        else:
            return None
        for index, component in enumerate(rest):
            submodule = _join(location, component)
            if self._binds(location, component, besides=path) or not self._is_module(submodule):
                return self._located(location, component, rest[index + 1 :])
            location = submodule
        return self._located(location, None, ())

    def _binds(self, location: str, name: str, *, besides: str) -> bool:
        """Whether the module file at *location*, unless it is the file *besides* itself, binds top-level *name*."""
        module_file = self._module_file(location)
        return module_file not in (None, besides) and bool(self.files[module_file].model.binders(name))

    def _base(self, path: str, module: str, level: int) -> str | None:
        """The directory an import's own *module* is found under, or None when it is no module of the tree."""
        if level:
            package = posixpath.dirname(path)
            for _ in range(level - 1):
                package = posixpath.dirname(package)
            return package
        parts = _parts(module)
        candidates = [*self._own_directories(path), '', *self.import_roots]
        for found in (self._module_file, self._is_module):
            for candidate in candidates:
                if found(_join(candidate, *parts)):
                    return candidate
        return None

    def module_file(self, path: str, module: str, level: int) -> str | None:
        """The file of *module* as an import in the file at *path* names it (a star import's target)."""
        base = self._base(path, module, level)
        return None if base is None else self._module_file(_join(base, *_parts(module)))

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

    def _located(
        self, location: str, name: str | None, rest: tuple[str, ...]
    ) -> tuple[Target, tuple[str, ...]] | None:
        module_file = self._module_file(location)
        return None if module_file is None else (Target(module_file, name), rest)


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


def build_graph(tree: str, reader: TreeReader, store: PartCache, *, now: datetime) -> DefinitionGraph:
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


class ItemKind(StrEnum):
    WHOLE_FILE = 'whole_file'
    ABSENT_FILE = 'absent_file'
    DEFINITION = 'definition'
    SIDE_STATEMENTS = 'side_statements'
    FUNCTION_BODY = 'function_body'


_PER_NAME_KINDS = frozenset({ItemKind.DEFINITION, ItemKind.SIDE_STATEMENTS, ItemKind.FUNCTION_BODY})


@dataclass(frozen=True, order=True)
class ClosureItem:
    """One hashed piece of a closure; `name` is '' for a file-level item, `digest` '' for an absent file."""

    kind: ItemKind
    path: str
    name: str
    digest: str


@dataclass(frozen=True)
class Closure:
    rule_version: int
    items: frozenset[ClosureItem]
    places: frozenset[Place]


def _frozen_qualnames(mapping: Mapping[str, Iterable[str]]) -> Mapping[str, frozenset[str]]:
    return MappingProxyType({path: frozenset(names) for path, names in sorted(mapping.items())})


@dataclass(frozen=True)
class StartSet:
    """What a test ran: executed functions, files keyed whole, modules whose loading started, load-time functions."""

    executed: Mapping[str, frozenset[str]] = field(default_factory=dict)
    whole: frozenset[str] = frozenset()
    loads_started: frozenset[str] = frozenset()
    ran_at_load: Mapping[str, frozenset[str]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'executed', _frozen_qualnames(self.executed))
        object.__setattr__(self, 'whole', frozenset(self.whole))
        object.__setattr__(self, 'loads_started', frozenset(self.loads_started))
        object.__setattr__(self, 'ran_at_load', _frozen_qualnames(self.ran_at_load))


def closure(graph: DefinitionGraph, start: StartSet) -> Closure:
    """The least fixed point of PRD A7.5's closure rule from *start* on *graph*."""
    return closure_base(graph, start).closure()


@dataclass(frozen=True)
class ClosureBase:
    """A finished walk: what it was walked on, the tasks it did, and its items before the whole-file filter.

    Every rule is task-local and monotone, so walking on from a base with more start tasks reaches the same
    fixed point as walking the union of the start sets; `extend` does that.
    """

    tree: str
    rule_version: int
    ran_at_load: Mapping[str, frozenset[str]]
    done: frozenset[_Task]
    items: frozenset[ClosureItem]
    places: frozenset[Place]

    def closure(self) -> Closure:
        """The closure, with every per-name item of a file keyed whole dropped."""
        whole = {item.path for item in self.items if item.kind is ItemKind.WHOLE_FILE}
        items = {item for item in self.items if not (item.path in whole and item.kind in _PER_NAME_KINDS)}
        return Closure(rule_version=self.rule_version, items=frozenset(items), places=self.places)


def closure_base(graph: DefinitionGraph, start: StartSet) -> ClosureBase:
    """The finished walk from *start* on *graph*, for `extend` to walk on from."""
    _refuse_on_loop_thread('closure')
    return _Walk(graph, start.ran_at_load).run(start)


def extend(graph: DefinitionGraph, base: ClosureBase, more: StartSet) -> ClosureBase:
    """The walk from *base* on with *more*'s start tasks: the base of the union of both start sets.

    Refused with ValueError when *base* was walked on another tree or rule version, or with another ran_at_load.
    """
    _refuse_on_loop_thread('closure')
    if (base.tree, base.rule_version) != (graph.tree, graph.rule_version):
        raise ValueError(
            f'a closure base of tree {base.tree} (rule {base.rule_version}) cannot be extended on tree {graph.tree} '
            f'(rule {graph.rule_version})'
        )
    if base.ran_at_load != more.ran_at_load:
        raise ValueError(
            f'a closure base walked with ran_at_load {dict(base.ran_at_load)} cannot be extended with ran_at_load '
            f'{dict(more.ran_at_load)}'
        )
    return _Walk(graph, base.ran_at_load, base).run(more)


@dataclass(frozen=True)
class _KeyFunction:
    path: str
    qualname: str


@dataclass(frozen=True)
class _Define:
    path: str
    name: str


@dataclass(frozen=True)
class _FollowName:
    path: str
    name: str
    rest: tuple[str, ...]


@dataclass(frozen=True)
class _Follow:
    path: str
    binding: ImportBinding
    rest: tuple[str, ...]


@dataclass(frozen=True)
class _Enter:
    path: str


@dataclass(frozen=True)
class _KeyWhole:
    path: str


_Task = _KeyFunction | _Define | _FollowName | _Follow | _Enter | _KeyWhole


class _Walk:
    """A worklist over monotone rules: no rule blocks another, so the result does not depend on the order."""

    def __init__(
        self, graph: DefinitionGraph, ran_at_load: Mapping[str, frozenset[str]], base: ClosureBase | None = None,
    ) -> None:
        self._graph = graph
        self._ran_at_load = ran_at_load
        self._items: set[ClosureItem] = set() if base is None else set(base.items)
        self._places: set[Place] = set() if base is None else set(base.places)
        self._done: set[_Task] = set() if base is None else set(base.done)
        self._pending: list[_Task] = []

    def run(self, start: StartSet) -> ClosureBase:
        for path, qualnames in start.executed.items():
            self._pending.extend(_KeyFunction(path, qualname) for qualname in sorted(qualnames))
        self._pending.extend(_KeyWhole(path) for path in sorted(start.whole))
        for path in sorted(start.loads_started):
            self._load_started(path)
        while self._pending:
            task = self._pending.pop()
            if task not in self._done:
                self._done.add(task)
                self._apply(task)
        return ClosureBase(
            tree=self._graph.tree,
            rule_version=self._graph.rule_version,
            ran_at_load=self._ran_at_load,
            done=frozenset(self._done),
            items=frozenset(self._items),
            places=frozenset(self._places),
        )

    def _apply(self, task: _Task) -> None:
        match task:
            case _KeyFunction(path, qualname):
                self._key_function(path, qualname)
            case _Define(path, name):
                self._define(path, name)
            case _FollowName(path, name, rest):
                self._follow_name(path, name, rest)
            case _Follow(path, binding, rest):
                self._follow(path, binding, rest)
            case _Enter(path):
                self._enter(path)
            case _KeyWhole(path):
                self._key_whole(path)

    def _model(self, path: str) -> SourceModel | None:
        graph_file = self._graph.files.get(path)
        return None if graph_file is None else graph_file.model

    def _key_function(self, path: str, qualname: str) -> None:
        """Key a start-set function by body; a qualname the file no longer defines keys the file whole."""
        source = self._model(path)
        function = None if source is None else source.functions.get(qualname)
        if source is None or function is None:
            _refuse_non_function_scope(path, qualname, source)
            self._pending.append(_KeyWhole(path))
            return
        self._items.add(ClosureItem(ItemKind.FUNCTION_BODY, path, qualname, function.body_digest))
        self._places.update(Place(path, q, reason) for q, reason in source.places if q == qualname)
        self._pending.append(_Enter(path))
        for reference in function.references:
            self._reach(path, source, reference.root, reference.rest)
        rests_by_binding: dict[ImportBinding, list[tuple[str, ...]]] = {}
        for binding, rest in function.local_imports:
            rests_by_binding.setdefault(binding, []).append(rest)
        for binding, rests in rests_by_binding.items():
            self._pending.extend(_import_follows(path, binding, rests))
        self._reach(path, source, function.top_level, ())

    def _reach(self, path: str, source: SourceModel, name: str, rest: tuple[str, ...]) -> None:
        """A name the file at *path* refers to; one it does not bind is a builtin or undefined and is not followed."""
        if source.binders(name):
            self._pending.extend([_Define(path, name), _FollowName(path, name, rest)])

    def _define(self, path: str, name: str) -> None:
        source = self._model(path)
        binders = () if source is None else source.binders(name)
        if source is None or not binders:
            return
        digest = digest_of_values(*(binder.digest for binder in binders))
        self._items.add(ClosureItem(ItemKind.DEFINITION, path, name, digest))
        self._pending.append(_Enter(path))
        ran_at_load = self._ran_at_load.get(path, frozenset())
        self._pending.extend(_KeyFunction(path, q) for q in sorted(ran_at_load) if q.split('.')[0] == name)
        for binder in binders:
            if isinstance(binder, Statement):
                for reference in binder.references:
                    self._reach(path, source, reference.root, reference.rest)

    def _follow_name(self, path: str, name: str, rest: tuple[str, ...]) -> None:
        source = self._model(path)
        for binder in () if source is None else source.binders(name):
            bindings = [binder] if isinstance(binder, ImportBinding) else [b for b in binder.imports if b.name == name]
            self._pending.extend(_Follow(path, binding, rest) for binding in bindings)

    def _follow(self, path: str, binding: ImportBinding, rest: tuple[str, ...]) -> None:
        if not rest and binding.imported is None and binding.bound_module != binding.module:
            loaded = self._graph.module_file(path, binding.module, binding.level)
            if loaded is not None and loaded != path:
                self._pending.append(_KeyWhole(loaded))
        located = self._graph.locate(path, binding, rest)
        if located is None:
            return
        target, remaining = located
        source = self._model(target.path)
        if target.name is None:
            if target.path != path:
                self._pending.append(_KeyWhole(target.path))
            return
        if source is None or source.syntax_error or not source.binders(target.name):
            self._pending.append(_KeyWhole(target.path))
            if source is not None:
                self._places.update(_module_getattr_places(target.path, source))
            return
        self._pending.extend([_Define(target.path, target.name), _FollowName(target.path, target.name, remaining)])

    def _enter(self, path: str) -> None:
        source = self._model(path)
        if source is None:
            return
        side = [statement for statement in source.statements if statement.kind is StatementKind.SIDE]
        if side:
            digest = digest_of_values(*(statement.digest for statement in side))
            self._items.add(ClosureItem(ItemKind.SIDE_STATEMENTS, path, '', digest))
        for statement in side:
            for reference in statement.references:
                self._reach(path, source, reference.root, reference.rest)
        self._places.update(_module_getattr_places(path, source))
        for star in (star for statement in source.statements for star in statement.stars):
            star_file = self._graph.module_file(path, star.module, star.level)
            if star_file is not None and star_file != path:
                self._pending.append(_KeyWhole(star_file))

    def _load_started(self, path: str) -> None:
        """Every top-level statement of a module whose loading started: each name reached, runtime imports followed."""
        graph_file = self._graph.files.get(path)
        if graph_file is None:
            self._items.add(ClosureItem(ItemKind.ABSENT_FILE, path, '', ''))
            return
        source = graph_file.model
        names = {name for statement in source.statements for name in statement.binds}
        self._pending.extend(_Define(path, name) for name in sorted(names))
        self._pending.append(_Enter(path))
        self._follow_runtime_imports(path, source)
        load_scopes = {MODULE_QUALNAME, *source.classes}
        self._places.update(Place(path, q, reason) for q, reason in source.places if q in load_scopes)

    def _key_whole(self, path: str) -> None:
        """Key the file by blob id, follow its runtime imports, each with every chain the file reads off it, and
        treat each of its load-time functions as reached, so their function-local imports are followed."""
        graph_file = self._graph.files.get(path)
        if graph_file is None:
            self._items.add(ClosureItem(ItemKind.ABSENT_FILE, path, '', ''))
            return
        self._items.add(ClosureItem(ItemKind.WHOLE_FILE, path, '', graph_file.oid))
        self._pending.append(_Enter(path))
        self._follow_runtime_imports(path, graph_file.model)
        self._pending.extend(_KeyFunction(path, q) for q in sorted(self._ran_at_load.get(path, frozenset())))

    def _follow_runtime_imports(self, path: str, source: SourceModel) -> None:
        for binding in runtime_imports(source):
            if isinstance(binding, ImportBinding):
                rests = sorted(source.uses.get(binding.name) or {()})
                self._pending.extend(_import_follows(path, binding, rests))


def runtime_imports(source: SourceModel) -> Iterator[ImportBinding | StarImport]:
    """Top-level imports and side-statement imports outside a TYPE_CHECKING guard; never function-local ones."""
    for statement in source.statements:
        for found in (*statement.imports, *statement.stars):
            if not found.type_checking:
                yield found


def import_reach(graph: DefinitionGraph, roots: Iterable[str]) -> frozenset[str]:
    """The *roots* in the graph and every graph file their runtime imports load, transitively."""
    reached = {root for root in roots if root in graph.files}
    pending = sorted(reached)
    while pending:
        for loaded in graph.loaded_files(pending.pop()):
            if loaded not in reached:
                reached.add(loaded)
                pending.append(loaded)
    return frozenset(reached)


def _loaded_files(graph: DefinitionGraph, path: str) -> Iterator[str]:
    return files_loaded_by(graph, path, runtime_imports(graph.files[path].model))


def files_loaded_by(
    graph: DefinitionGraph, path: str, imports: Iterable[ImportBinding | StarImport],
) -> Iterator[str]:
    """The graph files *imports*, written in the file at *path*, load: each package on the way, the module, and a
    from-imported submodule."""
    for found in imports:
        parts = _parts(found.module)
        modules = ['.'.join(parts[:depth]) for depth in range(0 if found.level else 1, len(parts) + 1)]
        if isinstance(found, ImportBinding) and found.imported is not None:
            modules.append(f'{found.module}.{found.imported}')
        for module in modules:
            loaded = graph.module_file(path, module, found.level)
            if loaded is not None:
                yield loaded


def _import_follows(path: str, binding: ImportBinding, rests: Iterable[tuple[str, ...]]) -> list[_Follow]:
    """Follow *binding* along each chain in *rests*, and along the chain to the module it loads when none reaches it.

    `uses` is keyed by bound name, so `import pkg.a` and `import pkg.b` share the chains read off `pkg`; one
    that reads only `pkg.a.x` must still reach `pkg.b`, whose loading is that import's whole effect.
    """
    chains = list(rests)
    follows = [_Follow(path, binding, rest) for rest in chains]
    loaded = _loaded_chain(binding)
    if loaded and not any(rest[: len(loaded)] == loaded for rest in chains):
        follows.append(_Follow(path, binding, loaded))
    return follows


def _loaded_chain(binding: ImportBinding) -> tuple[str, ...]:
    """The chain from the name an unaliased `import a.b.c` binds to the module it loads, ('b', 'c'); else ()."""
    if binding.imported is not None or binding.alias:
        return ()
    return tuple(_parts(binding.module)[1:])


def _refuse_non_function_scope(path: str, qualname: str, source: SourceModel | None) -> None:
    """A start-set qualname must name a function: a class body, `<module>` or an anonymous scope is refused."""
    scope = None if source is None else source.scope_of(qualname)
    if scope is not None:
        raise GraphBuildError(
            f'start set names {qualname!r} in {path}, which runs in the {scope.kind.value} scope {scope.qualname!r}: '
            'map observed code objects through SourceModel.scope_of and pass only function qualnames'
        )


def _module_getattr_places(path: str, source: SourceModel) -> set[Place]:
    reason = FallbackReason.MODULE_GETATTR
    return {Place(path, qualname, reason) for qualname, found in source.places if found is reason}
