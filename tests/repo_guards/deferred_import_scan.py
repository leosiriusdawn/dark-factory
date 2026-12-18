"""Classify every function-local first-party import of the member sources.

A DEFERRAL is a runtime import statement inside a function body that names at
least one first-party module other than its own file's. It is CLOSES_CYCLE
when one of its targets can import the importer back over import-time edges
(every module-body import, guarded by try/if/with or not, except one under
``if TYPE_CHECKING:`` or ``if __name__ == '__main__':``), so it must stay
local; this wins over the next kind. It is ALREADY_LOADED when every target is
loaded whenever the importer is, through the closure of its UNCONDITIONAL
module-body imports and ancestor packages, so deferring it defers nothing. It
is LAZY otherwise: it keeps a module off the importer's import-time path.
A name a package serves through a module ``__getattr__`` (PEP 562), as the
``orchestrator.merge_lane`` facade does, names a module this scan cannot see,
so it is never proven loaded. Both rules err toward not reporting
ALREADY_LOADED. ``test_deferred_import_gate.py`` is the gate that fails on any
ALREADY_LOADED site.
"""

from __future__ import annotations

import ast
import dataclasses
import enum
from collections import defaultdict, deque
from collections.abc import Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING

import source_measures

if TYPE_CHECKING:
    from silent_fallthrough_scan import ParsedFile


class DeferralKind(enum.StrEnum):
    ALREADY_LOADED = 'already_loaded'
    CLOSES_CYCLE = 'closes_cycle'
    LAZY = 'lazy'


@dataclasses.dataclass(frozen=True)
class SourceModule:
    """One member source file, named by its import path."""

    name: str
    path: str  # repo-relative
    is_package: bool
    tree: ast.Module


@dataclasses.dataclass(frozen=True)
class Deferral:
    """One function-local import statement naming first-party *targets*."""

    path: str
    line: int
    importer: str
    targets: tuple[str, ...]
    kind: DeferralKind


def source_modules(records: Iterable[ParsedFile]) -> tuple[SourceModule, ...]:
    """The member-src records of *records*, named by ``source_measures.src_module_name``.

    Any other record (``scripts/...``) is skipped. A member-src record that did
    not parse re-raises its recorded ``SyntaxError``: a file the sweep needs is
    never silently skipped (INV-11).
    """
    modules = []
    for record in records:
        name = source_measures.src_module_name(record.relpath)
        if name is None:
            continue
        if record.tree is None:
            raise record.syntax_error or SyntaxError(f'{record.relpath} was not parsed')
        modules.append(
            SourceModule(
                name=name,
                path=record.relpath,
                is_package=record.relpath.endswith('/__init__.py'),
                tree=record.tree,
            )
        )
    return tuple(modules)


def _longest_known_prefix(dotted: str, known: frozenset[str]) -> str | None:
    parts = dotted.split('.')
    for count in range(len(parts), 0, -1):
        prefix = '.'.join(parts[:count])
        if prefix in known:
            return prefix
    return None


@dataclasses.dataclass(frozen=True)
class _Index:
    known: frozenset[str]  # every module name
    lazy: frozenset[str]  # the packages serving names through a module __getattr__


def _serves_names_lazily(tree: ast.Module) -> bool:
    """A module-level ``__getattr__`` (PEP 562): a name it serves loads its module when first read."""
    return any(isinstance(node, ast.FunctionDef) and node.name == '__getattr__' for node in tree.body)


def _from_target(base: str, name: str, index: _Index) -> str | None:
    """``base.name`` when that is a module, else *base* when it is one.

    A name a lazy package serves stays ``base.name``: a target no module
    table holds, so it is never proven loaded.
    """
    submodule = f'{base}.{name}'
    if name != '*' and (submodule in index.known or base in index.lazy):
        return submodule
    return base if base in index.known else None


def _targets(
    statement: source_measures.ImportStatement, module: SourceModule, index: _Index
) -> tuple[str, ...]:
    """The first-party modules *statement* names, *module* itself excluded."""
    node = statement.node
    if isinstance(node, ast.Import):
        found = [_longest_known_prefix(alias.name, index.known) for alias in node.names]
    else:
        base = source_measures.absolute_import_from(node, module.name, is_package=module.is_package)
        found = [] if base is None else [_from_target(base, alias.name, index) for alias in node.names]
    return tuple(dict.fromkeys(t for t in found if t is not None and t != module.name))


def _ancestors(module: str, known: frozenset[str]) -> Iterator[str]:
    parts = module.split('.')
    for count in range(1, len(parts)):
        prefix = '.'.join(parts[:count])
        if prefix in known:
            yield prefix


def _is_main_guard(test: ast.expr) -> bool:
    """``__name__ == '__main__'``, either way round."""
    if not (isinstance(test, ast.Compare) and len(test.ops) == 1 and isinstance(test.ops[0], ast.Eq)):
        return False
    sides = (test.left, test.comparators[0])
    return any(isinstance(side, ast.Name) and side.id == '__name__' for side in sides) and any(
        isinstance(side, ast.Constant) and side.value == '__main__' for side in sides
    )


def _main_guarded_imports(body: Sequence[ast.stmt]) -> Iterator[ast.stmt]:
    """Import statements inside an ``if __name__ == '__main__':`` body: they never run on import."""
    for node in body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        if isinstance(node, ast.If) and _is_main_guard(node.test):
            for statement in node.body:
                yield from (n for n in ast.walk(statement) if isinstance(n, ast.Import | ast.ImportFrom))
            yield from _main_guarded_imports(node.orelse)
            continue
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.stmt):
                yield from _main_guarded_imports([child])
            elif isinstance(child, ast.ExceptHandler | ast.match_case):
                yield from _main_guarded_imports(child.body)


@dataclasses.dataclass(frozen=True)
class _ModuleImports:
    """One module's runtime import statements, each with its first-party targets resolved once."""

    module: SourceModule
    unconditional: tuple[tuple[str, ...], ...]  # direct children of the module body
    import_time: tuple[tuple[str, ...], ...]  # every module-body statement bar __main__ blocks
    deferred: tuple[tuple[source_measures.ImportStatement, tuple[str, ...]], ...]


def _module_imports(module: SourceModule, index: _Index) -> _ModuleImports:
    top_level = {id(node) for node in module.tree.body}
    never_on_import = {id(node) for node in _main_guarded_imports(module.tree.body)}
    unconditional, import_time, deferred = [], [], []
    for statement in source_measures.import_statements_in_tree(module.tree):
        if not statement.runtime:
            continue
        targets = _targets(statement, module, index)
        if statement.deferred:
            if targets:
                deferred.append((statement, targets))
            continue
        if id(statement.node) in never_on_import:
            continue
        import_time.append(targets)
        if id(statement.node) in top_level:
            unconditional.append(targets)
    return _ModuleImports(module, tuple(unconditional), tuple(import_time), tuple(deferred))


def _edges(
    importer: str, target_lists: Iterable[tuple[str, ...]], known: frozenset[str]
) -> Iterator[str]:
    """What loading *importer* loads first: its targets, and every one's ancestor packages."""
    yield from _ancestors(importer, known)
    for targets in target_lists:
        for target in targets:
            yield target
            yield from _ancestors(target, known)


def _reach(adjacency: Mapping[str, Iterable[str]], start: str) -> frozenset[str]:
    seen = {start}
    queue = deque([start])
    while queue:
        for successor in adjacency.get(queue.popleft(), ()):
            if successor not in seen:
                seen.add(successor)
                queue.append(successor)
    return frozenset(seen)


def _kind(targets: tuple[str, ...], forward: frozenset[str], back: frozenset[str]) -> DeferralKind:
    if any(target in back for target in targets):
        return DeferralKind.CLOSES_CYCLE
    if all(target in forward for target in targets):
        return DeferralKind.ALREADY_LOADED
    return DeferralKind.LAZY


def classify_deferrals(modules: Sequence[SourceModule]) -> tuple[Deferral, ...]:
    """Every deferral in *modules*, classified, sorted by (path, line).

    One forward reach (over unconditional edges) and one backward reach (over
    reversed import-time edges) per importer that has a deferral.
    """
    known = frozenset(module.name for module in modules)
    lazy = frozenset(module.name for module in modules if _serves_names_lazily(module.tree))
    imports = [_module_imports(module, _Index(known, lazy)) for module in modules]
    unconditional: dict[str, set[str]] = defaultdict(set)
    loaded_by: dict[str, set[str]] = defaultdict(set)
    for entry in imports:
        importer = entry.module.name
        unconditional[importer].update(_edges(importer, entry.unconditional, known))
        for target in _edges(importer, entry.import_time, known):
            loaded_by[target].add(importer)
    deferrals = []
    for entry in imports:
        if not entry.deferred:
            continue
        importer = entry.module.name
        forward = _reach(unconditional, importer)
        back = _reach(loaded_by, importer)
        deferrals.extend(
            Deferral(entry.module.path, statement.line, importer, targets, _kind(targets, forward, back))
            for statement, targets in entry.deferred
        )
    return tuple(sorted(deferrals, key=lambda deferral: (deferral.path, deferral.line)))
