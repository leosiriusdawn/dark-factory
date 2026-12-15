"""Which OrchestratorConfig names the static call graph from given entry points reads.

``census_of`` walks every function reachable from its entry points through calls
it can resolve statically, and lists every ``OrchestratorConfig`` field, public
property and public method each one names.  It over-approximates on purpose: a
``ModuleConfig`` attribute with the same name counts too.

WHAT THE CENSUS CANNOT SEE.  It reads names, so it misses a read whose name is
computed: a non-literal ``getattr``, ``vars``, ``model_dump`` or ``__dict__``.
On a parameter annotated ``OrchestratorConfig`` each of those shapes is reported
in ``ConfigReadCensus.dynamic_access``.  On any other binding, such as an alias
or a config held by another object, it passes unseen.  The census also follows
only the calls it can resolve statically.  A read behind an injected callable
other than the entry points, or behind a method called on an object other than
``self``, goes uncounted.
"""
from __future__ import annotations

import ast
import functools
from collections import defaultdict, deque
from collections.abc import Callable, Collection, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import FunctionType, MappingProxyType

from orchestrator.config import OrchestratorConfig

_SRC_DIR = Path(__file__).resolve().parent.parent / 'src'
_PACKAGE = 'orchestrator'

CENSUS_NAMES: frozenset[str] = frozenset(OrchestratorConfig.model_fields) | frozenset(
    name
    for name, member in vars(OrchestratorConfig).items()
    if isinstance(member, property | FunctionType) and not name.startswith(('_', 'model_'))
)

_FunctionNode = ast.FunctionDef | ast.AsyncFunctionDef
_FunctionKey = tuple[str, str]
_ImportTarget = tuple[str, str | None]


@dataclass(frozen=True)
class _ModuleIndex:
    defs: Mapping[str, _FunctionNode]
    imports: Mapping[str, frozenset[_ImportTarget]]


@dataclass(frozen=True)
class ConfigReadCensus:
    reads: Mapping[str, tuple[str, ...]]
    dynamic_access: tuple[str, ...]
    visited_modules: frozenset[str]

    def read_outside(self, names: Collection[str]) -> tuple[str, ...]:
        return tuple(sorted(set(self.reads) - set(names)))

    def unread_among(self, names: Collection[str]) -> tuple[str, ...]:
        return tuple(sorted(set(names) - set(self.reads)))

    def read_among(self, names: Collection[str]) -> tuple[str, ...]:
        return tuple(sorted(set(names) & set(self.reads)))


def _module_path(module: str) -> Path | None:
    base = _SRC_DIR.joinpath(*module.split('.'))
    for candidate in (base.with_suffix('.py'), base / '__init__.py'):
        if candidate.is_file():
            return candidate
    return None


def _in_package(module: str) -> bool:
    return module == _PACKAGE or module.startswith(f'{_PACKAGE}.')


def _import_source(node: ast.ImportFrom, package: str) -> str:
    if node.level == 0:
        return node.module or ''
    anchor = package.split('.')[: len(package.split('.')) - (node.level - 1)]
    return '.'.join([*anchor, *([node.module] if node.module else [])])


def _import_targets(tree: ast.Module, package: str) -> Iterator[tuple[str, _ImportTarget]]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.asname and _in_package(alias.name):
                    yield alias.asname, (alias.name, None)
        elif isinstance(node, ast.ImportFrom):
            source = _import_source(node, package)
            if not _in_package(source):
                continue
            for alias in node.names:
                submodule = f'{source}.{alias.name}'
                target = (submodule, None) if _module_path(submodule) else (source, alias.name)
                yield alias.asname or alias.name, target


@functools.cache
def _index(module: str) -> _ModuleIndex:
    path = _module_path(module)
    if path is None:
        return _ModuleIndex(defs=MappingProxyType({}), imports=MappingProxyType({}))
    tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
    defs: dict[str, _FunctionNode] = {}
    for node in tree.body:
        if isinstance(node, _FunctionNode):
            defs[node.name] = node
        elif isinstance(node, ast.ClassDef):
            for member in node.body:
                if isinstance(member, _FunctionNode):
                    defs[f'{node.name}.{member.name}'] = member
    package = module if path.name == '__init__.py' else module.rpartition('.')[0]
    imports: defaultdict[str, set[_ImportTarget]] = defaultdict(set)
    for local_name, target in _import_targets(tree, package):
        imports[local_name].add(target)
    return _ModuleIndex(
        defs=MappingProxyType(defs),
        imports=MappingProxyType({name: frozenset(t) for name, t in imports.items()}),
    )


def _resolve(module: str, attr: str, seen: frozenset[_FunctionKey] = frozenset()) -> Iterator[_FunctionKey]:
    index = _index(module)
    if attr in index.defs:
        yield module, attr
        return
    for target_module, target_attr in index.imports.get(attr, ()):
        if target_attr is not None and (target_module, target_attr) not in seen:
            yield from _resolve(target_module, target_attr, seen | {(module, attr)})


def _callees(module: str, qualname: str, node: _FunctionNode) -> Iterator[_FunctionKey]:
    index = _index(module)
    enclosing_class = qualname.rpartition('.')[0]
    for sub in ast.walk(node):
        if isinstance(sub, ast.Name) and isinstance(sub.ctx, ast.Load):
            if sub.id in index.defs:
                yield module, sub.id
            for target_module, attr in index.imports.get(sub.id, ()):
                if attr is not None:
                    yield from _resolve(target_module, attr)
        elif isinstance(sub, ast.Attribute) and isinstance(sub.value, ast.Name):
            owner = sub.value.id
            method = f'{enclosing_class}.{sub.attr}'
            if owner in ('self', 'cls') and enclosing_class and method in index.defs:
                yield module, method
            for target_module, attr in index.imports.get(owner, ()):
                if attr is None:
                    yield from _resolve(target_module, sub.attr)


def _config_names_read(node: _FunctionNode) -> Iterator[str]:
    for sub in ast.walk(node):
        if isinstance(sub, ast.Attribute) and sub.attr in CENSUS_NAMES:
            yield sub.attr
        elif (
            isinstance(sub, ast.Call)
            and isinstance(sub.func, ast.Name)
            and sub.func.id == 'getattr'
            and len(sub.args) >= 2
            and isinstance(sub.args[1], ast.Constant)
            and sub.args[1].value in CENSUS_NAMES
        ):
            yield sub.args[1].value


_WHOLE_OBJECT_READS = frozenset({'model_dump', 'model_dump_json', '__dict__'})


def _config_parameters(node: _FunctionNode) -> frozenset[str]:
    return frozenset(
        arg.arg
        for fn in ast.walk(node)
        if isinstance(fn, _FunctionNode)
        for arg in (*fn.args.posonlyargs, *fn.args.args, *fn.args.kwonlyargs)
        if arg.annotation is not None and 'OrchestratorConfig' in ast.unparse(arg.annotation)
    )


def dynamic_config_access(node: _FunctionNode) -> Iterator[str]:
    config_names = _config_parameters(node)

    def on_config(expr: ast.expr) -> bool:
        return isinstance(expr, ast.Name) and expr.id in config_names

    for sub in ast.walk(node):
        if isinstance(sub, ast.Call) and isinstance(sub.func, ast.Name) and sub.args and on_config(sub.args[0]):
            computed_getattr = (
                sub.func.id == 'getattr' and len(sub.args) >= 2 and not isinstance(sub.args[1], ast.Constant)
            )
            if computed_getattr or sub.func.id == 'vars':
                yield ast.unparse(sub)
        elif isinstance(sub, ast.Attribute) and sub.attr in _WHOLE_OBJECT_READS and on_config(sub.value):
            yield ast.unparse(sub)


@functools.cache
def census_of(entry_points: tuple[Callable[..., object], ...]) -> ConfigReadCensus:
    entries = [(fn.__module__, fn.__qualname__) for fn in entry_points]
    for module, qualname in entries:
        if qualname not in _index(module).defs:
            raise ValueError(f'entry point {module}::{qualname} not found under {_SRC_DIR}')
    visited: set[_FunctionKey] = set()
    queue = deque(entries)
    sites: defaultdict[str, set[str]] = defaultdict(set)
    dynamic: set[str] = set()
    while queue:
        key = queue.popleft()
        if key in visited:
            continue
        visited.add(key)
        module, qualname = key
        node = _index(module).defs[qualname]
        for name in _config_names_read(node):
            sites[name].add(f'{module}::{qualname}')
        dynamic.update(f'{module}::{qualname}: {expr}' for expr in dynamic_config_access(node))
        queue.extend(callee for callee in _callees(module, qualname, node) if callee not in visited)
    return ConfigReadCensus(
        reads=MappingProxyType({name: tuple(sorted(where)) for name, where in sites.items()}),
        dynamic_access=tuple(sorted(dynamic)),
        visited_modules=frozenset(module for module, _ in visited),
    )
