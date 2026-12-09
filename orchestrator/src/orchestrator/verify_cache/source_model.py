"""The per-file half of the verify cache's closure rule (PRD A7.5, I17): what a file's source names and hashes.

`model(source)` reads one file's bytes, never its path, so one model serves every path holding the same
blob. A top-level statement is a defining statement (a def, a class, a plain assignment), an import, or a
side statement (anything else). Each statement is hashed in its cut form: every function anywhere inside it
keeps its decorators, signature and docstring and loses its body. The hash is over a canonical serialization
owned here, never `ast.dump`, whose output differs between interpreter versions and carries line numbers.
"""

from __future__ import annotations

import ast
import hashlib
import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import TypeVar

from orchestrator.verify_cache.wire import optional_field, typed_field, wire_fields

RULE_VERSION = 1

_FUNCTION_NODES = (ast.FunctionDef, ast.AsyncFunctionDef)
_SCOPE_NODES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
_COMPREHENSION_NODES = (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)


class StatementKind(StrEnum):
    DEFINITION = 'definition'
    IMPORT = 'import'
    SIDE = 'side'


@dataclass(frozen=True, order=True)
class Reference:
    """A loaded name and the attribute chain read off it: `a.b.c` is Reference('a', ('b', 'c'))."""

    root: str
    rest: tuple[str, ...]


@dataclass(frozen=True)
class ImportBinding:
    """One name an import binds: `module` as written, `imported` the from-imported name (None for `import m`)."""

    name: str
    module: str
    level: int
    imported: str | None
    alias: str | None
    type_checking: bool
    digest: str

    @property
    def bound_module(self) -> str | None:
        """The module a plain `import` binds the name to; None for a from-import."""
        if self.imported is not None:
            return None
        return self.module if self.alias else self.module.split('.')[0]


@dataclass(frozen=True)
class StarImport:
    module: str
    level: int
    type_checking: bool


@dataclass(frozen=True)
class Statement:
    kind: StatementKind
    binds: tuple[str, ...]
    digest: str
    references: tuple[Reference, ...]
    imports: tuple[ImportBinding, ...]
    stars: tuple[StarImport, ...]


Binder = Statement | ImportBinding


class ScopeKind(StrEnum):
    MODULE = 'module'
    CLASS = 'class'
    FUNCTION = 'function'


@dataclass(frozen=True)
class Scope:
    kind: ScopeKind
    qualname: str


MODULE_QUALNAME = '<module>'
MODULE_GETATTR_QUALNAME = '__getattr__'


class FallbackReason(StrEnum):
    """Why a place forces the widest key (PRD A7.5): a lookup no static reading can follow."""

    COMPUTED_GETATTR = 'computed_getattr'
    COMPUTED_HASATTR = 'computed_hasattr'
    COMPUTED_SETATTR = 'computed_setattr'
    COMPUTED_DELATTR = 'computed_delattr'
    DUNDER_DICT = 'dunder_dict'
    VARS = 'vars'
    GLOBALS = 'globals'
    LOCALS = 'locals'
    EVAL = 'eval'
    EXEC = 'exec'
    COMPUTED_IMPORT = 'computed_import'
    MODULE_GETATTR = 'module_getattr'


@dataclass(frozen=True, order=True)
class Place:
    path: str
    qualname: str
    reason: FallbackReason


_NAMED_LOOKUPS = MappingProxyType({
    'getattr': FallbackReason.COMPUTED_GETATTR,
    'hasattr': FallbackReason.COMPUTED_HASATTR,
    'setattr': FallbackReason.COMPUTED_SETATTR,
    'delattr': FallbackReason.COMPUTED_DELATTR,
})
_NAMESPACE_CALLS = MappingProxyType({
    'vars': FallbackReason.VARS,
    'globals': FallbackReason.GLOBALS,
    'locals': FallbackReason.LOCALS,
    'eval': FallbackReason.EVAL,
    'exec': FallbackReason.EXEC,
})
_IMPORT_CALLS = frozenset({'import_module', '__import__'})

_ANONYMOUS_COMPONENTS = frozenset({'<locals>', '<lambda>', '<genexpr>', '<listcomp>', '<setcomp>', '<dictcomp>'})


@dataclass(frozen=True)
class Function:
    """Every definition sharing one qualname: its whole-body digest, free names, and function-local imports."""

    qualname: str
    top_level: str
    body_digest: str
    references: tuple[Reference, ...]
    local_imports: tuple[tuple[ImportBinding, tuple[str, ...]], ...]


@dataclass(frozen=True)
class SourceModel:
    syntax_error: str | None
    statements: tuple[Statement, ...]
    uses: Mapping[str, frozenset[tuple[str, ...]]]
    functions: Mapping[str, Function]
    classes: tuple[str, ...]
    places: tuple[tuple[str, FallbackReason], ...]
    _binders: Mapping[str, tuple[Binder, ...]] = field(init=False, compare=False, repr=False)
    _scopes: Mapping[str, ScopeKind] = field(init=False, compare=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'uses', MappingProxyType(dict(self.uses)))
        object.__setattr__(self, 'functions', MappingProxyType(dict(self.functions)))
        scopes = {MODULE_QUALNAME: ScopeKind.MODULE}
        scopes.update(dict.fromkeys(self.classes, ScopeKind.CLASS))
        scopes.update(dict.fromkeys(self.functions, ScopeKind.FUNCTION))
        object.__setattr__(self, '_scopes', MappingProxyType(scopes))
        index: dict[str, list[Binder]] = {}
        for statement in self.statements:
            if statement.kind is StatementKind.IMPORT:
                for binding in statement.imports:
                    index.setdefault(binding.name, []).append(binding)
            else:
                for name in statement.binds:
                    index.setdefault(name, []).append(statement)
        object.__setattr__(self, '_binders', MappingProxyType({name: tuple(found) for name, found in index.items()}))

    def binders(self, name: str) -> tuple[Binder, ...]:
        """In source order: the defining and side statements binding top-level *name*, and its import bindings."""
        return self._binders.get(name, ())

    def scope_of(self, code_qualname: str) -> Scope | None:
        """The named scope a code object's `co_qualname` runs in; lambdas and comprehensions fold into it."""
        parts = code_qualname.split('.')
        while parts and _is_anonymous(parts[-1]):
            parts.pop()
        qualname = '.'.join(parts) or MODULE_QUALNAME
        kind = self._scopes.get(qualname)
        return None if kind is None else Scope(kind, qualname)


def _is_anonymous(component: str) -> bool:
    return component in _ANONYMOUS_COMPONENTS or component.startswith('<generic parameters of ')


def model(source: bytes) -> SourceModel:
    """The model of one file's *source*; bytes that do not parse, or nest too deeply to model, give an empty model naming why."""
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError, RecursionError, MemoryError) as exc:
        return _unmodelled(f'{type(exc).__name__}: {exc}')
    try:
        return _modelled(tree)
    except (RecursionError, MemoryError) as exc:
        return _unmodelled(f'modelling failed: {type(exc).__name__}: {exc}')


def _unmodelled(reason: str) -> SourceModel:
    return SourceModel(syntax_error=reason, statements=(), uses={}, functions={}, classes=(), places=())


def _modelled(tree: ast.Module) -> SourceModel:
    statements = tuple(_statement(node) for node in tree.body)
    imported = {binding.name for statement in statements for binding in statement.imports}
    uses: dict[str, set[tuple[str, ...]]] = {name: set() for name in imported}
    for reference in references_in(tree, cut=False):
        if reference.root in uses:
            uses[reference.root].add(reference.rest)
    scopes = _scope_walk(tree)
    definitions: dict[str, list[ast.FunctionDef | ast.AsyncFunctionDef]] = {}
    for scope in scopes:
        if isinstance(scope.node, _FUNCTION_NODES):
            definitions.setdefault(scope.qualname, []).append(scope.node)
    return SourceModel(
        syntax_error=None,
        statements=statements,
        uses={name: frozenset(rests) for name, rests in sorted(uses.items())},
        functions={qualname: _function(qualname, nodes) for qualname, nodes in sorted(definitions.items())},
        classes=tuple(scope.qualname for scope in scopes if isinstance(scope.node, ast.ClassDef)),
        places=_places(scopes),
    )


def fallback_places(model: SourceModel, path: str) -> tuple[Place, ...]:
    """Every fall-back place of the file at *path*, sorted and distinct."""
    return tuple(sorted({Place(path, qualname, reason) for qualname, reason in model.places}))


def _places(scopes: list[_ScopeNodes]) -> tuple[tuple[str, FallbackReason], ...]:
    found = {(scope.qualname, reason) for scope in scopes for node in scope.own if (reason := _site_reason(node))}
    if any(scope.kind is ScopeKind.FUNCTION and scope.qualname == MODULE_GETATTR_QUALNAME for scope in scopes):
        found.add((MODULE_GETATTR_QUALNAME, FallbackReason.MODULE_GETATTR))
    return tuple(sorted(found))


def _site_reason(node: ast.AST) -> FallbackReason | None:
    if isinstance(node, ast.Attribute):
        return FallbackReason.DUNDER_DICT if node.attr == '__dict__' else None
    if not isinstance(node, ast.Call):
        return None
    func = node.func
    if isinstance(func, ast.Name) and (lookup := _NAMED_LOOKUPS.get(func.id)) is not None:
        return None if _literal_argument(node, 1) else lookup
    if isinstance(func, ast.Name) and (namespace := _NAMESPACE_CALLS.get(func.id)) is not None:
        return namespace
    called = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else None
    if called in _IMPORT_CALLS:
        return None if _literal_argument(node, 0) else FallbackReason.COMPUTED_IMPORT
    return None


def _literal_argument(call: ast.Call, position: int) -> bool:
    """Whether *call*'s positional argument at *position* is a string literal, with no starred argument before it."""
    args = call.args
    if len(args) <= position or any(isinstance(arg, ast.Starred) for arg in args[: position + 1]):
        return False
    argument = args[position]
    return isinstance(argument, ast.Constant) and isinstance(argument.value, str)


def _statement(node: ast.stmt) -> Statement:
    found = list(_imports_in(node, type_checking=False))
    return Statement(
        kind=_kind(node),
        binds=_bound_names(node),
        digest=digest_of(node, cut=True),
        references=tuple(sorted(set(references_in(node, cut=True)))),
        imports=tuple(item for item in found if isinstance(item, ImportBinding)),
        stars=tuple(item for item in found if isinstance(item, StarImport)),
    )


def references_in(node: ast.AST, *, cut: bool) -> Iterator[Reference]:
    """Every maximal attribute chain rooted at a loaded name under *node*; with *cut*, no function body is entered."""
    stack: list[ast.AST] = [node]
    while stack:
        current = stack.pop()
        if isinstance(current, ast.Attribute):
            reference, base = _chain(current)
            if reference is None:
                stack.append(base)
            else:
                yield reference
        elif isinstance(current, ast.Name):
            if isinstance(current.ctx, ast.Load):
                yield Reference(current.id, ())
        elif cut and isinstance(current, _FUNCTION_NODES):
            stack.extend(_signature_parts(current))
        else:
            stack.extend(ast.iter_child_nodes(current))


def _signature_parts(node: ast.FunctionDef | ast.AsyncFunctionDef) -> list[ast.AST]:
    return [*node.decorator_list, node.args, *([node.returns] if node.returns else []), *_type_params(node)]


def _type_params(node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) -> list[ast.AST]:
    return list(node.type_params) if sys.version_info >= (3, 12) else []


def _is_type_alias(node: ast.AST) -> bool:
    return sys.version_info >= (3, 12) and isinstance(node, ast.TypeAlias)


def _imports_in(node: ast.AST, *, type_checking: bool) -> Iterator[ImportBinding | StarImport]:
    """Import bindings in *node*'s own scope; those in the body of an `if TYPE_CHECKING:` are flagged."""
    if isinstance(node, ast.Import | ast.ImportFrom):
        yield from _import_items(node, type_checking)
    elif isinstance(node, ast.If) and _is_type_checking_test(node.test):
        for child in node.body:
            yield from _imports_in(child, type_checking=True)
        for child in node.orelse:
            yield from _imports_in(child, type_checking=type_checking)
    elif not isinstance(node, (*_SCOPE_NODES, ast.Lambda, ast.expr)):
        for child in ast.iter_child_nodes(node):
            yield from _imports_in(child, type_checking=type_checking)


def _is_type_checking_test(test: ast.expr) -> bool:
    return (isinstance(test, ast.Name) and test.id == 'TYPE_CHECKING') or (
        isinstance(test, ast.Attribute) and test.attr == 'TYPE_CHECKING'
    )


def _import_items(node: ast.Import | ast.ImportFrom, type_checking: bool) -> Iterator[ImportBinding | StarImport]:
    plain = isinstance(node, ast.Import)
    level = 0 if plain else node.level
    for alias in node.names:
        module = alias.name if plain else (node.module or '')
        if alias.name == '*':
            yield StarImport(module=module, level=level, type_checking=type_checking)
            continue
        imported = None if plain else alias.name
        yield ImportBinding(
            name=_import_bound_name(alias, plain),
            module=module,
            level=level,
            imported=imported,
            alias=alias.asname,
            type_checking=type_checking,
            digest=digest_of_values(module, level, imported, alias.asname),
        )


def _kind(node: ast.stmt) -> StatementKind:
    if isinstance(node, ast.Import | ast.ImportFrom):
        return StatementKind.IMPORT
    if isinstance(node, _SCOPE_NODES) or _is_type_alias(node):
        return StatementKind.DEFINITION
    if isinstance(node, ast.Assign) and all(_names_only(target) for target in node.targets):
        return StatementKind.DEFINITION
    if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
        return StatementKind.DEFINITION
    return StatementKind.SIDE


def _names_only(target: ast.expr) -> bool:
    if isinstance(target, ast.Name):
        return True
    if isinstance(target, ast.Starred):
        return _names_only(target.value)
    if isinstance(target, ast.Tuple | ast.List):
        return all(_names_only(element) for element in target.elts)
    return False


def _bound_names(node: ast.stmt) -> tuple[str, ...]:
    """Names *node* binds in the scope it runs in, in first-binding order; nested scopes' bodies excluded."""
    return tuple(dict.fromkeys(_bindings(node)))


def _bindings(node: ast.AST) -> Iterator[str]:
    stack: list[ast.AST] = [node]
    while stack:
        current = stack.pop()
        yield from _names_bound_by(current)
        stack.extend(reversed(list(_same_scope_children(current))))


def _names_bound_by(node: ast.AST) -> Iterator[str]:
    if isinstance(node, _SCOPE_NODES):
        yield node.name
    elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
        yield node.id
    elif isinstance(node, ast.Import | ast.ImportFrom):
        yield from (_import_bound_name(alias, isinstance(node, ast.Import)) for alias in node.names if alias.name != '*')
    elif isinstance(node, ast.ExceptHandler | ast.MatchAs | ast.MatchStar) and node.name:
        yield node.name
    elif isinstance(node, ast.MatchMapping) and node.rest:
        yield node.rest
    elif sys.version_info >= (3, 12) and isinstance(node, ast.TypeAlias) and isinstance(node.name, ast.Name):
        yield node.name.id


def _import_bound_name(alias: ast.alias, plain: bool) -> str:
    if alias.asname:
        return alias.asname
    return alias.name.split('.')[0] if plain else alias.name


def _same_scope_children(node: ast.AST) -> Iterator[ast.AST]:
    """Children of *node* whose bindings land in *node*'s scope: not nested bodies, lambdas or comprehension targets."""
    if isinstance(node, (*_SCOPE_NODES, ast.Lambda)):
        return
    if _is_type_alias(node):
        return
    if isinstance(node, _COMPREHENSION_NODES):
        yield from (child for child in ast.walk(node) if isinstance(child, ast.NamedExpr))
        return
    if isinstance(node, ast.NamedExpr):
        yield node.target
        yield node.value
        return
    yield from ast.iter_child_nodes(node)


def digest_of(node: ast.AST, *, cut: bool) -> str:
    """Hex sha256 of *node*'s canonical serialization; with *cut*, every function body is reduced to its docstring."""
    return hashlib.sha256(serialized(node, cut=cut).encode()).hexdigest()


def serialized(node: ast.AST, *, cut: bool) -> str:
    """Node type and each `_fields` value in order, None and empty lists skipped, values tagged by type."""
    parts: list[str] = []
    _serialize(node, cut, parts)
    return ''.join(parts)


def digest_of_values(*values: object) -> str:
    """Hex sha256 of plain values serialized the same way node fields are."""
    parts: list[str] = []
    _serialize(list(values), False, parts)
    return hashlib.sha256(''.join(parts).encode()).hexdigest()


def _serialize(value: object, cut: bool, out: list[str]) -> None:
    if isinstance(value, ast.AST):
        out.append(type(value).__name__)
        out.append('(')
        for name in value._fields:
            field_value = getattr(value, name, None)
            if cut and name == 'body' and isinstance(value, _FUNCTION_NODES):
                field_value = _docstring_only(value.body)
            if field_value is None or field_value == []:
                continue
            out.append(name)
            out.append('=')
            _serialize(field_value, cut, out)
            out.append(';')
        out.append(')')
    elif isinstance(value, list | tuple):
        out.append('[')
        for element in value:
            _serialize(element, cut, out)
            out.append(',')
        out.append(']')
    else:
        out.append(f'{type(value).__name__}:{value!r}')


def _docstring_only(body: list[ast.stmt]) -> list[ast.stmt]:
    first = body[0] if body else None
    if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
        return [first]
    return []


@dataclass(frozen=True)
class _ScopeNodes:
    """One scope's defining node and the nodes that run in it (lambdas and comprehensions folded in)."""

    kind: ScopeKind
    qualname: str
    node: ast.Module | ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef
    own: tuple[ast.AST, ...]


def _scope_walk(tree: ast.Module) -> list[_ScopeNodes]:
    """Every scope in source order, named by CPython's qualname rules (`.<locals>.` after a function)."""
    found: list[_ScopeNodes] = []
    pending: list[tuple[ScopeKind, str, ast.Module | ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef]] = [
        (ScopeKind.MODULE, MODULE_QUALNAME, tree)
    ]
    while pending:
        kind, qualname, node = pending.pop()
        own, nested = _own_nodes(node.body)
        found.append(_ScopeNodes(kind, qualname, node, own))
        for child in nested:
            child_kind = ScopeKind.CLASS if isinstance(child, ast.ClassDef) else ScopeKind.FUNCTION
            pending.append((child_kind, _child_qualname(kind, qualname, child.name), child))
    return sorted(found, key=_position)


def _position(scope: _ScopeNodes) -> tuple[int, int]:
    node = scope.node
    return (0, 0) if isinstance(node, ast.Module) else (node.lineno, node.col_offset)


def _child_qualname(kind: ScopeKind, qualname: str, name: str) -> str:
    if kind is ScopeKind.MODULE:
        return name
    return f'{qualname}.<locals>.{name}' if kind is ScopeKind.FUNCTION else f'{qualname}.{name}'


def _own_nodes(
    body: list[ast.stmt],
) -> tuple[tuple[ast.AST, ...], list[ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef]]:
    own: list[ast.AST] = []
    nested: list[ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef] = []
    stack: list[ast.AST] = list(reversed(body))
    while stack:
        node = stack.pop()
        own.append(node)
        if isinstance(node, _SCOPE_NODES):
            nested.append(node)
        stack.extend(reversed(_enclosing_scope_parts(node)))
    return tuple(own), nested


def _enclosing_scope_parts(node: ast.AST) -> list[ast.AST]:
    """The children of *node* evaluated in *node*'s own scope: a nested def or class contributes its header only."""
    if isinstance(node, _FUNCTION_NODES):
        return _signature_parts(node)
    if isinstance(node, ast.ClassDef):
        return [*node.decorator_list, *node.bases, *node.keywords, *_type_params(node)]
    return list(ast.iter_child_nodes(node))


def _function(qualname: str, nodes: list[ast.FunctionDef | ast.AsyncFunctionDef]) -> Function:
    references: set[Reference] = set()
    local_imports: dict[tuple[ImportBinding, tuple[str, ...]], None] = {}
    for node in nodes:
        references |= _free_references(node)
        uses = [use for statement in node.body for use in references_in(statement, cut=False)]
        for statement in node.body:
            for item in _imports_in(statement, type_checking=False):
                if isinstance(item, ImportBinding):
                    rests = sorted({use.rest for use in uses if use.root == item.name}) or [()]
                    local_imports.update(dict.fromkeys((item, rest) for rest in rests))
    return Function(
        qualname=qualname,
        top_level=qualname.split('.')[0],
        body_digest=hashlib.sha256(''.join(serialized(node, cut=False) for node in nodes).encode()).hexdigest(),
        references=tuple(sorted(references)),
        local_imports=tuple(local_imports),
    )


@dataclass
class _Names:
    """What one scope's own nodes load, bind, declare global or nonlocal, and bind by walrus."""

    loads: set[Reference] = field(default_factory=set)
    bound: set[str] = field(default_factory=set)
    declared: set[str] = field(default_factory=set)
    walrus: set[str] = field(default_factory=set)


def _free_references(node: ast.FunctionDef | ast.AsyncFunctionDef) -> set[Reference]:
    """Chains of names *node*'s body loads and does not bind; a `global`/`nonlocal` name is free even when assigned."""
    names = _scan(node.body)
    local = (names.bound | _parameter_names(node.args)) - names.declared
    free = {reference for reference in names.loads if reference.root not in local}
    return free | {Reference(name, ()) for name in names.declared}


def _parameter_names(args: ast.arguments) -> set[str]:
    every = [*args.posonlyargs, *args.args, *args.kwonlyargs, *(a for a in (args.vararg, args.kwarg) if a)]
    return {arg.arg for arg in every}


def _scan(roots: list[ast.stmt] | list[ast.AST]) -> _Names:
    names = _Names()
    stack: list[ast.AST] = list(roots)
    while stack:
        node = stack.pop()
        if isinstance(node, ast.Lambda):
            inner = _scan([node.body])
            hidden = inner.bound | _parameter_names(node.args)
            names.loads |= {reference for reference in inner.loads if reference.root not in hidden}
            stack.extend([*node.args.defaults, *(d for d in node.args.kw_defaults if d)])
        elif isinstance(node, _COMPREHENSION_NODES):
            inner = _scan(list(ast.iter_child_nodes(node)))
            hidden = inner.bound - inner.walrus
            names.loads |= {reference for reference in inner.loads if reference.root not in hidden}
            names.bound |= inner.walrus
            names.walrus |= inner.walrus
        elif isinstance(node, ast.NamedExpr):
            if isinstance(node.target, ast.Name):
                names.bound.add(node.target.id)
                names.walrus.add(node.target.id)
            stack.append(node.value)
        elif isinstance(node, ast.Global | ast.Nonlocal):
            names.declared.update(node.names)
        elif isinstance(node, ast.Name):
            if isinstance(node.ctx, ast.Load):
                names.loads.add(Reference(node.id, ()))
            else:
                names.bound.add(node.id)
        elif isinstance(node, ast.Attribute):
            reference, base = _chain(node)
            if reference is None:
                stack.append(base)
            else:
                names.loads.add(reference)
        else:
            names.bound.update(_names_bound_by(node))
            stack.extend(_enclosing_scope_parts(node))
    return names


def _chain(node: ast.Attribute) -> tuple[Reference | None, ast.expr]:
    """The maximal chain `node` reads off a name, or None and the non-name expression the chain starts from."""
    rest: list[str] = []
    base: ast.expr = node
    while isinstance(base, ast.Attribute):
        rest.append(base.attr)
        base = base.value
    if isinstance(base, ast.Name):
        return Reference(base.id, tuple(reversed(rest))), base
    return None, base


_WireObject = dict[str, object]

_MODEL_FIELDS = frozenset({'syntax_error', 'statements', 'uses', 'functions', 'classes', 'places'})
_STATEMENT_FIELDS = frozenset({'kind', 'binds', 'digest', 'references', 'imports', 'stars'})
_REFERENCE_FIELDS = frozenset({'root', 'rest'})
_BINDING_FIELDS = frozenset({'name', 'module', 'level', 'imported', 'alias', 'type_checking', 'digest'})
_STAR_FIELDS = frozenset({'module', 'level', 'type_checking'})
_FUNCTION_FIELDS = frozenset({'qualname', 'top_level', 'body_digest', 'references', 'local_imports'})
_LOCAL_IMPORT_FIELDS = frozenset({'binding', 'rest'})
_PLACE_FIELDS = frozenset({'qualname', 'reason'})


def to_wire(model: SourceModel) -> _WireObject:
    """The model as plain JSON values: what the part store persists and what the rule-version pin hashes."""
    return {
        'syntax_error': model.syntax_error,
        'statements': [_statement_wire(statement) for statement in model.statements],
        'uses': {name: [list(rest) for rest in sorted(rests)] for name, rests in sorted(model.uses.items())},
        'functions': [_function_wire(function) for _, function in sorted(model.functions.items())],
        'classes': list(model.classes),
        'places': [{'qualname': qualname, 'reason': reason.value} for qualname, reason in model.places],
    }


def from_wire(raw: object) -> SourceModel:
    """The model *raw* encodes; TypeError naming the field for a missing, extra or mistyped one."""
    where = 'source_model'
    fields = wire_fields(raw, _MODEL_FIELDS, where)
    uses = typed_field(fields, 'uses', dict, where)
    return SourceModel(
        syntax_error=optional_field(fields, 'syntax_error', str, where),
        statements=tuple(
            _statement_from(item, f'{where}.statements[{i}]') for i, item in enumerate(_list(fields, 'statements', where))
        ),
        uses={
            _text(name, f'{where}.uses'): frozenset(
                _strings(rest, f'{where}.uses.{name}') for rest in _items(rests, f'{where}.uses.{name}')
            )
            for name, rests in uses.items()
        },
        functions={
            function.qualname: function
            for function in (
                _function_from(item, f'{where}.functions[{i}]') for i, item in enumerate(_list(fields, 'functions', where))
            )
        },
        classes=_strings(fields['classes'], f'{where}.classes'),
        places=tuple(_place_from(item, f'{where}.places[{i}]') for i, item in enumerate(_list(fields, 'places', where))),
    )


def _statement_wire(statement: Statement) -> _WireObject:
    return {
        'kind': statement.kind.value,
        'binds': list(statement.binds),
        'digest': statement.digest,
        'references': [_reference_wire(reference) for reference in statement.references],
        'imports': [_binding_wire(binding) for binding in statement.imports],
        'stars': [{'module': s.module, 'level': s.level, 'type_checking': s.type_checking} for s in statement.stars],
    }


def _reference_wire(reference: Reference) -> _WireObject:
    return {'root': reference.root, 'rest': list(reference.rest)}


def _binding_wire(binding: ImportBinding) -> _WireObject:
    return {
        'name': binding.name,
        'module': binding.module,
        'level': binding.level,
        'imported': binding.imported,
        'alias': binding.alias,
        'type_checking': binding.type_checking,
        'digest': binding.digest,
    }


def _function_wire(function: Function) -> _WireObject:
    return {
        'qualname': function.qualname,
        'top_level': function.top_level,
        'body_digest': function.body_digest,
        'references': [_reference_wire(reference) for reference in function.references],
        'local_imports': [{'binding': _binding_wire(b), 'rest': list(rest)} for b, rest in function.local_imports],
    }


def _statement_from(raw: object, where: str) -> Statement:
    fields = wire_fields(raw, _STATEMENT_FIELDS, where)
    return Statement(
        kind=_enum(StatementKind, fields, 'kind', where),
        binds=_strings(fields['binds'], f'{where}.binds'),
        digest=typed_field(fields, 'digest', str, where),
        references=_references(fields, where),
        imports=tuple(_binding_from(item, f'{where}.imports[{i}]') for i, item in enumerate(_list(fields, 'imports', where))),
        stars=tuple(_star_from(item, f'{where}.stars[{i}]') for i, item in enumerate(_list(fields, 'stars', where))),
    )


def _references(fields: Mapping[str, object], where: str) -> tuple[Reference, ...]:
    found = []
    for i, item in enumerate(_list(fields, 'references', where)):
        at = f'{where}.references[{i}]'
        reference = wire_fields(item, _REFERENCE_FIELDS, at)
        found.append(Reference(typed_field(reference, 'root', str, at), _strings(reference['rest'], f'{at}.rest')))
    return tuple(found)


def _binding_from(raw: object, where: str) -> ImportBinding:
    fields = wire_fields(raw, _BINDING_FIELDS, where)
    return ImportBinding(
        name=typed_field(fields, 'name', str, where),
        module=typed_field(fields, 'module', str, where),
        level=typed_field(fields, 'level', int, where),
        imported=optional_field(fields, 'imported', str, where),
        alias=optional_field(fields, 'alias', str, where),
        type_checking=typed_field(fields, 'type_checking', bool, where),
        digest=typed_field(fields, 'digest', str, where),
    )


def _star_from(raw: object, where: str) -> StarImport:
    fields = wire_fields(raw, _STAR_FIELDS, where)
    return StarImport(
        module=typed_field(fields, 'module', str, where),
        level=typed_field(fields, 'level', int, where),
        type_checking=typed_field(fields, 'type_checking', bool, where),
    )


def _function_from(raw: object, where: str) -> Function:
    fields = wire_fields(raw, _FUNCTION_FIELDS, where)
    local_imports = []
    for i, item in enumerate(_list(fields, 'local_imports', where)):
        at = f'{where}.local_imports[{i}]'
        pair = wire_fields(item, _LOCAL_IMPORT_FIELDS, at)
        local_imports.append((_binding_from(pair['binding'], f'{at}.binding'), _strings(pair['rest'], f'{at}.rest')))
    return Function(
        qualname=typed_field(fields, 'qualname', str, where),
        top_level=typed_field(fields, 'top_level', str, where),
        body_digest=typed_field(fields, 'body_digest', str, where),
        references=_references(fields, where),
        local_imports=tuple(local_imports),
    )


def _place_from(raw: object, where: str) -> tuple[str, FallbackReason]:
    fields = wire_fields(raw, _PLACE_FIELDS, where)
    return typed_field(fields, 'qualname', str, where), _enum(FallbackReason, fields, 'reason', where)


_E = TypeVar('_E', StatementKind, FallbackReason)


def _enum(kind: type[_E], fields: Mapping[str, object], name: str, where: str) -> _E:
    value = typed_field(fields, name, str, where)
    try:
        return kind(value)
    except ValueError:
        raise TypeError(f'{where}.{name} must be a {kind.__name__}, got {value!r}') from None


def _list(fields: Mapping[str, object], name: str, where: str) -> list[object]:
    return typed_field(fields, name, list, where)


def _items(value: object, where: str) -> list[object]:
    if not isinstance(value, list):
        raise TypeError(f'{where} must be list, got {type(value).__name__}')
    return value


def _text(value: object, where: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f'{where} must hold str, got {type(value).__name__} {value!r}')
    return value


def _strings(value: object, where: str) -> tuple[str, ...]:
    return tuple(_text(item, where) for item in _items(value, where))
