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
from collections.abc import Iterator
from dataclasses import dataclass
from enum import StrEnum

RULE_VERSION = 1

_FUNCTION_NODES = (ast.FunctionDef, ast.AsyncFunctionDef)
_SCOPE_NODES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
_COMPREHENSION_NODES = (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)


class StatementKind(StrEnum):
    DEFINITION = 'definition'
    IMPORT = 'import'
    SIDE = 'side'


@dataclass(frozen=True)
class Statement:
    kind: StatementKind
    binds: tuple[str, ...]
    digest: str


@dataclass(frozen=True)
class SourceModel:
    syntax_error: str | None
    statements: tuple[Statement, ...]


def model(source: bytes) -> SourceModel:
    """The model of one file's *source*; bytes that do not parse give an empty model naming the error."""
    try:
        tree = ast.parse(source)
        return SourceModel(syntax_error=None, statements=tuple(_statement(node) for node in tree.body))
    except (SyntaxError, ValueError, RecursionError, MemoryError) as exc:
        return SourceModel(syntax_error=f'{type(exc).__name__}: {exc}', statements=())


def _statement(node: ast.stmt) -> Statement:
    return Statement(kind=_kind(node), binds=_bound_names(node), digest=digest_of(node, cut=True))


def _kind(node: ast.stmt) -> StatementKind:
    if isinstance(node, ast.Import | ast.ImportFrom):
        return StatementKind.IMPORT
    if isinstance(node, _SCOPE_NODES | ast.TypeAlias):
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
    elif isinstance(node, ast.ExceptHandler) and node.name:
        yield node.name
    elif isinstance(node, ast.MatchAs | ast.MatchStar) and node.name:
        yield node.name
    elif isinstance(node, ast.MatchMapping) and node.rest:
        yield node.rest
    elif isinstance(node, ast.TypeAlias) and isinstance(node.name, ast.Name):
        yield node.name.id


def _import_bound_name(alias: ast.alias, plain: bool) -> str:
    if alias.asname:
        return alias.asname
    return alias.name.split('.')[0] if plain else alias.name


def _same_scope_children(node: ast.AST) -> Iterator[ast.AST]:
    """Children of *node* whose bindings land in *node*'s scope: not nested bodies, lambdas or comprehension targets."""
    if isinstance(node, _SCOPE_NODES | ast.Lambda):
        return
    if isinstance(node, ast.TypeAlias):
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
