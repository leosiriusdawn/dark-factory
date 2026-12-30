"""No dashboard test reads frontend source text (S22 C6, decision D14).

A Python test that slices a ``.js``/``.jsx`` file's text pins how the script is
spelled, not what it does. A frontend test renders the component instead,
through the jsdom harness ``dashboard/tests/js/dom_harness.mjs::buildDashboardWindow``
in a ``dashboard/tests/js/*.test.mjs`` file, and asserts on the DOM and the
classic scripts' public globals.

The guard measures every ``dashboard/tests`` Python module that names a
source-text helper or reads a ``static/redux`` ``.js``/``.jsx`` file, and
compares that set with ``source_text_exemptions.py``: owned debt, each module
owned by the conversion task that renders it, and a list that only shrinks.
"""

from __future__ import annotations

import ast
import math
import textwrap
from collections.abc import Iterator, Mapping, Sequence
from enum import Enum
from itertools import product
from pathlib import Path
from types import MappingProxyType
from typing import NamedTuple

import pytest
from shared.governed_exceptions import (
    Debt,
    Disposition,
    Policy,
    TaskRef,
    TicketRef,
    governed_exceptions,
)
from shared.ratchet import Enumeration, IncompleteEnumeration, excess, slack
from source_text_exemptions import EXEMPT, owned_by_tasks

SOURCE_TEXT_HELPER_MODULES = frozenset({'_jsx_source_helpers', '_app_jsx_source', '_lock_chip_matrix'})
# index.html script-tag helpers that OQ-3 keeps, so importing them is not an offence.
HTML_STRUCTURE_HELPERS = frozenset(
    {'ScriptTagCollector', 'find_script_position', 'assert_script_loads_before'}
)

_UNKNOWN = '\x00'
_UNKNOWN_SET = frozenset({_UNKNOWN})
_UNKNOWN_EXPR = ast.Constant(_UNKNOWN)
_REDUX_DIR = 'static/redux'
_DERIVED_SET = frozenset({f'{_REDUX_DIR}/{_UNKNOWN}'})
_MAX_RENDERINGS = 32
_MAX_DEPTH = 12
_PATH_BUILDERS = frozenset(
    {
        'Path',
        'PurePath',
        'PurePosixPath',
        'pathlib.Path',
        'pathlib.PurePath',
        'pathlib.PurePosixPath',
        'str',
        'os.fspath',
        'os.path.join',
    }
)
_OPEN_FUNCTIONS = frozenset({'open', 'io.open'})
_ELEMENT_PRESERVING = frozenset({'sorted', 'list', 'tuple', 'set', 'frozenset', 'reversed'})
_FIXTURE_DECORATORS = frozenset({'pytest.fixture', 'fixture', 'pytest_asyncio.fixture'})
_PARAM_CALLS = frozenset({'pytest.param', 'param'})


class Clause(Enum):
    """Which half of the C6 rule a site breaks."""

    HELPER = 'names a source-text helper'
    READ = 'reads a static/redux .js/.jsx file'


class Offence(NamedTuple):
    """One site in a module that reads frontend source text."""

    line: int
    clause: Clause
    detail: str


class ServedFixtures(NamedTuple):
    """What a conftest's fixtures hand their consumers that comes from a frontend script."""

    # Fixtures whose value is a frontend script's text; requesting one names a helper.
    text: frozenset[str]
    # Every fixture whose value renders as a frontend script (a response, a path or text).
    renderings: Mapping[str, frozenset[str]]


NO_SERVED_FIXTURES = ServedFixtures(frozenset(), MappingProxyType({}))
# Each sibling module's module-level names that render under static/redux, by dotted module name.
SiblingExports = Mapping[str, Mapping[str, frozenset[str]]]
NO_SIBLING_EXPORTS: SiblingExports = MappingProxyType({})


class _Bound(Enum):
    """How a name bound to an expression renders."""

    VALUE = 'the expression'
    ELEMENTS = 'each element the expression yields'
    DERIVED = 'a value computed from the expression'


class _Binding(NamedTuple):
    """A name bound to *expr*, read in *env*, rendering as *bound* says."""

    expr: ast.expr
    env: _Scope
    bound: _Bound


class _Scope:
    """The names one module or function body binds, with the enclosing scope as fallback."""

    def __init__(self, parent: _Scope | None) -> None:
        self.parent = parent
        self.bindings: dict[str, list[_Binding]] = {}

    def bind(self, name: str, expr: ast.expr, env: _Scope, *, bound: _Bound = _Bound.VALUE) -> None:
        self.bindings.setdefault(name, []).append(_Binding(expr, env, bound))

    def lookup(self, name: str) -> list[_Binding]:
        scope: _Scope | None = self
        while scope is not None:
            if name in scope.bindings:
                return scope.bindings[name]
            scope = scope.parent
        return []


class _ReadSite(NamedTuple):
    """A call or attribute that reads text, and the expression naming what it reads."""

    line: int
    kind: str
    target: ast.expr
    env: _Scope
    function: str | None


def _dotted(expr: ast.expr) -> str | None:
    """The dotted spelling of a Name/Attribute chain such as ``os.path.join``, else None."""
    match expr:
        case ast.Name(id=name):
            return name
        case ast.Attribute(value=value, attr=attr):
            head = _dotted(value)
            return None if head is None else f'{head}.{attr}'
    return None


def _parameters(arguments: ast.arguments) -> list[ast.arg]:
    named = [*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs]
    return [*named, *(a for a in (arguments.vararg, arguments.kwarg) if a is not None)]


def _str_constant(expr: ast.expr | None) -> str | None:
    return expr.value if isinstance(expr, ast.Constant) and isinstance(expr.value, str) else None


def _fixture_name(decorator: ast.expr, default: str) -> str | None:
    """The fixture name *decorator* registers its def under, or None when it is no fixture."""
    if _dotted(decorator) in _FIXTURE_DECORATORS:
        return default
    if isinstance(decorator, ast.Call) and _dotted(decorator.func) in _FIXTURE_DECORATORS:
        names = [_str_constant(k.value) for k in decorator.keywords if k.arg == 'name']
        return next((name for name in names if name is not None), default)
    return None


def _call_argument(call: ast.Call, index: int, keyword: str) -> ast.expr | None:
    if len(call.args) > index:
        return call.args[index]
    return next((k.value for k in call.keywords if k.arg == keyword), None)


def _parametrize(decorator: ast.expr) -> tuple[list[str], ast.expr] | None:
    """The argnames and argvalues of a parametrize decorator, or None for any other."""
    if not isinstance(decorator, ast.Call):
        return None
    dotted = _dotted(decorator.func)
    if dotted is None or dotted.rsplit('.', 1)[-1] != 'parametrize':
        return None
    names = _argnames(_call_argument(decorator, 0, 'argnames'))
    values = _call_argument(decorator, 1, 'argvalues')
    return None if not names or values is None else (names, values)


def _argnames(expr: ast.expr | None) -> list[str] | None:
    """A parametrize argnames spelling as names: 'a, b', ('a', 'b') or ['a', 'b']."""
    text = _str_constant(expr)
    if text is not None:
        return [name.strip() for name in text.split(',') if name.strip()]
    if isinstance(expr, ast.Tuple | ast.List):
        names = [_str_constant(element) for element in expr.elts]
        return None if None in names else [name for name in names if name is not None]
    return None


def _param_values(expr: ast.expr) -> list[ast.expr] | None:
    """The positional values of a ``pytest.param(...)`` call, or None for anything else."""
    if isinstance(expr, ast.Call) and _dotted(expr.func) in _PARAM_CALLS:
        return None if any(isinstance(a, ast.Starred) for a in expr.args) else list(expr.args)
    return None


def _row_cells(row: ast.expr) -> list[ast.expr] | None:
    """The per-argname values of one parametrize row, or None when it cannot be split."""
    if isinstance(row, ast.Tuple | ast.List):
        return None if any(isinstance(e, ast.Starred) for e in row.elts) else list(row.elts)
    return _param_values(row)


def _unpacked(targets: Sequence[ast.expr], row: ast.expr) -> list[tuple[ast.expr, ast.expr]] | None:
    """Each unpacking target with the cell of the literal *row* it takes, or None.

    A starred target takes the middle cells as a list. None when *row* is no literal
    tuple or list, holds a starred cell, or has a length the targets cannot take.
    """
    if not isinstance(row, ast.Tuple | ast.List) or any(isinstance(e, ast.Starred) for e in row.elts):
        return None
    cells = list(row.elts)
    stars = [(index, t) for index, t in enumerate(targets) if isinstance(t, ast.Starred)]
    if not stars:
        return list(zip(targets, cells, strict=True)) if len(cells) == len(targets) else None
    if len(stars) > 1 or len(cells) < len(targets) - 1:
        return None
    ((star, starred),) = stars
    end = len(cells) - (len(targets) - star - 1)
    middle = ast.List(elts=cells[star:end], ctx=ast.Load())
    return [
        *zip(targets[:star], cells[:star], strict=True),
        (starred.value, middle),
        *zip(targets[star + 1 :], cells[end:], strict=True),
    ]


class _Binder(ast.NodeVisitor):
    """Every name binding per scope, and every text-read site with its scope."""

    def __init__(self, siblings: SiblingExports) -> None:
        self._siblings = siblings
        self._scope = _Scope(None)
        self.module = self._scope
        self._function: str | None = None
        self._fixture: str | None = None
        self._defs: dict[str, list[tuple[_Scope, ast.arguments]]] = {}
        self._calls: list[tuple[ast.Call, str, _Scope]] = []
        self.reads: list[_ReadSite] = []
        self.fixtures: dict[str, list[_Binding]] = {}

    def bind_call_sites(self) -> None:
        """Bind each module-local function's parameters to the arguments its callers pass."""
        for call, name, env in self._calls:
            for scope, arguments in self._defs.get(name, ()):
                positional = [*arguments.posonlyargs, *arguments.args]
                for param, value in zip(positional, call.args, strict=False):
                    if isinstance(value, ast.Starred):
                        break
                    scope.bind(param.arg, value, env)
                by_keyword = {a.arg for a in (*arguments.args, *arguments.kwonlyargs)}
                for keyword in call.keywords:
                    if keyword.arg in by_keyword:
                        scope.bind(keyword.arg, keyword.value, env)

    def seed_fixtures(self, renderings: Mapping[str, frozenset[str]]) -> None:
        """Add each fixture defined outside this module, bound to its renderings."""
        for name, strings in renderings.items():
            for string in sorted(strings):
                binding = _Binding(ast.Constant(string), self._scope, _Bound.VALUE)
                self.fixtures.setdefault(name, []).append(binding)

    def bind_fixture_parameters(self) -> None:
        """Bind each parameter named like a fixture to that fixture's return and yield values."""
        for definitions in self._defs.values():
            for scope, arguments in definitions:
                for param in _parameters(arguments):
                    for binding in self.fixtures.get(param.arg, ()):
                        scope.bind(param.arg, binding.expr, binding.env, bound=binding.bound)

    def _bind_target(self, target: ast.expr, value: ast.expr, *, bound: _Bound) -> None:
        """Bind *target* to *value*, splitting an unpacking target over literal rows by position.

        *value* is a for or comprehension's iterable when *bound* is ELEMENTS, so each of its
        literal elements is one row. A row that cannot be split, or a value that is no literal
        row list, binds each name the target holds DERIVED from it, as an unsplittable
        parametrize row does.
        """
        match target:
            case ast.Name(id=name):
                self._scope.bind(name, value, self._scope, bound=bound)
            case ast.Tuple(elts=elts) | ast.List(elts=elts):
                if bound is _Bound.ELEMENTS and isinstance(value, ast.Tuple | ast.List | ast.Set):
                    for row in value.elts:
                        self._bind_target(target, row, bound=_Bound.VALUE)
                    return
                pairs = _unpacked(elts, value) if bound is _Bound.VALUE else None
                if pairs is None:
                    for element in elts:
                        self._bind_target(element, value, bound=_Bound.DERIVED)
                for part, cell in pairs or ():
                    self._bind_target(part, cell, bound=_Bound.VALUE)
            case ast.Starred(value=inner):
                self._bind_target(inner, value, bound=_Bound.DERIVED)

    def _bind_parametrize(self, decorator: ast.expr, scope: _Scope, env: _Scope) -> None:
        """Bind a parametrize decorator's argnames, in the def's *scope*, to its argvalues."""
        parametrize = _parametrize(decorator)
        if parametrize is None:
            return
        names, values = parametrize
        if len(names) == 1:
            scope.bind(names[0], values, env, bound=_Bound.ELEMENTS)
        elif isinstance(values, ast.Tuple | ast.List):
            for row in values.elts:
                cells = _row_cells(row)
                for index, name in enumerate(names):
                    if cells is None:
                        scope.bind(name, row, env, bound=_Bound.DERIVED)
                    elif index < len(cells):
                        scope.bind(name, cells[index], env)
        else:
            for name in names:
                scope.bind(name, values, env, bound=_Bound.DERIVED)

    def _visit_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        for decorator in node.decorator_list:
            self.visit(decorator)
        self.visit(node.args)
        outer_scope, outer_function, outer_fixture = self._scope, self._function, self._fixture
        scope = _Scope(outer_scope)
        for decorator in node.decorator_list:
            self._bind_parametrize(decorator, scope, outer_scope)
        fixtures = (_fixture_name(d, node.name) for d in node.decorator_list)
        self._fixture = next((name for name in fixtures if name is not None), None)
        for param in _parameters(node.args):
            scope.bind(param.arg, _UNKNOWN_EXPR, scope)
        positional = [*node.args.posonlyargs, *node.args.args]
        for param, default in zip(positional[::-1], node.args.defaults[::-1], strict=False):
            scope.bind(param.arg, default, outer_scope)
        for param, default in zip(node.args.kwonlyargs, node.args.kw_defaults, strict=True):
            if default is not None:
                scope.bind(param.arg, default, outer_scope)
        self._defs.setdefault(node.name, []).append((scope, node.args))
        self._scope, self._function = scope, outer_function or node.name
        for statement in node.body:
            self.visit(statement)
        self._scope, self._function, self._fixture = outer_scope, outer_function, outer_fixture

    visit_FunctionDef = _visit_function
    visit_AsyncFunctionDef = _visit_function

    def visit_Lambda(self, node: ast.Lambda) -> None:
        outer_fixture, self._fixture = self._fixture, None
        self.generic_visit(node)
        self._fixture = outer_fixture

    def visit_Return(self, node: ast.Return) -> None:
        self._fixture_value(node.value)
        self.generic_visit(node)

    def visit_Yield(self, node: ast.Yield) -> None:
        self._fixture_value(node.value)
        self.generic_visit(node)

    def _fixture_value(self, value: ast.expr | None) -> None:
        if self._fixture is not None and value is not None:
            binding = _Binding(value, self._scope, _Bound.VALUE)
            self.fixtures.setdefault(self._fixture, []).append(binding)

    def visit_Assign(self, node: ast.Assign) -> None:
        for target in node.targets:
            self._bind_target(target, node.value, bound=_Bound.VALUE)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        if node.value is not None:
            self._bind_target(node.target, node.value, bound=_Bound.VALUE)
        self.generic_visit(node)

    def visit_NamedExpr(self, node: ast.NamedExpr) -> None:
        self._bind_target(node.target, node.value, bound=_Bound.VALUE)
        self.generic_visit(node)

    def visit_withitem(self, node: ast.withitem) -> None:
        if node.optional_vars is not None:
            self._bind_target(node.optional_vars, node.context_expr, bound=_Bound.VALUE)
        self.generic_visit(node)

    def visit_For(self, node: ast.For | ast.AsyncFor) -> None:
        self._bind_target(node.target, node.iter, bound=_Bound.ELEMENTS)
        self.generic_visit(node)

    visit_AsyncFor = visit_For

    def visit_comprehension(self, node: ast.comprehension) -> None:
        self._bind_target(node.target, node.iter, bound=_Bound.ELEMENTS)
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        """Bind each name imported from a sibling module to what it renders as there."""
        exported = self._siblings.get(node.module or '', {}) if node.level == 0 else {}
        for alias in node.names:
            if alias.name == '*':
                pairs = [(name, name) for name in exported]
            else:
                pairs = [(alias.asname or alias.name, alias.name)]
            for local, name in pairs:
                for string in sorted(exported.get(name, ())):
                    self._scope.bind(local, ast.Constant(string), self._scope)

    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        if isinstance(func, ast.Name):
            self._calls.append((node, func.id, self._scope))
        if isinstance(func, ast.Attribute) and func.attr == 'read_text':
            self._read(node, 'read_text()', func.value)
        elif _dotted(func) in _OPEN_FUNCTIONS and node.args:
            self._read(node, 'open()', node.args[0])
        elif isinstance(func, ast.Attribute) and func.attr == 'open':
            self._read(node, '.open()', func.value)
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if node.attr == 'text' and isinstance(node.ctx, ast.Load):
            self._read(node, '.text', node.value)
        self.generic_visit(node)

    def _read(self, node: ast.expr, kind: str, target: ast.expr) -> None:
        self.reads.append(_ReadSite(node.lineno, kind, target, self._scope, self._function))


def _capped(strings: frozenset[str]) -> frozenset[str]:
    return strings if 0 < len(strings) <= _MAX_RENDERINGS else _UNKNOWN_SET


def _joined(parts: Sequence[frozenset[str]], separator: str) -> frozenset[str]:
    if math.prod(len(part) for part in parts) > _MAX_RENDERINGS:
        return _UNKNOWN_SET
    return _capped(frozenset(separator.join(combo) for combo in product(*parts)))


def _under_redux(strings: frozenset[str]) -> bool:
    """Whether any of *strings* names static/redux or something under it."""
    return any(_REDUX_DIR in string for string in strings)


class _Renderer:
    """The literal path or URL strings an expression can denote; unknown parts are '\\x00'."""

    def __init__(self, fixtures: Mapping[str, Sequence[_Binding]]) -> None:
        self._fixtures = fixtures
        self._memo: dict[tuple[int, int, int, _Bound], frozenset[str]] = {}

    def renderings(self, expr: ast.expr, env: _Scope, depth: int = 0) -> frozenset[str]:
        return self._cached(expr, env, depth, _Bound.VALUE)

    def elements(self, expr: ast.expr, env: _Scope, depth: int = 0) -> frozenset[str]:
        """The renderings of each element *expr* yields when iterated."""
        return self._cached(expr, env, depth, _Bound.ELEMENTS)

    def derived(self, expr: ast.expr, env: _Scope, depth: int = 0) -> frozenset[str]:
        """An unknown file under static/redux when *expr* is computed from one, else unknown."""
        return self._cached(expr, env, depth, _Bound.DERIVED)

    def bound(self, binding: _Binding, depth: int = 0) -> frozenset[str]:
        """What a name bound by *binding* renders as."""
        return self._cached(binding.expr, binding.env, depth, binding.bound)

    def denoted(self, binding: _Binding) -> frozenset[str]:
        """What a name bound by *binding* renders as, and what it yields when iterated."""
        return self.bound(binding) | self._binding_elements(binding, 0)

    def _cached(self, expr: ast.expr, env: _Scope, depth: int, bound: _Bound) -> frozenset[str]:
        if depth > _MAX_DEPTH:
            return _UNKNOWN_SET
        key = (id(expr), id(env), depth, bound)
        if key not in self._memo:
            match bound:
                case _Bound.VALUE:
                    computed = self._render(expr, env, depth + 1)
                case _Bound.ELEMENTS:
                    computed = self._elements(expr, env, depth + 1)
                case _Bound.DERIVED:
                    computed = self._derive(expr, env, depth + 1)
            self._memo[key] = _capped(computed)
        return self._memo[key]

    def _render(self, expr: ast.expr, env: _Scope, depth: int) -> frozenset[str]:
        match expr:
            case ast.Constant(value=str() as value):
                return frozenset({value})
            case ast.JoinedStr(values=values):
                return _joined([self._fstring_part(v, env, depth) for v in values], '')
            case ast.BinOp(left=left, op=ast.Div() | ast.Add() as op, right=right):
                separator = '/' if isinstance(op, ast.Div) else ''
                parts = [self.renderings(left, env, depth), self.renderings(right, env, depth)]
                return _joined(parts, separator)
            case ast.Name(id=name):
                return frozenset().union(*(self.bound(b, depth) for b in env.lookup(name)))
            case ast.Attribute(value=receiver, attr='text' | 'content'):
                return self.renderings(receiver, env, depth)
            case ast.Call():
                return self._render_call(expr, env, depth)
        return _UNKNOWN_SET

    def _fstring_part(self, part: ast.expr, env: _Scope, depth: int) -> frozenset[str]:
        match part:
            case ast.Constant(value=value):
                return frozenset({str(value)})
            case ast.FormattedValue(value=value):
                return self.renderings(value, env, depth)
        return _UNKNOWN_SET

    def _render_call(self, call: ast.Call, env: _Scope, depth: int) -> frozenset[str]:
        func, args = call.func, call.args
        if _dotted(func) in _PATH_BUILDERS and args:
            return _joined([self.renderings(a, env, depth) for a in args], '/')
        if isinstance(func, ast.Attribute):
            if func.attr in ('resolve', 'absolute'):
                return self.renderings(func.value, env, depth)
            if func.attr == 'joinpath':
                parts = [func.value, *args]
                return _joined([self.renderings(p, env, depth) for p in parts], '/')
            if func.attr == 'get' and args:
                return self.renderings(args[0], env, depth)
            if func.attr == 'getfixturevalue' and args:
                requested = self._requested_fixture(args[0], env, depth)
                if requested:
                    return requested
        receiver = [func.value] if isinstance(func, ast.Attribute) else []
        operands = [*receiver, *args, *(keyword.value for keyword in call.keywords)]
        if any(self.derived(operand, env, depth) == _DERIVED_SET for operand in operands):
            return _DERIVED_SET
        return _UNKNOWN_SET

    def _requested_fixture(self, name: ast.expr, env: _Scope, depth: int) -> frozenset[str]:
        """The values of the fixtures a ``request.getfixturevalue(name)`` can fetch."""
        return frozenset().union(
            *(
                self.bound(binding, depth)
                for rendering in self.renderings(name, env, depth)
                for binding in self._fixtures.get(rendering, ())
            )
        )

    def _derive(self, expr: ast.expr, env: _Scope, depth: int) -> frozenset[str]:
        if _under_redux(self.renderings(expr, env, depth) | self.elements(expr, env, depth)):
            return _DERIVED_SET
        match expr:
            case ast.Tuple(elts=parts) | ast.List(elts=parts) | ast.Set(elts=parts):
                inner = [(part, env) for part in parts]
            case ast.Dict(keys=keys, values=values):
                inner = [(part, env) for part in (*keys, *values) if part is not None]
            case ast.Starred(value=value):
                inner = [(value, env)]
            case ast.Name(id=name):
                inner = [(b.expr, b.env) for b in env.lookup(name)]
            case _:
                inner = []
        if any(self.derived(part, scope, depth) == _DERIVED_SET for part, scope in inner):
            return _DERIVED_SET
        return _UNKNOWN_SET

    def _element(self, element: ast.expr, env: _Scope, depth: int) -> frozenset[str]:
        """One literal element's renderings; a ``pytest.param`` stands for its value."""
        values = _param_values(element)
        if values is None:
            return self.renderings(element, env, depth)
        if len(values) == 1:
            return self.renderings(values[0], env, depth)
        return self.derived(element, env, depth)

    def _elements(self, expr: ast.expr, env: _Scope, depth: int) -> frozenset[str]:
        match expr:
            case ast.Tuple(elts=elts) | ast.List(elts=elts) | ast.Set(elts=elts):
                return frozenset().union(*(self._element(e, env, depth) for e in elts))
            case ast.Dict(keys=keys):
                return frozenset().union(
                    *(_UNKNOWN_SET if k is None else self.renderings(k, env, depth) for k in keys)
                )
            case ast.ListComp(elt=elt) | ast.SetComp(elt=elt) | ast.GeneratorExp(elt=elt):
                return self.renderings(elt, env, depth)
            case ast.Call(func=ast.Attribute(value=receiver, attr='glob' | 'rglob'), args=[pattern, *_]):
                parts = [self.renderings(receiver, env, depth), self.renderings(pattern, env, depth)]
                return _joined(parts, '/')
            case ast.Call(func=ast.Attribute(value=receiver, attr='iterdir')):
                return _joined([self.renderings(receiver, env, depth), _UNKNOWN_SET], '/')
            case ast.Call(func=ast.Name(id=name), args=[inner, *_]) if name in _ELEMENT_PRESERVING:
                return self.elements(inner, env, depth)
            case ast.Name(id=name):
                return frozenset().union(*(self._binding_elements(b, depth) for b in env.lookup(name)))
        return self.renderings(expr, env, depth)

    def _binding_elements(self, binding: _Binding, depth: int) -> frozenset[str]:
        if binding.bound is _Bound.DERIVED:
            return self.bound(binding, depth)
        return self.elements(binding.expr, binding.env, depth)


def _is_frontend_script(rendering: str) -> bool:
    """Whether *rendering* names a file under static/redux/ that is .js/.jsx or of unknown name."""
    path = rendering.split('?', 1)[0]
    if f'{_REDUX_DIR}/' not in path:
        return False
    name = path.rsplit('/', 1)[-1]
    return name.endswith(('.js', '.jsx', '*')) or _UNKNOWN in name


def _shown(rendering: str) -> str:
    return rendering.replace(_UNKNOWN, '<?>')


def _bind(tree: ast.Module, fixtures: ServedFixtures, siblings: SiblingExports) -> _Binder:
    """Every binding in *tree*, including the ones made by imports, callers and pytest."""
    binder = _Binder(siblings)
    binder.visit(tree)
    binder.seed_fixtures(fixtures.renderings)
    binder.bind_call_sites()
    binder.bind_fixture_parameters()
    return binder


def _read_offences(binder: _Binder, renderer: _Renderer) -> Iterator[tuple[Offence, str | None]]:
    """Each READ offence, with the outermost function it sits in."""
    for site in binder.reads:
        scripts = sorted(r for r in renderer.renderings(site.target, site.env) if _is_frontend_script(r))
        if scripts:
            detail = f'{site.kind} of {_shown(scripts[0])}'
            yield Offence(site.line, Clause.READ, detail), site.function


def _is_helper_module(dotted: str) -> bool:
    return not SOURCE_TEXT_HELPER_MODULES.isdisjoint(dotted.split('.'))


def _helper_offences(tree: ast.Module, fixtures: frozenset[str]) -> Iterator[Offence]:
    """Each import of a source-text helper and each request for a served-script fixture."""
    for node in ast.walk(tree):
        match node:
            case ast.ImportFrom(module=module, names=aliases, level=level):
                source = '.' * level + (module or '')
                if module is not None and _is_helper_module(module):
                    names = [a.name for a in aliases if a.name not in HTML_STRUCTURE_HELPERS]
                else:
                    names = [a.name for a in aliases if a.name in SOURCE_TEXT_HELPER_MODULES]
                if names:
                    yield Offence(node.lineno, Clause.HELPER, f'imports {", ".join(names)} from {source}')
            case ast.Import(names=aliases):
                for alias in aliases:
                    if _is_helper_module(alias.name):
                        yield Offence(node.lineno, Clause.HELPER, f'imports {alias.name}')
            case ast.arg(arg=name) if name in fixtures:
                yield Offence(node.lineno, Clause.HELPER, f'requests the served-script fixture {name}')
            case ast.Constant(value=str() as value) if value in fixtures:
                yield Offence(node.lineno, Clause.HELPER, f'names the served-script fixture {value}')


def offences(
    source: str, *, fixtures: ServedFixtures, siblings: SiblingExports = NO_SIBLING_EXPORTS
) -> tuple[Offence, ...]:
    """Every site in *source* that names a source-text helper or reads a frontend script.

    *fixtures* are the conftest's served-script fixtures (:func:`served_script_fixtures`),
    and *siblings* the redux paths its sibling modules export (:func:`sibling_exports`).

    Raises:
        SyntaxError: *source* does not parse.
    """
    return _tree_offences(ast.parse(source), fixtures, siblings)


def _tree_offences(tree: ast.Module, fixtures: ServedFixtures, siblings: SiblingExports) -> tuple[Offence, ...]:
    binder = _bind(tree, fixtures, siblings)
    reads = (offence for offence, _ in _read_offences(binder, _Renderer(binder.fixtures)))
    found = [*_helper_offences(tree, fixtures.text), *reads]
    return tuple(sorted(found, key=lambda o: (o.line, o.clause.name, o.detail)))


def served_script_fixtures(
    conftest_source: str, *, siblings: SiblingExports = NO_SIBLING_EXPORTS
) -> ServedFixtures:
    """The fixtures of a conftest that read a frontend script's text or hand over a redux path.

    Raises:
        SyntaxError: *conftest_source* does not parse.
    """
    return _served_fixtures(ast.parse(conftest_source), siblings)


def _served_fixtures(conftest: ast.Module, siblings: SiblingExports) -> ServedFixtures:
    binder = _bind(conftest, NO_SERVED_FIXTURES, siblings)
    renderer = _Renderer(binder.fixtures)
    text = frozenset(f for _, f in _read_offences(binder, renderer) if f is not None)
    return ServedFixtures(text, _redux_fixture_renderings(binder.fixtures, renderer))


def _redux_fixture_renderings(
    fixtures: Mapping[str, Sequence[_Binding]], renderer: _Renderer
) -> Mapping[str, frozenset[str]]:
    """Each fixture whose value renders under static/redux, with all its renderings.

    A consumer's read is judged by :func:`_is_frontend_script`, so a fixture handing over
    the directory, index.html or a stylesheet offends only where a script is read through it.
    """
    found: dict[str, frozenset[str]] = {}
    for name, bindings in fixtures.items():
        strings = frozenset().union(*(renderer.bound(binding) for binding in bindings))
        if _under_redux(strings):
            found[name] = strings
    return MappingProxyType(found)


def _module_exports(tree: ast.Module, siblings: SiblingExports) -> Mapping[str, frozenset[str]]:
    """The module-level names of *tree* that render, or yield, something under static/redux."""
    binder = _bind(tree, NO_SERVED_FIXTURES, siblings)
    renderer = _Renderer(binder.fixtures)
    found: dict[str, frozenset[str]] = {}
    for name, bindings in binder.module.bindings.items():
        strings = frozenset().union(*(renderer.denoted(binding) for binding in bindings))
        if _under_redux(strings):
            found[name] = strings
    return MappingProxyType(found)


def _statements(nodes: Sequence[ast.AST]) -> Iterator[ast.AST]:
    """Each statement of *nodes* and of the blocks nested in them, leaving expressions unvisited."""
    for node in nodes:
        yield node
        for block in ('body', 'orelse', 'finalbody', 'handlers', 'cases'):
            inner: object = getattr(node, block, None)
            if isinstance(inner, list):
                yield from _statements([n for n in inner if isinstance(n, ast.AST)])


def _imported_modules(tree: ast.Module) -> frozenset[str]:
    """The modules *tree* imports names from absolutely, at any depth."""
    return frozenset(
        node.module
        for node in _statements(tree.body)
        if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module is not None
    )


def sibling_exports(modules: Mapping[str, ast.Module]) -> SiblingExports:
    """The redux-rendering module-level names of each of *modules* another one imports from.

    A module's exports are derived after those of each sibling it imports from, so a
    name one sibling builds from another's is followed. An import cycle leaves the
    module reached second without the first's exports.
    """
    imports = {name: sorted(modules.keys() & _imported_modules(tree)) for name, tree in modules.items()}
    exports: dict[str, Mapping[str, frozenset[str]]] = {}

    def derive(module: str, active: frozenset[str]) -> None:
        if module in exports or module in active:
            return
        for dependency in imports[module]:
            derive(dependency, active | {module})
        exports[module] = _module_exports(modules[module], exports)

    for imported in imports.values():
        for module in imported:
            derive(module, frozenset())
    return MappingProxyType(exports)


TESTS_DIR = Path(__file__).resolve().parent
# The guard and its seeded violator, which name helpers and redux paths on purpose.
EXCLUDED = frozenset({'test_no_frontend_source_assertions.py', 'fixtures/source_text_assertion_seeded.py'})
_EXCLUDED_SUBTREE = 'js/'
PARAMS = {
    'rule': 'S22 C6',
    'scope': 'every .py under dashboard/tests except js/, the guard and its seeded fixture',
}
_UNREADABLE = (OSError, UnicodeDecodeError, SyntaxError)


class Measurement(NamedTuple):
    """The offending modules as a ratchet enumeration, why each offends, and what was read."""

    enumeration: Enumeration
    offences: Mapping[str, tuple[Offence, ...]]
    scanned: tuple[str, ...]


def _is_scanned(key: str) -> bool:
    return not key.startswith(_EXCLUDED_SUBTREE) and key not in EXCLUDED


def _module_name(key: str) -> str:
    """The dotted name a tests-dir-relative path is imported under, as ``fixtures.x``."""
    return key.removesuffix('.py').replace('/', '.')


def _module_offences(
    key: str, tree: ast.Module, fixtures: ServedFixtures, siblings: SiblingExports
) -> tuple[Offence, ...]:
    found = _tree_offences(tree, fixtures, siblings)
    if Path(key).stem in SOURCE_TEXT_HELPER_MODULES:
        return (Offence(1, Clause.HELPER, 'is a source-text helper module'), *found)
    return found


def measure(tests_dir: Path) -> Measurement:
    """Every scanned module under *tests_dir* that reads frontend source text, counted once.

    Keys are POSIX paths relative to *tests_dir*. A module that cannot be read or
    parsed is named in ``unreadable`` and makes the enumeration incomplete, so a
    ratchet comparison refuses rather than passing. A redux path a module imports
    from a scanned sibling, conftest included, is followed (:func:`sibling_exports`).
    """
    unreadable: list[str] = []
    trees: dict[str, ast.Module] = {}
    scanned: list[str] = []
    for path in sorted(tests_dir.rglob('*.py')):
        key = path.relative_to(tests_dir).as_posix()
        if not _is_scanned(key):
            continue
        scanned.append(key)
        try:
            trees[key] = ast.parse(path.read_text(encoding='utf-8'))
        except _UNREADABLE:
            unreadable.append(key)
    siblings = sibling_exports({_module_name(key): tree for key, tree in trees.items()})
    conftest = trees.get('conftest.py')
    fixtures = NO_SERVED_FIXTURES if conftest is None else _served_fixtures(conftest, siblings)
    found: dict[str, tuple[Offence, ...]] = {}
    for key, tree in trees.items():
        module_offences = _module_offences(key, tree, fixtures, siblings)
        if module_offences:
            found[key] = module_offences
    skipped = tuple(unreadable)
    enumeration = Enumeration(
        counts={key: 1 for key in found},
        params=PARAMS,
        complete=not skipped,
        unreadable=skipped,
    )
    return Measurement(enumeration, MappingProxyType(found), tuple(scanned))


_HARNESS = 'dashboard/tests/js/dom_harness.mjs'
_LIST_FILE = 'dashboard/tests/source_text_exemptions.py'


def listed(exempt: Mapping[str, TaskRef]) -> Enumeration:
    """The exemption list as an enumeration comparable with :func:`measure`'s."""
    return Enumeration(counts={key: 1 for key in exempt}, params=PARAMS)


def _sites(found: tuple[Offence, ...]) -> str:
    first = f'line {found[0].line}: {found[0].detail}'
    return first if len(found) == 1 else f'{first}; and {len(found) - 1} more sites'


def _new_offender(key: str, found: tuple[Offence, ...]) -> str:
    return (
        f'dashboard/tests/{key} reads frontend source text ({_sites(found)}). Render the component '
        f'through {_HARNESS}::buildDashboardWindow in a dashboard/tests/js/*.test.mjs file and '
        "assert on the DOM and the classic scripts' public globals; source_text_exemptions.py "
        'only shrinks, so never add a module to it.'
    )


def _stale_entry(key: str, owner: TaskRef) -> str:
    return (
        f'dashboard/tests/{key} no longer reads frontend source text, so its entry in '
        f'{_LIST_FILE} is stale: delete it (owned by task {owner.id}, which renders it through '
        f'{_HARNESS}).'
    )


def ratchet_failures(measurement: Measurement, exempt: Mapping[str, TaskRef]) -> list[str]:
    """One line per new offender beyond *exempt*, then one per stale entry of it.

    Raises:
        shared.ratchet.RatchetError: the measurement is incomplete, so it cannot pass.
    """
    baseline = listed(exempt)
    new = excess(measurement.enumeration, baseline)
    stale = slack(measurement.enumeration, baseline)
    return [
        *(_new_offender(key, measurement.offences[key]) for key in sorted(new)),
        *(_stale_entry(key, exempt[key]) for key in sorted(stale)),
    ]


def _with_redux(source: str) -> str:
    """*source*, dedented, after a module-level REDUX naming the static/redux directory."""
    redux = "REDUX = Path(__file__).resolve().parents[1] / 'src' / 'dashboard' / 'static' / 'redux'\n"
    return redux + textwrap.dedent(source)


_FIXTURES = served_script_fixtures(
    textwrap.dedent(
        """
        @pytest.fixture(scope='module')
        def app_jsx_body(_client):
            return _client.get('/static/redux/app.jsx').text
        """
    )
)


def _offences(source: str) -> tuple[Offence, ...]:
    return offences(textwrap.dedent(source), fixtures=_FIXTURES)


@pytest.mark.parametrize(
    'source',
    [
        pytest.param('from _jsx_source_helpers import extract_function_body\n', id='helper-import-from'),
        pytest.param('import _app_jsx_source\n', id='helper-module-import'),
        pytest.param('from _lock_chip_matrix import heatmap_cell_and_chip\n', id='lock-chip-matrix'),
        pytest.param('def test_x(app_jsx_body):\n    ...\n', id='fixture-parameter'),
        pytest.param("request.getfixturevalue('app_jsx_body')\n", id='fixture-by-name'),
    ],
)
def test_naming_a_source_text_helper_offends(source: str) -> None:
    assert Clause.HELPER in {offence.clause for offence in _offences(source)}


@pytest.mark.parametrize(
    'source',
    [
        pytest.param(_with_redux("(REDUX / 'tabs.jsx').read_text()\n"), id='read-text'),
        pytest.param(_with_redux("open(REDUX / 'data.js')\n"), id='open-builtin'),
        pytest.param(
            _with_redux("[p.read_text() for p in sorted(REDUX.glob('*.jsx'))]\n"),
            id='glob-comprehension',
        ),
        pytest.param("client.get('/static/redux/tabs.jsx').text\n", id='served-text'),
        pytest.param(
            """
            def test_x(client):
                resp = client.get('/static/redux/tabs.jsx')
                body = resp.text
            """,
            id='served-text-through-a-name',
        ),
        pytest.param("client.get(f'/static/redux/{name}').text\n", id='served-f-string'),
        pytest.param(
            _with_redux(
                """
                def _src(path):
                    return path.read_text()


                _src(REDUX / 'tabs.jsx')
                """
            ),
            id='read-through-a-parameter',
        ),
        pytest.param(
            """
            def test_x(client):
                for path in scripts_of(client.get('/static/redux/index.html').text):
                    served = client.get(path).text
            """,
            id='served-scripts-listed-by-index-html',
        ),
        pytest.param(
            _with_redux(
                """
                for name, path in [('css', REDUX / 'styles.css'), ('tabs', REDUX / 'tabs.jsx')]:
                    path.read_text()
                """
            ),
            id='for-over-literal-rows',
        ),
        pytest.param(
            _with_redux(
                """
                sheet, *scripts = [REDUX / 'styles.css', REDUX / 'tabs.jsx', REDUX / 'app.jsx']
                for path in scripts:
                    path.read_text()
                """
            ),
            id='starred-unpacking-tail-of-a-literal-row',
        ),
        pytest.param(
            _with_redux(
                """
                ROW = ('tabs', REDUX / 'tabs.jsx')
                for name, path in [('css', REDUX / 'styles.css'), ROW]:
                    path.read_text()
                """
            ),
            id='for-over-an-unsplittable-row',
        ),
    ],
)
def test_reading_a_frontend_script_offends(source: str) -> None:
    assert Clause.READ in {offence.clause for offence in _offences(source)}


@pytest.mark.defect('review:9892:5ab70a0ed2ab')
@pytest.mark.parametrize(
    'source',
    [
        pytest.param(
            _with_redux(
                """
                for i, path in enumerate(sorted(REDUX.glob('*.jsx'))):
                    path.read_text()
                """
            ),
            id='unpacked-from-enumerate-over-a-glob',
        ),
        pytest.param(
            _with_redux(
                """
                FILES = {'tabs': REDUX / 'tabs.jsx'}
                for name, path in FILES.items():
                    path.read_text()
                """
            ),
            id='unpacked-from-dict-items',
        ),
        pytest.param(
            _with_redux(
                """
                FILES = {'tabs': REDUX / 'tabs.jsx'}
                [p.read_text() for _, p in FILES.items()]
                """
            ),
            id='unpacked-in-a-comprehension',
        ),
        pytest.param(
            _with_redux(
                """
                NAMES = ['tabs.jsx']
                for n, p in zip(NAMES, [REDUX / n for n in NAMES]):
                    p.read_text()
                """
            ),
            id='unpacked-from-zip',
        ),
        pytest.param(
            _with_redux(
                """
                name, path = 'tabs', REDUX / 'tabs.jsx'
                path.read_text()
                """
            ),
            id='assignment-unpacking',
        ),
        pytest.param(
            _with_redux(
                """
                first, *rest = sorted(REDUX.glob('*.jsx'))
                for path in rest:
                    path.read_text()
                """
            ),
            id='starred-unpacking',
        ),
    ],
)
def test_a_name_unpacked_from_a_redux_iterable_offends(source: str) -> None:
    assert Clause.READ in {offence.clause for offence in _offences(source)}


_LOCAL_RESPONSE_FIXTURE = textwrap.dedent(
    """
    @pytest.fixture(scope='module')
    def resp(client):
        return client.get('/static/redux/tabs.jsx')
    """
)


@pytest.mark.defect('review:9892:3f8def3c81e8')
@pytest.mark.parametrize(
    ('source', 'script'),
    [
        pytest.param(
            """
            import re

            import pytest


            @pytest.fixture(scope='module')
            def esc_flow_diagram_jsx_response(_client):
                return _client.get('/static/redux/esc_flow_diagram.jsx')


            @pytest.fixture(scope='module')
            def esc_flow_diagram_jsx_body(esc_flow_diagram_jsx_response) -> str:
                return esc_flow_diagram_jsx_response.text


            def test_x(esc_flow_diagram_jsx_body: str) -> None:
                assert re.findall('DF_ESC_FLOW', esc_flow_diagram_jsx_body)
            """,
            'static/redux/esc_flow_diagram.jsx',
            id='esc-flow-diagram-fixture-chain',
        ),
        pytest.param(
            _with_redux(
                """
                @pytest.fixture
                def tabs_path():
                    return REDUX / 'tabs.jsx'


                def test_x(tabs_path):
                    tabs_path.read_text()
                """
            ),
            'static/redux/tabs.jsx',
            id='fixture-returns-a-path',
        ),
        pytest.param(
            """
            @pytest.fixture(scope='module')
            def resp(client):
                yield client.get('/static/redux/tabs.jsx')


            def test_x(resp):
                resp.text
            """,
            'static/redux/tabs.jsx',
            id='fixture-yields-a-response',
        ),
        pytest.param(
            """
            @pytest.fixture(name='tabs_response')
            def _tabs_response(client):
                return client.get('/static/redux/tabs.jsx')


            def test_x(tabs_response):
                tabs_response.text
            """,
            'static/redux/tabs.jsx',
            id='fixture-named-by-keyword',
        ),
        pytest.param(
            textwrap.dedent(
                """
                def test_x(resp):
                    resp.text
                """
            )
            + _LOCAL_RESPONSE_FIXTURE,
            'static/redux/tabs.jsx',
            id='fixture-defined-after-its-consumer',
        ),
        pytest.param(
            _LOCAL_RESPONSE_FIXTURE
            + textwrap.dedent(
                """

                def test_x(request):
                    request.getfixturevalue('resp').text
                """
            ),
            'static/redux/tabs.jsx',
            id='getfixturevalue-of-a-local-fixture',
        ),
        pytest.param(
            """
            @pytest.mark.parametrize('url', ['/static/redux/tabs.jsx'])
            def test_x(client, url):
                client.get(url).text
            """,
            'static/redux/tabs.jsx',
            id='parametrize-url',
        ),
        pytest.param(
            _with_redux(
                """
                @pytest.mark.parametrize('path', [REDUX / 'tabs.jsx'])
                def test_x(path):
                    path.read_text()
                """
            ),
            'static/redux/tabs.jsx',
            id='parametrize-path',
        ),
        pytest.param(
            _with_redux(
                """
                @pytest.mark.parametrize('path', [pytest.param(REDUX / 'tabs.jsx', id='tabs')])
                def test_x(path):
                    path.read_text()
                """
            ),
            'static/redux/tabs.jsx',
            id='parametrize-pytest-param',
        ),
        pytest.param(
            """
            CASES = ['/static/redux/tabs.jsx']


            @pytest.mark.parametrize('url', CASES)
            def test_x(client, url):
                client.get(url).text
            """,
            'static/redux/tabs.jsx',
            id='parametrize-argvalues-by-name',
        ),
        pytest.param(
            _with_redux(
                """
                @pytest.mark.parametrize(('name', 'path'), [('tabs', REDUX / 'tabs.jsx')])
                def test_x(name, path):
                    path.read_text()
                """
            ),
            'static/redux/tabs.jsx',
            id='parametrize-several-argnames',
        ),
        pytest.param(
            _with_redux(
                """
                @pytest.mark.parametrize('name, path', [('tabs', REDUX / 'tabs.jsx')])
                def test_x(name, path):
                    path.read_text()
                """
            ),
            'static/redux/tabs.jsx',
            id='parametrize-several-argnames-as-a-string',
        ),
        pytest.param(
            _with_redux(
                """
                NAMES = ['tabs.jsx', 'app.jsx']
                CASES = list(zip(NAMES, [REDUX / n for n in NAMES]))


                @pytest.mark.parametrize('name,path', CASES)
                def test_x(name, path):
                    path.read_text()
                """
            ),
            'static/redux/',
            id='parametrize-several-argnames-unsplittable',
        ),
        pytest.param(
            _with_redux(
                """
                CASES = [('tabs', REDUX / 'tabs.jsx')]


                @pytest.mark.parametrize(('name', 'path'), CASES)
                def test_x(name, path):
                    path.read_text()
                """
            ),
            'static/redux/',
            id='parametrize-several-argnames-rows-by-name',
        ),
        pytest.param(
            """
            class TestX:
                @pytest.mark.parametrize('url', ['/static/redux/tabs.jsx'])
                def test_x(self, client, url):
                    client.get(url).text
            """,
            'static/redux/tabs.jsx',
            id='parametrize-on-a-method',
        ),
    ],
)
def test_a_read_through_a_pytest_injected_value_offends(source: str, script: str) -> None:
    reads = [o for o in _offences(source) if o.clause is Clause.READ]
    assert any(script in offence.detail for offence in reads), reads


@pytest.mark.parametrize(
    'source',
    [
        pytest.param(
            "assert client.get('/static/redux/tabs.jsx').status_code == 200\n",
            id='status-code-only',
        ),
        pytest.param("client.get('/static/redux/styles.css').text\n", id='stylesheet'),
        pytest.param("client.get('/static/redux/index.html').text\n", id='index-html'),
        pytest.param("(tmp_path / 'app.jsx').read_text()\n", id='tmp-tree-jsx'),
        pytest.param(
            """
            for name, path in {'a': tmp_path / 'x.jsx'}.items():
                path.read_text()
            """,
            id='tmp-tree-jsx-unpacked',
        ),
        pytest.param(
            'from _jsx_source_helpers import ScriptTagCollector, assert_script_loads_before\n',
            id='index-html-script-tag-helpers',
        ),
        pytest.param('from _dashboard_helpers import node_path\n', id='runtime-helpers'),
        pytest.param(
            '''
            """Uses extract_function_body on static/redux/tabs.jsx."""
            x = 1  # extract_function_body(static/redux/tabs.jsx)
            ''',
            id='prose',
        ),
        pytest.param('def test_x(index_html_body):\n    ...\n', id='html-fixture'),
        pytest.param(
            _with_redux("subprocess.run([node, str(REDUX / 'tabs.jsx')])\n"),
            id='executes-the-script-by-path',
        ),
        pytest.param(
            _LOCAL_RESPONSE_FIXTURE
            + textwrap.dedent(
                """

                def test_x(resp):
                    assert resp.status_code == 200
                """
            ),
            id='local-response-fixture-status-only',
        ),
        pytest.param(
            """
            @pytest.mark.parametrize('url', ['/static/redux/tabs.jsx'])
            def test_x(client, url):
                assert client.get(url).status_code == 200
            """,
            id='parametrize-url-status-only',
        ),
        pytest.param(
            """
            @pytest.mark.parametrize(
                ('script', 'sheet'), [('/static/redux/tabs.jsx', '/static/redux/styles.css')]
            )
            def test_x(client, script, sheet):
                client.get(sheet).text
            """,
            id='parametrize-positions-kept-apart',
        ),
        pytest.param(
            _with_redux(
                """
                for name, path in [('css', REDUX / 'styles.css')]:
                    path.read_text()
                """
            ),
            id='for-over-literal-rows-of-a-stylesheet',
        ),
        pytest.param(
            """
            def test_x(client):
                for url, content_type in [('/static/redux/index.html', 'text/html')]:
                    client.get(url).text
            """,
            id='for-over-literal-rows-of-index-html',
        ),
        pytest.param(
            """
            for script, sheet in [('/static/redux/tabs.jsx', '/static/redux/styles.css')]:
                client.get(sheet).text
            """,
            id='for-over-literal-rows-positions-kept-apart',
        ),
        pytest.param(
            _with_redux(
                """
                name, path = 'css', REDUX / 'styles.css'
                path.read_text()
                """
            ),
            id='assignment-unpacking-of-a-stylesheet',
        ),
        pytest.param(
            _with_redux(
                """
                [path.read_text() for _, path in [('css', REDUX / 'styles.css')]]
                """
            ),
            id='comprehension-over-literal-rows-of-a-stylesheet',
        ),
        pytest.param(
            _with_redux(
                """
                sheet, *scripts = [REDUX / 'styles.css', REDUX / 'tabs.jsx']
                sheet.read_text()
                """
            ),
            id='starred-unpacking-head-of-a-literal-row',
        ),
    ],
)
def test_html_checks_prose_and_execution_do_not_offend(source: str) -> None:
    assert _offences(source) == ()


def test_served_script_fixtures_are_the_conftest_fixtures_returning_script_text() -> None:
    conftest = textwrap.dedent(
        """
        @pytest.fixture(scope='module')
        def app_jsx_body(_client):
            return _client.get('/static/redux/app.jsx').text


        @pytest.fixture(scope='module')
        def index_html_body(_client):
            return _client.get('/static/redux/index.html').text
        """
    )
    assert served_script_fixtures(conftest).text == frozenset({'app_jsx_body'})


_CONFTEST = _with_redux(
    """
    @pytest.fixture(scope='module')
    def tabs_jsx_response(_client):
        return _client.get('/static/redux/tabs.jsx')


    @pytest.fixture
    def tabs_jsx_path():
        return REDUX / 'tabs.jsx'


    @pytest.fixture(scope='module')
    def index_html_response(_client):
        return _client.get('/static/redux/index.html')


    @pytest.fixture(scope='module')
    def tabs_jsx_body(tabs_jsx_response):
        return tabs_jsx_response.text


    @pytest.fixture
    def redux_dir():
        return REDUX
    """
)


def test_served_fixtures_split_script_text_from_script_handles() -> None:
    served = served_script_fixtures(_CONFTEST)
    assert served.text == frozenset({'tabs_jsx_body'})
    for handle in ('tabs_jsx_response', 'tabs_jsx_path'):
        assert any('static/redux/tabs.jsx' in r for r in served.renderings[handle]), handle


@pytest.mark.defect('review:9892:3f8def3c81e8')
@pytest.mark.parametrize(
    ('source', 'clauses'),
    [
        pytest.param(
            """
            def test_x(tabs_jsx_response):
                tabs_jsx_response.text
            """,
            {Clause.READ},
            id='text-of-a-conftest-response',
        ),
        pytest.param(
            """
            def test_x(tabs_jsx_path):
                tabs_jsx_path.read_text()
            """,
            {Clause.READ},
            id='read-text-of-a-conftest-path',
        ),
        pytest.param(
            """
            def test_x(request):
                request.getfixturevalue('tabs_jsx_response').text
            """,
            {Clause.READ},
            id='getfixturevalue-of-a-conftest-response',
        ),
        pytest.param(
            """
            def test_x(tabs_jsx_response):
                assert tabs_jsx_response.status_code == 200
            """,
            set(),
            id='conftest-response-status-only',
        ),
        pytest.param(
            """
            def test_x(index_html_response):
                index_html_response.text
            """,
            set(),
            id='conftest-index-html-response',
        ),
        pytest.param(
            """
            def test_x(redux_dir):
                (redux_dir / 'tabs.jsx').read_text()
            """,
            {Clause.READ},
            id='script-under-a-conftest-directory',
        ),
        pytest.param(
            """
            def test_x(redux_dir):
                (redux_dir / 'styles.css').read_text()
            """,
            set(),
            id='stylesheet-under-a-conftest-directory',
        ),
    ],
)
def test_a_conftest_script_handle_reaches_the_read_clause_in_its_consumer(
    source: str, clauses: set[Clause]
) -> None:
    found = offences(textwrap.dedent(source), fixtures=served_script_fixtures(_CONFTEST))
    assert {offence.clause for offence in found} == clauses, found


def test_a_helper_offence_names_its_line_and_the_imported_name() -> None:
    source = 'import os\n\nfrom _jsx_source_helpers import extract_function_body\n'
    (offence,) = _offences(source)
    assert offence.line == 3
    assert offence.clause is Clause.HELPER
    assert 'extract_function_body' in offence.detail


def test_the_seeded_violator_is_flagged_by_both_clauses() -> None:
    seeded = (TESTS_DIR / 'fixtures' / 'source_text_assertion_seeded.py').read_text()
    found = offences(seeded, fixtures=NO_SERVED_FIXTURES)
    helper = [o for o in found if o.clause is Clause.HELPER]
    read = [o for o in found if o.clause is Clause.READ]
    assert len(helper) == 1
    assert 'extract_function_body' in helper[0].detail
    assert len(read) == 1
    assert 'static/redux/tabs.jsx' in read[0].detail


def _write_tree(root: Path, files: Mapping[str, str]) -> None:
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(text))


_HELPER_IMPORT = 'from _jsx_source_helpers import extract_function_body\n'


def test_measure_keys_offending_modules_relative_to_the_tests_dir(tmp_path: Path) -> None:
    _write_tree(
        tmp_path,
        {
            'conftest.py': """
                import pytest


                @pytest.fixture
                def tabs_jsx_body(_client):
                    return _client.get('/static/redux/tabs.jsx').text
                """,
            'test_reads.py': """
                def test_reads(tabs_jsx_body):
                    assert 'TasksTab' in tabs_jsx_body
                """,
            'test_plain.py': """
                def test_plain(client):
                    assert client.get('/static/redux/tabs.jsx').status_code == 200
                """,
            '_jsx_source_helpers.py': '',
            'js/x.py': _HELPER_IMPORT,
            'test_no_frontend_source_assertions.py': _HELPER_IMPORT,
            'fixtures/source_text_assertion_seeded.py': _HELPER_IMPORT,
        },
    )
    measurement = measure(tmp_path)
    assert dict(measurement.enumeration.counts) == {
        'conftest.py': 1,
        'test_reads.py': 1,
        '_jsx_source_helpers.py': 1,
    }
    assert measurement.enumeration.complete is True
    assert 'test_plain.py' in measurement.scanned
    for skipped in ('js/x.py', 'test_no_frontend_source_assertions.py', 'fixtures/source_text_assertion_seeded.py'):
        assert skipped not in measurement.scanned


@pytest.mark.defect('review:9892:3f8def3c81e8')
def test_measure_counts_a_consumer_that_reads_a_conftest_response(tmp_path: Path) -> None:
    _write_tree(
        tmp_path,
        {
            'conftest.py': """
                import pytest


                @pytest.fixture(scope='module')
                def tabs_jsx_response(_client):
                    return _client.get('/static/redux/tabs.jsx')
                """,
            'test_reads_response.py': """
                def test_reads(tabs_jsx_response):
                    assert 'TasksTab' in tabs_jsx_response.text
                """,
            'test_status.py': """
                def test_status(tabs_jsx_response):
                    assert tabs_jsx_response.status_code == 200
                """,
        },
    )
    assert dict(measure(tmp_path).enumeration.counts) == {'test_reads_response.py': 1}


def test_measure_follows_a_redux_path_imported_from_a_sibling_module(tmp_path: Path) -> None:
    _write_tree(
        tmp_path,
        {
            '_paths.py': """
                from pathlib import Path

                REDUX = Path(__file__).resolve().parent.parent / 'src' / 'dashboard' / 'static' / 'redux'
                """,
            '_scripts.py': """
                from _paths import REDUX

                SCRIPTS = sorted(REDUX.glob('*.jsx'))
                """,
            'conftest.py': """
                import pytest
                from _paths import REDUX


                @pytest.fixture
                def tabs_path():
                    return REDUX / 'tabs.jsx'
                """,
            'test_imported.py': """
                from _paths import REDUX

                def test_x():
                    (REDUX / 'tabs.jsx').read_text()
                """,
            'test_imported_as.py': """
                def test_x():
                    from _paths import REDUX as redux
                    (redux / 'app.jsx').read_text()
                """,
            'test_imported_through_a_sibling.py': """
                from _scripts import SCRIPTS

                def test_x():
                    for path in SCRIPTS:
                        path.read_text()
                """,
            'test_conftest_path.py': """
                def test_x(tabs_path):
                    tabs_path.read_text()
                """,
            'test_wildcard_import.py': """
                from _paths import *

                def test_x():
                    (REDUX / 'data.js').read_text()
                """,
            'test_stylesheet.py': """
                from _paths import REDUX

                def test_x():
                    (REDUX / 'styles.css').read_text()
                """,
        },
    )
    assert dict(measure(tmp_path).enumeration.counts) == {
        'test_conftest_path.py': 1,
        'test_imported.py': 1,
        'test_imported_as.py': 1,
        'test_imported_through_a_sibling.py': 1,
        'test_wildcard_import.py': 1,
    }


def test_measure_names_an_unparsable_module_instead_of_skipping_it(tmp_path: Path) -> None:
    _write_tree(tmp_path, {'test_plain.py': 'x = 1\n', 'test_broken.py': 'def (:\n'})
    enumeration = measure(tmp_path).enumeration
    assert enumeration.complete is False
    assert 'test_broken.py' in enumeration.unreadable


_FIRST_OFFENCE = Offence(7, Clause.HELPER, 'imports extract_function_body from _jsx_source_helpers')


def _measured(*keys: str, complete: bool = True) -> Measurement:
    enumeration = Enumeration(
        counts={key: 1 for key in keys},
        params=PARAMS,
        complete=complete,
        unreadable=() if complete else ('test_broken.py',),
    )
    return Measurement(enumeration, {key: (_FIRST_OFFENCE,) for key in keys}, keys)


def test_a_new_offender_fails_naming_its_first_site_and_the_render_harness() -> None:
    (failure,) = ratchet_failures(_measured('test_new.py'), {})
    assert 'dashboard/tests/test_new.py' in failure
    assert 'line 7: imports extract_function_body from _jsx_source_helpers' in failure
    assert 'dashboard/tests/js/dom_harness.mjs' in failure
    assert 'never add' in failure


def test_a_stale_entry_fails_naming_its_owner_and_the_list() -> None:
    (failure,) = ratchet_failures(_measured(), {'test_old.py': TaskRef(9879)})
    assert 'dashboard/tests/test_old.py' in failure
    assert 'task 9879' in failure
    assert 'source_text_exemptions.py' in failure
    assert 'delete it' in failure


def test_a_measurement_equal_to_the_list_passes() -> None:
    assert ratchet_failures(_measured('test_old.py'), {'test_old.py': TaskRef(9879)}) == []


def test_an_incomplete_measurement_refuses_instead_of_passing() -> None:
    with pytest.raises(IncompleteEnumeration):
        ratchet_failures(_measured(complete=False), {})


def test_owned_by_tasks_maps_each_entry_to_its_owning_task() -> None:
    governed = governed_exceptions(
        'probe.owned', 'A rule.', ['a.py'], dispositions={'a.py': Debt(TaskRef(9879))}
    )
    assert dict(owned_by_tasks(governed)) == {'a.py': TaskRef(9879)}


@pytest.mark.parametrize(
    'disposition',
    [
        pytest.param(Policy('inv12-x'), id='policy'),
        pytest.param(Debt(TicketRef('tkt_01ABC')), id='ticket-owned-debt'),
    ],
)
def test_owned_by_tasks_refuses_an_entry_no_conversion_task_owns(disposition: Disposition) -> None:
    governed = governed_exceptions('probe.owned', 'A rule.', ['a.py'], dispositions={'a.py': disposition})
    with pytest.raises(ValueError, match=r'a\.py') as raised:
        owned_by_tasks(governed)
    assert 'owned by a conversion task' in str(raised.value)


@pytest.mark.medium
def test_no_dashboard_test_reads_frontend_source_text_beyond_its_owned_exemptions() -> None:
    measurement = measure(TESTS_DIR)
    assert 'conftest.py' in measurement.scanned  # non-vacuity: the scan read the real suite
    assert 'fixtures/source_text_assertion_seeded.py' not in measurement.scanned
    failures = ratchet_failures(measurement, EXEMPT)
    assert not failures, '\n'.join(failures)
