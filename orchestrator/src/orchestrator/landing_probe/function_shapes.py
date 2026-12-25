"""Which test functions an edit to a test file modified, read from its old and new source text.

A test function is named the way pytest's default collection names it: a
module-level ``test*`` function (``async def`` included), or a ``test*`` method
of a class named ``Test*`` that defines no ``__init__``, nested Test classes
joined with ``::`` (``TestA::TestB::test_x``). A function is MODIFIED when it is
present on both sides and its shape differs: the shape is the function's AST
without positions and without a leading docstring, so a decorator, argument,
return annotation or body change counts, while a docstring, comment, reformat or
move within the file does not. A name defined twice is compared by its later
definition, the one pytest collects. Standard library only.
"""

from __future__ import annotations

import ast
import copy
import posixpath

__all__ = ['UnparsableTestSource', 'is_test_file', 'modified_test_functions', 'collected_test_qualnames']

_FunctionNode = ast.FunctionDef | ast.AsyncFunctionDef


class UnparsableTestSource(Exception):
    """A test file's source text does not parse, so its functions cannot be compared."""

    def __init__(self, error: SyntaxError) -> None:
        self.lineno = error.lineno
        super().__init__(f'test source does not parse at line {error.lineno}: {error.msg}')


def is_test_file(path: str) -> bool:
    """True for a basename matching pytest's default ``python_files``: ``test_*.py`` or ``*_test.py``."""
    name = posixpath.basename(path)
    if not name.endswith('.py'):
        return False
    return name.startswith('test_') or name.endswith('_test.py')


def collected_test_qualnames(source: str) -> frozenset[str]:
    """The qualnames of every test function pytest's default collection finds in *source*."""
    return frozenset(_shapes(source))


def modified_test_functions(old_source: str, new_source: str) -> tuple[str, ...]:
    """The sorted qualnames of the test functions present on both sides whose shape differs."""
    old = _shapes(old_source)
    new = _shapes(new_source)
    return tuple(sorted(name for name in old.keys() & new.keys() if old[name] != new[name]))


def _shapes(source: str) -> dict[str, str]:
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:
        raise UnparsableTestSource(exc) from exc
    shapes: dict[str, str] = {}
    _collect(tree.body, (), shapes)
    return shapes


def _collect(body: list[ast.stmt], scope: tuple[str, ...], shapes: dict[str, str]) -> None:
    for node in body:
        if isinstance(node, _FunctionNode) and node.name.startswith('test'):
            shapes['::'.join((*scope, node.name))] = _fingerprint(node)
        elif isinstance(node, ast.ClassDef) and _is_collected_class(node):
            _collect(node.body, (*scope, node.name), shapes)


def _is_collected_class(node: ast.ClassDef) -> bool:
    if not node.name.startswith('Test'):
        return False
    return not any(isinstance(child, _FunctionNode) and child.name == '__init__' for child in node.body)


def _fingerprint(node: _FunctionNode) -> str:
    stripped = copy.deepcopy(node)
    body = stripped.body
    first = body[0] if body else None
    if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
        stripped.body = body[1:]
    return ast.dump(stripped, include_attributes=False)
