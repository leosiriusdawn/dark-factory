"""Structural guard: no dashboard module imports another's underscore name.

A name another module needs is public at its owner. This is S19 κ2 / PRD
signal B13 (`plans/review-all-s19-package-layering-and-private-seams-prd.md`),
kept as a permanent test over every module under `dashboard/src/dashboard`.
Every node is walked, so a function-local (deferred) import counts too.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from _ast_imports import absolute_module, package_parts

pytestmark = pytest.mark.medium

_SRC = Path(__file__).resolve().parent.parent / 'src'
_PACKAGE = _SRC / 'dashboard'
_REPO_ROOT = _SRC.parent.parent


def _is_private(name: str) -> bool:
    """An underscore name that is not a dunder such as `__version__`."""
    return name.startswith('_') and not (name.startswith('__') and name.endswith('__'))


def private_dashboard_imports(
    tree: ast.AST, pkg_parts: tuple[str, ...]
) -> list[tuple[int, str, str]]:
    """`(lineno, module, name)` for each underscore name imported from `dashboard.*`.

    Every alias of every `ImportFrom` anywhere in *tree* is checked, with
    `.`-relative modules resolved against *pkg_parts*.
    """
    found: list[tuple[int, str, str]] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.ImportFrom):
            continue
        module = absolute_module(node, pkg_parts)
        if module != 'dashboard' and not module.startswith('dashboard.'):
            continue
        found.extend(
            (node.lineno, module, alias.name)
            for alias in node.names
            if _is_private(alias.name)
        )
    return found


_FLAGGED: tuple[tuple[str, tuple[str, ...], str], ...] = (
    ('from dashboard.loops import _metrics_loop', ('dashboard',), '_metrics_loop'),
    ('from dashboard.loops import metrics_loop, _MetricsStore', ('dashboard',),
     '_MetricsStore'),
    ('from .window import _parse_window', ('dashboard', 'api'), '_parse_window'),
    ('from ..project_dbs import _cost_dbs', ('dashboard', 'api'), '_cost_dbs'),
    ('from dashboard import _x', ('dashboard',), '_x'),
    ('def f():\n    from dashboard.config import _X\n', ('dashboard',), '_X'),
)

_NOT_FLAGGED: tuple[tuple[str, tuple[str, ...]], ...] = (
    ('from dashboard.loops import metrics_loop', ('dashboard',)),
    ('from shared.project_layout import _private', ('dashboard',)),
    ('from dashboard.version import __version__', ('dashboard',)),
    ('from __future__ import annotations', ('dashboard',)),
    ('import dashboard.loops', ('dashboard',)),
    ('from . import window', ('dashboard', 'api')),
)


@pytest.mark.parametrize(('source', 'pkg_parts', 'name'), _FLAGGED)
def test_a_private_dashboard_import_is_flagged(
    source: str, pkg_parts: tuple[str, ...], name: str
) -> None:
    found = private_dashboard_imports(ast.parse(source), pkg_parts)
    assert [n for _, _, n in found] == [name]


@pytest.mark.parametrize(('source', 'pkg_parts'), _NOT_FLAGGED)
def test_a_public_or_foreign_import_is_not_flagged(
    source: str, pkg_parts: tuple[str, ...]
) -> None:
    assert private_dashboard_imports(ast.parse(source), pkg_parts) == []


def test_no_dashboard_module_imports_another_modules_private_name():
    """Every `*.py` under `dashboard/src/dashboard` imports only public dashboard names."""
    visited: set[str] = set()
    offenders: list[str] = []
    for path in sorted(_PACKAGE.rglob('*.py')):
        rel = path.relative_to(_REPO_ROOT).as_posix()
        visited.add(rel)
        tree = ast.parse(path.read_text())
        offenders.extend(
            f'{rel}:{lineno}: from {module} import {name}'
            for lineno, module, name in private_dashboard_imports(
                tree, package_parts(path, _SRC)
            )
        )

    for must_visit in ('dashboard/src/dashboard/app.py', 'dashboard/src/dashboard/project_dbs.py'):
        assert must_visit in visited, f'scan never visited {must_visit} — it would pass vacuously'
    assert not offenders, (
        'Dashboard modules import another module\'s underscore name — make the '
        'name public at the module that owns it:\n' + '\n'.join(offenders)
    )
