"""Direct tests for `_ast_imports`, the import resolution both structural guards share.

`test_app_module_boundaries.py` and `test_cross_module_private_imports.py`
exercise these helpers only through their own matchers; the tables here pin
the resolution rule itself.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from _ast_imports import absolute_module, package_parts

_SRC = Path(__file__).resolve().parent.parent / 'src'


def test_package_parts_locate_the_file_a_relative_import_resolves_against():
    """A module and its package's `__init__` both resolve to the package they sit in."""
    assert package_parts(_SRC / 'dashboard' / 'api' / 'window.py', _SRC) == ('dashboard', 'api')
    assert package_parts(_SRC / 'dashboard' / 'api' / '__init__.py', _SRC) == ('dashboard', 'api')
    assert package_parts(_SRC / 'dashboard' / 'app.py', _SRC) == ('dashboard',)


_API = ('dashboard', 'api')

_RESOLUTIONS = [
    # level 0: already absolute, whatever package the importer sits in.
    ('from dashboard.config import X', _API, 'dashboard.config'),
    ('from os.path import join', _API, 'os.path'),
    # level 1: the importer's own package.
    ('from .window import X', _API, 'dashboard.api.window'),
    ('from . import window', _API, 'dashboard.api'),
    ('from .config import X', ('dashboard',), 'dashboard.config'),
    # level 2: the parent package.
    ('from ..config import X', _API, 'dashboard.config'),
    ('from .. import config', _API, 'dashboard'),
    # Climbing above `src/` names nothing importable.
    ('from ...config import X', _API, ''),
    ('from ... import config', _API, ''),
    ('from .. import config', ('dashboard',), ''),
]


@pytest.mark.parametrize(('source', 'pkg_parts', 'expected'), _RESOLUTIONS)
def test_absolute_module_resolves_each_relative_level(
    source: str, pkg_parts: tuple[str, ...], expected: str
) -> None:
    node = ast.parse(source).body[0]
    assert isinstance(node, ast.ImportFrom)
    assert absolute_module(node, pkg_parts) == expected


def test_absolute_module_without_a_module_at_level_zero_is_empty():
    """`ast` never parses this shape, but a hand-built node must not raise."""
    node = ast.ImportFrom(module=None, names=[ast.alias(name='x')], level=0)
    assert absolute_module(node, _API) == ''
