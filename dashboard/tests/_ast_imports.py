"""Shared `ast` import resolution for the dashboard's structural import guards.

`test_app_module_boundaries.py` and `test_cross_module_private_imports.py`
both resolve `.`-relative `ImportFrom` statements to the absolute module
they read from; this is the one definition of that rule.
"""

from __future__ import annotations

import ast
from pathlib import Path


def package_parts(path: Path, src_root: Path) -> tuple[str, ...]:
    """Dotted parts of the package *containing* `path`, for resolving `.` imports.

    `dashboard/api/window.py` and `dashboard/api/__init__.py` both sit in
    package `dashboard.api`, which is what dropping the file's own stem
    gives for either spelling.
    """
    return path.resolve().relative_to(src_root).with_suffix('').parts[:-1]


def absolute_module(node: ast.ImportFrom, pkg_parts: tuple[str, ...]) -> str:
    """The absolute module an `ImportFrom` reads from, `.`-relative levels resolved.

    `node.level` counts the leading dots: 0 is already absolute, 1 is the
    importing file's own package, 2 its parent, and so on. A level that
    climbs above `src/` names nothing importable, so it resolves to `''`.
    """
    if node.level == 0:
        return node.module or ''
    kept = len(pkg_parts) - node.level + 1
    if kept <= 0:
        return ''
    prefix = pkg_parts[:kept]
    return '.'.join((*prefix, node.module) if node.module else prefix)
