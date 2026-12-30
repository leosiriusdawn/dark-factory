"""The S20 layering scanners, shared by the cli_invoke and usage_gate guards.

Two scans of Python source, both parametrised by the module a name left:

- ``function_local_first_party_imports`` finds each ``shared`` import hidden
  inside a function body, which is how the old cli_invoke <-> invocation_outcome
  cycle stayed out of sight (PRD B3).
- ``moved_name_uses`` finds each use of a moved name through its old module:
  an import, an attribute on a module alias, or a patch target (PRD B17).

Each governed re-export block (D8) has its own guard file holding its MOVED
map and its owned allow-lists; this kit holds only the mechanics.  The kit's
own contract tests live in ``test_layering_scan.py``.
"""

from __future__ import annotations

import ast
import importlib
import importlib.util
import re
import subprocess
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import NamedTuple


class Owner(NamedTuple):
    """The leaf task that removes an allow-list entry."""

    label: str
    task_id: int


XI1 = Owner('ξ1', 9870)
XI2 = Owner('ξ2', 9872)
XI3 = Owner('ξ3', 9875)
XI4 = Owner('ξ4', 9878)
OMICRON1 = Owner('ο1', 9893)
OMICRON2 = Owner('ο2', 9896)
OMICRON3 = Owner('ο3', 9898)


# ── B3: function-local first-party imports ──────────────────────────────────


class FunctionLocalImport(NamedTuple):
    line: int
    module: str


def _imported_modules(node: ast.Import | ast.ImportFrom) -> list[str]:
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    if node.level:
        # A relative import inside the shared package is first-party.
        base = 'shared' + (f'.{node.module}' if node.module else '')
    else:
        base = node.module or ''
    if base == 'shared':
        return [f'shared.{alias.name}' for alias in node.names]
    return [base]


def function_local_first_party_imports(source: str) -> list[FunctionLocalImport]:
    """Each ``shared`` import nested in a function or method body of *source*.

    Module-level ``try``/``except`` and ``if TYPE_CHECKING`` blocks are not
    function bodies, so their imports are not reported.
    """
    found: list[FunctionLocalImport] = []

    def visit(node: ast.AST, in_function: bool) -> None:
        for child in ast.iter_child_nodes(node):
            if in_function and isinstance(child, (ast.Import, ast.ImportFrom)):
                found.extend(
                    FunctionLocalImport(child.lineno, module)
                    for module in _imported_modules(child)
                    if module == 'shared' or module.startswith('shared.')
                )
            nested = isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda))
            visit(child, in_function or nested)

    visit(ast.parse(source), in_function=False)
    return found


def source_path(module: str) -> Path:
    """The source file *module* imports from."""
    spec = importlib.util.find_spec(module)
    assert spec is not None and spec.origin is not None, f'{module} does not exist'
    return Path(spec.origin)


# ── B17: moved names used through their old module ──────────────────────────


class MovedNameUse(NamedTuple):
    path: str
    line: int
    name: str
    home: str
    kind: str
    """'import' (an import or a module-alias attribute) or 'patch'."""
    old_module: str

    def describe(self) -> str:
        verb = 'patches' if self.kind == 'patch' else 'imports'
        return (
            f'{self.path}:{self.line} {verb} {self.name} through {self.old_module}; '
            f'use its home, {self.home}'
        )


_PATCH_CALLS = frozenset({'setattr', 'delattr', 'object'})


def _dotted(node: ast.expr) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        base = _dotted(node.value)
        return None if base is None else f'{base}.{node.attr}'
    return None


def _call_name(func: ast.expr) -> str | None:
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def _can_hold_a_use(source: str, *, old_module: str, moved: Iterable[str]) -> bool:
    """Whether the text of *source* reaches *old_module* and spells a *moved* name.

    It may admit a source that holds no use.  The one use it turns away is a
    patch target whose dotted path is escaped or split across string literals
    inside *old_module* or the moved name.
    """
    package, _, leaf = old_module.rpartition('.')
    reaches_old_module = old_module in source or (
        leaf in source and re.search(rf'from[\s\\]+{re.escape(package)}[\s\\]+import\b', source) is not None
    )
    return reaches_old_module and any(name in source for name in moved)


def moved_name_uses(
    path: str, source: str, *, old_module: str, moved: Mapping[str, str],
) -> list[MovedNameUse]:
    """Each use in *source* of a *moved* name through *old_module*.

    Three shapes, at any depth (function bodies and TYPE_CHECKING blocks
    included): ``from <old_module> import <name>``; ``<alias>.<name>`` where
    the alias is bound to *old_module* (``import a.b as m``, ``from a import
    b [as m]``, or the bare dotted path); and a patch target, either a string
    constant naming ``<old_module>.<name>[.attr]`` or a
    setattr/delattr/patch.object call on an alias with *name* as a string.

    A source whose text cannot hold a use is not parsed.
    """
    if not _can_hold_a_use(source, old_module=old_module, moved=moved):
        return []
    nodes = list(ast.walk(ast.parse(source)))
    package, _, leaf = old_module.rpartition('.')
    aliases: set[str] = set()
    uses: list[MovedNameUse] = []

    def use(node: ast.AST, name: str, kind: str) -> None:
        uses.append(MovedNameUse(
            path, getattr(node, 'lineno', 0), name, moved[name], kind, old_module,
        ))

    for node in nodes:
        if isinstance(node, ast.Import):
            aliases.update(a.asname for a in node.names if a.name == old_module and a.asname)
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            if node.module == old_module:
                for alias in node.names:
                    if alias.name in moved:
                        use(node, alias.name, 'import')
            elif node.module == package:
                aliases.update(a.asname or a.name for a in node.names if a.name == leaf)

    def is_old_module(expr: ast.expr) -> bool:
        dotted = _dotted(expr)
        return dotted == old_module or (isinstance(expr, ast.Name) and expr.id in aliases)

    target = re.compile(
        rf'{re.escape(old_module)}\.({"|".join(map(re.escape, sorted(moved)))})(\.[A-Za-z_]\w*)*'
    )
    for node in nodes:
        if isinstance(node, ast.Attribute) and node.attr in moved and is_old_module(node.value):
            use(node, node.attr, 'import')
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            match = target.fullmatch(node.value)
            if match:
                use(node, match.group(1), 'patch')
        elif (
            isinstance(node, ast.Call)
            and _call_name(node.func) in _PATCH_CALLS
            and len(node.args) >= 2
            and is_old_module(node.args[0])
            and isinstance(node.args[1], ast.Constant)
            and isinstance(patched := node.args[1].value, str)
            and patched in moved
        ):
            use(node, patched, 'patch')
    return uses


def resolve(dotted: str) -> object:
    """The object a dotted path names, importing the longest module prefix."""
    parts = dotted.split('.')
    for cut in range(len(parts), 0, -1):
        try:
            obj: object = importlib.import_module('.'.join(parts[:cut]))
        except ImportError:
            continue
        for attr in parts[cut:]:
            obj = getattr(obj, attr)
        return obj
    raise ImportError(dotted)


def reexport_block_names(
    source: str, home_modules: Iterable[str], moved: Mapping[str, str],
) -> set[str]:
    """The names a re-export block in *source* binds at module level.

    A redundant-alias ``from <home> import X as X`` from one of
    *home_modules*, or a module-level assignment to a name in *moved*.
    """
    homes = frozenset(home_modules)
    names: set[str] = set()
    for node in ast.parse(source).body:
        if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module in homes:
            names.update(a.name for a in node.names if a.asname == a.name)
        elif isinstance(node, ast.Assign):
            names.update(t.id for t in node.targets if isinstance(t, ast.Name) and t.id in moved)
    return names


def tracked_python_files(repo_root: Path) -> list[str]:
    """Every git-tracked ``.py`` path under *repo_root*, repo-relative and sorted."""
    listed = subprocess.run(
        ['git', '-C', str(repo_root), 'ls-files', '-z', '*.py'],
        capture_output=True, text=True, check=True,
    )
    return sorted(path for path in listed.stdout.split('\0') if path)


def allowlist_failures(
    uses: list[MovedNameUse], allowlist: Mapping[str, Owner], list_name: str,
    *, old_module: str,
) -> list[str]:
    """Each use outside *allowlist*, and each entry no use justifies any more."""
    offending = {u.path for u in uses}
    new = [u.describe() for u in uses if u.path not in allowlist]
    stale = [
        f'{path} no longer {"patches" if list_name == "PATCH_ALLOWLIST" else "imports"} '
        f'a moved name through {old_module}: delete its {list_name} entry '
        f'(owner {owner.label}, task {owner.task_id})'
        for path, owner in sorted(allowlist.items())
        if path not in offending
    ]
    return new + stale
