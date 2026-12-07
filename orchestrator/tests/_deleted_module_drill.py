"""After the entry import, every first-party module that a resident first-party
module imports inside a function body is already resident.

So deleting or renaming any not-yet-loaded module on main cannot raise
ModuleNotFoundError in a running orchestrator (task 7098).

Run by path in a fresh interpreter: ``--entry <module> [--roots <pkg> ...]``
prints ``{"exercised": n, "violations": [{"importer", "line", "missing"}]}``.
The first-party roots default to every top-level package in this checkout's
workspace members, since every member is deployed by checkout.
Deletion is simulated by a meta-path finder that refuses every first-party
module not yet in ``sys.modules``, and each deferred import statement runs
through the real import machinery, so ``from pkg import submodule``, relative
imports and lazy package ``__getattr__`` behave exactly as they would after a
real deletion.
"""
from __future__ import annotations

import argparse
import ast
import importlib
import importlib.abc
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from types import ModuleType

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))

import _checkout
import source_measures


def _workspace_packages() -> tuple[str, ...]:
    return tuple(
        package.name
        for src in _checkout.MEMBER_SRC
        for package in sorted(src.iterdir())
        if (package / '__init__.py').is_file()
    )


def _top_level(name: str) -> str:
    return name.partition('.')[0]


def _is_first_party(node: ast.Import | ast.ImportFrom, roots: tuple[str, ...]) -> bool:
    if isinstance(node, ast.Import):
        return any(_top_level(alias.name) in roots for alias in node.names)
    return node.level > 0 or _top_level(node.module or '') in roots


def _first_party_deferred(tree: ast.Module, roots: tuple[str, ...]) -> list[ast.Import | ast.ImportFrom]:
    return [
        statement.node
        for statement in source_measures.import_statements_in_tree(tree)
        if statement.deferred and statement.runtime and _is_first_party(statement.node, roots)
    ]


class _SimulatedDeletion(importlib.abc.MetaPathFinder):
    """Refuses every module under *roots*; resident modules never reach a finder."""

    def __init__(self, roots: tuple[str, ...]) -> None:
        self._roots = roots
        self.refused: list[str] = []

    def find_spec(self, fullname, path=None, target=None):
        if _top_level(fullname) not in self._roots:
            return None
        self.refused.append(fullname)
        raise ModuleNotFoundError(f'simulated deletion: {fullname}', name=fullname)


def _resident_modules(roots: tuple[str, ...]) -> list[tuple[str, ModuleType, str]]:
    resident = []
    for name, module in sorted(sys.modules.items()):
        file = getattr(module, '__file__', None)
        if _top_level(name) in roots and isinstance(file, str) and file.endswith('.py'):
            resident.append((name, module, file))
    return resident


def _exercise(
    name: str, module: ModuleType, file: str, node: ast.Import | ast.ImportFrom, finder: _SimulatedDeletion
) -> dict | None:
    """Run one deferred import as *module* would; describe the failure, if any."""
    code = compile(ast.Module(body=[node], type_ignores=[]), file, 'exec')
    finder.refused.clear()
    try:
        exec(code, {'__name__': name, '__package__': module.__package__})
    except ImportError as exc:
        # ``from pkg import sub`` swallows the refusal and raises a bare
        # "cannot import name" naming pkg, so the finder's record names the module.
        missing = finder.refused[0] if finder.refused else exc.name
        return {'importer': name, 'line': node.lineno, 'missing': missing}
    return None


def run_drill(entry: str, roots: tuple[str, ...]) -> dict:
    importlib.import_module(entry)
    resident = _resident_modules(roots)
    finder = _SimulatedDeletion(roots)
    sys.meta_path.insert(0, finder)
    exercised = 0
    violations = []
    for name, module, file in resident:
        tree = source_measures.parse_source(Path(file).read_text(encoding='utf-8'), path=file)
        for node in _first_party_deferred(tree, roots):
            exercised += 1
            violation = _exercise(name, module, file, node, finder)
            if violation is not None:
                violations.append(violation)
    return {'exercised': exercised, 'violations': violations}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Deleted-module drill (task 7098).')
    parser.add_argument('--entry', required=True)
    parser.add_argument('--roots', nargs='+')
    args = parser.parse_args(argv)
    roots = tuple(args.roots) if args.roots else _workspace_packages()
    print(json.dumps(run_drill(args.entry, roots)))
    return 0


if __name__ == '__main__':
    sys.exit(main())
