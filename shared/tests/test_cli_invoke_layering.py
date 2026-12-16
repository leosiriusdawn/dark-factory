"""The layering guard of the CLI result leaf (S20 β; PRD B3).

The result leaf (``shared.cli_result``), the invocation classifier
(``shared.invocation_outcome``) and the failure projection
(``shared.agent_failure``) sit BELOW ``shared.cli_invoke``: importing any of
them must not load it.  Nor may a module of that set hide an import of a
first-party module inside a function body, which is how the old
cli_invoke <-> invocation_outcome cycle stayed out of sight.
"""

from __future__ import annotations

import ast
import importlib.util
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

import pytest

from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.medium,
]


class Owner(NamedTuple):
    """The leaf task that removes an allow-list entry."""

    label: str
    task_id: int


EPSILON = Owner('ε', 9804)

#: The modules below cli_invoke: importing one must leave it unloaded.
LOWER_MODULES = ('shared.invocation_outcome', 'shared.cli_result', 'shared.agent_failure')

#: The modules whose function bodies may not import a first-party module.
NO_FUNCTION_LOCAL_IMPORT_MODULES = (
    'shared.cli_result',
    'shared.invocation_outcome',
    'shared.agent_failure',
    'shared.cli_invoke',
)

#: (file name, imported module) pairs still imported inside a function, each
#: with the task that hoists it.  cli_invoke's import of usage_gate cannot go
#: module-level while usage_gate imports cli_invoke at module top (until δ);
#: ε hoists it.  The table only shrinks: an entry that no longer occurs fails.
FUNCTION_LOCAL_EXCEPTIONS: dict[tuple[str, str], Owner] = {
    ('cli_invoke.py', 'shared.usage_gate'): EPSILON,
}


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


def _source_path(module: str) -> Path:
    spec = importlib.util.find_spec(module)
    assert spec is not None and spec.origin is not None, f'{module} does not exist'
    return Path(spec.origin)


# ── B3: the cycle is gone ────────────────────────────────────────────────────


@pytest.mark.parametrize('module', LOWER_MODULES)
def test_importing_a_lower_module_does_not_load_cli_invoke(module: str) -> None:
    probe = f'import sys, {module}; print("shared.cli_invoke" in sys.modules)'
    completed = subprocess.run(
        [sys.executable, '-c', probe], capture_output=True, text=True, timeout=120,
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == 'False', (
        f'importing {module} loads shared.cli_invoke: it must sit below it'
    )


def test_no_function_local_first_party_import() -> None:
    violations: list[str] = []
    seen: set[tuple[str, str]] = set()
    for module in NO_FUNCTION_LOCAL_IMPORT_MODULES:
        path = _source_path(module)
        for found in function_local_first_party_imports(path.read_text()):
            key = (path.name, found.module)
            seen.add(key)
            if key not in FUNCTION_LOCAL_EXCEPTIONS:
                violations.append(
                    f'{path}:{found.line} imports {found.module} inside a function; '
                    'import it at module level'
                )
    stale = [
        f'{name} no longer imports {imported} inside a function: delete its '
        f'FUNCTION_LOCAL_EXCEPTIONS entry (owner {owner.label}, task {owner.task_id})'
        for (name, imported), owner in FUNCTION_LOCAL_EXCEPTIONS.items()
        if (name, imported) not in seen
    ]
    assert not violations + stale, '\n'.join(violations + stale)


class TestFunctionLocalScanner:
    def test_function_body_import_is_found(self) -> None:
        source = 'def f():\n    from shared.cli_invoke import AgentResult\n'
        assert function_local_first_party_imports(source) == [
            FunctionLocalImport(2, 'shared.cli_invoke'),
        ]

    def test_method_and_nested_block_imports_are_found(self) -> None:
        source = (
            'class C:\n'
            '    def m(self):\n'
            '        if True:\n'
            '            import shared.usage_gate\n'
            '            from shared import cost_store\n'
        )
        assert function_local_first_party_imports(source) == [
            FunctionLocalImport(4, 'shared.usage_gate'),
            FunctionLocalImport(5, 'shared.cost_store'),
        ]

    def test_module_level_blocks_are_not_function_local(self) -> None:
        source = (
            'from typing import TYPE_CHECKING\n'
            'import shared.cli_result\n'
            'try:\n'
            '    from shared.vllm_bridge import VllmBridge\n'
            'except ImportError:\n'
            '    VllmBridge = None\n'
            'if TYPE_CHECKING:\n'
            '    from shared.usage_gate import UsageGate\n'
        )
        assert function_local_first_party_imports(source) == []

    def test_third_party_import_in_a_function_is_not_reported(self) -> None:
        source = 'def f():\n    import json\n    from pathlib import Path\n'
        assert function_local_first_party_imports(source) == []
