"""Which test roots exist, and whether a conftest arms a root ``df_pytest_*`` plugin.

Shared by the arming coverage test of each suite-wide root plugin, so every
plugin is checked against one discovery of the test roots and one reading of
"armed": imported by name from the plugin module, and called as
``<function>(config)`` inside ``pytest_configure``. The test roots are
discovered with the definition ``test_basetemp_git_isolation.py::_test_root_conftests``
uses, so a new member cannot silently opt out.
"""

from __future__ import annotations

import ast
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def conftests_of_every_test_root() -> list[Path]:
    """The repo-root conftest and each ``<member>/tests/conftest.py``, sorted."""
    return sorted([REPO_ROOT / 'conftest.py', *REPO_ROOT.glob('*/tests/conftest.py')])


def arming_defects(source: str, *, module: str, function: str) -> list[str]:
    """What conftest *source* lacks to arm *function* from *module*; ``[]`` when armed.

    A mention in a comment or a string does not count: the import and the call
    are read off the AST.
    """
    tree = ast.parse(source)
    defects: list[str] = []
    imported = {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module == module
        for alias in node.names
    }
    if function not in imported:
        defects.append(f'does not import {function} from {module}')
    configures = [
        node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == 'pytest_configure'
    ]
    armed = any(
        isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == function
        and [ast.unparse(arg) for arg in call.args] == ['config']
        for configure in configures for call in ast.walk(configure)
    )
    if not armed:
        defects.append(f'pytest_configure does not call {function}(config)')
    return defects
