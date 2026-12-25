"""No production module selects a durability: only test code calls ``use_durability``.

The selection is process-global, so one production ``use_durability(Durability.SCRATCH)``
would turn off fsync for every SQLite store and every durable file write in that process
while its block runs.  That is the task-DB-loss class the triad exists against
(``docs/task-recovery-2026-05-13/``).  A production store that wants WAL without the triad
overrides ``AsyncSqliteBase.open``.
"""

from __future__ import annotations

import ast
import subprocess
from pathlib import Path, PurePosixPath

import pytest

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SELECTOR = 'use_durability'
_DEFINING_MODULE = 'shared/src/shared/durability.py'


def _names_the_selector(tree: ast.Module) -> bool:
    """True iff *tree*'s code, not its prose, names the selector: imports, calls or references it."""
    for node in ast.walk(tree):
        match node:
            case ast.Name(id=name) | ast.Attribute(attr=name) | ast.alias(name=name) if name == _SELECTOR:
                return True
    return False


def _is_test_code(path: str) -> bool:
    parts = PurePosixPath(path).parts
    return 'tests' in parts[:-1] or parts[-1] == 'conftest.py' or parts[-1].startswith('test_')


def _tracked_modules_mentioning_the_selector() -> list[str]:
    result = subprocess.run(
        ['git', 'grep', '-lwF', _SELECTOR, '--', '*.py'],
        cwd=_REPO_ROOT, capture_output=True, text=True,
    )
    assert result.returncode == 0, f'git grep exited {result.returncode}: {result.stderr}'
    return result.stdout.splitlines()


@pytest.mark.parametrize(('source', 'names_it'), [
    pytest.param('from shared.durability import use_durability\n', True, id='imported'),
    pytest.param('import shared.durability as d\nd.use_durability(d.Durability.SCRATCH)\n', True, id='through-the-module'),
    pytest.param('"""A store never calls use_durability."""\n', False, id='docstring'),
    pytest.param('x = 1  # use_durability\n', False, id='comment'),
])
def test_the_detector_reads_code_not_prose(source: str, names_it: bool) -> None:
    assert _names_the_selector(ast.parse(source)) is names_it


def test_no_production_module_selects_a_durability() -> None:
    mentions = _tracked_modules_mentioning_the_selector()
    assert _DEFINING_MODULE in mentions, f'the sweep is broken: git grep did not find {_DEFINING_MODULE}'
    selectors = [
        path for path in mentions
        if path != _DEFINING_MODULE
        and not _is_test_code(path)
        and _names_the_selector(ast.parse((_REPO_ROOT / path).read_text(encoding='utf-8')))
    ]
    assert selectors == [], (
        f'production modules select a durability: {selectors}. Only test code may call '
        f'{_SELECTOR}; production keeps the FULL triad and real fsync.'
    )
