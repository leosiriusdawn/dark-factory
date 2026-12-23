"""Repo-wide gate: no literal tool list names Skill without Workflow, or Workflow without Skill.

PRD plans/tool-surface-slimming-prd.md contract 5 (task 14135). With the
``Skill`` built-in denied and ``Workflow`` left in the registry, the Claude CLI
inlines a reference of about 17,400 characters into ``Workflow``'s tool
description, so every such session carried a ~23k-character ``Workflow``
against ~5k elsewhere. ``invoke_agent`` already denies both for every spawn
(``shared/src/shared/uncalled_builtins.py::UNCALLED_BUILTIN_TOOLS``), so a call
site never needs to list either one; a lone entry is either redundant or, on a
path that bypasses ``invoke_agent``, the inflation itself.

THE RULE. No ``list``, ``tuple`` or ``set`` display in a first-party module has
string-constant elements naming exactly one of ``'Skill'`` and ``'Workflow'``.

DELIBERATE LIMITS. Only literal displays are seen: a list assembled by
``append`` or comprehension, or a name spelled through a variable, is an
accepted MISS, since in a merge-gating whole-tree sweep a false RED costs more
than a miss. A display that is not a tool list but happens to name one of the
two is flagged too; rename or restructure it rather than allowlisting it.
"""

from __future__ import annotations

import ast
from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple

import pytest
from silent_fallthrough_scan import ParsedFile

pytestmark = pytest.mark.medium

_PAIR = frozenset({'Skill', 'Workflow'})
_DISPLAYS = (ast.List, ast.Tuple, ast.Set)


class DisplaySite(NamedTuple):
    relpath: str
    line: int
    qualname: str
    names: frozenset[str]


def _string_elements(display: ast.List | ast.Tuple | ast.Set) -> frozenset[str]:
    return frozenset(
        elt.value for elt in display.elts
        if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
    )


def _displays_by_qualname(tree: ast.Module) -> list[tuple[str, ast.List | ast.Tuple | ast.Set]]:
    """Every list/tuple/set display in *tree* with its enclosing def/class qualname."""
    found: list[tuple[str, ast.List | ast.Tuple | ast.Set]] = []

    def visit(node: ast.AST, scope: tuple[str, ...]) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            scope = (*scope, node.name)
        if isinstance(node, _DISPLAYS):
            found.append(('.'.join(scope) or '<module>', node))
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(tree, ())
    return found


def scan_displays(record: ParsedFile) -> tuple[list[DisplaySite], list[DisplaySite]]:
    """(split, paired): displays naming exactly one of Skill/Workflow, and those naming both.

    A record whose source names neither is skipped first, which is exact: a
    string constant's value is a literal substring of its file's source.
    """
    if 'Skill' not in record.source and 'Workflow' not in record.source:
        return [], []
    if record.tree is None:
        return [], []
    split: list[DisplaySite] = []
    paired: list[DisplaySite] = []
    for qualname, display in _displays_by_qualname(record.tree):
        names = _string_elements(display) & _PAIR
        if not names:
            continue
        site = DisplaySite(record.relpath, display.lineno, qualname, names)
        (paired if names == _PAIR else split).append(site)
    return split, paired


def _synthetic(source: str, relpath: str = 'pkg/mod.py') -> ParsedFile:
    return ParsedFile(Path('/synthetic') / relpath, relpath, source, ast.parse(source), None)


class TestScanner:
    @pytest.mark.parametrize('display', ["['Skill']", "('Workflow',)", "{'Edit', 'Skill'}"])
    def test_a_display_naming_one_of_the_pair_is_split(self, display):
        split, paired = scan_displays(_synthetic(f'def f():\n    return {display}\n'))

        assert [(s.qualname, s.line) for s in split] == [('f', 2)]
        assert paired == []

    @pytest.mark.parametrize('display', ["['Skill', 'Workflow']", "['Read']", "[]"])
    def test_a_display_naming_both_or_neither_is_not_split(self, display):
        split, _paired = scan_displays(_synthetic(f'TOOLS = {display}\n'))

        assert split == []


@pytest.fixture(scope='module')
def scanned(first_party_tree: Sequence[ParsedFile]) -> tuple[list[DisplaySite], list[DisplaySite]]:
    split: list[DisplaySite] = []
    paired: list[DisplaySite] = []
    for record in first_party_tree:
        record_split, record_paired = scan_displays(record)
        split.extend(record_split)
        paired.extend(record_paired)
    return split, paired


def test_no_display_splits_skill_from_workflow(scanned):
    split, _paired = scanned
    assert not split, (
        'These literal displays name exactly one of Skill and Workflow:\n'
        + '\n'.join(
            f'  {s.relpath}:{s.line} in {s.qualname}: {sorted(s.names)}' for s in split
        )
        + '\n\nWith Skill denied alone, the Claude CLI inlines a ~17,400-char '
          "reference into Workflow's tool description. invoke_agent already "
          'denies both for every spawn '
          '(shared/src/shared/uncalled_builtins.py::UNCALLED_BUILTIN_TOOLS), so '
          'drop the lone entry, or name both.'
    )


class TestGateSelfIntegrity:
    """The gate must not pass vacuously."""

    def test_the_scan_sees_the_shared_constant_naming_both(self, scanned):
        _split, paired = scanned
        relpaths = {site.relpath for site in paired}

        assert 'shared/src/shared/uncalled_builtins.py' in relpaths, (
            'The tree scan saw no display naming both Skill and Workflow in '
            'shared/src/shared/uncalled_builtins.py, so the SCAN is broken '
            f'(enumeration, prefilter or matcher). Paired sites seen: {sorted(relpaths)}'
        )
