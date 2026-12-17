"""The CLI subtype spelling guard (S20 C4; PRD B4, guard half).

A result subtype is spelled as a ``shared.cli_result.CliSubtype`` member,
never as a string literal, in production code.  The scanner applies two
rules, reading the member values from ``CliSubtype`` itself:

(a) any string literal equal to the value of a member whose name starts
    with ``ERROR_`` (``ERROR`` itself excepted) or is ``TEXT_OUTPUT``: those
    spellings mean nothing but a subtype;
(b) any string literal equal to ANY member's value in a subtype position:
    compared with a ``.subtype`` attribute (directly or as an element of a
    tuple, list or set operand), assigned to an ``x.subtype`` target, or
    passed as a ``subtype=`` keyword.

EXEMPT: bare ``'success'`` and ``'error'`` outside a subtype position.  They
are mostly status words, log fields and JSON keys (719 and 90 lines measured
at 1b106418da), not subtypes, so rule (a) deliberately leaves them alone.
The ``class CliSubtype`` body in shared/src/shared/cli_result.py, where the
values are defined, is exempt too.

Production files that still spell a subtype literal are SPELLING_ALLOWLIST,
each entry owned by the leaf that converts it; the list only shrinks.
"""

from __future__ import annotations

import ast
import subprocess
from pathlib import Path, PurePosixPath
from typing import NamedTuple

import pytest

from shared.cli_result import CliSubtype
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.medium,
]

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DEFINING_FILE = 'shared/src/shared/cli_result.py'


class Owner(NamedTuple):
    """The leaf task that removes an allow-list entry."""

    label: str
    task_id: int


XI2 = Owner('ξ2', 9872)
XI3 = Owner('ξ3', 9875)
OMICRON2 = Owner('ο2', 9896)

#: Production files that still spell a subtype literal, keyed by repo path.
SPELLING_ALLOWLIST: dict[str, Owner] = {
    'fused-memory/scripts/probe_schema_max_turns.py': XI2,
    'orchestrator/src/orchestrator/agents/invoke.py': OMICRON2,
    'orchestrator/src/orchestrator/agents/mimo_backend.py': XI3,
    'orchestrator/src/orchestrator/agents/zcode_backend.py': XI3,
    'orchestrator/src/orchestrator/steward.py': OMICRON2,
    'scripts/review_model_admission.py': XI2,
}

#: Values rule (a) flags anywhere.
STRICT_VALUES = frozenset(
    m.value for m in CliSubtype
    if (m.name.startswith('ERROR_') or m.name == 'TEXT_OUTPUT')
)
#: Values rule (b) flags in a subtype position.
ALL_VALUES = frozenset(m.value for m in CliSubtype)


class SpellingViolation(NamedTuple):
    path: str
    line: int
    value: str
    rule: str

    def describe(self) -> str:
        member = CliSubtype(self.value).name
        return (
            f'{self.path}:{self.line} spells subtype {self.value!r} as a literal '
            f'(rule {self.rule}); use CliSubtype.{member}'
        )


def _is_subtype_attribute(node: ast.AST) -> bool:
    return isinstance(node, ast.Attribute) and node.attr == 'subtype'


class _Literal(NamedTuple):
    line: int
    col: int
    value: str


def _str_literal(node: ast.AST) -> _Literal | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return _Literal(node.lineno, node.col_offset, node.value)
    return None


def _literal_operands(node: ast.expr) -> list[_Literal]:
    """*node* itself, or the elements of a tuple/list/set, when str literals."""
    elements = node.elts if isinstance(node, (ast.Tuple, ast.List, ast.Set)) else [node]
    return [lit for e in elements if (lit := _str_literal(e)) is not None]


def _subtype_position_literals(tree: ast.AST) -> list[_Literal]:
    found: list[_Literal] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Compare):
            operands = [node.left, *node.comparators]
            if any(_is_subtype_attribute(o) for o in operands):
                for operand in operands:
                    found.extend(_literal_operands(operand))
        elif isinstance(node, ast.Assign):
            if any(_is_subtype_attribute(t) for t in node.targets):
                found.extend(_literal_operands(node.value))
        elif isinstance(node, (ast.AnnAssign, ast.AugAssign)):
            if _is_subtype_attribute(node.target) and node.value is not None:
                found.extend(_literal_operands(node.value))
        elif isinstance(node, ast.keyword) and node.arg == 'subtype':
            found.extend(_literal_operands(node.value))
    return found


def _exempt_lines(path: str, tree: ast.Module) -> range | None:
    if path != _DEFINING_FILE:
        return None
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == 'CliSubtype':
            return range(node.lineno, (node.end_lineno or node.lineno) + 1)
    return None


def subtype_spelling_violations(path: str, source: str) -> list[SpellingViolation]:
    """Every subtype literal in *source* that rule (a) or (b) flags."""
    tree = ast.parse(source)
    exempt = _exempt_lines(path, tree) or range(0)
    found: dict[tuple[int, int], SpellingViolation] = {}
    for lit in _subtype_position_literals(tree):
        if lit.value in ALL_VALUES and lit.line not in exempt:
            found[(lit.line, lit.col)] = SpellingViolation(path, lit.line, lit.value, 'b')
    for node in ast.walk(tree):
        lit = _str_literal(node)
        if lit is not None and lit.value in STRICT_VALUES and lit.line not in exempt:
            found.setdefault((lit.line, lit.col), SpellingViolation(path, lit.line, lit.value, 'a'))
    return [found[key] for key in sorted(found)]


def _is_test_path(path: str) -> bool:
    pure = PurePosixPath(path)
    name = pure.name
    return (
        'tests' in pure.parts[:-1]
        or name.startswith('test_')
        or name.endswith('_test.py')
        or name == 'conftest.py'
    )


def _production_python_files() -> list[str]:
    listed = subprocess.run(
        ['git', '-C', str(_REPO_ROOT), 'ls-files', '-z', '*.py'],
        capture_output=True, text=True, check=True,
    )
    return sorted(p for p in listed.stdout.split('\0') if p and not _is_test_path(p))


def _live_violations() -> dict[str, list[SpellingViolation]]:
    needles = ('subtype', *STRICT_VALUES)
    by_file: dict[str, list[SpellingViolation]] = {}
    for path in _production_python_files():
        source = (_REPO_ROOT / path).read_text(encoding='utf-8', errors='replace')
        if not any(needle in source for needle in needles):
            continue
        violations = subtype_spelling_violations(path, source)
        if violations:
            by_file[path] = violations
    return by_file


def test_production_subtype_literals_are_exactly_the_allowlist() -> None:
    by_file = _live_violations()
    new = [
        v.describe()
        for path, violations in sorted(by_file.items())
        if path not in SPELLING_ALLOWLIST
        for v in violations
    ]
    stale = [
        f'{path} spells no subtype literal anymore: delete its SPELLING_ALLOWLIST '
        f'entry (owner {owner.label}, task {owner.task_id})'
        for path, owner in sorted(SPELLING_ALLOWLIST.items())
        if path not in by_file
    ]
    assert not new + stale, '\n'.join(new + stale)


class TestSpellingScanner:
    """B4 guard-half fixtures."""

    @staticmethod
    def _rules(source: str, path: str = 'pkg/mod.py') -> list[tuple[str, str]]:
        return [(v.value, v.rule) for v in subtype_spelling_violations(path, source)]

    def test_a_strict_value_anywhere_fails_rule_a(self) -> None:
        assert self._rules("x = {'k': 'error_max_budget_usd'}\n") == [('error_max_budget_usd', 'a')]

    def test_bare_error_as_a_subtype_keyword_fails_rule_b(self) -> None:
        assert self._rules("f(subtype='error')\n") == [('error', 'b')]

    def test_success_compared_with_subtype_fails_rule_b(self) -> None:
        assert self._rules("ok = r.subtype == 'success'\n") == [('success', 'b')]

    def test_assigning_text_output_to_subtype_fails(self) -> None:
        assert self._rules("r.subtype = 'text_output'\n") == [('text_output', 'b')]

    def test_membership_in_a_tuple_of_literals_fails_rule_b(self) -> None:
        source = "bad = r.subtype in ('success', 'error')\n"
        assert self._rules(source) == [('success', 'b'), ('error', 'b')]

    def test_bare_error_as_a_status_passes(self) -> None:
        assert self._rules("ok = status == 'error'\nlog('success')\n") == []

    def test_member_spellings_pass(self) -> None:
        source = (
            'from shared.cli_result import CliSubtype\n'
            'ok = r.subtype == CliSubtype.SUCCESS\n'
            'f(subtype=CliSubtype.ERROR_MAX_TURNS)\n'
        )
        assert self._rules(source) == []

    def test_the_cli_subtype_class_body_passes(self) -> None:
        source = (_REPO_ROOT / _DEFINING_FILE).read_text()
        assert self._rules(source, path=_DEFINING_FILE) == []

    def test_the_same_class_body_elsewhere_fails(self) -> None:
        source = "class CliSubtype:\n    ERROR_EMPTY_OUTPUT = 'error_empty_output'\n"
        assert self._rules(source) == [('error_empty_output', 'a')]
