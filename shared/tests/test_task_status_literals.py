"""No module under the scan roots compares a task's status against a string literal.

Decision D13 and boundary row 25 of
``plans/review-all-s10-task-write-contract-metadata-modes-success-signal-and-registry-prd.md``.
A task's status is compared against ``shared.task_statuses.TaskStatus`` members,
never against the bare words they stand for.

The guard is syntactic.  It flags an ``==`` / ``!=`` comparison, in either
orientation, between a string literal whose value is a ``TaskStatus`` value and
an operand spelled ``X.get('status')``, ``X['status']``, or a Name that is
``status`` or ends in ``_status``.  Attribute operands such as ``esc.status``
are never flagged.  There is no exemption list: a flagged operand holding
another vocabulary compares against that vocabulary's own members, or its
local is renamed to say which.  Only a file whose text spells a quoted task
status is parsed, so the scan does not see a status word spelled with an escape
or split across adjacent string literals.

The seeded fixture ``shared/tests/fixtures/task_status_literal_seeded.py`` pins
both halves: each seeded comparison is found, at its line, and no negative
control is.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from _whole_tree_guard import REPO_ROOT, files_spelling

from shared.task_statuses import TaskStatus
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

SCAN_ROOTS = ('orchestrator/src',)
SEEDED_FIXTURE = REPO_ROOT / 'shared' / 'tests' / 'fixtures' / 'task_status_literal_seeded.py'
_TASK_STATUS_VALUES = frozenset(TaskStatus)
#: Each task status as a string literal spells it; a file with none of these holds no finding.
SCAN_TOKENS = tuple(f'{quote}{status.value}{quote}' for status in TaskStatus for quote in ("'", '"'))
#: A seeded line ends in this marker, naming the operand shape and then the literal the guard must report there.
_SEEDED_MARKER = re.compile(r'# seeded: (\w+) ([\w-]+)$')
#: Every operand shape the scanner reports; the seeded fixture must seed each one.
_SHAPES = ('get', 'subscript', 'name')
_STATUS_KEY = 'status'


@dataclass(frozen=True, order=True)
class Finding:
    """One task-status literal comparison: where it is, the literal, and the operand's shape."""

    path: str
    line: int
    literal: str
    shape: str

    def __str__(self) -> str:
        return f"{self.path}:{self.line} '{self.literal}' [{self.shape}]"


def _is_status_key(node: ast.AST) -> bool:
    return isinstance(node, ast.Constant) and node.value == _STATUS_KEY


def _operand_shape(node: ast.expr) -> str | None:
    """The status-holding shape *node* is spelled in, or None when it is not one."""
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == 'get'
        and node.args
        and _is_status_key(node.args[0])
    ):
        return 'get'
    if isinstance(node, ast.Subscript) and _is_status_key(node.slice):
        return 'subscript'
    if isinstance(node, ast.Name) and (node.id == _STATUS_KEY or node.id.endswith(f'_{_STATUS_KEY}')):
        return 'name'
    return None


def _task_status_literal(node: ast.expr) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value in _TASK_STATUS_VALUES:
        return node.value
    return None


def _comparisons(tree: ast.AST) -> Iterator[tuple[int, str, str]]:
    """Each ``(line, literal, shape)`` at which *tree* compares a status operand to a task-status literal."""
    for node in ast.walk(tree):
        if not isinstance(node, ast.Compare):
            continue
        lefts = [node.left, *node.comparators[:-1]]
        for operator, left, right in zip(node.ops, lefts, node.comparators, strict=True):
            if not isinstance(operator, (ast.Eq, ast.NotEq)):
                continue
            for literal_side, operand_side in ((left, right), (right, left)):
                literal = _task_status_literal(literal_side)
                shape = _operand_shape(operand_side)
                if literal is not None and shape is not None:
                    yield literal_side.lineno, literal, shape


def scan_source(source: str, *, path: Path) -> list[Finding]:
    """Every task-status literal comparison in *source*, the Python file at *path*, named repo-relative."""
    tree = ast.parse(source, filename=str(path))
    relative = path.relative_to(REPO_ROOT).as_posix()
    return sorted(Finding(relative, line, literal, shape) for line, literal, shape in _comparisons(tree))


def _seeded_lines() -> list[Finding]:
    """The seeded findings: the kit's ``marked_lines`` reads one field per marker, and this marker carries two."""
    relative = SEEDED_FIXTURE.relative_to(REPO_ROOT).as_posix()
    return [
        Finding(relative, number, marker.group(2), marker.group(1))
        for number, line in enumerate(SEEDED_FIXTURE.read_text(encoding='utf-8').splitlines(), start=1)
        if (marker := _SEEDED_MARKER.search(line)) is not None
    ]


def test_the_scanner_flags_each_seeded_comparison_and_no_control():
    expected = _seeded_lines()
    assert sorted({finding.shape for finding in expected}) == sorted(_SHAPES), (
        f'{SEEDED_FIXTURE} must seed every operand shape {_SHAPES}; '
        f'it seeds {sorted({finding.shape for finding in expected})}'
    )

    found = scan_source(SEEDED_FIXTURE.read_text(encoding='utf-8'), path=SEEDED_FIXTURE)

    assert found == expected, (
        'scanning the seeded fixture must yield exactly its seeded comparisons, at their lines:\n'
        f'  expected: {[str(f) for f in expected]}\n'
        f'  found:    {[str(f) for f in found]}'
    )


@pytest.mark.parametrize('quote', [pytest.param("'", id='single-quoted'), pytest.param('"', id='double-quoted')])
def test_the_scans_text_gate_admits_each_seeded_comparison(quote):
    lines = SEEDED_FIXTURE.read_text(encoding='utf-8').splitlines()
    seeded_code = [
        re.sub('[\'"]', quote, line[:marker.start()].strip())
        for line in lines
        if (marker := _SEEDED_MARKER.search(line))
    ]
    hidden = [code for code in seeded_code if not any(token in code for token in SCAN_TOKENS)]

    assert seeded_code, f'{SEEDED_FIXTURE} seeds no comparison'
    assert not hidden, (
        'the scan parses only files that spell a SCAN_TOKENS entry, so it could not see:\n'
        + '\n'.join(f'  {code}' for code in hidden)
    )


def test_no_task_status_literal_comparison_under_the_scan_roots():
    roots = [REPO_ROOT / root for root in SCAN_ROOTS]
    missing = [root for root, path in zip(SCAN_ROOTS, roots, strict=True) if not path.is_dir()]
    assert not missing, (
        f'scan roots {missing} are not directories under {REPO_ROOT}; a scan that reads nothing proves nothing'
    )

    findings = [
        finding
        for file in files_spelling(SCAN_TOKENS, roots)
        for finding in scan_source(file.source, path=file.path)
    ]

    assert not findings, (
        f'{len(findings)} task-status literal comparison(s) under {list(SCAN_ROOTS)}. '
        'Compare against shared.task_statuses.TaskStatus members. Where the operand holds another '
        'vocabulary, compare against that vocabulary\'s own members (e.g. '
        'orchestrator.plan_step_vocabulary.StepStatus) or rename the local to say which (D13):\n'
        + '\n'.join(f'  {finding}' for finding in findings)
    )
