"""No module under any ``*/src`` tree reads the retired ``metadata.files_to_modify`` key.

Row 28 of contract C4 in
``plans/review-all-s10-task-write-contract-metadata-modes-success-signal-and-registry-prd.md``.
``shared.declared_files.declared_files`` is the one reader of a task's declared
files, and it reads ``metadata.files`` only.  A literal ``'files_to_modify'``
in a read position anywhere under ``*/src`` is a second reader of the retired
key, so this guard flags it.

A read position is one of these AST shapes: the first argument of a
``.get(...)``, ``.pop(...)`` or ``.setdefault(...)`` call, a subscript's slice,
the tested operand of an ``in`` / ``not in`` membership test, or an element of
a tuple, list or set literal (the ``for key in ('files', 'files_to_modify')``
loop).  Writes and
prose are not reads: a dict-literal key, a keyword argument, a docstring and a
comment never match, and neither does a read spelled through a constant such
as ``shared.declared_files.RETIRED_FILES_KEY`` or the curator's own
``curator_types.CURATOR_FILES_FIELD``.  So there is no exemption list.

The seeded fixture ``shared/tests/fixtures/retired_files_key_read_seeded.py``
pins both halves: each seeded read is found, at its line, and no negative
control is.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest

from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

REPO_ROOT = Path(__file__).resolve().parents[2]
RETIRED_KEY = 'files_to_modify'
SEEDED_FIXTURE = REPO_ROOT / 'shared' / 'tests' / 'fixtures' / 'retired_files_key_read_seeded.py'
#: A seeded line ends in this marker, naming the shape the guard must report there.
_SEEDED_MARKER = re.compile(r'# seeded: (\w+)$')
#: The mapping methods whose first argument names the key they read.
_KEY_READING_METHODS = frozenset({'get', 'pop', 'setdefault'})
#: Every read shape the guard reports, in the order the seeded fixture seeds them.
_SHAPES = ('get', 'pop', 'setdefault', 'subscript', 'membership', 'literal')

#: The packages the PRD names; the glob must reach every one, or the scan proves nothing.
_REQUIRED_SRC_TREES = frozenset({
    'dashboard/src', 'escalation/src', 'fused-memory/src', 'orchestrator/src', 'shared/src',
})


@dataclass(frozen=True, order=True)
class Finding:
    """One read of the retired key: where it is, and which read shape it takes."""

    path: str
    line: int
    shape: str

    def __str__(self) -> str:
        return f'{self.path}:{self.line} [{self.shape}]'


def _is_retired_key(node: ast.AST | None) -> bool:
    return isinstance(node, ast.Constant) and node.value == RETIRED_KEY


def _reads(tree: ast.AST) -> Iterator[tuple[int, str]]:
    """Each ``(line, shape)`` at which *tree* reads the retired key."""
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr in _KEY_READING_METHODS
            and node.args
            and _is_retired_key(node.args[0])
        ):
            yield node.args[0].lineno, node.func.attr
        elif isinstance(node, ast.Subscript) and _is_retired_key(node.slice):
            yield node.slice.lineno, 'subscript'
        elif isinstance(node, ast.Compare):
            # Operand i is the left side of operator i: ``a in b not in c`` tests a, then b.
            operands = [node.left, *node.comparators]
            for operator, operand in zip(node.ops, operands, strict=False):
                if isinstance(operator, (ast.In, ast.NotIn)) and _is_retired_key(operand):
                    yield operand.lineno, 'membership'
        elif isinstance(node, (ast.Tuple, ast.List, ast.Set)):
            for element in node.elts:
                if _is_retired_key(element):
                    yield element.lineno, 'literal'


def scan_file(path: Path) -> list[Finding]:
    """Every read of the retired key in the Python file at *path*, named repo-relative."""
    tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
    relative = path.relative_to(REPO_ROOT).as_posix()
    return sorted(Finding(relative, line, shape) for line, shape in _reads(tree))


def src_trees() -> list[Path]:
    """Every top-level ``*/src`` directory of the checkout."""
    return sorted(path for path in REPO_ROOT.glob('*/src') if path.is_dir())


def _seeded_lines() -> list[Finding]:
    relative = SEEDED_FIXTURE.relative_to(REPO_ROOT).as_posix()
    return [
        Finding(relative, number, marker.group(1))
        for number, line in enumerate(SEEDED_FIXTURE.read_text(encoding='utf-8').splitlines(), start=1)
        if (marker := _SEEDED_MARKER.search(line)) is not None
    ]


def test_the_scanner_finds_each_seeded_read_and_no_control():
    expected = _seeded_lines()
    assert [finding.shape for finding in expected] == list(_SHAPES), (
        f'the fixture must seed exactly one read per shape, in the order {_SHAPES}; '
        f'its markers say {expected}'
    )

    found = scan_file(SEEDED_FIXTURE)

    assert found == expected, (
        'scanning the seeded fixture must yield exactly its seeded reads, at their lines:\n'
        f'  expected: {[str(f) for f in expected]}\n'
        f'  found:    {[str(f) for f in found]}'
    )


def test_no_module_under_any_src_tree_reads_the_retired_key():
    trees = src_trees()
    reached = {tree.relative_to(REPO_ROOT).as_posix() for tree in trees}
    assert reached >= _REQUIRED_SRC_TREES, (
        f'the */src glob under {REPO_ROOT} missed {sorted(_REQUIRED_SRC_TREES - reached)}; '
        'a scan that never reads them proves nothing'
    )

    sources = [path for tree in trees for path in sorted(tree.rglob('*.py'))]
    findings = [finding for path in sources for finding in scan_file(path)]

    assert not findings, (
        f'{len(findings)} read(s) of the retired metadata.{RETIRED_KEY} key under */src. '
        'Read a task\'s declared files through shared.declared_files.declared_files, '
        'which reads metadata.files only; the curator\'s own field is '
        'fused_memory.middleware.curator_types.CURATOR_FILES_FIELD:\n'
        + '\n'.join(f'  {finding}' for finding in findings)
    )
