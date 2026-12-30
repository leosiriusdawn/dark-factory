"""The kit of the S10 whole-tree AST guards: tree discovery, findings, seeded-fixture markers.

A whole-tree guard reads every Python file under its trees, parses those that
spell a name it looks for (``files_spelling``), and reports each offending AST
shape as a ``Finding``.  It proves itself
against a seeded fixture whose lines end in a marker naming the shape the
guard must report there; ``marked_lines`` reads those markers back, so the
guard pins lines without pinning line numbers.  This kit holds only those
mechanics; each guard keeps its own scanner, fixture and shapes.

Used by ``test_metadata_slices_one_table.py``, ``test_retired_files_key_unread.py``
and ``test_task_status_literals.py``, all in ``shared/tests``.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

#: The checkout this kit, and every guard importing it, scans.
REPO_ROOT = Path(__file__).resolve().parents[2]

#: The packages the S10 PRD names; the glob must reach every one, or a scan proves nothing.
REQUIRED_SRC_TREES = frozenset({
    'dashboard/src', 'escalation/src', 'fused-memory/src', 'orchestrator/src', 'shared/src',
})


@dataclass(frozen=True, order=True)
class Finding:
    """One offending shape in a scanned file: where it is, and which shape it takes."""

    path: str
    line: int
    shape: str

    def __str__(self) -> str:
        return f'{self.path}:{self.line} [{self.shape}]'


def src_trees() -> list[Path]:
    """Every top-level ``*/src`` directory of the checkout."""
    return sorted(path for path in REPO_ROOT.glob('*/src') if path.is_dir())


def missing_required_trees(trees: list[Path]) -> list[str]:
    """The required trees, repo-relative, that *trees* does not reach."""
    reached = {tree.relative_to(REPO_ROOT).as_posix() for tree in trees}
    return sorted(REQUIRED_SRC_TREES - reached)


def module_name(path: Path, tree: Path) -> str:
    """The dotted name the file at *path* imports as, under its member's ``src`` *tree*."""
    parts = list(path.relative_to(tree).with_suffix('').parts)
    if parts[-1] == '__init__':
        parts.pop()
    return '.'.join(parts)


class SourceFile(NamedTuple):
    """A Python file under a scanned tree: where it is, the dotted name it imports as, its text."""

    path: Path
    module: str
    source: str


def files_spelling(tokens: Collection[str], trees: Iterable[Path]) -> Iterator[SourceFile]:
    """Each Python file under *trees* whose text contains any of *tokens*.

    A guard parses only what this yields, so its *tokens* must be such that
    every file that can hold a finding spells at least one of them.
    """
    for tree in trees:
        for path in sorted(tree.rglob('*.py')):
            source = path.read_text(encoding='utf-8')
            if any(token in source for token in tokens):
                yield SourceFile(path, module_name(path, tree), source)


def marked_lines(fixture: Path, marker: re.Pattern[str]) -> list[Finding]:
    """A ``Finding`` for each line of *fixture* that *marker* matches, its group 1 as the shape."""
    relative = fixture.relative_to(REPO_ROOT).as_posix()
    return [
        Finding(relative, number, found.group(1))
        for number, line in enumerate(fixture.read_text(encoding='utf-8').splitlines(), start=1)
        if (found := marker.search(line)) is not None
    ]
