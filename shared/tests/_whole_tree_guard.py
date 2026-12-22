"""The kit of the S10 whole-tree AST guards: tree discovery, findings, seeded-fixture markers.

A whole-tree guard parses every Python file under each top-level ``*/src`` tree
and reports each offending AST shape as a ``Finding``.  It proves itself
against a seeded fixture whose lines end in a marker naming the shape the
guard must report there; ``marked_lines`` reads those markers back, so the
guard pins lines without pinning line numbers.  This kit holds only those
mechanics; each guard keeps its own scanner, fixture and shapes.

Used by ``shared/tests/test_metadata_slices_one_table.py``.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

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


def src_files() -> Iterator[tuple[Path, str]]:
    """Each Python file under every ``*/src`` tree, with the dotted name it imports as."""
    for tree in src_trees():
        for path in sorted(tree.rglob('*.py')):
            yield path, module_name(path, tree)


def marked_lines(fixture: Path, marker: re.Pattern[str]) -> list[Finding]:
    """A ``Finding`` for each line of *fixture* that *marker* matches, its group 1 as the shape."""
    relative = fixture.relative_to(REPO_ROOT).as_posix()
    return [
        Finding(relative, number, found.group(1))
        for number, line in enumerate(fixture.read_text(encoding='utf-8').splitlines(), start=1)
        if (found := marker.search(line)) is not None
    ]
