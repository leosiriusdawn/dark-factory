"""Log-mode evidence for whether a reify merge would have taken the harness gate (task 5417, ruling R13-D10).

It never changes a verdict. Rationale: docs/narrow-merge-gate.md; event shape:
shared/src/shared/run_events.py::EventType.merge_gate_would_take.
"""
from __future__ import annotations

from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Final

MANIFEST_PATH: Final = Path('scripts/harness-lane-paths.txt')
WOULD_TAKE_HARNESS_GATE: Final = 'harness_gate'


@dataclass(frozen=True)
class HarnessAllowlist:
    """The manifest's fnmatch globs: a path is harness when an include matches and no '!' exclusion does."""

    include: tuple[str, ...]
    exclude: tuple[str, ...]

    @classmethod
    def parse(cls, text: str) -> HarnessAllowlist:
        lines = [line.strip() for line in text.splitlines()]
        globs = [line for line in lines if line and not line.startswith('#')]
        return cls(
            include=tuple(glob for glob in globs if not glob.startswith('!')),
            exclude=tuple(glob[1:].strip() for glob in globs if glob.startswith('!')),
        )

    def admits(self, path: str) -> bool:
        if any(fnmatchcase(path, glob) for glob in self.exclude):
            return False
        return any(fnmatchcase(path, glob) for glob in self.include)


def load_allowlist(root: Path) -> HarnessAllowlist | None:
    """The manifest under *root*, or None when the project publishes none."""
    manifest = root / MANIFEST_PATH
    if not manifest.is_file():
        return None
    return HarnessAllowlist.parse(manifest.read_text(encoding='utf-8'))
