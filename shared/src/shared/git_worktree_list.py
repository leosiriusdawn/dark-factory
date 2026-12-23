"""The entries of ``git worktree list --porcelain``, typed: one parser of that format."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class WorktreeEntry:
    """One worktree git lists; *branch* is the full ref it has checked out, None when detached or bare.

    A *prunable* worktree's directory is gone: git still lists it until
    ``git worktree prune``, but nothing is checked out there.
    """

    path: Path
    head: str | None
    branch: str | None
    detached: bool
    bare: bool
    locked: bool
    prunable: bool


def parse_worktree_list(porcelain: str) -> tuple[WorktreeEntry, ...]:
    """Every worktree in *porcelain*, in git's order."""
    return tuple(_entry(block) for block in porcelain.strip().split('\n\n') if block.strip())


def _entry(block: str) -> WorktreeEntry:
    attributes: dict[str, str] = {}
    for line in block.splitlines():
        name, _, value = line.partition(' ')
        attributes[name] = value
    return WorktreeEntry(
        path=Path(attributes['worktree']),
        head=attributes.get('HEAD'),
        branch=attributes.get('branch'),
        detached='detached' in attributes,
        bare='bare' in attributes,
        locked='locked' in attributes,
        prunable='prunable' in attributes,
    )
