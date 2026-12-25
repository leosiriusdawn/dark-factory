"""shared.delivered_check_siblings — what other open tasks' delivered_checks promise to remove.

The one purpose: tell the authoring lint (``shared.delivered_check_polarity``) which paths and
lines OTHER open tasks are going to delete. ``metadata.files`` carries no delete, move or rename
declaration, so the only structured removal promise a task makes is a PRODUCER ``expect=absent``
descriptor of its own: a ``kind=path`` one deletes its paths, a ``kind=grep`` one retires the
lines its ERE matches in its scope. A substrate check removes nothing, and anything that cannot
be read exactly (a glob or magic pathspec, an ERE Python cannot translate) contributes nothing:
the never-guess direction, so a claim is never invented. ``docs/task-authoring.md`` §3.3 states
the rule the claims feed.

stdlib only, and never raises.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Final

from shared.declared_checks import (
    DELIVERED_CHECKS_METADATA_KEY,
    SUBSTRATE,
    check_role,
    declared_checks,
)
from shared.delivered_check_scope import is_literal_scope_path, path_is_under
from shared.posix_ere import compile_ere

__all__ = ['NO_SIBLINGS', 'SiblingClaims', 'sibling_claims']


@dataclass(frozen=True)
class _Deletion:
    """A ``kind=path`` ``expect=absent`` check: every entry (file or directory) is deleted."""

    task_id: str
    paths: tuple[str, ...]

    def covers(self, path: str) -> bool:
        return any(_under(path, entry) for entry in self.paths)


@dataclass(frozen=True)
class _LineRetirement:
    """A ``kind=grep`` ``expect=absent`` check: lines its ERE matches in its scope go away.

    An empty scope is the whole tree, exactly as ``git grep`` reads no pathspec.
    """

    task_id: str
    paths: tuple[str, ...]
    pattern: re.Pattern[str]

    def covers(self, path: str) -> bool:
        return not self.paths or any(_under(path, entry) for entry in self.paths)


@dataclass(frozen=True)
class SiblingClaims:
    """The removals other open tasks declare. Empty means no siblings are known."""

    deletions: tuple[_Deletion, ...] = ()
    retirements: tuple[_LineRetirement, ...] = ()

    def deleting(self, path: str) -> tuple[str, ...]:
        """Ids of the tasks that delete *path* (or a directory above it)."""
        return _ids(d.task_id for d in self.deletions if d.covers(path))

    def retiring(self, path: str, line: str) -> tuple[str, ...]:
        """Ids of the tasks that remove *line* of *path*: by deleting the file, or the line."""
        return self.retiring_lines(path, [line])[0]

    def retiring_lines(self, path: str, lines: Sequence[str]) -> list[tuple[str, ...]]:
        """:meth:`retiring` for each of *lines* of *path*, in order.

        The per-path work (which tasks delete *path*, which retirements' scope
        covers it) is done once, so only the ERE search runs per line.
        """
        deleted = [d.task_id for d in self.deletions if d.covers(path)]
        covering = [r for r in self.retirements if r.covers(path)]
        return [
            _ids([*deleted, *(r.task_id for r in covering if r.pattern.search(line))])
            for line in lines
        ]

    def without(self, task_id: str) -> SiblingClaims:
        """These claims minus task *task_id*'s own: a task is never its own sibling."""
        return SiblingClaims(
            deletions=tuple(d for d in self.deletions if d.task_id != task_id),
            retirements=tuple(r for r in self.retirements if r.task_id != task_id),
        )


#: The empty claims: no sibling is known. A module-level value so it can be
#: a keyword default without a call in the signature.
NO_SIBLINGS: Final = SiblingClaims()


def _under(path: str, entry: str) -> bool:
    """:func:`path_is_under`, blind to a trailing ``/`` on EITHER side.

    ``src/legacy`` and ``src/legacy/`` name the same directory, so a sibling
    deleting one deletes the other.
    """
    return path_is_under(path.rstrip('/'), entry.rstrip('/'))


def _ids(task_ids: Iterable[str]) -> tuple[str, ...]:
    return tuple(sorted(set(task_ids)))


def sibling_claims(rows: Iterable[tuple[object, object]]) -> SiblingClaims:
    """Build the claims from ``(task_id, raw metadata.delivered_checks value)`` pairs.

    Each value is read through :func:`shared.declared_checks.declared_checks`, so a malformed
    value contributes nothing rather than raising. Task ids are normalised to ``str``.
    """
    deletions: list[_Deletion] = []
    retirements: list[_LineRetirement] = []
    for task_id, value in rows:
        owner = str(task_id)
        for check in declared_checks({DELIVERED_CHECKS_METADATA_KEY: value}).checks:
            removal = _removal_of(owner, check)
            if isinstance(removal, _Deletion):
                deletions.append(removal)
            elif isinstance(removal, _LineRetirement):
                retirements.append(removal)
    return SiblingClaims(deletions=tuple(deletions), retirements=tuple(retirements))


def _removal_of(owner: str, check: dict[str, Any]) -> _Deletion | _LineRetirement | None:
    """The removal *check* promises, or ``None`` when it promises none that can be read exactly."""
    name = check.get('name')
    if not isinstance(name, str) or not name:
        return None
    if check.get('expect') != 'absent' or check_role(check) == SUBSTRATE:
        return None
    raw_paths = check.get('paths') or []
    if not isinstance(raw_paths, (list, tuple)):
        return None
    paths = tuple(p for p in raw_paths if is_literal_scope_path(p))
    kind = check.get('kind')
    if kind == 'path':
        return _Deletion(owner, paths) if paths else None
    if kind == 'grep':
        # Dropping an unreadable scope entry may only NARROW the claim: a scope
        # left empty would read as the whole tree.
        if raw_paths and not paths:
            return None
        pattern = check.get('pattern')
        compiled = compile_ere(pattern) if isinstance(pattern, str) and pattern else None
        return _LineRetirement(owner, paths, compiled) if compiled is not None else None
    return None
