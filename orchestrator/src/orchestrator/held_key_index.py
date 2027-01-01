"""An index of held lock keys by path prefix, so finding a key's conflicting holders walks no holder's keys."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Set


def _proper_ancestors(key: str) -> Iterator[str]:
    """Every ``x`` for which ``key.startswith(x + '/')``; not normalized, so an empty segment counts."""
    return (key[:at] for at, char in enumerate(key) if char == '/')


class HeldKeyIndex:
    """Answers which tasks hold a key that conflicts with a given one.

    ``shared/src/shared/locking.py::modules_conflict`` defines the rule;
    ``orchestrator/tests/test_held_key_index.py`` checks that the two agree.
    """

    def __init__(self) -> None:
        # key -> the tasks holding exactly that key.
        self._at: dict[str, set[str]] = {}
        # proper ancestor of a held key -> task -> how many of its keys lie below it.
        self._below: dict[str, Counter[str]] = {}

    def rewrite(self, task_id: str, *, before: Set[str], after: Set[str]) -> None:
        """Change *task_id*'s keys from *before* to *after*.

        ValueError, with nothing changed, when *task_id* is not indexed at a
        key it would drop.
        """
        dropped = before - after
        unknown = sorted(key for key in dropped if task_id not in self._at.get(key, ()))
        if unknown:
            raise ValueError(f'task {task_id!r} cannot drop lock keys {unknown!r}: it is not indexed at them')
        for key in dropped:
            self._drop(task_id, key)
        for key in after - before:
            self._add(task_id, key)

    def holders_conflicting_with(self, key: str) -> set[str]:
        """Every task holding *key*, a key below it, or an ancestor of it, as a new set."""
        return set(self._at.get(key, ())).union(
            self._below.get(key, ()),
            *(self._at.get(ancestor, ()) for ancestor in _proper_ancestors(key)),
        )

    def _add(self, task_id: str, key: str) -> None:
        self._at.setdefault(key, set()).add(task_id)
        for ancestor in _proper_ancestors(key):
            self._below.setdefault(ancestor, Counter())[task_id] += 1

    def _drop(self, task_id: str, key: str) -> None:
        holders = self._at[key]
        holders.remove(task_id)
        if not holders:
            del self._at[key]
        for ancestor in _proper_ancestors(key):
            counts = self._below[ancestor]
            counts[task_id] -= 1
            if not counts[task_id]:
                del counts[task_id]
            if not counts:
                del self._below[ancestor]
