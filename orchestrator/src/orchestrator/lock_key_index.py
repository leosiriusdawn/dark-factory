"""An index of lock keys by path prefix, so finding the members that conflict with a key walks no member's keys."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Set


def _proper_ancestors(key: str) -> Iterator[str]:
    """Every ``x`` for which ``key.startswith(x + '/')``; not normalized, so an empty segment counts."""
    return (key[:at] for at, char in enumerate(key) if char == '/')


class LockKeyIndex:
    """Answers which members hold a key that conflicts with a given one; a member is whatever holds lock keys.

    ``shared/src/shared/locking.py::modules_conflict`` defines the rule;
    ``orchestrator/tests/test_lock_key_index.py`` checks that the two agree.
    """

    def __init__(self) -> None:
        # key -> the members holding exactly that key.
        self._at: dict[str, set[str]] = {}
        # proper ancestor of a held key -> member -> how many of its keys lie below it.
        self._below: dict[str, Counter[str]] = {}

    def rewrite(self, member: str, *, before: Set[str], after: Set[str]) -> None:
        """Change *member*'s keys from *before* to *after*.

        ValueError, with nothing changed, when *member* is not indexed at a
        key it would drop.
        """
        dropped = before - after
        unknown = sorted(key for key in dropped if member not in self._at.get(key, ()))
        if unknown:
            raise ValueError(f'member {member!r} cannot drop lock keys {unknown!r}: it is not indexed at them')
        for key in dropped:
            self._drop(member, key)
        for key in after - before:
            self._add(member, key)

    def members_conflicting_with(self, key: str) -> set[str]:
        """Every member holding *key*, a key below it, or an ancestor of it, as a new set."""
        return set(self._at.get(key, ())).union(
            self._below.get(key, ()),
            *(self._at.get(ancestor, ()) for ancestor in _proper_ancestors(key)),
        )

    def _add(self, member: str, key: str) -> None:
        self._at.setdefault(key, set()).add(member)
        for ancestor in _proper_ancestors(key):
            self._below.setdefault(ancestor, Counter())[member] += 1

    def _drop(self, member: str, key: str) -> None:
        members = self._at[key]
        members.remove(member)
        if not members:
            del self._at[key]
        for ancestor in _proper_ancestors(key):
            counts = self._below[ancestor]
            counts[member] -= 1
            if not counts[member]:
                del counts[member]
            if not counts:
                del self._below[ancestor]
