"""The park entries on each lock key, one stack per key, found by conflicting key and by owner.

Which entry may be pushed, and when one goes, is ``lock_table.py::ModuleLockTable``'s policy.
"""

from __future__ import annotations

import itertools
from collections.abc import Iterable, Iterator, Mapping
from types import MappingProxyType
from typing import NamedTuple

from orchestrator.lock_key_index import LockKeyIndex


class ParkEntry(NamedTuple):
    owner: str
    rank: int


class ParkStacks:
    """One stack of park entries per lock key, and the lookup views of them that :meth:`write` keeps."""

    def __init__(self) -> None:
        # key -> its entries, bottom to top: the last one is the active park.  No stack is empty.
        self._stacks: dict[str, tuple[ParkEntry, ...]] = {}
        # Each parked key's place in the iteration order of _stacks.
        self._arrivals: dict[str, int] = {}
        self._next_arrival = itertools.count()
        # Each parked key is a member holding itself.
        self._key_index = LockKeyIndex()
        # owner -> key -> the owner's best (lowest) rank there, top or buried.
        self._ranks: dict[str, dict[str, int]] = {}

    def write(self, key: str, stack: Iterable[ParkEntry]) -> None:
        """Replace *key*'s stack, bottom to top; an empty one removes the key."""
        before, after = self.stack(key), tuple(stack)
        self._key_index.rewrite(key, before=_member_keys(key, before), after=_member_keys(key, after))
        self._rerank(key, before, after)
        if after:
            self._stacks[key] = after
            self._arrivals.setdefault(key, next(self._next_arrival))
        elif before:
            del self._stacks[key]
            del self._arrivals[key]

    def stack(self, key: str) -> tuple[ParkEntry, ...]:
        """*key*'s entries, bottom to top; empty when nothing is parked there."""
        return self._stacks.get(key, ())

    def items(self) -> Iterator[tuple[str, tuple[ParkEntry, ...]]]:
        """Every parked key and its stack, in the order the keys were first parked."""
        return iter(self._stacks.items())

    def conflicting_tops(self, key: str) -> list[tuple[str, ParkEntry]]:
        """``(parked key, its active top)`` for every parked key that conflicts with *key*, in :meth:`items` order."""
        parked = sorted(self._key_index.members_conflicting_with(key), key=self._arrivals.__getitem__)
        return [(other, self._stacks[other][-1]) for other in parked]

    def ranks_of(self, owner: str) -> Mapping[str, int]:
        """``{key: rank}`` for every stack holding *owner* at ANY level, top or buried.

        THE single definition of "the owner already parks this key": the
        install idempotency skip, the completion remainder, ``has_parks`` and
        ``_best_park_key`` all read it, so they cannot disagree about a buried
        entry.  The rank is the owner's best (lowest) one on that key.  The
        view is of this moment: ask again after a write.
        """
        return MappingProxyType(self._ranks.get(owner, {}))

    def _rerank(self, key: str, before: tuple[ParkEntry, ...], after: tuple[ParkEntry, ...]) -> None:
        for owner in {entry.owner for entry in before}:
            ranks = self._ranks[owner]
            del ranks[key]
            if not ranks:
                del self._ranks[owner]
        for owner, rank in after:
            ranks = self._ranks.setdefault(owner, {})
            ranks[key] = min(rank, ranks.get(key, rank))


def _member_keys(key: str, stack: tuple[ParkEntry, ...]) -> frozenset[str]:
    return frozenset({key}) if stack else frozenset()
