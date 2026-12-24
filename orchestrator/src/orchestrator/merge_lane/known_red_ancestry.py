"""The known-red book's Ancestry port over git: answered synchronously from what a prefetch learned.

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 (K2). The book's ``cover_for`` is
synchronous and INV-8 keeps git off the loop thread, so a caller awaits :meth:`GitAncestry.prefetch`
for the pairs it is about to ask, and the book's call reads the cache. A pair never prefetched, or
whose git call failed, answers None, which covers nothing: the fail-safe side.
"""
from __future__ import annotations

from collections import OrderedDict
from collections.abc import Awaitable, Callable, Iterable

#: Pairs remembered before the oldest is forgotten.
CACHE_LIMIT = 4096

#: ``(ancestor, descendant)`` to True, False, or None when git cannot say: GitOps.is_ancestor_checked.
AskAncestry = Callable[[str, str], Awaitable[bool | None]]


class GitAncestry:
    """``is_ancestor(ancestor, descendant)`` from a bounded cache of what *ask* answered."""

    def __init__(self, ask: AskAncestry, limit: int = CACHE_LIMIT) -> None:
        self._ask = ask
        self._limit = limit
        self._known: OrderedDict[tuple[str, str], bool] = OrderedDict()

    def __call__(self, ancestor: str, descendant: str) -> bool | None:
        if ancestor == descendant:
            return True
        return self._known.get((ancestor, descendant))

    async def prefetch(self, pairs: Iterable[tuple[str, str]]) -> None:
        """Learn each uncached ``(ancestor, descendant)`` of *pairs*."""
        for pair in dict.fromkeys(pairs):
            if self(*pair) is not None:
                continue
            answer = await self._ask(*pair)
            if answer is not None:
                self._remember(pair, answer)

    def _remember(self, pair: tuple[str, str], answer: bool) -> None:
        self._known[pair] = answer
        while len(self._known) > self._limit:
            self._known.popitem(last=False)
