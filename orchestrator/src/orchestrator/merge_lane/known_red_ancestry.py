"""The known-red book's Ancestry port over git: answered synchronously from what a prefetch learned.

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 (K2). The book's ``cover_for`` is
synchronous and INV-8 keeps git off the loop thread, so a caller awaits :meth:`GitAncestry.prefetch`
for the pairs it is about to ask, and the book's call reads the cache. A pair never prefetched, or
whose git call failed, answers None, which covers nothing: the fail-safe side.
"""
from __future__ import annotations

import asyncio
import logging
import subprocess
from collections import OrderedDict
from collections.abc import Iterable
from pathlib import Path

logger = logging.getLogger(__name__)

#: Pairs remembered before the oldest is forgotten.
CACHE_LIMIT = 4096

# `git merge-base --is-ancestor` answers 0 for yes and 1 for no; anything else is an error.
_IS_ANCESTOR = {0: True, 1: False}


class GitAncestry:
    """``is_ancestor(ancestor, descendant)`` for the commits of *project_root*, from a bounded cache."""

    def __init__(self, project_root: Path | str, limit: int = CACHE_LIMIT) -> None:
        self._root = Path(project_root)
        self._limit = limit
        self._known: OrderedDict[tuple[str, str], bool] = OrderedDict()

    def __call__(self, ancestor: str, descendant: str) -> bool | None:
        if ancestor == descendant:
            return True
        return self._known.get((ancestor, descendant))

    async def prefetch(self, pairs: Iterable[tuple[str, str]]) -> None:
        """Learn each uncached ``(ancestor, descendant)`` of *pairs* from git, off the loop thread."""
        for pair in dict.fromkeys(pairs):
            if self(*pair) is not None:
                continue
            answer = await asyncio.to_thread(self._ask_git, *pair)
            if answer is not None:
                self._remember(pair, answer)

    def _remember(self, pair: tuple[str, str], answer: bool) -> None:
        self._known[pair] = answer
        while len(self._known) > self._limit:
            self._known.popitem(last=False)

    def _ask_git(self, ancestor: str, descendant: str) -> bool | None:
        try:
            proc = subprocess.run(
                ['git', 'merge-base', '--is-ancestor', ancestor, descendant],
                cwd=self._root, capture_output=True, text=True, check=False, timeout=60,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            logger.warning('known-red: git could not say whether %s precedes %s: %s', ancestor, descendant, exc)
            return None
        answer = _IS_ANCESTOR.get(proc.returncode)
        if answer is None:
            logger.warning(
                'known-red: git merge-base --is-ancestor %s %s exited %d: %s',
                ancestor, descendant, proc.returncode, proc.stderr.strip(),
            )
        return answer
