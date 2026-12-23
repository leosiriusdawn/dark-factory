"""Which repo-relative test files a flake-ledger test id names; an ambiguous id names every candidate.

A ledger id is either module-qualified (``<module>::<path>::<test>``) or module-relative (``<path>::<test>``,
the merge gate's shape). A relative id names every indexed file ending in its path, so each caller chooses its
own policy for an id that names several files or none.
"""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable


class LedgerIdIndex:
    """The files of one enumeration, indexed once by every path suffix."""

    def __init__(self, paths: Iterable[str]) -> None:
        index: defaultdict[str, set[str]] = defaultdict(set)
        enumerated: set[str] = set()
        for path in paths:
            enumerated.add(path)
            segments = path.split('/')
            for start in range(len(segments)):
                index['/'.join(segments[start:])].add(path)
        self._enumerated = frozenset(enumerated)
        self._by_suffix = {suffix: frozenset(found) for suffix, found in index.items()}

    def files_of(self, test_id: str) -> frozenset[str]:
        """Every indexed file ``test_id`` can name."""
        parts = test_id.split('::')
        if len(parts) >= 2 and not parts[0].endswith('.py') and parts[1].endswith('.py'):
            module = parts[0].strip('/')
            qualified = parts[1] if module in ('', '.') else f'{module}/{parts[1]}'
            return frozenset({qualified}) & self._enumerated
        return self._by_suffix.get(parts[0], frozenset())
