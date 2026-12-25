"""The one spelling of a governed list's per-site key, for the gates here and their INV-12 declarations.

A gate in this directory names each tolerated site by a key, and
test_repo_guards_governed_lists.py declares a disposition per key. Both sides
build the key with :func:`occurrence_keys`, so a change to its shape (the
separator, or how a repeat is numbered) moves the gate and its declarations
together instead of letting them disagree silently.

A plain helper module, not a test module: a scan module cannot import a test
file, and a test file can import this.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable

__all__ = ['occurrence_keys']


def occurrence_keys(sites: Iterable[tuple[str, ...]]) -> list[str]:
    """One key per site, its parts joined with '::'; the n-th repeat of an identical site is suffixed '#<n>'."""
    seen: Counter[str] = Counter()
    keys = []
    for site in sites:
        key = '::'.join(site)
        seen[key] += 1
        keys.append(key if seen[key] == 1 else f'{key}#{seen[key]}')
    return keys
