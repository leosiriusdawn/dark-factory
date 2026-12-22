"""What the stored-tier readers do with a ``'pinned'`` that reached storage.

``config.py::coerce_tier`` passes the effective-only tier ``PINNED`` through
unchanged (task 9938). Every current caller of coerce_tier reads a STORED tier
and indexes a stored-tier table (``PRIORITY_RANK``, ``TIER_BASE``) with the
result, and ``PINNED`` is not a key of those tables. The write refusals keep
``'pinned'`` out of storage, but a server deployed before them, or a direct
sqlite write, can still store one. These tests pin the deliberate outcome: the
reader fails loudly with ``KeyError`` instead of ranking the row as medium.
If the contract changes (θ1 or later), these tests are the place to restate it.
"""

from __future__ import annotations

import pytest
from shared.task_priorities import PINNED

from orchestrator.pin_reservation import park_rank
from orchestrator.scheduler import Scheduler


def test_park_rank_of_a_stored_pinned_tier_raises_key_error() -> None:
    with pytest.raises(KeyError, match=PINNED):
        park_rank(PINNED)


def test_effective_priority_walk_over_a_stored_pinned_row_raises_key_error() -> None:
    tasks_by_id = {'1': {'id': '1', 'priority': PINNED, 'dependencies': []}}

    with pytest.raises(KeyError, match=PINNED):
        Scheduler._compute_effective_priorities(tasks_by_id, {}, {'1': 'pending'})
