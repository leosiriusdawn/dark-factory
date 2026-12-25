"""How long one acquire_spec_lane waits for a ``_spec-`` lane's lock before a seed.

A FREE lane's lock is held, in practice, by a warm-lane GC re-seed. Leo ruled
on 2026-10-30 (ruling 6A) that a busy lane is waited on rather than given up
cold. The measured basis is reify's verify ledger, distinct seeds n=401 from
10-15 to 10-30: p50 148 s, p99 899 s, max 1272 s, ISO week 44 p99 1168 s; GC
re-seed holders p50 about 174 s. A cold fallback costs about +2775 s at the
median. See plans/3190-deep-canary-few-verifies-2026-10-29.md, Round 3 item 6.

The budget is ONE deadline across every lane an acquire tries. While another
FREE lane remains, a lane gets only a short wait: waiting buys nothing that
trying that FREE lane does not buy at once. The last candidate waits whatever
budget is left instead of going cold. Once the budget is spent a lane still
gets a try-lock. So the waits of one acquire sum to at most ``budget_secs``.

Each wait is handed to ``flock -w``, which parses fractional values and treats
0 as a try-lock.
"""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class SpecLaneSeedLockWait:
    budget_secs: float = 1200.0
    while_another_lane_free_secs: float = 30.0

    def __post_init__(self) -> None:
        budget_ok = math.isfinite(self.budget_secs) and self.budget_secs > 0
        short_ok = 0 <= self.while_another_lane_free_secs <= self.budget_secs
        if not (budget_ok and short_ok):
            raise ValueError(
                'SpecLaneSeedLockWait needs 0 < budget_secs, finite, and '
                '0 <= while_another_lane_free_secs <= budget_secs; got '
                f'budget_secs={self.budget_secs!r}, '
                f'while_another_lane_free_secs={self.while_another_lane_free_secs!r}'
            )

    def lane_wait(self, elapsed_secs: float, *, another_lane_free: bool) -> float:
        """The lock wait for the lane just drawn, *elapsed_secs* into the acquire."""
        remaining = max(0.0, self.budget_secs - elapsed_secs)
        if another_lane_free:
            return min(self.while_another_lane_free_secs, remaining)
        return remaining


DEFAULT_SPEC_LANE_SEED_LOCK_WAIT = SpecLaneSeedLockWait()
