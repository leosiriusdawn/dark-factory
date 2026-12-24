"""What the known-red book makes of an applied culprit scan.

plans/rotating-merge-test-schedule-prd.md §6.12 rows 1-2 and §7 row 23: in
``merge_known_red`` mode on, the checks the scan's root failed twice are armed
in the known-red book (source SCAN), no main-health probe runs for them, and a
release only those armed checks explain is not counted toward "released twice".
Every other mode leaves the scan as task 11052 wrote it: the probe on a failing
root, and every release counted.
"""
from __future__ import annotations

import dataclasses
from collections.abc import Sequence

from shared.merge_evidence import Check

from orchestrator.merge_lane.culprit_scan import (
    MemberVerdict,
    ScanInput,
    ScanVerdict,
    TreeRun,
    attribute,
)

__all__ = [
    'released_by_armed_only',
]


def released_by_armed_only(
    scan: ScanInput, runs: Sequence[TreeRun], verdict: ScanVerdict, armed: frozenset[Check],
) -> frozenset[str]:
    """The RELEASED members the scan would have CLEARED without its *armed* checks (and its dropped ones).

    The re-attribution goes through the engine's own ``attribute``, so the member
    rules keep one home; with no check left, a release is armed-only exactly when
    the scan was complete (task 12442's plan, design decision on armed-only releases).
    """
    released = [rid for rid, member in verdict.members.items() if member is MemberVerdict.RELEASED]
    if not armed or not released:
        return frozenset()
    rest = tuple(c for c in scan.checks if c not in armed and c not in verdict.dropped)
    if not rest:
        return frozenset(released) if scan.complete else frozenset()
    without = attribute(dataclasses.replace(scan, checks=rest), runs)
    return frozenset(rid for rid in released if without.members.get(rid) is MemberVerdict.CLEARED)
