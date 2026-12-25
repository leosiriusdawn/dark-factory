"""A hand-parked carrier's hold, which the abandoned merge-deferred sweep respects (task 13019).

An operator or skill parking a hand-carried task merge-deferred sets
``metadata.merge_carrier_hold: true`` through ``update_task``. While it is set,
``orchestrator/src/orchestrator/merge_deferred_recovery.py`` counts the task as
owned and never re-drives it. ``Scheduler.mark_done`` resets it to False when
the task goes done. The operator's view is OPERATIONS.md § "Abandoned
merge-deferred members (task 4737)".

This module is the key's one home. It sits below both readers:
``merge_deferred_recovery.py`` imports the scheduler, so the scheduler cannot
take the key from there.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final

__all__ = ['MERGE_CARRIER_HOLD_KEY', 'carrier_held']

MERGE_CARRIER_HOLD_KEY: Final = 'merge_carrier_hold'


def carrier_held(metadata: Mapping[str, Any] | None) -> bool:
    """True only when *metadata* holds the literal True under the key; a truthy look-alike does not hold."""
    if not isinstance(metadata, Mapping):
        return False
    return metadata.get(MERGE_CARRIER_HOLD_KEY) is True
