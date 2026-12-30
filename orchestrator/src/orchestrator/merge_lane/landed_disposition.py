"""The outcome vocabulary of ``merge_lane/worker.py::reconcile_landed_row`` (task 6587).

What each arm does, and when it fires, is that function's docstring. This
module holds what the readers of a disposition decide from it: the dispatch
gate (``reconcile_landed_task``), the startup tally (``reconcile_landed_outbox``),
the harness summary line and the recovered-merge owner. It imports nothing
from the worker, so a reader can use it without loading the lane.
"""

from __future__ import annotations

import enum
from collections.abc import Mapping
from typing import Self

__all__ = [
    'LANDED_RECONCILE_ERRORS',
    'LandedDisposition',
    'format_landed_counts',
    'zeroed_landed_counts',
]


class LandedDisposition(enum.StrEnum):
    """The outcome of reconciling one landed-outbox row.

    Each member is written as ``(value, blocks_dispatch, settles_landing)``, so
    a new member must state both decisions or the module fails to import.
    *blocks_dispatch*: the dispatch gate must not hand the task to an agent,
    because its landing is recorded, or its state is unknown or under
    arbitration. *settles_landing*: a recovered landed
    merge whose row ends here leaves the task done, or resting in a status
    its steward owns.
    """

    blocks_dispatch: bool
    settles_landing: bool

    def __new__(cls, value: str, blocks_dispatch: bool, settles_landing: bool) -> Self:
        member = str.__new__(cls, value)
        member._value_ = value
        member.blocks_dispatch = blocks_dispatch
        member.settles_landing = settles_landing
        return member

    PRUNED_NOT_LANDED = ('pruned_not_landed', False, False)
    """Dispatch: the merge never reached main, so the task has not run yet."""
    MARKED_DONE = ('marked_done', True, True)
    """Hold: the reconciler just wrote the task done."""
    ALREADY_DONE_PRUNED = ('already_done_pruned', True, True)
    """Hold: the task is already done or cancelled."""
    SKIPPED = ('skipped', True, False)
    """Hold: the status read failed, so wait for the next pass rather than guess."""
    STALE_CONFLICT = ('stale_conflict', True, False)
    """Hold: the task is under provenance-conflict arbitration (task 2677)."""
    PRUNED_STALE_EVIDENCE = ('pruned_stale_evidence', False, False)
    """Dispatch: the landing predates a deliberate reopen, so the task must run again (task 13178)."""
    DELIVERED_CHECKS_WITHHELD = ('delivered_checks_withheld', False, False)
    """Dispatch: the declared capability is not on main, so an agent must deliver it; holding would strand the task (task 3057)."""
    SKIPPED_PARKED = ('skipped_parked', True, True)
    """Hold: the work landed and the task is parked, so an agent must not redo it (task 4646)."""


LANDED_RECONCILE_ERRORS = 'errors'
"""The tally key for rows whose reconcile raised; not a disposition."""


def zeroed_landed_counts() -> dict[str, int]:
    """A fresh tally: every disposition and the errors key, each at 0."""
    return {**dict.fromkeys(LandedDisposition, 0), LANDED_RECONCILE_ERRORS: 0}


def format_landed_counts(counts: Mapping[str, int]) -> str:
    """``key=n`` for every tally key, in vocabulary order; an absent key reads as 0."""
    return ' '.join(f'{key}={counts.get(key, 0)}' for key in zeroed_landed_counts())
