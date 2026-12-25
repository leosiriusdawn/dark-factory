"""Which ``lock_acquired`` events record a dispatch (task 12593).

The scheduler emits every ``lock_acquired`` through
``orchestrator/src/orchestrator/scheduler.py::Scheduler._emit_lock_event``. The
dispatch acquire carries no ``reason``; every other acquire (a plan refinement,
a widened implement scope, a recovered merge) names one. A reader of the event
store that needs a task's dispatches asks :func:`is_dispatch_acquire` rather
than restating that rule.
``orchestrator/tests/test_dispatch_acquire_convention.py`` pins the emit side to it.
"""

from __future__ import annotations

from collections.abc import Mapping

__all__ = ['ACQUIRE_REASON_KEY', 'is_dispatch_acquire']

ACQUIRE_REASON_KEY = 'reason'
"""The ``lock_acquired`` data key that every non-dispatch acquire carries."""


def is_dispatch_acquire(data: Mapping[str, object]) -> bool:
    """Whether a ``lock_acquired`` event's *data* records a dispatch: only a dispatch names no reason."""
    return ACQUIRE_REASON_KEY not in data
