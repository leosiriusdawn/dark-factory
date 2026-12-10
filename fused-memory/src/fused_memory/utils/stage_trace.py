"""Name which stage of a call is in flight, so a deadline can report where a call stalled.

A :class:`StageTrace` is made active for the current context by :func:`stage_trace`.
Code anywhere below that context marks its own stages with :func:`mark_stage`, which
is a no-op when no trace is active.  The active trace rides a ContextVar, so a task
spawned inside the block marks into the same trace.
"""
from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar


class StageTrace:
    """Recorder for one call's stages: the in-flight stack and the completed durations."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._in_flight: list[tuple[str, float]] = []
        self._completed: list[tuple[str, float]] = []

    def in_flight(self) -> tuple[str, float] | None:
        """The latest-started stage still running, as (name, started_at), or None."""
        return self._in_flight[-1] if self._in_flight else None

    def completed(self) -> tuple[tuple[str, float], ...]:
        """Every finished stage as (name, seconds), in completion order."""
        return tuple(self._completed)

    @contextmanager
    def _stage(self, name: str) -> Iterator[None]:
        entry = (name, self._clock())
        self._in_flight.append(entry)
        try:
            yield
        finally:
            self._in_flight.remove(entry)
            self._completed.append((name, self._clock() - entry[1]))


_ACTIVE: ContextVar[StageTrace | None] = ContextVar('active_stage_trace', default=None)


@contextmanager
def stage_trace(trace: StageTrace) -> Iterator[StageTrace]:
    """Make *trace* the active trace for the current context until the block exits."""
    token = _ACTIVE.set(trace)
    try:
        yield trace
    finally:
        _ACTIVE.reset(token)


@contextmanager
def mark_stage(name: str) -> Iterator[None]:
    """Record the block as stage *name* of the active trace; do nothing without one."""
    trace = _ACTIVE.get()
    if trace is None:
        yield
        return
    with trace._stage(name):
        yield
