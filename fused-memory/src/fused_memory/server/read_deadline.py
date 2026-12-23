"""A server-side deadline on an MCP read tool that answers a stall with where the read stood.

``ReadDeadline.scope(operation)`` bounds a read handler's body.  When the deadline
expires, the body is cancelled and :class:`ReadDeadlineExceeded` is raised.  It carries
a :class:`ReadStall` observed at the moment of expiry: the stage then in flight (named
through :mod:`fused_memory.utils.stage_trace`), the stages already completed, how late
the loop delivered the expiry, and a cheap load reading.  The server answers with that
before the MCP client gives up on its own clock with a bare timeout.
"""
from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from fused_memory.config.schema import ServerConfig
from fused_memory.utils.stage_trace import StageTrace, stage_trace


@dataclass(frozen=True)
class ReadStall:
    """Where a deadline-bound read stood at the moment its deadline expired."""

    operation: str
    deadline_s: float
    retry_after_s: float
    elapsed_s: float
    stage: str | None
    stage_elapsed_s: float | None
    completed_stages: tuple[tuple[str, float], ...]
    asyncio_tasks: int
    threads: int

    @property
    def loop_overshoot_s(self) -> float:
        """How late the loop delivered the expiry: near 0 while awaiting, large while blocked."""
        return max(0.0, self.elapsed_s - self.deadline_s)

    def describe(self) -> str:
        where = (
            f'in stage {self.stage} (in flight {self.stage_elapsed_s:.3f}s)'
            if self.stage is not None else 'with no named stage in flight'
        )
        completed = ', '.join(f'{name} {seconds:.3f}s' for name, seconds in self.completed_stages)
        return (
            f'{self.operation} exceeded its {self.deadline_s:g}s read deadline after '
            f'{self.elapsed_s:.3f}s (loop overshoot {self.loop_overshoot_s:.3f}s) {where}; '
            f'completed stages: {completed or "none"}'
        )


class ReadDeadlineExceeded(TimeoutError):
    """A deadline-bound read did not finish in time; :attr:`stall` says where it stood."""

    def __init__(self, stall: ReadStall) -> None:
        super().__init__(stall.describe())
        self.stall = stall

    def to_error_dict(self) -> dict[str, Any]:
        """The MCP reply: the stall, plus the advice that the read is safe to retry."""
        stall = self.stall
        return {
            'error': str(self),
            'error_type': type(self).__name__,
            'operation': stall.operation,
            'stage': stall.stage,
            'stage_elapsed_s': None if stall.stage_elapsed_s is None else _rounded_seconds(stall.stage_elapsed_s),
            'elapsed_s': _rounded_seconds(stall.elapsed_s),
            'deadline_s': _rounded_seconds(stall.deadline_s),
            'loop_overshoot_s': _rounded_seconds(stall.loop_overshoot_s),
            'completed_stages': [
                {'stage': name, 'seconds': _rounded_seconds(seconds)} for name, seconds in stall.completed_stages
            ],
            'retry_safe': True,
            'retry_after_s': _rounded_seconds(stall.retry_after_s),
            'load': {'asyncio_tasks': stall.asyncio_tasks, 'threads': stall.threads},
        }


def _rounded_seconds(seconds: float) -> float:
    return round(seconds, 3)


@dataclass(frozen=True)
class ReadDeadline:
    """How long a read tool may run, and the pause its expiry reply advises before a retry."""

    deadline_s: float
    retry_after_s: float

    def __post_init__(self) -> None:
        for field_name in ('deadline_s', 'retry_after_s'):
            value = getattr(self, field_name)
            if not value > 0:
                raise ValueError(f'ReadDeadline.{field_name} must be > 0 seconds, got {value!r}')

    @classmethod
    def from_config(cls, server: ServerConfig) -> ReadDeadline:
        return cls(
            deadline_s=server.read_deadline_seconds,
            retry_after_s=server.read_retry_after_seconds,
        )

    @asynccontextmanager
    async def scope(self, operation: str) -> AsyncIterator[None]:
        """Bound the block by the deadline, raising ReadDeadlineExceeded when it expires.

        A loop callback at the deadline observes the stall and only then cancels the
        block, so the stage it was stuck in is still in flight on the trace.  Any
        exception the block raises itself passes through unchanged.
        """
        loop = asyncio.get_running_loop()
        started_at = loop.time()
        trace = StageTrace(clock=loop.time)
        timeout = asyncio.timeout(None)
        stall: ReadStall | None = None

        def expire() -> None:
            nonlocal stall
            stall = self._observe(operation, trace, started_at, loop.time())
            timeout.reschedule(loop.time())

        with stage_trace(trace):
            try:
                async with timeout:
                    expiry = loop.call_at(started_at + self.deadline_s, expire)
                    try:
                        yield
                    finally:
                        expiry.cancel()
            except TimeoutError as exc:
                if stall is None or not timeout.expired():
                    raise
                raise ReadDeadlineExceeded(stall) from exc

    def _observe(
        self, operation: str, trace: StageTrace, started_at: float, now: float,
    ) -> ReadStall:
        in_flight = trace.in_flight()
        return ReadStall(
            operation=operation,
            deadline_s=self.deadline_s,
            retry_after_s=self.retry_after_s,
            elapsed_s=now - started_at,
            stage=None if in_flight is None else in_flight[0],
            stage_elapsed_s=None if in_flight is None else now - in_flight[1],
            completed_stages=trace.completed(),
            asyncio_tasks=len(asyncio.all_tasks()),
            threads=threading.active_count(),
        )
