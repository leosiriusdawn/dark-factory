"""How the escalation package reads a task's status from the task store.

The server is handed an async lookup; the policy doors, which run inside a sync
tool, read it through the blocking :func:`blocking_task_status` bridge, which
raises whenever the store cannot answer (task 9765).
"""

from __future__ import annotations

import functools
import time
from collections.abc import Awaitable, Callable

# anyio is imported inside the two functions that use it: escalation.queue reaches
# this module through authority.py, and scripts/check_auto_consolidation.py imports
# escalation.queue on the standard library alone (python -S).

# The task statuses that moot an escalation about the task.
TERMINAL_TASK_STATUSES: frozenset[str] = frozenset({'done', 'cancelled'})

# The shape create_server takes: the task's status, or None when the store has no such task.
AsyncTaskStatusLookup = Callable[[str], Awaitable[str | None]]

# The blocking read the policy doors call: None when the store has no such task;
# raises when the store cannot answer.
TaskStatusLookup = Callable[[str], str | None]

# How long one read may take before it is a refusal.
TASK_STATUS_READ_TIMEOUT_S = 5.0

# How long one corroboration's reads may take together: a read that would start
# once it is spent is a refusal, so a cluster's reads end within it plus one
# read's timeout (25 s), well under the watcher's 60 s MCP client deadline.
CORROBORATION_BUDGET_S = 20.0


class TaskStatusUnavailable(RuntimeError):
    """The task store could not be read: no lookup is wired to this server."""


async def read_task_status(
    lookup: AsyncTaskStatusLookup, task_id: str, *, timeout_s: float,
) -> str | None:
    """*lookup*'s answer for *task_id*; TimeoutError when it takes longer than *timeout_s*."""
    import anyio

    with anyio.fail_after(timeout_s):
        return await lookup(task_id)


def blocking_task_status(
    lookup: AsyncTaskStatusLookup | None, *, timeout_s: float = TASK_STATUS_READ_TIMEOUT_S,
) -> TaskStatusLookup:
    """A blocking read of *lookup*, run on the event loop that owns it.

    The read must be called from an anyio worker thread (FastMCP runs sync tools
    on one) and raises anywhere else. With no *lookup* every read raises
    :class:`TaskStatusUnavailable`.
    """
    if lookup is None:
        def unavailable(task_id: str) -> str | None:
            raise TaskStatusUnavailable(
                f'no task-status lookup is wired to this server; cannot read task {task_id!r}'
            )

        return unavailable

    import anyio.from_thread

    def read(task_id: str) -> str | None:
        return anyio.from_thread.run(
            functools.partial(read_task_status, lookup, task_id, timeout_s=timeout_s)
        )

    return read


def within_budget(
    task_status: TaskStatusLookup, *, budget_s: float, clock: Callable[[], float] = time.monotonic,
) -> TaskStatusLookup:
    """*task_status*, raising TimeoutError for a read that would start *budget_s* or more after this call."""
    deadline = clock() + budget_s

    def read(task_id: str) -> str | None:
        if clock() >= deadline:
            raise TimeoutError(
                f'the {budget_s} s task-store read budget is spent; did not read task {task_id!r}'
            )
        return task_status(task_id)

    return read


class RecordedReads:
    """One ``resolve_issue`` call's task-store reads, replayable without touching the store (task 8477).

    :meth:`read` asks the wrapped lookup at most once per task id and records the
    answer; :meth:`replay` returns a recorded answer and raises
    :class:`TaskStatusUnavailable` for an id never read. A failed read is not
    recorded. It exists because the identity gate's re-check under
    ``escalation_id_lock`` must do no task-store I/O: :func:`blocking_task_status`
    runs each read on the event loop, and that loop takes per-id flocks inline
    (``server.promote_to_l2`` -> ``queue.add_members_to_l2``), so a read made while
    holding an id's flock could deadlock the server. Make one per call; never
    share one across calls.
    """

    def __init__(self, lookup: TaskStatusLookup) -> None:
        self._lookup = lookup
        self._answers: dict[str, str | None] = {}

    def read(self, task_id: str) -> str | None:
        """*task_id*'s status, from the lookup the first time and from the record after."""
        if task_id not in self._answers:
            self._answers[task_id] = self._lookup(task_id)
        return self._answers[task_id]

    def replay(self, task_id: str) -> str | None:
        """The status :meth:`read` recorded for *task_id*; TaskStatusUnavailable if it never read it."""
        try:
            return self._answers[task_id]
        except KeyError:
            raise TaskStatusUnavailable(
                f'task {task_id!r} was not read before the re-check, which reads no task store'
            ) from None
