"""A task status write as a typed outcome, and the file-then-block step built on it.

The block-write rule the deterministic runner's tails share is stated in
``docs/deterministic-runner.md`` ("The block write").
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Protocol

from shared.task_statuses import TaskStatus

from orchestrator.scheduler import SetTaskStatusRejected

logger = logging.getLogger(__name__)


class StatusStore(Protocol):
    """The two task-store calls a status write needs."""

    async def get_task(self, task_id: str, /) -> dict | None: ...

    async def set_task_status(
        self, task_id: str, status: TaskStatus, /, *, done_provenance: dict | None = ...,
    ) -> None: ...


@dataclass(frozen=True)
class Written:
    """The store accepted the write."""


@dataclass(frozen=True)
class Rejected:
    """The store refused the write with a typed rejection."""

    error: SetTaskStatusRejected


@dataclass(frozen=True)
class Failed:
    """The write raised something other than a typed rejection."""

    exc: Exception


StatusWriteOutcome = Written | Rejected | Failed


async def write_status(
    store: StatusStore, task_id: str, status: TaskStatus, *, site: str,
    done_provenance: dict | None = None,
) -> StatusWriteOutcome:
    """Write *status* for *task_id*; every refusal or error comes back as a value, logged at WARNING."""
    try:
        if done_provenance is None:
            await store.set_task_status(task_id, status)
        else:
            await store.set_task_status(task_id, status, done_provenance=done_provenance)
    except SetTaskStatusRejected as error:
        logger.warning(
            'status write refused: task %s -> %s (%s) at %s: %s',
            task_id, status, error.error_code, site, error,
        )
        return Rejected(error=error)
    except Exception as exc:
        logger.warning(
            'status write failed: task %s -> %s (%s) at %s: %s',
            task_id, status, type(exc).__name__, site, exc,
        )
        return Failed(exc=exc)
    return Written()
