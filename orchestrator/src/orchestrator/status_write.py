"""A task status write as a typed outcome, and the file-then-block step built on it.

The block-write rule the deterministic runner's tails share is stated in
``docs/deterministic-runner.md`` ("The block write").
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Protocol

from escalation.filing import (
    EscalationDraft,
    EscalationFiler,
    FilingOutcome,
    FilingPolicy,
    written_id,
)
from shared.task_statuses import TERMINAL, TaskStatus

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
    """Write *status* for *task_id*; every refusal or error comes back as a value, logged.

    A refusal reporting the row already terminal lost a race and is logged at
    INFO; every other refusal or error is logged at WARNING.
    """
    try:
        if done_provenance is None:
            await store.set_task_status(task_id, status)
        else:
            await store.set_task_status(task_id, status, done_provenance=done_provenance)
    except SetTaskStatusRejected as error:
        logger.log(
            logging.INFO if error.row_already_terminal else logging.WARNING,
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


@dataclass(frozen=True)
class FileAndBlockOutcome:
    """The filing, and the block write: None when the re-read showed the task had left *expected_status*."""

    filing: FilingOutcome
    block: StatusWriteOutcome | None


async def file_and_block(
    filer: EscalationFiler, store: StatusStore, task_id: str, draft: EscalationDraft,
    policy: FilingPolicy, *, expected_status: TaskStatus, site: str,
    before_block: Callable[[], Awaitable[None]] | None = None,
) -> FileAndBlockOutcome:
    """File *draft*, run *before_block*, re-read the status, and block only a task still in *expected_status*.

    A ``FilingFailed`` propagates before anything else runs.
    """
    filing = await filer.file(draft, policy)
    if before_block is not None:
        await before_block()
    row = await store.get_task(task_id)
    observed = row.get('status') if isinstance(row, dict) else None
    if observed is not None and observed != expected_status:
        logger.info(
            'not blocking task %s at %s: status is %s, expected %s; filing %s',
            task_id, site, observed, expected_status, written_id(filing),
        )
        if observed in TERMINAL:
            await _resolve_moot(filer, filing, task_id, observed, site)
        return FileAndBlockOutcome(filing=filing, block=None)
    block = await write_status(store, task_id, TaskStatus.BLOCKED, site=site)
    if isinstance(block, Rejected) and block.error.row_already_terminal:
        await _resolve_moot(filer, filing, task_id, block.error.old_status, site)
    return FileAndBlockOutcome(filing=filing, block=block)


async def _resolve_moot(
    filer: EscalationFiler, filing: FilingOutcome, task_id: str, status: str | None, site: str,
) -> None:
    """Resolve this filing's own open record benign: its task is terminal; a failure is logged, never raised."""
    try:
        await filer.resolve_filed(
            filing,
            f'Moot: task {task_id} is already {status}, so {site} did not block it',
            resolution_class='benign', resolved_by=site,
        )
    except Exception:
        logger.exception('could not resolve filing %s for terminal task %s at %s', written_id(filing), task_id, site)
