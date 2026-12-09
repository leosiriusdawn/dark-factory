"""The one owner-held claimant lease per orchestrator process, which stamps, refreshes and clears the claim columns of every task the process owns in any form.

Contract: ``plans/task-status-authority-prd.md`` C4 and
``docs/prds/claimant-invariant-enforcement.md``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from collections.abc import Awaitable, Callable, Coroutine, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Protocol, TypeVar

from shared.asyncio_tasks import abandon_task
from shared.task_claimant import compose_claimant_run_id
from shared.task_statuses import TERMINAL

from orchestrator.background_service import BackgroundService, BackoffPolicy

logger = logging.getLogger(__name__)

CLAIMANT_LEASE_SESSION_ID = 'claimant-lease'
ROW_CALL_BOUND_SECS = 20.0

_ROW_CALL_CONCURRENCY = 8
_STOP_TIMEOUT_SECS = 10.0
_MAX_FAILURE_LOGS = 5

_T = TypeVar('_T')


class ClaimantRows(Protocol):
    async def get_status(self, task_id: str, /) -> str | None: ...

    async def set_task_claimant(
        self,
        task_id: str,
        /,
        *,
        claimant_run_id: str | None = ...,
        heartbeat_at: str | None = ...,
    ) -> bool: ...


@dataclass(frozen=True)
class Ownership:
    """The tasks this process holds now; every task a workflow owns is held."""

    held: frozenset[str]
    by_workflow: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'held', self.held | self.by_workflow)


def lease_claimant_run_id(run_id: str | None) -> str | None:
    if not run_id:
        return None
    return compose_claimant_run_id(run_id, CLAIMANT_LEASE_SESSION_ID, os.getpid())


class _Stamp(StrEnum):
    WORKFLOW = 'workflow'
    PROCESS = 'process'


class _RowCallFailed(Exception):
    pass


def _utc_now() -> datetime:
    return datetime.now(UTC)


class ClaimantLease:
    """Reconciles the claim columns against an ownership snapshot, and keeps their heartbeats fresh.

    A task a workflow owns keeps the identity its workflow stamped; every other
    held task is stamped with :func:`lease_claimant_run_id`, once that stamp
    lands, and each reconcile retries one that did not. A task no longer held
    is cleared. Every row call is bounded and abandoned, never
    awaited, past ``call_timeout_secs``, so the lock is never held across an
    unbounded await. :meth:`stop` freezes the claims rather than clearing them.
    """

    name: str = 'claimant-lease'
    stop_timeout_secs: float = _STOP_TIMEOUT_SECS

    def __init__(
        self,
        *,
        rows: ClaimantRows,
        ownership: Callable[[], Ownership],
        identity: Callable[[], str | None],
        interval_secs: float,
        call_timeout_secs: float = ROW_CALL_BOUND_SECS,
        now: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._rows = rows
        self._ownership = ownership
        self._identity = identity
        self._interval_secs = interval_secs
        self._call_timeout_secs = call_timeout_secs
        self._now = now
        self._stamped: dict[str, _Stamp] = {}
        self._lock = asyncio.Lock()
        self._stopped = False
        self._abandoned: set[asyncio.Task] = set()
        self._warned_no_identity = False
        self._service = BackgroundService(
            name=self.name,
            pass_fn=self.tick,
            interval_secs=interval_secs,
            backoff=BackoffPolicy(),
            stop_timeout_secs=_STOP_TIMEOUT_SECS,
            max_failure_logs=_MAX_FAILURE_LOGS,
        )

    def start(self) -> None:
        self._service.start()

    async def stop(self) -> None:
        self._stopped = True
        await self._service.stop()

    async def tick(self) -> None:
        await self.reconcile()
        await self.refresh()

    async def reconcile(self) -> None:
        if self._stopped:
            return
        async with self._lock:
            ownership = self._ownership()
            released = sorted(self._stamped.keys() - ownership.held)
            for task_id in released:
                del self._stamped[task_id]
            await self._for_each(released, self._clear)
            for task_id in ownership.by_workflow:
                self._stamped[task_id] = _Stamp.WORKFLOW
            unstamped = sorted(
                task_id for task_id in ownership.held - ownership.by_workflow
                if self._stamped.get(task_id) is not _Stamp.PROCESS
            )
            await self._for_each(unstamped, self._stamp)

    async def refresh(self) -> None:
        if self._stopped:
            return
        loop = asyncio.get_running_loop()
        started = loop.time()
        task_ids = sorted(self._stamped)
        await self._for_each(task_ids, self._beat)
        elapsed = loop.time() - started
        level = logging.WARNING if elapsed > self._interval_secs / 2 else logging.DEBUG
        logger.log(level, 'claimant lease refreshed %d heartbeats in %.2fs', len(task_ids), elapsed)

    async def _clear(self, task_id: str) -> None:
        if self._stopped:
            return
        with contextlib.suppress(_RowCallFailed):
            await self._bounded(task_id, self._rows.set_task_claimant(task_id, claimant_run_id=None, heartbeat_at=None))

    async def _stamp(self, task_id: str) -> None:
        identity = self._identity()
        if identity is None:
            if not self._warned_no_identity:
                self._warned_no_identity = True
                logger.warning('claimant lease has no run identity yet; held tasks stay unstamped')
            return
        if self._stopped:
            return
        try:
            status = await self._bounded(task_id, self._rows.get_status(task_id))
            if status is None or self._stopped:
                return
            if status not in TERMINAL:
                stamp = self._rows.set_task_claimant(task_id, claimant_run_id=identity, heartbeat_at=self._beat_at())
                if not await self._bounded(task_id, stamp):
                    return
        except _RowCallFailed:
            return
        self._stamped[task_id] = _Stamp.PROCESS

    async def _beat(self, task_id: str) -> None:
        if self._stopped or task_id not in self._stamped:
            return
        with contextlib.suppress(_RowCallFailed):
            await self._bounded(task_id, self._rows.set_task_claimant(task_id, heartbeat_at=self._beat_at()))

    def _beat_at(self) -> str:
        return self._now().isoformat()

    async def _bounded(self, task_id: str, call: Coroutine[Any, Any, _T]) -> _T:
        task = asyncio.create_task(call)
        try:
            await asyncio.wait({task}, timeout=self._call_timeout_secs)
        except asyncio.CancelledError:
            abandon_task(task, self._abandoned)
            raise
        if not task.done():
            abandon_task(task, self._abandoned)
            logger.warning(
                'claimant lease abandoned a row call for task %s after %.0fs',
                task_id, self._call_timeout_secs,
            )
            raise _RowCallFailed
        if task.cancelled():
            raise _RowCallFailed
        error = task.exception()
        if error is not None:
            logger.warning(
                'claimant lease row call for task %s failed: %s: %s',
                task_id, type(error).__name__, error,
            )
            raise _RowCallFailed from error
        return task.result()

    @staticmethod
    async def _for_each(task_ids: Iterable[str], op: Callable[[str], Awaitable[None]]) -> None:
        gate = asyncio.Semaphore(_ROW_CALL_CONCURRENCY)

        async def one(task_id: str) -> None:
            async with gate:
                await op(task_id)

        await asyncio.gather(*(one(task_id) for task_id in task_ids))

