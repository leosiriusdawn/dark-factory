"""The one owner-held claimant lease per orchestrator process, which stamps, refreshes and clears the claim columns of every task the process owns in any form.

Contract: ``plans/task-status-authority-prd.md`` C4 and
``docs/prds/claimant-invariant-enforcement.md``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol, TypeVar

from shared.asyncio_tasks import abandon_task
from shared.task_claimant import CLAIMANT_LIVENESS, compose_claimant_run_id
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


class _Claim(StrEnum):
    """What the lease knows of a held task's claim columns."""

    WORKFLOW = 'workflow'
    """A workflow owns the task; its row is expected to carry that workflow's identity."""
    PROCESS = 'process'
    """The row carries the lease identity, and that stamp is known to have landed."""
    TERMINAL = 'terminal'
    """The row is terminal, so it is never stamped."""
    UNSETTLED = 'unsettled'
    """A lease stamp was sent and did not report landing."""
    OVERRIDDEN = 'overridden'
    """A lease stamp finished after the task's workflow was built, so the workflow's identity is to be re-asserted."""


_SETTLED = frozenset({_Claim.PROCESS, _Claim.TERMINAL})
_BEATEN = frozenset({_Claim.WORKFLOW, _Claim.PROCESS})


@dataclass(frozen=True)
class _StampInFlight:
    identity: str
    call: asyncio.Task[bool]


class _RowCallFailed(Exception):
    pass


def _utc_now() -> datetime:
    return datetime.now(UTC)


class ClaimantLease:
    """Reconciles the claim columns against an ownership snapshot, and keeps their heartbeats fresh.

    A task a workflow owns keeps the identity its workflow stamped (WORKFLOW).
    Every other held task is stamped with :func:`lease_claimant_run_id`
    (PROCESS) once that stamp is known to have landed. A terminal row is never
    stamped (TERMINAL). A stamp that did not report landing leaves the task
    UNSETTLED: each reconcile retries it while the task is held and no earlier
    stamp of it is still in flight. Only WORKFLOW and PROCESS rows are beaten.

    A task no longer held is cleared. A clear that does not land (rejected,
    raised, timed out, or cut short by a cancelled reconcile) is retried by
    each later reconcile until it lands, the task is held again, or
    ``liveness_ttl_secs`` has passed since the task was released, which is
    logged at ERROR: every heartbeat on its row was computed before that
    release, so by then the claim already reads as dead. The task is cleared
    again once a stamp of it that was still in flight has finished, so a late
    stamp cannot outlive the hold.
    A lease stamp that finishes after the task's workflow was built may have
    landed on top of the identity that workflow stamped, so the next reconcile
    re-asserts the workflow's identity (OVERRIDDEN, then WORKFLOW once it
    lands). ``workflow_identity`` names the identity of a task's built
    workflow, or None while no workflow of it has been built. Only a stamp
    still in flight past ``call_timeout_secs`` is followed this way: a write
    the server applies after its caller gave up on it (a timeout inside the
    bound, or a cleanly cancelled call) is not re-asserted over.

    Every row call is bounded and abandoned, never awaited, past
    ``call_timeout_secs``, so the lock is never held across an unbounded await.
    :meth:`stop` freezes the claims rather than clearing them.
    """

    name: str = 'claimant-lease'
    stop_timeout_secs: float = _STOP_TIMEOUT_SECS

    def __init__(
        self,
        *,
        rows: ClaimantRows,
        ownership: Callable[[], Ownership],
        identity: Callable[[], str | None],
        workflow_identity: Callable[[str], str | None],
        interval_secs: float,
        call_timeout_secs: float = ROW_CALL_BOUND_SECS,
        liveness_ttl_secs: float = CLAIMANT_LIVENESS.dispatch_ttl.total_seconds(),
        now: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._rows = rows
        self._ownership = ownership
        self._identity = identity
        self._workflow_identity = workflow_identity
        self._interval_secs = interval_secs
        self._call_timeout_secs = call_timeout_secs
        self._liveness_ttl = timedelta(seconds=liveness_ttl_secs)
        self._now = now
        self._claims: dict[str, _Claim] = {}
        self._stamps_in_flight: dict[str, _StampInFlight] = {}
        self._clears_pending_since: dict[str, datetime] = {}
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
            failure_streak=None,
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
            released = self._claims.keys() - ownership.held
            for task_id in released:
                del self._claims[task_id]
            finished = self._forget_finished_stamps()
            self._record_workflow_claims(ownership.by_workflow, finished)
            self._record_pending_clears(released | (finished.keys() - ownership.held), ownership.held)
            await self._for_each(sorted(self._clears_pending_since), self._clear)
            overridden = sorted(
                task_id for task_id in ownership.by_workflow
                if self._claims.get(task_id) is _Claim.OVERRIDDEN and task_id not in self._stamps_in_flight
            )
            await self._for_each(overridden, self._reassert_workflow_identity)
            unstamped = sorted(
                task_id for task_id in ownership.held - ownership.by_workflow
                if self._claims.get(task_id) not in _SETTLED and task_id not in self._stamps_in_flight
            )
            await self._for_each(unstamped, self._stamp_with_lease_identity)

    def _record_workflow_claims(self, by_workflow: frozenset[str], finished: dict[str, str]) -> None:
        for task_id in by_workflow:
            if task_id in finished and self._overrides_its_workflow(task_id, finished[task_id]):
                self._claims[task_id] = _Claim.OVERRIDDEN
            elif self._claims.get(task_id) is not _Claim.OVERRIDDEN:
                self._claims[task_id] = _Claim.WORKFLOW

    def _record_pending_clears(self, unheld: Iterable[str], held: frozenset[str]) -> None:
        now = self._now()
        for task_id in unheld:
            self._clears_pending_since.setdefault(task_id, now)
        for task_id in held & self._clears_pending_since.keys():
            del self._clears_pending_since[task_id]

    def _overrides_its_workflow(self, task_id: str, stamped_identity: str) -> bool:
        workflow = self._workflow_identity(task_id)
        return workflow is not None and workflow != stamped_identity

    async def refresh(self) -> None:
        if self._stopped:
            return
        loop = asyncio.get_running_loop()
        started = loop.time()
        task_ids = sorted(task_id for task_id, claim in self._claims.items() if claim in _BEATEN)
        await self._for_each(task_ids, self._beat)
        elapsed = loop.time() - started
        level = logging.WARNING if elapsed > self._interval_secs / 2 else logging.DEBUG
        logger.log(level, 'claimant lease refreshed %d heartbeats in %.2fs', len(task_ids), elapsed)

    async def _clear(self, task_id: str) -> None:
        if self._stopped:
            return
        landed = False
        with contextlib.suppress(_RowCallFailed):
            landed = await self._bounded(
                task_id, asyncio.create_task(self._rows.set_task_claimant(task_id, claimant_run_id=None, heartbeat_at=None)),
            )
        pending_since = self._clears_pending_since[task_id]
        if landed:
            del self._clears_pending_since[task_id]
        elif self._now() - pending_since >= self._liveness_ttl:
            del self._clears_pending_since[task_id]
            logger.error(
                'claimant lease gave up clearing task %s, unlanded since %s; its row keeps this '
                "process's claimant, whose heartbeat has aged past the liveness TTL, until the "
                'stranded sweeps reclaim it (INV-6 status-matches-liveness)',
                task_id, pending_since.isoformat(),
            )

    async def _stamp_with_lease_identity(self, task_id: str) -> None:
        identity = self._identity()
        if identity is None:
            if not self._warned_no_identity:
                self._warned_no_identity = True
                logger.warning('claimant lease has no run identity yet; held tasks stay unstamped')
            return
        await self._stamp(task_id, identity, unconfirmed=_Claim.UNSETTLED, confirmed=_Claim.PROCESS)

    async def _reassert_workflow_identity(self, task_id: str) -> None:
        identity = self._workflow_identity(task_id)
        if identity is None:
            return
        await self._stamp(task_id, identity, unconfirmed=_Claim.OVERRIDDEN, confirmed=_Claim.WORKFLOW)

    async def _stamp(self, task_id: str, identity: str, *, unconfirmed: _Claim, confirmed: _Claim) -> None:
        if self._stopped:
            return
        try:
            status = await self._bounded(task_id, asyncio.create_task(self._rows.get_status(task_id)))
        except _RowCallFailed:
            return
        if status is None or self._stopped:
            return
        if status in TERMINAL:
            self._claims[task_id] = _Claim.TERMINAL
            return
        self._claims[task_id] = unconfirmed
        call = asyncio.create_task(
            self._rows.set_task_claimant(task_id, claimant_run_id=identity, heartbeat_at=self._beat_at()),
        )
        self._stamps_in_flight[task_id] = _StampInFlight(identity=identity, call=call)
        landed = False
        with contextlib.suppress(_RowCallFailed):
            landed = await self._bounded(task_id, call)
        if call.done():
            del self._stamps_in_flight[task_id]
        if landed:
            self._claims[task_id] = confirmed

    def _forget_finished_stamps(self) -> dict[str, str]:
        finished = {
            task_id: stamp.identity for task_id, stamp in self._stamps_in_flight.items() if stamp.call.done()
        }
        for task_id in finished:
            del self._stamps_in_flight[task_id]
        return finished

    async def _beat(self, task_id: str) -> None:
        if self._stopped or self._claims.get(task_id) not in _BEATEN:
            return
        with contextlib.suppress(_RowCallFailed):
            await self._bounded(
                task_id, asyncio.create_task(self._rows.set_task_claimant(task_id, heartbeat_at=self._beat_at())),
            )

    def _beat_at(self) -> str:
        return self._now().isoformat()

    async def _bounded(self, task_id: str, task: asyncio.Task[_T]) -> _T:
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

