"""Holds the files of a task no workflow runs while its merge request or rejoin stamp owns them, and ends each hold when its owner does.

At start-up it restores the hold of each task whose recovered merge request
(task 10093) or rejoin stamp (plans/one-merge-request-per-task-prd.md D19)
owns it. When a merge is submitted for a task no workflow holds, it takes the
task's free keys for that request (:meth:`RecoveredMergeHolds.take_for_merge`,
task 10214); a contested key is named, never waited for.
"""

from __future__ import annotations

import enum
import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Protocol

from shared.merge_rejoin_record import RejoinStamp
from shared.task_statuses import TaskStatus

from orchestrator.attempt_register import AttemptOrigin
from orchestrator.event_store import EventType
from orchestrator.module_charter import derive_modules
from orchestrator.restored_hold import RestoredHold, RestoredHoldKind

if TYPE_CHECKING:
    from orchestrator.event_store import EventStore
    from orchestrator.lock_table import UncontestedAcquisition
    from orchestrator.pin_reservation import Blocker

logger = logging.getLogger(__name__)

__all__ = [
    'HoldShortfall',
    'HoldTasks',
    'LockRestoreReason',
    'OverdueRejoin',
    'RecoveredMergeHolds',
    'RestorableRequest',
    'STAMP_HOLD_STATUSES',
    'SubmittedRequest',
]


class LockRestoreReason(enum.StrEnum):
    """The ``reason`` of a ``lock_acquired`` that restores a hold."""

    RECOVERED_MERGE = 'recovered_merge'
    REJOIN_STAMP = 'rejoin_stamp'
    SUBMITTED_MERGE = 'submitted_merge'


class HoldShortfall(enum.StrEnum):
    """The ``cause`` of a ``recovered_merge_hold_incomplete``: why the task holds less than its journalled keys."""

    CONTESTED = 'contested'
    STATUS_UNREAD = 'status_unread'
    STAMPS_UNREAD = 'stamps_unread'
    RAISED = 'raised'

_STAMP_VOID_STATUSES: frozenset[str] = frozenset({TaskStatus.DONE, TaskStatus.CANCELLED})
#: The statuses whose task keeps the hold its rejoin stamp owns: all but done and cancelled.
STAMP_HOLD_STATUSES: tuple[str, ...] = tuple(sorted(s for s in TaskStatus if s not in _STAMP_VOID_STATUSES))


@dataclass(frozen=True)
class _RequestOwner:
    request_id: str

    kind = RestoredHoldKind.RECOVERED_REQUEST
    attempt_origin = AttemptOrigin.RECOVERED_REQUEST
    waiting_since = None


@dataclass(frozen=True)
class _SubmittedOwner:
    """A merge request submitted for a task no workflow held: a sealed hand carry."""

    request_id: str

    kind = RestoredHoldKind.SUBMITTED_REQUEST
    attempt_origin = AttemptOrigin.HAND_CARRY
    waiting_since = None


@dataclass(frozen=True)
class _StampOwner:
    stamp: RejoinStamp

    kind = RestoredHoldKind.WAITING_FOR_START
    attempt_origin = AttemptOrigin.REJOIN_STAMP

    @property
    def request_id(self) -> str:
        return self.stamp.request_id

    @property
    def waiting_since(self) -> datetime:
        return datetime.fromisoformat(self.stamp.stamped_at)


_Owner = _RequestOwner | _SubmittedOwner | _StampOwner


@dataclass(frozen=True)
class _SettledRequest:
    """A recovered request that settled while a claim was on its task's restored hold; the hold is released once that claim is refused."""

    request_id: str


@dataclass(frozen=True)
class OverdueRejoin:
    """A stamp-owned hold whose task has waited longer than the rejoin wait bound for its dispatch."""

    task_id: str
    stamp: RejoinStamp
    age_secs: float


class _Outcome(Protocol):
    def done(self) -> bool: ...


class RestorableRequest(Protocol):
    @property
    def task_id(self) -> str: ...
    @property
    def request_id(self) -> str: ...
    @property
    def task_files(self) -> list[str] | None: ...
    @property
    def held_lock_keys(self) -> tuple[str, ...]:
        """The lock keys the request recorded as taken for its task at intake (task 10214); empty when none."""
        ...
    @property
    def result(self) -> _Outcome: ...


@dataclass(frozen=True)
class _Wanted:
    """A recovered request, the keys its hold restores, and whether the request recorded them."""

    request: RestorableRequest
    keys: list[str]
    recorded: bool


class SubmittedRequest(Protocol):
    @property
    def task_id(self) -> str: ...
    @property
    def request_id(self) -> str: ...


class HoldTasks(Protocol):
    """What restoring and ending a hold needs of the task store; the Scheduler is one."""

    def is_dispatched(self, tid: str, /) -> bool: ...
    def held_lock_keys(self, tid: str, /) -> frozenset[str]: ...

    async def get_statuses(
        self, ids: list[str] | None = ...,
    ) -> tuple[dict[str, str], Exception | None]: ...
    def restore_hold(
        self, task_id: str, modules: list[str], /, *, reason: str, kind: RestoredHoldKind,
        attempt_origin: AttemptOrigin, waiting_since: datetime | None = ...,
    ) -> UncontestedAcquisition: ...
    def restored_hold(self, tid: str, /) -> RestoredHold | None: ...
    def mark_restored_hold_waiting(self, task_id: str, since: datetime, /) -> bool: ...
    def release_restored_hold(self, task_id: str, /) -> bool: ...
    async def flush_state_snapshot(self) -> None: ...


class RecoveredMergeHolds:
    """Which task's locks are the restored hold of which recovered request or rejoin stamp."""

    def __init__(
        self, tasks: HoldTasks, *, lock_depth: int, event_store: EventStore | None,
    ) -> None:
        self._tasks = tasks
        self._lock_depth = lock_depth
        self._event_store = event_store
        self._owners: dict[str, _Owner | _SettledRequest] = {}

    def holds(self, task_id: str, request_id: str) -> bool:
        """True while *task_id*'s locks are this request's restored hold, never again once it was dispatched."""
        return (
            self._owned_by_request(task_id, request_id)
            and self._tasks.restored_hold(task_id) is not None
        )

    def keys_for(self, task_id: str, files: list[str]) -> list[str]:
        """The lock keys of *task_id*'s *files*: the one home of a hold's key derivation."""
        return list(derive_modules(files, self._lock_depth, task_id=task_id))

    def may_take_for_merge(self, task_id: str) -> bool:
        """True when a submitted merge may take or inherit *task_id*'s hold: the task is
        not dispatched, and it holds nothing or only another merge request's live hold.

        Not the negation of ``Scheduler.is_workflow_held``: a hold a rejoin stamp
        owns is no workflow's, yet is owed a start, so a merge may not take it
        (False here); and a task whose workflow was cancelled recently but holds
        no keys may be taken (True here) though ``is_workflow_held`` is True.
        """
        if self._tasks.is_dispatched(task_id):
            return False
        if not self._tasks.held_lock_keys(task_id):
            return True
        return (
            isinstance(self._owners.get(task_id), _RequestOwner | _SubmittedOwner)
            and self._tasks.restored_hold(task_id) is not None
        )

    def take_for_merge(self, request: SubmittedRequest, keys: list[str]) -> UncontestedAcquisition:
        """Take *keys*' free ones for *request*'s task until the request resolves; name the rest.

        The hold is a sealed hand-carry attempt created before the keys are
        counted (``Scheduler.restore_hold``). A hold the task already has from
        an earlier request passes to *request*, so the earlier one's release
        is a no-op. Synchronous: the caller's :meth:`may_take_for_merge` check
        and this take cannot interleave. A contested key is logged, not
        reported as a restore shortfall: nothing was promised for it.
        """
        tid = request.task_id
        acquisition = self._tasks.restore_hold(
            tid, keys, reason=LockRestoreReason.SUBMITTED_MERGE,
            kind=RestoredHoldKind.SUBMITTED_REQUEST, attempt_origin=AttemptOrigin.HAND_CARRY,
        )
        if self._tasks.restored_hold(tid) is not None:
            self._owners[tid] = _SubmittedOwner(request.request_id)
        if acquisition.acquired:
            logger.info(
                'Task %s took %s for submitted merge request %s',
                tid, list(acquisition.acquired), request.request_id,
            )
        if acquisition.contested:
            logger.info(
                'Task %s did not take %s for submitted merge request %s: held by %s',
                tid, [blocker.module for blocker in acquisition.contested], request.request_id,
                sorted({blocker.owner for blocker in acquisition.contested}),
            )
        return acquisition

    def _owned_by_request(self, task_id: str, request_id: str) -> bool:
        """True when a merge request, recovered or submitted, of *request_id* owns *task_id*'s hold."""
        owner = self._owners.get(task_id)
        return isinstance(owner, _RequestOwner | _SubmittedOwner) and owner.request_id == request_id

    def release(self, task_id: str, request_id: str) -> None:
        """End this request's restored hold; a task dispatched since keeps whatever its workflows left.

        Under a claim still being confirmed, the hold ends at the first
        :meth:`release_settled` after that claim is refused.
        """
        if not self._owned_by_request(task_id, request_id):
            return
        if not self._release_owned(task_id) and task_id in self._owners:
            self._owners[task_id] = _SettledRequest(request_id)

    def release_settled(self) -> None:
        """End each hold whose request settled under a claim, once no claim is on it; a confirmed claim keeps its workflow's locks."""
        for tid, owner in list(self._owners.items()):
            if isinstance(owner, _SettledRequest) and self._release_owned(tid):
                logger.info(
                    'Task %s: released the hold of recovered merge request %s after '
                    'the claim it settled under was refused', tid, owner.request_id,
                )

    def hand_to_stamp(self, task_id: str, request_id: str, stamp: RejoinStamp) -> None:
        """Make *stamp* the owner of this request's restored hold, which it keeps until the task is dispatched."""
        if not self._owned_by_request(task_id, request_id):
            return
        owner = _StampOwner(stamp)
        self._owners[task_id] = owner
        self._tasks.mark_restored_hold_waiting(task_id, owner.waiting_since)

    def stamp_owned(self, task_id: str) -> RejoinStamp | None:
        """The stamp that owns *task_id*'s still-undispatched hold, if one does."""
        owner = self._owners.get(task_id)
        if isinstance(owner, _StampOwner) and self._tasks.restored_hold(task_id) is not None:
            return owner.stamp
        return None

    def stamp_owned_ids(self) -> list[str]:
        return [tid for tid, owner in self._owners.items() if isinstance(owner, _StampOwner)]

    def overdue_rejoins(self, now: datetime, max_wait_secs: float) -> list[OverdueRejoin]:
        """Each stamp-owned hold, waiting for a start and under no claim, whose task has waited longer than *max_wait_secs*."""
        overdue: list[OverdueRejoin] = []
        for tid, owner in self._owners.items():
            if not isinstance(owner, _StampOwner) or not self._waits_unclaimed(tid):
                continue
            age = (now - owner.waiting_since).total_seconds()
            if age > max_wait_secs:
                overdue.append(OverdueRejoin(tid, owner.stamp, age))
        return overdue

    def forget_ended(self) -> None:
        """Drop each owner whose restored hold has ended: a confirmed start or a release ended it."""
        for tid in [tid for tid in self._owners if self._tasks.restored_hold(tid) is None]:
            del self._owners[tid]

    def release_void(self, statuses: Mapping[str, str]) -> None:
        """End each stamp-owned hold whose task *statuses* read done or cancelled: nothing is left to rejoin.

        A hold under an unconfirmed claim cannot be released yet, so it keeps
        its owner and a later pass retries it.
        """
        for tid, owner in list(self._owners.items()):
            void = isinstance(owner, _StampOwner) and statuses.get(tid) in _STAMP_VOID_STATUSES
            if void and self._release_owned(tid):
                logger.info(
                    'Task %s is %s: released the hold its rejoin stamp for %s owned',
                    tid, statuses[tid], owner.request_id,
                )

    def _release_owned(self, tid: str) -> bool:
        """Release *tid*'s restored hold and drop its owner once it has ended; True if this released it."""
        released = self._tasks.release_restored_hold(tid)
        if released or self._tasks.restored_hold(tid) is None:
            del self._owners[tid]
        return released

    def _waits_unclaimed(self, tid: str) -> bool:
        restored = self._tasks.restored_hold(tid)
        return (
            restored is not None
            and restored.kind.waits_for_start
            and restored.under_claim is None
        )

    async def restore_from_stamps(
        self, stamped: Iterable[tuple[str, RejoinStamp]] | Exception,
    ) -> None:
        """Re-take, for each task in ``STAMP_HOLD_STATUSES``, the files of the rejoin stamp no journalled request already restored.

        Never raises: a failure restores less, so start-up goes on, and emits a
        ``recovered_merge_hold_incomplete`` naming its cause.
        """
        if isinstance(stamped, Exception):
            logger.warning('Rejoin stamps could not be read: no hold restored from them (%r)', stamped)
            self._report_shortfall(
                None, None, HoldShortfall.STAMPS_UNREAD, unheld=(), error=repr(stamped),
            )
            return
        wanted = [
            (tid, _StampOwner(stamp), keys)
            for tid, stamp in stamped
            if tid not in self._owners
            and (keys := self._derive(tid, stamp.request_id, list(stamp.files))) is not None
        ]
        if not wanted:
            return
        statuses, unread = await self._read_statuses([tid for tid, _owner, _keys in wanted])
        restored = False
        for tid, owner, keys in wanted:
            if unread is not None:
                self._report_shortfall(
                    tid, owner.request_id, HoldShortfall.STATUS_UNREAD, unheld=keys, error=unread,
                )
            elif statuses.get(tid) in STAMP_HOLD_STATUSES:
                restored |= self._take_contained(tid, owner, keys, LockRestoreReason.REJOIN_STAMP)
        if restored:
            await self._flush_snapshot()

    def _derive(self, task_id: str, request_id: str, files: list[str]) -> list[str] | None:
        """*files*' lock keys, or None when there are none or deriving them raised."""
        try:
            keys = self.keys_for(task_id, files)
        except Exception as exc:
            logger.warning(
                'Task %s: deriving the lock keys for %s raised; no hold restored',
                task_id, request_id, exc_info=True,
            )
            self._report_shortfall(task_id, request_id, HoldShortfall.RAISED, unheld=(), error=repr(exc))
            return None
        return keys or None

    async def restore(self, requests: Iterable[RestorableRequest]) -> None:
        """Re-take, for each unfinished request, the files its hold owns.

        A request that recorded the keys it held at intake (``held_lock_keys``,
        task 10214) restores exactly those, whatever its task's status: it was
        submitted for a task no workflow held, so the status says nothing about
        who holds the files. Any other request restores its journalled task
        files' keys only for an in-progress task (task 10093), so only those
        requests' statuses are read, and a failed read costs only them.

        Never raises: a failure restores less, so start-up goes on, and emits a
        ``recovered_merge_hold_incomplete`` naming its cause for each request it cost.
        """
        wanted = self._wanted(requests)
        if not wanted:
            return
        unrecorded = [w.request.task_id for w in wanted if not w.recorded]
        statuses, unread = await self._read_statuses(unrecorded) if unrecorded else ({}, None)
        restored = False
        for w in wanted:
            request = w.request
            if not w.recorded and unread is not None:
                self._report_shortfall(
                    request.task_id, request.request_id, HoldShortfall.STATUS_UNREAD,
                    unheld=w.keys, error=unread,
                )
                continue
            restorable = (
                self._unfinished(request) if w.recorded
                else self._restorable(request, statuses.get(request.task_id))
            )
            if restorable:
                restored |= self._take_contained(
                    request.task_id, _RequestOwner(request.request_id), w.keys,
                    LockRestoreReason.RECOVERED_MERGE,
                )
        if restored:
            await self._flush_snapshot()

    def _wanted(self, requests: Iterable[RestorableRequest]) -> list[_Wanted]:
        """Each unfinished request with its keys: the recorded ones verbatim, else its task files' keys."""
        wanted: list[_Wanted] = []
        for request in requests:
            recorded = list(request.held_lock_keys)
            keys = recorded or self._derive(
                request.task_id, request.request_id, request.task_files or [],
            )
            if keys and not request.result.done():
                wanted.append(_Wanted(request, keys, recorded=bool(recorded)))
        return wanted

    async def _read_statuses(self, ids: list[str]) -> tuple[dict[str, str], str | None]:
        """The tasks' statuses, and the read's error when they could not be read."""
        try:
            statuses, error = await self._tasks.get_statuses(ids)
        except Exception as exc:
            logger.warning(
                'Reading the statuses of recovered merge requests\' tasks %s raised; '
                'no hold restored', ids, exc_info=True,
            )
            return {}, repr(exc)
        if error is not None:
            logger.warning(
                'Reading the statuses of recovered merge requests\' tasks %s failed '
                '(%r); no hold restored', ids, error,
            )
            return {}, repr(error)
        return statuses, None

    def _restorable(self, request: RestorableRequest, status: str | None) -> bool:
        """True for an in-progress task's unfinished request that recorded no keys."""
        if status != TaskStatus.IN_PROGRESS:
            logger.info(
                'Task %s is %s, not in progress: recovered merge request %s '
                'restores no hold', request.task_id, status, request.request_id,
            )
            return False
        return self._unfinished(request)

    def _unfinished(self, request: RestorableRequest) -> bool:
        if request.result.done():
            logger.info(
                'Recovered merge request %s finalized while statuses were read: '
                'task %s restores no hold', request.request_id, request.task_id,
            )
            return False
        return True

    def _take_contained(
        self, tid: str, owner: _Owner, keys: list[str], reason: LockRestoreReason,
    ) -> bool:
        try:
            return self._take(tid, owner, keys, reason)
        except Exception as exc:
            logger.warning(
                'Task %s: restoring the hold %s owns raised', tid, owner.request_id, exc_info=True,
            )
            self._report_shortfall(
                tid, owner.request_id, HoldShortfall.RAISED, unheld=keys, error=repr(exc),
            )
            return False

    def _take(self, tid: str, owner: _Owner, keys: list[str], reason: LockRestoreReason) -> bool:
        acquisition = self._tasks.restore_hold(
            tid, keys, reason=reason, kind=owner.kind, attempt_origin=owner.attempt_origin,
            waiting_since=owner.waiting_since,
        )
        if acquisition.acquired:
            self._owners[tid] = owner
            logger.info(
                'Task %s re-took %s for %s (%s)',
                tid, list(acquisition.acquired), owner.request_id, reason.value,
            )
        if acquisition.contested:
            unheld = list(dict.fromkeys(blocker.module for blocker in acquisition.contested))
            logger.warning(
                'Task %s could not re-take %s for %s: another task holds or parks them',
                tid, unheld, owner.request_id,
            )
            self._report_shortfall(
                tid, owner.request_id, HoldShortfall.CONTESTED, unheld=unheld,
                restored=acquisition.acquired, blockers=acquisition.contested,
            )
        return bool(acquisition.acquired)

    def _report_shortfall(
        self, task_id: str | None, request_id: str | None, cause: HoldShortfall, *,
        unheld: Sequence[str], restored: Sequence[str] = (),
        blockers: Sequence[Blocker] = (), error: str | None = None,
    ) -> None:
        if self._event_store is None:
            return
        self._event_store.emit(
            EventType.recovered_merge_hold_incomplete,
            task_id=task_id,
            data={
                'request_id': request_id,
                'cause': cause,
                'restored': sorted(restored),
                'unheld': sorted(unheld),
                'blockers': [blocker.as_payload() for blocker in blockers],
                'error': error,
            },
        )

    async def _flush_snapshot(self) -> None:
        try:
            await self._tasks.flush_state_snapshot()
        except Exception:
            logger.warning(
                'Flushing the scheduler snapshot after restoring recovered merge '
                'holds raised', exc_info=True,
            )
