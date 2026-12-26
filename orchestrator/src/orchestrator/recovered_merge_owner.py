"""Owns the terminal outcome of a merge request no workflow awaits.

Two kinds of request are adopted: one recovered from the journal at startup,
whose submitting process is gone, and one submitted with a file hold for a
task no workflow held, through the ``merge_request`` MCP tool or by the
stranded verified-green reaper (task 10214,
``orchestrator/src/orchestrator/merge_hold_intake.py``). No workflow awaits
either, so this owner turns its outcome into the task-row and escalation
writes a waiting workflow would have made, and ends the file hold. The
request's ``route`` says which door it came in by, and the L1 text names it.
"""

from __future__ import annotations

import asyncio
import enum
import functools
import logging
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Protocol

from escalation.models import Escalation
from shared.branch_names import QueuedBranch
from shared.merge_rejoin_record import MAX_REJOINS_BETWEEN_LANDINGS, RejoinKind, RejoinStamp
from shared.task_statuses import TaskStatus

from orchestrator.event_store import EventType
from orchestrator.merge_halt_escalation import (
    MERGE_HALT_STATUSES,
    MergeHaltControl,
    MergeHaltEscalationText,
    build_merge_halt_escalation_text,
    submit_halt_owning_escalation,
)
from orchestrator.merge_lane import (
    MergeBlockCategory,
    MergeOutcome,
    MergeRoute,
    is_merge_worker_shutdown,
)
from orchestrator.merge_rejoin import (
    RejoinStampUnwritten,
    RejoinStep,
    RejoinWrite,
    emit_task_rejoined_merge,
    recorded_verify_failure,
)
from orchestrator.stranded_verified_green import (
    DURABLE_MERGE_FAILURE_STATUSES,
    SUCCESS_TRANSIENT_MERGE_STATUSES,
)

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.event_store import EventStore

logger = logging.getLogger(__name__)

__all__ = [
    'AGENT_ROLE',
    'LANDED_MERGE_STATUSES',
    'EntryWaiters',
    'InFlightEntries',
    'OutcomeTasks',
    'REJOIN_ON',
    'RecoveredMergeOwner',
    'RecoveredRequest',
    'RestoredHolds',
    'ScheduleCoro',
    'Settled',
    'rejoin_kind',
]

AGENT_ROLE = 'harness-recovered-merge-owner'

LANDED_MERGE_STATUSES: frozenset[str] = frozenset({'done', 'already_merged'})

# The ``merge_lane/worker.py::reconcile_landed_row`` dispositions that leave the
# task done, or resting in a status its steward owns.
_LANDING_RECONCILED: frozenset[str] = frozenset({
    'marked_done', 'already_done_pruned', 'skipped_parked',
})

_BLOCKABLE_STATUSES: frozenset[str] = frozenset({
    TaskStatus.IN_PROGRESS, TaskStatus.PENDING,
})

REJOIN_ON: Mapping[tuple[str, MergeBlockCategory], RejoinKind] = MappingProxyType({
    **{('conflict', category): RejoinKind.CONTENT_CONFLICT for category in MergeBlockCategory},
    ('blocked', MergeBlockCategory.MERGE_NEEDS_REBASE): RejoinKind.CONTENT_CONFLICT,
    ('blocked', MergeBlockCategory.POST_MERGE_VERIFY): RejoinKind.RED_VERIFY,
})
"""The outcomes a workflow can fix, keyed by ``(MergeOutcome.status, MergeOutcome.block_category)``."""


def rejoin_kind(outcome: MergeOutcome) -> RejoinKind | None:
    if is_merge_worker_shutdown(outcome):
        return None
    return REJOIN_ON.get((outcome.status, outcome.block_category))


class RecoveredRequest(Protocol):
    @property
    def task_id(self) -> str: ...
    @property
    def request_id(self) -> str: ...
    @property
    def branch(self) -> QueuedBranch: ...
    @property
    def result(self) -> asyncio.Future[MergeOutcome]: ...
    @property
    def task_files(self) -> list[str] | None: ...
    @property
    def snapshot_tip(self) -> str | None: ...
    @property
    def route(self) -> str | None:
        """The door the request entered by (``merge_lane/types.py::MergeRoute``)."""
        ...


class RestoredHolds(Protocol):
    """The start-up file holds of recovered requests; ``recovered_merge_holds.py::RecoveredMergeHolds`` is one."""

    def holds(self, task_id: str, request_id: str, /) -> bool: ...
    def release(self, task_id: str, request_id: str, /) -> None: ...
    def hand_to_stamp(self, task_id: str, request_id: str, stamp: RejoinStamp, /) -> None: ...


class EntryWaiters(Protocol):
    """Who waits on a request's in-flight entry; ``merge_lane/types.py::_InFlightEntry`` is one."""

    def has_workflow_waiter(self) -> bool: ...


class InFlightEntries(Protocol):
    """Finds the in-flight entry a request owns; ``merge_lane/types.py::InFlightMergeRegistry`` is one."""

    def primary_entry(
        self, branch: str, future: asyncio.Future[MergeOutcome], /,
    ) -> EntryWaiters | None: ...


class OutcomeTasks(Protocol):
    """What settling needs of the task store; the Scheduler is one."""

    def is_actively_held(self, tid: str, /) -> bool: ...
    async def get_status(self, tid: str, /) -> str | None: ...
    async def clear_claim_then_set_status(self, tid: str, status: TaskStatus, /) -> None: ...
    async def stamp_rejoin_then_pend(self, tid: str, stamp: RejoinStamp, /) -> RejoinWrite:
        """Raises :class:`RejoinStampUnwritten` when the stamp did not land; any other raise came after it landed."""
        ...


class ScheduleCoro(Protocol):
    """Runs a coroutine in the background; ``Harness._schedule_coro_threadsafe`` is one."""

    def __call__(self, coro: Coroutine[Any, Any, Any], *, label: str) -> None: ...


class Settled(enum.StrEnum):
    """What :meth:`RecoveredMergeOwner.settle` did with one outcome."""

    WORKER_SHUTDOWN = 'worker_shutdown'
    LANDED = 'landed'
    LANDING_UNRECORDED = 'landing_unrecorded'
    LANDING_NOT_DONE = 'landing_not_done'
    HALTED = 'halted'
    BLOCKED = 'blocked'
    BLOCK_UNWRITTEN = 'block_unwritten'
    WORKFLOW_HELD = 'workflow_held'
    STATUS_MOVED = 'status_moved'
    TRANSIENT = 'transient'
    REJOINED = 'rejoined'
    RAISED = 'raised'


@dataclass(frozen=True)
class _BlockAttempt:
    left: str
    written: bool

    def describe(self) -> str:
        if self.written:
            return f'The task was moved {self.left} -> blocked.'
        return f'Blocking the task (from {self.left}) did not reach the store.'


@dataclass(frozen=True)
class RecoveredMergeOwner:
    """Settles each adopted request's outcome once its future finalizes.

    - Landing: *reconcile_landing* drives the landed-outbox done-write and returns
      ``merge_lane/worker.py::reconcile_landed_row``'s disposition, or None with no row.
    - Halt: a workflow attached to the request, as read from the *in_flight* entry
      captured at adopt, files the halt record itself, so the owner leaves it alone.
      Otherwise the owner files the halt-owning L1 and registers it with *merge_halt*;
      then blocks the task, or reconciles the landing for ``done_wip_recovery``, unless
      a workflow holds the task, whose row is then left to it.
    - Transient (``superseded``): left to the stranded sweep.
    - Fixable failure (:data:`REJOIN_ON`): stamps the task's ``merge_rejoin`` record,
      then pends it, so its own workflow re-enters the merge phase. At the rejoin
      bound, or when the stamp does not reach the store, it is a durable failure.
    - Durable or unclassified failure: blocks the task and files one L1 under its block category.
    - Restored hold: the file hold *holds* restored for the task at start-up
      (task 10093), or taken for it when the request was submitted (task
      10214), ends after the outcome is routed, and on a cancelled future.
      A rejoin hands it to the stamp instead, which owns it until the task is
      dispatched. The worker's shutdown outcome while *stopping* says the process is
      stopping leaves it held, for the next start to restore; mid-run, that
      outcome comes from a merger loop that restarts without re-reading the
      journal, so the hold ends and the stranded sweep can re-pend the task.

    The merge worker's shutdown outcome is not terminal: the journal keeps the
    request and the next start restores and re-adopts it, so it is left alone.
    """

    tasks: OutcomeTasks
    escalations: EscalationQueue | None
    reconcile_landing: Callable[[str], Awaitable[str | None]]
    merge_halt: MergeHaltControl | None
    in_flight: InFlightEntries
    event_store: EventStore | None = None
    holds: RestoredHolds | None = None
    stopping: Callable[[], bool] = lambda: False
    branch_tip: Callable[[RecoveredRequest], Awaitable[str | None]] | None = None

    def adopt(self, requests: Iterable[RecoveredRequest], *, schedule: ScheduleCoro) -> None:
        for request in requests:
            logger.info(
                '%s %s owns task %s until it finalizes (route %s)',
                _request_noun(request), request.request_id, request.task_id, request.route,
            )
            entry = self.in_flight.primary_entry(request.branch.bare_id, request.result)
            request.result.add_done_callback(functools.partial(
                self._on_finalized, request=request, entry=entry, schedule=schedule,
            ))

    def _on_finalized(
        self, fut: asyncio.Future[MergeOutcome], *, request: RecoveredRequest,
        entry: EntryWaiters | None, schedule: ScheduleCoro,
    ) -> None:
        try:
            if fut.cancelled():
                self._release_hold(request)
                return
            exc = fut.exception()
            outcome = (
                fut.result() if exc is None
                else MergeOutcome(status='error', reason=f'merge future raised: {exc!r}')
            )
            workflow_attached = entry is not None and entry.has_workflow_waiter()
            schedule(
                self.settle(request, outcome, workflow_attached=workflow_attached),
                label=f'{_route(request)}-merge-outcome task {request.task_id}',
            )
        except Exception:
            logger.warning(
                '%s %s for task %s: could not schedule its outcome — nothing settled',
                _request_noun(request), request.request_id, request.task_id,
                exc_info=True,
            )

    async def settle(
        self, request: RecoveredRequest, outcome: MergeOutcome, *,
        workflow_attached: bool = False,
    ) -> Settled:
        try:
            settled = await self._settle(request, outcome, workflow_attached=workflow_attached)
        except Exception:
            logger.warning(
                '%s %s for task %s: settling outcome %s raised', _request_noun(request),
                request.request_id, request.task_id, outcome.status, exc_info=True,
            )
            settled = Settled.RAISED
        else:
            logger.info(
                '%s %s for task %s finished %s: %s', _request_noun(request),
                request.request_id, request.task_id, outcome.status, settled.value,
            )
        if not self._keeps_hold(settled):
            self._release_hold(request)
        return settled

    def _keeps_hold(self, settled: Settled) -> bool:
        if settled is Settled.REJOINED:
            return True
        return settled is Settled.WORKER_SHUTDOWN and self.stopping()

    def _release_hold(self, request: RecoveredRequest) -> None:
        if self.holds is None:
            return
        try:
            self.holds.release(request.task_id, request.request_id)
        except Exception:
            logger.warning(
                'Task %s: ending the hold of %s %s raised', request.task_id,
                _request_noun(request).lower(), request.request_id, exc_info=True,
            )

    def _workflow_holds(self, request: RecoveredRequest) -> bool:
        if self.holds is not None and self.holds.holds(request.task_id, request.request_id):
            return False
        return self.tasks.is_actively_held(request.task_id)

    async def _settle(
        self, request: RecoveredRequest, outcome: MergeOutcome, *, workflow_attached: bool,
    ) -> Settled:
        if is_merge_worker_shutdown(outcome):
            return Settled.WORKER_SHUTDOWN
        tid = request.task_id
        if outcome.status in MERGE_HALT_STATUSES:
            return await self._own_halt(request, outcome, workflow_attached=workflow_attached)
        if self._workflow_holds(request):
            return Settled.WORKFLOW_HELD
        if outcome.status in LANDED_MERGE_STATUSES:
            return await self._reconcile_landing(tid)
        if outcome.status in SUCCESS_TRANSIENT_MERGE_STATUSES:
            return Settled.TRANSIENT
        kind = rejoin_kind(outcome)
        if kind is not None:
            return await self._rejoin(request, outcome, kind)
        if outcome.status not in DURABLE_MERGE_FAILURE_STATUSES:
            logger.error(
                '%s %s: UNCLASSIFIED merge status %r for task %s — treating it as a '
                'durable failure', _request_noun(request), request.request_id,
                outcome.status, tid,
            )
        return await self._block_and_escalate(request, outcome)

    async def _rejoin(
        self, request: RecoveredRequest, outcome: MergeOutcome, kind: RejoinKind,
    ) -> Settled:
        tid = request.task_id
        if await self.tasks.get_status(tid) not in _BLOCKABLE_STATUSES:
            return Settled.STATUS_MOVED
        stamp = RejoinStamp(
            request_id=request.request_id,
            outcome_kind=kind,
            reason=outcome.reason,
            tip=await self._tip(request),
            stamped_at=datetime.now(UTC).isoformat(),
            files=tuple(request.task_files or ()),
            verify_failure=recorded_verify_failure(outcome, kind),
        )
        try:
            written = await self.tasks.stamp_rejoin_then_pend(tid, stamp)
        except RejoinStampUnwritten:
            logger.warning(
                'Task %s: the rejoin stamp for %s %s did not reach the store; '
                'blocking instead', tid, _request_noun(request).lower(),
                request.request_id, exc_info=True,
            )
            return await self._block_and_escalate(request, outcome, extra_lines=(
                'The rejoin stamp did not reach the store, so the task did not '
                'rejoin its workflow.',
            ))
        except Exception:
            logger.warning(
                'Task %s: the rejoin stamp for %s %s landed, but pending the task '
                'raised; the stranded sweep pends the stamped row',
                tid, _request_noun(request).lower(), request.request_id, exc_info=True,
            )
        else:
            if written is RejoinWrite.BOUND_REACHED:
                return await self._block_and_escalate(request, outcome, extra_lines=(
                    f'The task already rejoined its workflow {MAX_REJOINS_BETWEEN_LANDINGS} '
                    'times since it last landed, the rejoin bound, so it is blocked instead.',
                ))
        self._hand_hold_to_stamp(request, stamp)
        emit_task_rejoined_merge(self.event_store, task_id=tid, stamp=stamp, step=RejoinStep.STAMPED)
        return Settled.REJOINED

    async def _tip(self, request: RecoveredRequest) -> str | None:
        if request.snapshot_tip:
            return request.snapshot_tip
        if self.branch_tip is None:
            return None
        try:
            return await self.branch_tip(request)
        except Exception:
            logger.warning(
                'Task %s: reading the branch tip for the rejoin stamp of %s %s '
                'raised; stamping no tip', request.task_id,
                _request_noun(request).lower(), request.request_id, exc_info=True,
            )
            return None

    def _hand_hold_to_stamp(self, request: RecoveredRequest, stamp: RejoinStamp) -> None:
        if self.holds is None:
            return
        try:
            self.holds.hand_to_stamp(request.task_id, request.request_id, stamp)
        except Exception:
            logger.warning(
                'Task %s: handing the hold of %s %s to its rejoin stamp raised',
                request.task_id, _request_noun(request).lower(), request.request_id,
                exc_info=True,
            )

    async def _block_and_escalate(
        self, request: RecoveredRequest, outcome: MergeOutcome, *,
        extra_lines: Iterable[str] = (),
    ) -> Settled:
        attempt = await self._block_task(request)
        if attempt is None:
            return Settled.STATUS_MOVED
        self._file_l1(request, outcome, extra_lines=(*extra_lines, attempt.describe()))
        return Settled.BLOCKED if attempt.written else Settled.BLOCK_UNWRITTEN

    async def _block_task(self, request: RecoveredRequest) -> _BlockAttempt | None:
        """Block the task unless another owner moved or holds it."""
        tid = request.task_id
        live = await self.tasks.get_status(tid)
        if live not in _BLOCKABLE_STATUSES or self._workflow_holds(request):
            return None
        try:
            await self.tasks.clear_claim_then_set_status(tid, TaskStatus.BLOCKED)
        except Exception:
            logger.warning(
                'Task %s: blocking after %s %s finished did not reach the store',
                tid, _request_noun(request).lower(), request.request_id, exc_info=True,
            )
            return _BlockAttempt(left=live, written=False)
        return _BlockAttempt(left=live, written=True)

    async def _reconcile_landing(self, tid: str) -> Settled:
        disposition = await self.reconcile_landing(tid)
        if disposition in _LANDING_RECONCILED:
            return Settled.LANDED
        if disposition is None:
            logger.info(
                'Task %s landed with no outbox row; the stranded sweep marks it '
                'done from main once the request is out of flight', tid,
            )
            return Settled.LANDING_UNRECORDED
        logger.warning(
            'Task %s landed, but the landed-outbox reconcile left it not done (%s); '
            'the stranded sweep re-checks it once the request is out of flight',
            tid, disposition,
        )
        return Settled.LANDING_NOT_DONE

    async def _own_halt(
        self, request: RecoveredRequest, outcome: MergeOutcome, *, workflow_attached: bool,
    ) -> Settled:
        if workflow_attached:
            return Settled.WORKFLOW_HELD
        tid = request.task_id
        self._file_halt_record(
            request, outcome, build_merge_halt_escalation_text(outcome.status, outcome, task_id=tid),
        )
        if self._workflow_holds(request):
            return Settled.HALTED
        if outcome.status == 'done_wip_recovery':
            await self._reconcile_landing(tid)
        else:
            await self._block_task(request)
        return Settled.HALTED

    def _halt_is_ownerless(self) -> bool:
        halt = self.merge_halt
        return halt is not None and halt.is_wip_halted and halt.halt_owner_esc_id is None

    def _file_halt_record(
        self, request: RecoveredRequest, outcome: MergeOutcome, text: MergeHaltEscalationText,
    ) -> None:
        tid = request.task_id
        if self.escalations is None:
            logger.warning(
                'Task %s: %s %s halted the merge queue (%s) with no escalation queue '
                'to file on — orphan halt; release it with unhalt_merge_queue',
                tid, _request_noun(request).lower(), request.request_id, outcome.status,
            )
            return
        if self._halt_is_ownerless():
            esc = Escalation(
                id=self.escalations.make_id(tid),
                task_id=tid,
                agent_role=AGENT_ROLE,
                severity='blocking',
                category=text.category,
                summary=text.summary[:200],
                detail=f'{text.detail}\n\n{_recovered_line(request)}',
                suggested_action='manual_intervention',
                level=1,
            )
            submit_halt_owning_escalation(self.escalations, self.merge_halt, esc)
            self._emit_created(esc, outcome, request)
            return
        halt = self.merge_halt
        owner = halt.halt_owner_esc_id if halt is not None else None
        holder = (
            f'the halt is already owned by escalation {owner}' if owner is not None
            else 'no merge halt is engaged'
        )
        self._file_l1(
            request, outcome, category='task_failure',
            extra_lines=(
                f'This outcome halts the merge queue ({text.category}), but {holder}, '
                'so no halt-category record was filed.',
                text.detail,
            ),
        )

    def _file_l1(
        self, request: RecoveredRequest, outcome: MergeOutcome, *,
        category: str | None = None, extra_lines: Iterable[str] = (),
    ) -> None:
        tid = request.task_id
        category = category or outcome.block_category.value
        if self.escalations is None or self.escalations.has_open_l1(tid, category=category):
            return
        detail_lines = [
            _recovered_line(request),
            f'status: {outcome.status}',
            f'reason: {outcome.reason}',
        ]
        if outcome.failure_category:
            detail_lines.append(f'failure_category: {outcome.failure_category}')
        if outcome.failure_cause_hint:
            detail_lines.append(f'failure_cause_hint: {outcome.failure_cause_hint}')
        detail_lines.extend(extra_lines)
        esc = Escalation(
            id=self.escalations.make_id(tid),
            task_id=tid,
            agent_role=AGENT_ROLE,
            severity='blocking',
            category=category,
            summary=(
                f'{_request_noun(request)} {request.request_id} for task {tid} '
                f'finished {outcome.status}: {outcome.reason}'
            )[:200],
            detail='\n'.join(detail_lines),
            suggested_action='investigate_and_retry',
            level=1,
        )
        self.escalations.submit(esc)
        self._emit_created(esc, outcome, request)

    def _emit_created(
        self, esc: Escalation, outcome: MergeOutcome, request: RecoveredRequest,
    ) -> None:
        if self.event_store is not None:
            self.event_store.emit(
                EventType.escalation_created,
                task_id=esc.task_id,
                data={
                    'escalation_id': esc.id,
                    'category': esc.category,
                    'severity': 'blocking',
                    'level': 1,
                    'reason': f'recovered-merge-{outcome.status}',
                },
            )
        logger.warning(
            'Filed L1 %s (%s) for task %s: %s %s finished %s', esc.id, esc.category,
            esc.task_id, _request_noun(request).lower(), request.request_id, outcome.status,
        )


_ROUTE_LINES: Mapping[str, str] = MappingProxyType({
    MergeRoute.RESTART_RECOVERY: 'was recovered from the merge journal at startup',
    MergeRoute.MCP: 'entered the merge queue through merge_request (mcp)',
    MergeRoute.STRANDED_REAPER: (
        'was submitted by the stranded verified-green reaper (stranded-reaper)'
    ),
})
"""The routes whose requests this owner adopts. An architect-desync request is
awaited by its workflow until a restart, after which it reads restart-recovery,
so it has no line; :func:`_recovered_line` falls back to naming the route."""


def _is_restart_recovery(request: RecoveredRequest) -> bool:
    return request.route in (None, MergeRoute.RESTART_RECOVERY)


def _route(request: RecoveredRequest) -> str:
    return MergeRoute.RESTART_RECOVERY if request.route is None else request.route


def _request_noun(request: RecoveredRequest) -> str:
    return 'Recovered merge request' if _is_restart_recovery(request) else 'Merge request'


def _recovered_line(request: RecoveredRequest) -> str:
    """One sentence naming the door *request* entered by, and so why no workflow awaited it."""
    route = _route(request)
    how = _ROUTE_LINES.get(route, f'entered the merge queue by route {route}')
    return (
        f'Merge request {request.request_id} for task {request.task_id} {how}, '
        'so no workflow awaited it.'
    )
