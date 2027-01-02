"""Register the orchestrator's operator tools on its escalation server, through the ports they call."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from escalation.project_root_guard import project_root_mismatch
from fastmcp import FastMCP
from pydantic import BaseModel, ValidationError
from shared.branch_names import bare_queued_branch_id, canonical_queued_branch_name
from shared.git_async import run_git
from shared.task_runtime_state import (
    BuiltOnAttempt,
    QueuedWorkEntry,
    TaskRuntimeEntry,
    TaskRuntimeSnapshot,
)
from shared.task_statuses import TaskStatus

from orchestrator.agent_attempt_state import EffectOutcome
from orchestrator.agent_protocol import RequestRef
from orchestrator.agent_recovery import AbandonOrder
from orchestrator.agent_recovery_requests import (
    MALFORMED_REQUEST,
    MalformedRequest,
    abandon_order,
    effect_outcomes,
    filled,
    request_ref,
)
from orchestrator.git_ops import GitOps, InteractiveWorktreeLimitError
from orchestrator.lane_lifecycle import LaneState as DurableLaneState
from orchestrator.queued_work_view import BuiltOnView, QueuedWorkView
from orchestrator.task_runtime import TaskRuntimeState
from orchestrator.warm_lane_pool import LaneState
from orchestrator.warm_lane_status import WarmLaneStatus, read_warm_lane_status

__all__ = [
    'OPS_TOOL_NAMES',
    'HarnessOps',
    'ParkingScheduler',
    'PollingWorkflowSlots',
    'WarmLaneCensusAnswer',
    'WarmLaneRowAnswer',
    'WarmLaneStatusAnswer',
    'WorkflowSlots',
    'register_ops_tools',
]

logger = logging.getLogger(__name__)

OPS_TOOL_NAMES: frozenset[str] = frozenset({
    'claim_warm_worktree',
    'clear_verify_host_quarantine',
    'recover_agent_attempt',
    'abandon_agent_attempt',
    'get_merge_halt_status',
    'get_task_runtime_state',
    'get_warm_lane_status',
    'halt_merge_queue',
    'halt_scheduler',
    'release_warm_worktree',
    'release_workflow',
    'reload_config',
    'resume_scheduler',
    'run_agent_trial',
    'unhalt_merge_queue',
})
"""The tools :func:`register_ops_tools` registers, which ``create_server`` must be told of
(``composed_tool_names``) so its uuid-prefix guard covers them too."""

POLL_INTERVAL_SECS = 0.5
"""How often :meth:`PollingWorkflowSlots.wait_cleared` re-reads a slot's liveness."""


class WorkflowSlots(Protocol):
    """The live workflow slots, one per task.

    ``cancel`` asks the task's workflow to stop. When it returns True it has
    stamped ``scheduler.note_workflow_cancelled(task_id)``, which opens the
    reconcile grace window (R3); when it returns False there was no slot and
    nothing was stamped.
    """

    def is_active(self, task_id: str, /) -> bool: ...

    def cancel(self, task_id: str, /) -> bool: ...

    async def wait_cleared(self, task_id: str, timeout_secs: float) -> bool:
        """True once no slot is live for *task_id*; False if one still is after *timeout_secs*."""
        ...


class HarnessOps(Protocol):
    """The harness operations the operator tools delegate to."""

    def task_runtime_snapshot(self) -> list[TaskRuntimeState]: ...

    def halt_merge_queue(self, reason: str) -> dict[str, Any]: ...

    def force_unhalt_merge_queue(self, reason: str) -> dict[str, Any]: ...

    def get_merge_halt_status(self) -> dict[str, Any]: ...

    async def force_halt_scheduler(self, reason: str) -> dict[str, Any]: ...

    async def force_resume_scheduler(
        self, reason: str, pause_class: str = ...,
    ) -> dict[str, Any]: ...

    async def reload_config(self) -> dict[str, Any]: ...

    async def clear_verify_host_quarantine(self, host: str) -> dict[str, Any]: ...

    async def recover_agent_attempt(
        self, ref: RequestRef, *, operator: str, reason: str, effects: Mapping[str, EffectOutcome],
    ) -> dict[str, Any]: ...

    async def abandon_agent_attempt(self, ref: RequestRef, order: AbandonOrder) -> dict[str, Any]: ...

    async def run_agent_trial(self, host: str, role: str) -> dict[str, Any]: ...


class ParkingScheduler(Protocol):
    """The scheduler calls release_workflow parks an orphaned task through."""

    async def get_status(self, task_id: str, /) -> str | None: ...

    async def set_task_status(self, task_id: str, status: TaskStatus, /) -> dict | None: ...

    def note_workflow_cancelled(self, tid: str, /) -> None: ...


@dataclass(frozen=True)
class PollingWorkflowSlots:
    """The interim :class:`WorkflowSlots`: the harness's liveness and cancel, with a polled wait."""

    is_active: Callable[[str], bool]
    cancel: Callable[[str], bool]

    async def wait_cleared(self, task_id: str, timeout_secs: float) -> bool:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_secs
        while self.is_active(task_id):
            if loop.time() >= deadline:
                break
            await asyncio.sleep(POLL_INTERVAL_SECS)
        return not self.is_active(task_id)


def _project_queued_work(facet: QueuedWorkView | None) -> QueuedWorkEntry | None:
    """Project a task's ``QueuedWorkView`` (or None) onto the wire.

    Raises ``ValidationError`` for an edge outside the wire vocabulary; the
    caller's per-task degrade path takes it.
    """
    if facet is None:
        return None

    def edges(views: tuple[BuiltOnView, ...]) -> tuple[BuiltOnAttempt, ...]:
        return tuple(
            BuiltOnAttempt.model_validate(
                {'task_id': e.task_id, 'attempt': e.attempt, 'kind': e.kind, 'state': str(e.state)}
            )
            for e in views
        )

    return QueuedWorkEntry(
        built_on=edges(facet.built_on),
        sealed_holders={key: tuple(holders) for key, holders in facet.sealed_holders.items()},
        merge_entry_wait=edges(facet.merge_entry_wait),
    )


def _project_task_runtime_entry(s: TaskRuntimeState) -> TaskRuntimeEntry:
    """Project one ``TaskRuntimeState`` into the wire-checked ``TaskRuntimeEntry``.

    ``phase``/``lane_state`` are machine-checked ``Literal`` vocabularies on
    the wire (INV-1) but free-form ``str`` on the orchestrator source
    (``orchestrator.task_runtime.TaskRuntimeState``, produced by that
    module's ``_derive_phase``/``_LANE_STATE_MAP``). Both currently only
    ever emit values inside today's vocab, but that is not an enforced
    invariant: a value outside it degrades ONLY that one task to an honest
    per-task error entry rather than letting a single bad task's
    ``ValidationError`` take down the entire snapshot — every other task must
    still render on the dashboard. ``TaskRuntimeEntry.model_construct``
    (bypasses validation) is used for the fallback so a pathological
    double-fault still cannot raise. The ``queued_work`` facet (task 12593)
    degrades the same way.
    """
    try:
        # model_validate, not the constructor: phase and lane_state are plain
        # str here and are checked against the wire's Literal at runtime.
        return TaskRuntimeEntry.model_validate({
            'task_id': s.task_id,
            'has_worktree': s.has_worktree,
            'loops': s.loops,
            'attempts': s.attempts,
            'started': s.started,
            'lane': s.lane,
            'phase': s.phase,
            'lane_state': s.lane_state,
            'error': s.error,
            'queued_work': _project_queued_work(s.queued_work),
        })
    except ValidationError as exc:
        logger.warning(
            'get_task_runtime_state: task %r failed wire-contract validation, '
            'degrading to an honest error entry: %s',
            s.task_id, exc,
        )
        return TaskRuntimeEntry.model_construct(
            task_id=s.task_id,
            has_worktree=s.has_worktree,
            loops=None,
            attempts=None,
            started=None,
            lane=None,
            phase=None,
            lane_state=None,
            error=f'wire-contract violation: {exc}'[:200],
            queued_work=None,
        )


_NO_GIT_AUTHORITY = 'no git authority wired: this orchestrator has no GitOps'
_WARM_LANE_POOL_DISABLED = (
    'warm-lane pool disabled: git.warm_lane_pool is off or the pool size is 0'
)


class WarmLaneCensusAnswer(BaseModel):
    """The pool census on the wire; ``n_quarantined`` is None when it is unknown."""

    size: int
    n_free: int
    n_assigned_dispatched: int
    n_pinned_non_dispatched: int
    n_unknown_dispatch: int
    n_quarantined: int | None


class WarmLaneRowAnswer(BaseModel):
    """One lane on the wire; enum fields serialise as their ``.value`` strings."""

    lane: str
    state: LaneState | None
    task_id: str | None
    dispatched: bool | None
    record_state: DurableLaneState | None
    record_task_id: str | None


class WarmLaneStatusAnswer(BaseModel):
    """The one shape get_warm_lane_status answers; the defaults are the unavailable answer."""

    enabled: bool = False
    unavailable_reason: str | None = None
    census: WarmLaneCensusAnswer | None = None
    lanes: list[WarmLaneRowAnswer] = []
    records_error: str | None = None


def _warm_lane_status_unavailable(reason: str) -> dict[str, Any]:
    return WarmLaneStatusAnswer(unavailable_reason=reason).model_dump(mode='json')


def _project_warm_lane_status(status: WarmLaneStatus) -> dict[str, Any]:
    census = WarmLaneCensusAnswer.model_validate(status.census, from_attributes=True)
    if status.records_error is not None:
        # The assembler counts an unreadable record scan as 0 quarantined.
        census = census.model_copy(update={'n_quarantined': None})
    return WarmLaneStatusAnswer(
        enabled=True,
        census=census,
        lanes=[WarmLaneRowAnswer.model_validate(row, from_attributes=True) for row in status.lanes],
        records_error=status.records_error,
    ).model_dump(mode='json')


def register_ops_tools(
    mcp: FastMCP,
    *,
    ops: HarnessOps,
    slots: WorkflowSlots,
    scheduler: ParkingScheduler,
    git_ops: GitOps | None,
) -> None:
    """Register the fifteen operator tools on *mcp*, each delegating to the port it names."""

    @mcp.tool()
    async def clear_verify_host_quarantine(host: str) -> dict[str, Any]:
        """Return a benched remote verify host to this orchestrator's verify pool.

        The operator clear for a host the merge worker benched (task 6565,
        design D6): an unreachable ('ru'), gate-skew ('skew', even STICKY) or
        verdict-divergence bench.  Use it once the cause is fixed: health is
        not probed.  Refused while a verify whose cancel failed may still run
        there; an 'admission' bench also needs ensure-gate to pass.  The host's
        open bench L1s are resolved.

        Returns ``{host, cleared, quarantine_class, was_sticky, bench_reason,
        benched_since}`` (the bench the clear found, None if none) plus ``reason``
        when nothing was cleared (no merge worker, an unknown or un-benched
        host, a failing ensure-gate, or a cancelled verify that may still run).
        """
        return await ops.clear_verify_host_quarantine(host)

    @mcp.tool()
    async def recover_agent_attempt(
        request_id: str, generation: int, operator: str, reason: str, effects: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Try an unresolved remote agent attempt again now, ahead of its background recovery.

        The CLI ``orchestrator agent-host recover`` calls this while the
        orchestrator runs; ``agent-host status`` names the attempts.  A hold
        that was handed to an operator gets one more recovery window in
        *operator*'s name.  *effects* maps each open tool call to what it did,
        ``applied`` or ``not_applied``; a hold for an unknown one needs it.
        The task stays fenced until the attempt ends.

        Returns ``{request_id, generation, project_id, task_id, host, state,
        resolved, detail}``, or ``{error, code}`` when it was refused: an
        unknown or stale request, or a live workflow drives the attempt.
        """
        try:
            ref = request_ref(request_id, generation)
            filled('operator', operator)
            filled('reason', reason)
            outcomes = effect_outcomes(effects or {})
        except MalformedRequest as malformed:
            return {'error': str(malformed), 'code': MALFORMED_REQUEST}
        return await ops.recover_agent_attempt(ref, operator=operator, reason=reason, effects=outcomes)

    @mcp.tool()
    async def abandon_agent_attempt(
        request_id: str, generation: int, operator: str, reason: str, loss: str,
        termination_kind: str | None = None, termination_evidence: str | None = None,
        effects: dict[str, str] | None = None, discard_copy: bool = False,
    ) -> dict[str, Any]:
        """End an unresolved remote agent attempt without its result, which frees its task.

        The CLI ``orchestrator agent-host abandon`` calls this while the
        orchestrator runs.  *loss* says what is given up.  *termination_kind*
        (``processes_exited``, ``host_rebooted`` or ``host_isolated``) with
        *termination_evidence* shows that the old worker cannot act any more;
        it is needed unless the journal already shows it.  *effects* maps each
        open tool call to ``applied`` or ``not_applied``.  *discard_copy* also
        deletes the worker's copy, which may be the only one.

        Returns what ``recover_agent_attempt`` does; after a refusal the task
        stays fenced.
        """
        try:
            ref = request_ref(request_id, generation)
            order = abandon_order(
                operator=operator, reason=reason, loss=loss, termination_kind=termination_kind,
                termination_evidence=termination_evidence, effects=effects or {}, discard_copy=discard_copy)
        except MalformedRequest as malformed:
            return {'error': str(malformed), 'code': MALFORMED_REQUEST}
        return await ops.abandon_agent_attempt(ref, order)

    @mcp.tool()
    async def run_agent_trial(host: str, role: str) -> dict[str, Any]:
        """Try an agent host with one real run of *role*, which qualifies it for that role.

        The CLI ``orchestrator agent-host trial`` calls this while the
        orchestrator runs.  It reviews a small fixed change in a disposable
        clone, spends on a real account and lands nothing.  The host's grant may
        still be disabled.  The answer comes when the run is over, which can take
        as long as a review.

        Returns the evidence: ``{host, machine_id, role, profile, qualified,
        detail, request_id, session_id, account, verdict, cost_usd, attempts,
        spent_usd, duration_ms, transcript}``, where *spent_usd* is the cost of
        all *attempts* together, or ``{error, code}`` when it was refused before
        the host was contacted.
        """
        try:
            filled('host', host)
            filled('role', role)
        except MalformedRequest as malformed:
            return {'error': str(malformed), 'code': MALFORMED_REQUEST}
        return await ops.run_agent_trial(host, role)

    @mcp.tool()
    async def release_workflow(
        task_id: str,
        timeout_secs: int = 30,
    ) -> dict[str, Any]:
        """Soft-cancel an active workflow for ``task_id``.

        Use this when you have completed a task out-of-band (typical: marked
        it ``done`` via a manual merge in /unblock) and want the orchestrator
        to stop processing it.  The workflow re-reads task status and exits
        ``DONE`` if terminal, ``REQUEUED`` otherwise — never creates new
        escalations as a result of this call.

        Once no workflow slot is live, if the task is still ``in-progress``
        (the typical /unblock shape: an escalated task whose agent was paused)
        it is parked as ``blocked``.  This applies **whether or not a slot was
        registered when the call started**: an orphaned ``in-progress`` task
        whose lane was already reaped — ``was_active`` False — is parked too,
        and is in fact the shape most in need of the hold, since nothing else
        is stopping the scheduler from re-dispatching it.  ``blocked`` is the
        reaper-immune holding state — it stops the orchestrator from
        re-dispatching the task AND protects the worktree from the stranded-
        in-progress reconciliation sweep while the human finishes the work.
        From ``blocked`` the final ``set_task_status('done')`` after merge is
        the normal blocked→done transition.

        Returns:
            ``{released, was_active, slot_cleared, parked}``
            - ``was_active``: True if a workflow slot was registered when
              the call started.  False does NOT mean "nothing happened" — the
              park below still applies.
            - ``released``: True if the cancel request was accepted.
            - ``slot_cleared``: True if no slot is live by the end of the call
              (either it finished within ``timeout_secs``, or there was never
              one to begin with).  False also covers a slot the scheduler
              dispatched while this call was in flight.
            - ``parked``: the status the task was parked into (``'blocked'``),
              or ``None`` if no park occurred.  ``None`` means exactly one of:
              a slot was still active at the deadline, the task was not at
              ``in-progress`` (already terminal, parked elsewhere, or the
              status read failed), or the scheduler dispatched a fresh
              workflow while the status was being read (``slot_cleared`` comes
              back False in that case too).  Callers should CONFIRM the park by
              reading this field rather than assuming it.
        """
        was_active = slots.is_active(task_id)
        released = slots.cancel(task_id)
        # No early-return on `not was_active`: an orphaned task (lane already
        # reaped, no slot registered, row still 'in-progress') is exactly the
        # shape that most needs the park below.  With no slot, wait_cleared
        # answers True at once and `released` stays False.
        slot_cleared = await slots.wait_cleared(task_id, max(0, int(timeout_secs)))

        # Park the task in a reaper-immune status once the slot has cleared.
        # Only when the slot is gone (a still-live slot is already reaper-safe
        # via dispatch-table membership; parking it would race the workflow).
        # An escalated /unblock task sits at 'in-progress' with an open L1
        # while the human works; without this, release_workflow clears the
        # only sweep protection (dispatch-table membership via scheduler.release)
        # without changing the persisted status, leaving the worktree exposed
        # to the stranded-in-progress reaper.  'blocked' is the existing
        # sweep-immune state (symmetric with the already-safe blocked-task path)
        # and won't trip park-stop (threshold is 15 blocked-transitions/hour).
        parked = None
        if slot_cleared:
            current_status = await scheduler.get_status(task_id)
            if current_status == TaskStatus.IN_PROGRESS:
                if slots.is_active(task_id):
                    # Re-check liveness AFTER the status read.  `get_status` is
                    # an MCP round-trip that yields the event loop, and the
                    # Harness runs on that same loop, so the scheduler is free
                    # to dispatch task_id behind the guard above: _run_slot
                    # registers a cancel event (and calls
                    # scheduler.clear_workflow_cancel, which would wipe the
                    # grace stamp below).  A task with no slot is precisely
                    # the one the scheduler may pick up on its next tick.
                    # Parking here would write 'blocked' out from under a live
                    # agent while still reporting slot_cleared/parked as
                    # though the caller owned the task, which is exactly how
                    # both /unblock skills read this result.  Report the live
                    # slot instead and park nothing.
                    slot_cleared = False
                else:
                    if not released:
                        # No slot existed, so cancel returned False without
                        # stamping note_workflow_cancelled (WorkflowSlots) —
                        # this park would land with ZERO grace and the
                        # scheduler's _phase_redispatch_stranded_blocked phase
                        # would flip it back to 'pending' within one 15 s idle
                        # tick.  Stamp it here so the orphan park gets the same
                        # _RECONCILE_CANCEL_GRACE_S window a slot-cancel park
                        # gets.  Guarded on `not released`: on the slot-cancel
                        # arm cancel already stamped, and re-stamping would
                        # re-anchor that window.  Must precede the write below
                        # — the scheduler tick can observe the 'blocked' row
                        # the instant it is persisted.
                        #
                        # Known asymmetry, deliberately left alone: the
                        # slot-cancel arm's stamp is anchored at cancel time
                        # and never re-anchored, so a slot that takes ~25 s to
                        # exit parks with only ~5 s of _RECONCILE_CANCEL_GRACE_S
                        # left.  The durable protection for a long human
                        # /unblock session is the pending-escalation gate in
                        # Scheduler._phase_redispatch_stranded_blocked, NOT
                        # this 30 s stamp — a caller that resolves the
                        # escalation before finishing the merge loses the hold
                        # on BOTH arms.
                        scheduler.note_workflow_cancelled(task_id)
                    await scheduler.set_task_status(task_id, TaskStatus.BLOCKED)
                    parked = 'blocked'

        return {
            'released': released,
            'was_active': was_active,
            'slot_cleared': slot_cleared,
            'parked': parked,
        }

    @mcp.tool()
    async def unhalt_merge_queue(reason: str) -> dict[str, Any]:
        """Force-unhalt the orchestrator merge queue when a lane halt was orphaned.

        REFUSES while an active escalation owns the halt (lane_halt_kind
        escalation) — resolve_issue that one.  It lifts an orphan
        (lane_halt_kind unowned, or a gone/resolved owner) and the sanctioned
        operator halt (lane_halt_kind operator).

        It lifts the lane halt only.  A non-null admission_halt is the restart
        drain's: named in the answer (holder, since_ts, reason), never lifted;
        it lifts when its holder withdraws it (OPERATIONS.md §"Reading a
        drain").
        """
        if not reason or not reason.strip():
            return {'unhalted': False, 'error': 'reason is required for audit'}
        return ops.force_unhalt_merge_queue(reason.strip())

    @mcp.tool()
    async def halt_merge_queue(reason: str) -> dict[str, Any]:
        """Operator-initiated halt of the orchestrator merge queue.

        Pauses the merger (no new merge requests are taken) AND terminates the
        post-merge verify currently running, re-queuing that merge so it
        re-verifies once the queue is un-halted.  Reversed by unhalt_merge_queue.

        Operator-only: this tool appears in no agent role's allow-list, so
        autonomous orchestrator agents cannot call it.  The halt survives a process
        restart, with its reason, holder and since_ts (task 11061), until
        unhalt_merge_queue lifts it or an escalation halt raised on top of it
        is resolved, which clears every halt.  ``reason`` is required for audit.
        """
        if not reason or not reason.strip():
            return {'halted': False, 'error': 'reason is required for audit'}
        return ops.halt_merge_queue(reason.strip())

    @mcp.tool()
    def get_merge_halt_status() -> dict[str, Any]:
        """Report whether this orchestrator's merge queue is halted.

        Wired: ``{wired: True, halted, lane_halted, owner_esc_id,
        admission_halt, lane_halt_kind, operator_halt}``.  ``halted``: any halt
        holds new merges; ``lane_halted``: the lane halt alone;
        ``owner_esc_id``: the escalation owning it, or null;
        ``lane_halt_kind``: ``escalation`` (resolve that owner), ``operator``
        (a sanctioned halt, not an orphan; lifted by unhalt_merge_queue),
        ``unowned`` (the orphan) or null; ``operator_halt`` and
        ``admission_halt`` (the restart drain's): {reason, holder, since_ts}
        (epoch seconds) or null.  The admission halt lifts only when its holder
        withdraws it.  ``{wired: False}``: no merge worker.
        """
        return ops.get_merge_halt_status()

    @mcp.tool()
    def get_task_runtime_state() -> dict[str, Any]:
        """Live per-task runtime snapshot, projected to the shared wire contract.

        Projects ``Harness.task_runtime_snapshot()`` (task 2634) into
        ``shared.task_runtime_state.TaskRuntimeEntry``.  A per-task artifact
        read failure is carried through unmodified
        (``loops``/``attempts``/``phase``/``started`` stay ``None`` plus a
        non-empty ``error`` — never coerced to a fabricated honest-looking
        value). A task whose ``phase``/``lane_state`` falls outside the wire
        model's ``Literal`` vocabulary degrades the same way — that one task
        reports an honest error entry instead of a ``ValidationError``
        failing the whole snapshot. This server always emits
        ``offline: False``; the dashboard synthesizes ``True`` client-side
        when this server itself is unreachable.
        """
        entries = [_project_task_runtime_entry(s) for s in ops.task_runtime_snapshot()]
        return TaskRuntimeSnapshot(offline=False, tasks=entries).model_dump(mode='json')

    @mcp.tool()
    async def get_warm_lane_status() -> dict[str, Any]:
        """Read-only snapshot of the task-dispatch warm-lane pool.

        ``census``: ``{size, n_free, n_assigned_dispatched,
        n_pinned_non_dispatched, n_unknown_dispatch, n_quarantined}``.
        ``lanes``: one row per lane, ``{lane, state, task_id, dispatched,
        record_state, record_task_id}``, memory beside the durable
        ``.lane-state`` record. ``dispatched`` False marks a pinned lane;
        None is unknown or unassigned. ``state`` None marks a record-only
        lane. ``records_error`` set: records unreadable, every ``record_*``
        and ``census.n_quarantined`` None. ``enabled`` False: ``census``
        None, ``lanes`` [], ``unavailable_reason`` says why.
        """
        # async def with no await: FastMCP runs a sync tool in a worker
        # thread, and the pool's lock-free reads are safe only on the loop.
        if git_ops is None:
            return _warm_lane_status_unavailable(_NO_GIT_AUTHORITY)
        status = read_warm_lane_status(git_ops)
        if status is None:
            return _warm_lane_status_unavailable(_WARM_LANE_POOL_DISABLED)
        return _project_warm_lane_status(status)

    @mcp.tool()
    async def resume_scheduler(reason: str, pause_class: str = 'operator') -> dict[str, Any]:
        """Release ONE pause class's hold on the orchestrator scheduler in-process.

        Each hold persists to runs.db and survives restarts; this clears
        *pause_class*'s hold in memory and on disk.  Dispatch resumes (on the
        next idle tick, ~15s, no restart) only when no hold of any class
        remains.  The default is the operator class that halt_scheduler sets;
        name an automatic hold by its class (cost_ceiling, no_landings).
        Resolving the scheduler-pause L1 releases the automatic holds but never
        an operator hold.  ``reason`` is required for audit.

        Returns ``{resumed, cleared, was_paused, pause_class, prior_reason,
        active_holds, reason}``, or an ``error`` (an unknown class).
        """
        if not reason or not reason.strip():
            return {'resumed': False, 'error': 'reason is required for audit'}
        return await ops.force_resume_scheduler(
            reason.strip(), pause_class=pause_class.strip(),
        )

    @mcp.tool()
    async def halt_scheduler(reason: str) -> dict[str, Any]:
        """Operator-initiated halt of the orchestrator scheduler.

        Stops the scheduler from dispatching new tasks (acquire_next() returns
        None) and persists the pause to runs.db, so the halt survives a restart.

        Unlike an automatic park-stop / cost-ceiling / EWA trip, this does NOT
        file a scheduler-pause L1: notifying the operator of their own
        deliberate halt is noise.  Reversed by resume_scheduler.

        Operator-only: this tool appears in no agent role's allow-list, so
        autonomous orchestrator agents cannot call it.  ``reason`` is required for
        audit.  Returns ``{halted, was_paused, prior_reason, prior_pause_class,
        reason, requested_pause_class, active_holds}``.
        """
        if not reason or not reason.strip():
            return {'halted': False, 'error': 'reason is required for audit'}
        return await ops.force_halt_scheduler(reason.strip())

    @mcp.tool()
    async def reload_config() -> dict[str, Any]:
        """Operator-initiated hot-reload of the orchestrator's config file.

        Operator-only: this tool appears in no agent role's allow-list, so
        autonomous orchestrator agents cannot call it (I8).

        Takes NO arguments — always re-reads the orchestrator process's own
        ORCH_CONFIG_PATH, so a reload can never retarget the orchestrator at a
        different project (extends the cross-project-execution safeguard).

        What actually hot-applies is limited to the green-tier config allowlist
        (plans/config-hot-reload-prd.md §Allowlist); fields outside it are
        reported under ``restart_required`` — the edit was accepted but takes no
        effect until the orchestrator restarts.  A truthy ``reloaded`` does NOT
        mean every change took effect: always inspect the returned ``applied``
        and ``restart_required`` dispositions rather than just the top-level
        flag (I6).

        Returns the harness's report verbatim: ``{reloaded, config_path,
        applied, restart_required, unchanged, error, unknown_config_keys,
        ignored_config_keys, verify_hosts, agent_hosts}``.  ``agent_hosts`` is
        the agent-host roster's own outcome.  ``verify_hosts`` has one row per
        verify host the reload moved, with a ``disposition`` of its own to read
        too: OPERATIONS.md §5 "Taking a verify host in or out of service by
        reload".
        """
        return await ops.reload_config()

    # --- Interactive warm-worktree tools (PRD β / task 2011) ---

    @mcp.tool()
    async def claim_warm_worktree(
        slug: str, project_root: str, *, start_ref: str | None = None,
    ) -> dict[str, Any]:
        """Claim an isolated interactive warm-worktree (PRD β, task 2011).

        Thin closure over :meth:`GitOps.create_interactive_worktree` (task α,
        2010) for out-of-process interactive callers (/do, /warm, the
        integration gate) that cannot reach the orchestrator's GitOps directly.
        Mints a fresh worktree in the ``_iact-*`` band on branch
        ``task/<slug>``, CoW-seeding its build cache when possible.

        *project_root* is validated against this server's wired
        ``git_ops.project_root`` (resolved-path equality) — it is a
        defensive guard, NOT a routing key: this server always serves exactly
        one project, so a mismatch means the caller is talking to the wrong
        escalation MCP endpoint.

        Returns ``{path, branch, warm, base_ref}`` on success. ``path`` is an
        absolute string (not a ``Path``). ``warm=False`` is a fail-soft
        SUCCESS — the CoW seed faulted but the worktree is still usable; it
        is never surfaced as an error.

        On failure returns ``{error, reason}`` instead of raising — callers
        should surface ``error`` and, for ``reason='interactive_worktree_limit'``,
        fall back to a cold worktree/clone rather than retrying immediately.
        ``reason`` is one of: ``'interactive_worktree_limit'`` (the _iact-*
        cap is reached — free a slot and retry), ``'invalid_slug'`` (slug
        fails the safe-charset validation), ``'git_failure'`` (start_ref/main
        failed to resolve, or ``git worktree add`` failed).  A server with no
        git authority wired or a ``project_root`` mismatch returns
        ``{error}`` with no ``reason`` key.
        """
        if git_ops is None:
            return {'error': _NO_GIT_AUTHORITY}
        mismatch = project_root_mismatch(Path(git_ops.project_root), project_root)
        if mismatch is not None:
            return {'error': mismatch}

        try:
            info = await git_ops.create_interactive_worktree(slug, start_ref=start_ref)
        except InteractiveWorktreeLimitError as e:
            return {'error': str(e), 'reason': 'interactive_worktree_limit'}
        except ValueError as e:
            return {'error': str(e), 'reason': 'invalid_slug'}
        except RuntimeError as e:
            return {'error': str(e), 'reason': 'git_failure'}

        return {
            'path': str(info.path),
            'branch': info.branch,
            'warm': info.warm,
            'base_ref': info.base_ref,
        }

    @mcp.tool()
    async def release_warm_worktree(path_or_branch: str, project_root: str) -> dict[str, Any]:
        """Release an interactive warm-worktree claimed via claim_warm_worktree.

        *path_or_branch* accepts either shape claim_warm_worktree returned: an
        absolute worktree ``path``, or the ``task/<slug>`` ``branch`` name
        (bare ``<slug>`` is also accepted). An existing directory, or any
        absolute path (even one already removed — the idempotent second-call
        case), is treated as path-mode; anything else is treated as
        branch-mode. In path-mode, the branch is read from the worktree's
        ``.task/interactive.json`` stamp when present and parseable, else
        derived from the path's basename — a truncated/corrupt stamp never
        raises, it just falls back to the basename derivation.

        *project_root* is validated exactly like claim_warm_worktree's guard.

        Runs ``git worktree remove --force`` directly, then prunes through
        ``GitOps.prune_worktrees`` (task α added no removal primitive, and
        ``GitOps.release_warm_lane`` is unusable here — it mutates
        WarmLanePool, violating isolation invariant I1: interactive
        worktrees never touch the dispatch/speculation pools).

        Returns ``{removed, path, branch, branch_pruned}``, plus an optional
        ``detail`` key holding the ``git worktree remove`` stderr whenever
        ``removed`` is False and git reported something — lets a caller
        distinguish an idempotent already-gone target from a genuine removal
        failure (locked worktree, permission, ...).  ``removed`` is False
        (not an error) when the target was already gone — idempotent, safe
        to call from a session-end hook after the δ reaper already cleaned
        up.  A server with no git authority wired or a ``project_root``
        mismatch returns ``{error}`` instead, and removes nothing.

        After removal, ``branch`` is deleted (``git branch -D``) — and
        ``branch_pruned`` set True — only when its tip is an ancestor of
        (already merged into) ``main``; an unmerged branch is left in place
        so its commits are never lost.  ``branch_pruned`` is False whenever
        the branch is unmerged, already gone, or removal itself did nothing.
        """
        if git_ops is None:
            return {'error': _NO_GIT_AUTHORITY}
        mismatch = project_root_mismatch(Path(git_ops.project_root), project_root)
        if mismatch is not None:
            return {'error': mismatch}

        candidate = Path(path_or_branch)
        # Path-mode covers both a still-live worktree directory AND an
        # already-removed one referenced by its (necessarily absolute)
        # claimed path — the idempotent second-release case. Keying off
        # shape (absolute / exists) rather than is_dir() alone keeps the
        # returned path/branch meaningful instead of silently falling
        # through to branch-mode and treating the whole path string as a
        # branch slug.
        if candidate.is_absolute() or candidate.exists():
            path = candidate.resolve()
            branch = None
            stamp_path = path / '.task' / 'interactive.json'
            if stamp_path.exists():
                try:
                    branch = json.loads(stamp_path.read_text())['branch']
                except (json.JSONDecodeError, KeyError, OSError):
                    # Truncated/corrupt stamp (e.g. a crash mid-write) — fall
                    # back to the basename derivation below rather than
                    # raising out of a documented never-raise verb.
                    branch = None
            if branch is None:
                branch = (
                    f'{git_ops.config.branch_prefix}'
                    f'{path.name.removeprefix(git_ops.config.iact_prefix)}'
                )
        else:
            branch = canonical_queued_branch_name(path_or_branch, git_ops.config.branch_prefix)
            slug = bare_queued_branch_id(path_or_branch, git_ops.config.branch_prefix)
            path = git_ops.worktree_base / f'{git_ops.config.iact_prefix}{slug}'

        removal = await run_git(
            ['git', 'worktree', 'remove', '--force', str(path)],
            cwd=git_ops.project_root, bounded=False,
        )
        # The prune goes through GitOps' single prune chokepoint
        # (git_ops.py::GitOps._prune_registrations, via prune_worktrees),
        # which only clears registration records and touches no pool.
        await git_ops.prune_worktrees(context='release_warm_worktree')
        removed = removal.returncode == 0

        # Prune-if-merged: only delete branch once its tip is confirmed an
        # ancestor of main — an unmerged branch's commits must never be lost.
        branch_pruned = False
        sha = await git_ops.resolve_branch_sha(branch)
        if sha is not None and await git_ops.is_ancestor(sha, git_ops.config.main_branch):
            deletion = await run_git(
                ['git', 'branch', '-D', branch], cwd=git_ops.project_root, bounded=False,
            )
            branch_pruned = deletion.returncode == 0

        result: dict[str, Any] = {
            'removed': removed,
            'path': str(path),
            'branch': branch,
            'branch_pruned': branch_pruned,
        }
        if not removed and removal.stderr.strip():
            # Present only on removal failure — its text is what lets a
            # caller tell an idempotent already-gone target apart from a
            # genuine failure (locked worktree, permission, ...); the
            # removed=False contract itself is unchanged.
            result['detail'] = removal.stderr.strip()
        return result
