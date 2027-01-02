"""The merge lane's request and outcome contract, and its registries (MQ-refactor task α; PRD task ζ1).

What a submitter hands the lane and what it gets back, the registries that
track both, and an item's lifecycle states, plus the value types that cross the lane's ports
(``DiskGuardOutcome``, ``PostMergePyrightResult``, ``EscalationRecord``): each
of those wraps exactly what the collaborator behind a port produces or
consumes today, frozen so neither side of a port reassigns a field of a value
handed across it.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import logging
import time
import uuid
from collections.abc import Awaitable, Callable, MutableMapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    Protocol,
    TypeAlias,
)

from escalation.merge_status_answer import map_terminal_state
from shared.branch_names import QueuedBranch
from shared.merge_outcomes import OutcomeKind as OutcomeKind
from shared.merge_state import MergeState

from orchestrator.config import package_defaults_config
from orchestrator.failing_test_owner import FailingTest
from orchestrator.merge_lane.disposition import MergeFailureDisposition, SkewEvidence
from orchestrator.merge_lane.outcome_facts import (
    ConflictBase,
    ConflictEvidence,
    MergeBlockCategory,
    StaleCandidate,
    conflict_base_payload,
    conflict_event_payload,
    conflict_reason,
)
from orchestrator.merge_lane.vouching_verdict import (
    LandingAttribution,
    VouchingVerdict,
    finalized_fields,
)
from orchestrator.verify_budget import derive_lane_timing, derive_registry_lane_timing

if TYPE_CHECKING:
    from orchestrator.config import ModuleConfig, OrchestratorConfig
    from orchestrator.merge_lane.landing_evidence import LandingVerdict
    from orchestrator.merge_lane.lane_assignment import LaneAssignment

logger = logging.getLogger('orchestrator.merge_lane')


class MainHealthAutoHealRegistry:
    """Monotonic per-signature attempt counter for main-health auto-heal.

    Keyed by sha-INDEPENDENT failure signatures (workflow._merge_outcome_signature),
    so a recurrence at a new main SHA (after a fix advanced main) is detected and
    the attempt cap trips correctly.

    Thread safety: no synchronisation needed — the registry is owned by the merge
    worker and accessed only from asyncio tasks in the same event loop.
    """

    def __init__(self) -> None:
        self._attempts: dict[str, int] = {}

    def attempts(self, sig: str) -> int:
        """Return the number of auto-heal attempts recorded for *sig* (0 if none)."""
        return self._attempts.get(sig, 0)

    def record_attempt(self, sig: str) -> int:
        """Increment the attempt counter for *sig* and return the new count."""
        count = self._attempts.get(sig, 0) + 1
        self._attempts[sig] = count
        return count


class MergeBounceRegistry:
    """Monotonic per-branch bounce counter for the η=1892 needs-rebase bounce cap.

    Keyed by branch NAME (sha-independent), so the counter survives the
    HEAD-SHA churn of repeated rebases.  This is the same robustness principle
    as the 1688 thrash signature (which is sha-independent), realized here by
    mirroring :class:`MainHealthAutoHealRegistry`.

    The counts live in *counts*, so the counter is restart-durable when that
    mapping is (the worker hands it
    ``durable_state.py::LaneDurableState.counters(BudgetKind.CONFLICT_BOUNCE)``,
    task 11061); without one it counts in memory.

    Thread safety: no synchronisation needed — the registry is owned by the
    merge worker and accessed only from asyncio tasks in the same event loop.
    """

    def __init__(self, counts: MutableMapping[str, int] | None = None) -> None:
        self._bounces: MutableMapping[str, int] = {} if counts is None else counts

    def count(self, branch: str) -> int:
        """Return the number of bounces recorded for *branch* (0 if none)."""
        return self._bounces.get(branch, 0)

    def record_bounce(self, branch: str) -> int:
        """Increment the bounce counter for *branch* and return the new count."""
        n = self._bounces.get(branch, 0) + 1
        self._bounces[branch] = n
        return n

    def clear(self, branch: str) -> None:
        """Remove the bounce counter for *branch*.

        Call when a branch is escalated (removed from the lane buffer) so that
        a later resubmission of the same branch name starts from zero rather
        than inheriting the old count.  This prevents a new PR on a recycled
        branch name from being prematurely cap-escalated.

        For the successful-merge path the counter is also moot once the branch
        has landed; wiring a clear() there would require hooking into
        advance_main / verifier completion — deferred as a future improvement.
        """
        self._bounces.pop(branch, None)


def _cancel_args(future: asyncio.Future | None) -> tuple[Any, ...]:
    """The ``cancel()`` arguments that pass *future*'s cancel message on, if it has one."""
    if future is None or not future.cancelled():
        return ()
    try:
        future.result()
    except asyncio.CancelledError as cancelled:
        return cancelled.args
    return ()


NO_STATED_CANCEL_CAUSE = 'cancelled with no stated cause'


def abandoned_reason(future: asyncio.Future) -> str:
    """The reason a cancelled *future*'s terminal record states: its cancel message's cause."""
    args = _cancel_args(future)
    if not args:
        return NO_STATED_CANCEL_CAUSE
    match args[0]:
        case OperatorMergeCancel() | LastWaiterDetached() as typed:
            return typed.describe()
        case message:
            return f'cancelled: {message}'


def raised_reason(error: BaseException) -> str:
    """The reason the terminal record of a future that raised *error* states."""
    text = str(error)
    return f'{type(error).__name__}: {text}' if text else type(error).__name__


@dataclass
class _InFlightEntry:
    """Registry slot for a single in-flight merge branch.

    γ1 extended fields (all have defaults — existing callers unaffected):
    - ``branch`` / ``snapshot_tip`` / ``generation`` / ``verifying``:
      substrate for the PRD §7.2 multi-waiter model of deduplicated submissions.
    - ``waiters``: ordered list of :class:`WaiterRecord` objects; the
      dispatcher is seeded as waiter #1 by :meth:`InFlightMergeRegistry.acquire`.
    - ``primary_future``: the future owned by the dispatcher (waiter #1).
      Stored so :meth:`~InFlightMergeRegistry.attach` can mirror its
      terminal outcome onto all later waiters' futures.
    """

    task_id: str
    enqueued_monotonic: float  # time.monotonic() at acquire time
    request_id: str | None = None
    """Stable identity of the dispatched MergeRequest (e.g. 'mr-a1b2c3d4').
    Set at acquire time from the MergeRequest.request_id; None for legacy
    callers that don't pass a request_id (back-compat)."""
    source: str = 'mcp'
    """The dispatcher's origin as acquire() recorded it, kept after the dispatcher detaches."""
    # ── γ1 multi-waiter substrate ─────────────────────────────────────────
    branch: str | None = None
    """Branch name (e.g. '591'), set at acquire time."""
    snapshot_tip: str | None = None
    """Git SHA of the branch tip at acquire time (PRD §7.2 snapshot_tip)."""
    generation: int = 1
    """1 on every entry: nothing advances it."""
    verifying: bool = False
    """Whether the entry's merge is in its verify phase, as
    :meth:`InFlightMergeRegistry.set_verifying` last said.
    :func:`decide_attach_action` reads it to choose ATTACH_AND_CHAIN over
    RESNAPSHOT for a SUPERSET submission."""
    waiters: list[WaiterRecord] = field(default_factory=list)
    """Ordered list of waiters; dispatcher is waiter #1 (seeded by
    :meth:`InFlightMergeRegistry.acquire`).  Empty ⟺ released."""
    primary_future: asyncio.Future | None = field(default=None, repr=False)
    """The dispatcher's future (waiter #1).  Resolved by the worker;
    its done-callbacks fan the terminal outcome out to all attached waiters."""
    deduplicated_request_ids: list[str] = field(default_factory=list)
    """request_ids deduplicated onto this entry at the merge_request door.  They
    are not waiters: no future mirror, no detach."""
    released_waiter_ids: tuple[str, ...] = ()
    """request_ids of the waiters :meth:`release_waiters` cancelled and dropped."""

    def release_waiters(self) -> None:
        """Cancel every still-pending waiter, then drop them all, keeping their ids.

        Each waiter is cancelled with the primary's own cancel message, so an
        operator's cancel reaches an attached TaskWorkflow as one.
        """
        cancel_args = _cancel_args(self.primary_future)
        for w in self.waiters:
            if not w.future.done():
                w.future.cancel(*cancel_args)
        self.released_waiter_ids = tuple(w.request_id for w in self.waiters)
        self.waiters.clear()

    def has_workflow_waiter(self) -> bool:
        """A TaskWorkflow waits, attached, on this entry; answerable after the acquire-time release pops the slot, not after :meth:`release_waiters` clears it."""
        return any(w.source == 'workflow' for w in self.waiters)

    def absorbed_request_ids(self) -> tuple[str, ...]:
        """Every other request whose outcome is this entry's primary's outcome.

        The current waiters (so a detached one has already dropped out), the
        released waiters, then the door-deduplicated ids, de-duplicated in order,
        without the entry's own request_id.
        """
        candidates = [
            *(w.request_id for w in self.waiters),
            *self.released_waiter_ids,
            *self.deduplicated_request_ids,
        ]
        return tuple(
            rid for rid in dict.fromkeys(candidates) if rid and rid != self.request_id
        )


_INFLIGHT_MERGE_ETA_ESTIMATE_SECS: int = 600
"""Coarse estimate (seconds) for how long a full post-merge verify takes.
Used ONLY to compute a best-effort ETA for deduplicated callers.  NOT a
guaranteed bound — cold npm+cargo builds vary widely.  Tests must NOT
assert a specific numeric value for ETA."""


@dataclass
class TerminalOutcomeRecord:
    """The terminal record of one settled MergeRequest.

    Serialized by :meth:`merge_finalized_data` as the ``merge_finalized`` row,
    the durable record ``merge_status`` reads.
    """

    request_id: str
    task_id: str
    branch: str
    state: str
    """Terminal state: MergeOutcome.status value, 'abandoned' (cancelled), or 'error'."""
    snapshot_tip: str | None = None
    merge_sha: str | None = None
    superseded_by: str | None = field(default=None, kw_only=True)
    """Mirrors :attr:`MergeOutcome.superseded_by` into the row."""
    generation: int = field(default=1, kw_only=True)
    """:attr:`MergeRequest.generation` of the request that produced this record."""
    reason: str | None = field(default=None, kw_only=True)
    """Why the request settled as it did; ``None`` only on a landed state, never on one merge_status shows as not done."""
    landed_via_chain: int | None = field(default=None, kw_only=True)
    """Mirrors :attr:`MergeOutcome.landed_via_chain` (task 3186 δ) into the row:
    ``1`` when a deep merge-ahead chain walk landed this item, or it was an
    entry adopted on a green chain tip (tasks 7810, 10995), else None."""
    vouched_by: VouchingVerdict | None = field(default=None, kw_only=True)
    """Mirrors :attr:`MergeOutcome.vouched_by` into the row."""
    lane: MergeLaneName | None = field(default=None, kw_only=True)
    """The lane the request held when it settled (task 10996)."""
    stale_candidate: StaleCandidate | None = field(default=None, kw_only=True)
    """Mirrors :attr:`MergeOutcome.stale_candidate` (task 3962), so the durable
    row of a red ruled stale names both tips."""
    conflict_evidence: ConflictEvidence | None = field(default=None, kw_only=True)
    """Mirrors :attr:`MergeOutcome.conflict_evidence` into the row (task 5733)."""
    conflict_base: ConflictBase | None = field(default=None, kw_only=True)
    """Mirrors :attr:`MergeOutcome.conflict_base` into the row (task 10719)."""
    route: MergeRoute | None = field(default=None, kw_only=True)
    """Mirrors :attr:`MergeRequest.route` into the row as ``source`` (task 7925)."""

    def __post_init__(self) -> None:
        self.reason = self.reason or None
        if self.reason is not None or map_terminal_state(self.state) is MergeState.done:
            return
        if self.superseded_by is not None:
            self.reason = f'superseded by {self.superseded_by}'
            return
        self.reason = f'no reason was stated for this {self.state!r} outcome'
        logger.warning(
            'terminal record invariant: a non-landed %r record states no reason '
            '(request_id=%s task_id=%s)',
            self.state, self.request_id, self.task_id,
        )

    @classmethod
    def of_outcome(
        cls,
        *,
        request_id: str,
        task_id: str,
        branch: str,
        snapshot_tip: str | None,
        generation: int,
        outcome: MergeOutcome,
        lane: MergeLaneName | None,
        route: MergeRoute | None,
    ) -> TerminalOutcomeRecord:
        """The record of a request that resolved with *outcome*."""
        return cls(
            request_id=request_id,
            task_id=task_id,
            branch=branch,
            state=outcome.status,
            snapshot_tip=snapshot_tip,
            merge_sha=outcome.merge_sha,
            superseded_by=outcome.superseded_by,
            generation=generation,
            reason=outcome.reason,
            landed_via_chain=outcome.landed_via_chain,
            vouched_by=outcome.vouched_by,
            lane=lane,
            stale_candidate=outcome.stale_candidate,
            conflict_evidence=outcome.conflict_evidence,
            conflict_base=outcome.conflict_base,
            route=route,
        )

    def merge_finalized_data(
        self, *, absorbed_request_ids: list[str], queue_to_land_secs: float | None,
    ) -> dict[str, Any]:
        """The ``merge_finalized`` payload: the one serializer of this record.

        A red ruled stale adds ``stale_verified_tip`` and ``stale_live_tip``
        (:meth:`StaleCandidate.to_event_payload`); a conflict adds
        ``conflict_base_sha``, ``conflict_base_relation`` and
        ``conflict_base_depth`` (:meth:`ConflictBase.to_event_payload`); every
        other row is unchanged.
        """
        stale = {} if self.stale_candidate is None else self.stale_candidate.to_event_payload()
        return {
            'request_id': self.request_id,
            'branch': self.branch,
            'state': self.state,
            'snapshot_tip': self.snapshot_tip,
            'merge_sha': self.merge_sha,
            'superseded_by': self.superseded_by,
            'generation': self.generation,
            'reason': self.reason,
            'landed_via_chain': self.landed_via_chain,
            'lane': self.lane,
            'source': None if self.route is None else self.route.value,
            'absorbed_request_ids': absorbed_request_ids,
            'queue_to_land_secs': queue_to_land_secs,
            **finalized_fields(self.vouched_by),
            **stale,
            **conflict_event_payload(self.conflict_evidence),
            **conflict_base_payload(self.conflict_base),
        }


class InFlightEntryObserver(Protocol):
    """Hears when a branch's in-flight entry opens and when it is popped
    (``plans/start-on-queued-work-prd.md`` section 5.2)."""

    def entry_opened(self, task_id: str) -> None: ...

    def entry_closed(self, task_id: str) -> None: ...


class _NoObserver:
    def entry_opened(self, task_id: str) -> None:
        pass

    def entry_closed(self, task_id: str) -> None:
        pass


_NO_OBSERVER = _NoObserver()


class InFlightMergeRegistry:
    """Per-branch in-flight de-dup registry for the merge-request chokepoint.

    Tracks at most one in-flight merge request per branch (keyed by the bare
    branch name, e.g. ``"591"`` not ``"task/591"``).  The slot is acquired at
    dispatch and auto-released when the request's future resolves — via
    ``Future.add_done_callback`` — so neither MergeWorker nor
    SpeculativeMergeWorker needs any change.

    Thread safety: all callers run in the same asyncio event loop; the
    ``acquire`` check-and-set is synchronous so it is race-free within the
    loop (no ``await`` between the presence check and the dict write).
    """

    def __init__(self, *, observer: InFlightEntryObserver = _NO_OBSERVER) -> None:
        self._slots: dict[str, _InFlightEntry] = {}
        self._observer = observer

    def _tell_observer(self, report: Callable[[InFlightEntryObserver], None]) -> None:
        """An observer fault is logged, never raised: no merge path fails on it."""
        try:
            report(self._observer)
        except Exception:
            logger.exception('in-flight merge entry observer raised')

    def acquire(
        self,
        branch: str,
        task_id: str,
        future: asyncio.Future,
        *,
        request_id: str | None = None,
        source: str = 'mcp',
        submitted_tip: str | None = None,
        snapshot_tip: str | None = None,
    ) -> bool:
        """Atomic check-and-set: claim *branch* for *task_id*.

        Returns True if the slot was free and has been claimed; False if
        *branch* was already in-flight (caller should dedupe onto it).

        On success, registers a ``done_callback`` on *future* so that
        ``_release_if_current(branch, entry)`` fires automatically on every
        terminal path (result set, exception set, or cancellation).  The
        identity guard ensures that a late callback from a cancelled stale
        future does NOT clobber a subsequently re-acquired slot for the same
        branch (see ``_release_if_current`` for details).

        *request_id* is the stable per-instance identity of the dispatched
        :class:`MergeRequest` (e.g. ``'mr-a1b2c3d4'``).  Stored on the
        :class:`_InFlightEntry` so β1 can re-source the ``'attached'``
        response from the existing entry's id rather than the submitting
        request's id (PRD D8).

        γ1 additions (keyword-only, all defaulted for back-compat):
        - *source*: origin of the dispatcher (``'mcp'`` or ``'workflow'``).
        - *submitted_tip*: branch tip SHA at submit time; used for
          tip-relation classification downstream.
        - *snapshot_tip*: branch tip SHA snapshotted at dispatch time
          (often the same as *submitted_tip*); stored on the entry, where a
          later submission's tip is classified against it.

        The dispatcher is seeded as waiter #1 in ``entry.waiters``; the
        entry invariant is ``in-flight ⟺ len(waiters) ≥ 1``.
        """
        if branch in self._slots:
            return False
        entry = _InFlightEntry(
            task_id=task_id,
            enqueued_monotonic=time.monotonic(),
            request_id=request_id,
            source=source,
            branch=branch,
            snapshot_tip=snapshot_tip,
            generation=1,
            primary_future=future,
        )
        entry.waiters = [WaiterRecord(
            request_id=request_id or '',
            future=future,
            source=source,
            submitted_tip=submitted_tip,
        )]
        self._slots[branch] = entry
        future.add_done_callback(lambda _: self._release_if_current(branch, entry))
        self._tell_observer(lambda observer: observer.entry_opened(task_id))
        return True

    def is_inflight(self, branch: str) -> bool:
        """True when *branch* has an active in-flight slot."""
        return branch in self._slots

    def task_ids_in_flight(self) -> frozenset[str]:
        """Each branch slot's first submitter's task id; a later id on a branch is not listed."""
        return frozenset(entry.task_id for entry in self._slots.values())

    def entry(self, branch: str) -> _InFlightEntry | None:
        """Return the in-flight entry for *branch*, or None if free."""
        return self._slots.get(branch)

    def has_workflow_waiter(self, branch: str, request_id: str) -> bool:
        """True while a TaskWorkflow waits, attached, on *request_id*'s slot for *branch*."""
        entry = self._slots.get(branch)
        return (
            entry is not None and entry.request_id == request_id
            and entry.has_workflow_waiter()
        )

    def primary_entry(self, branch: str, future: asyncio.Future) -> _InFlightEntry | None:
        """The live entry for *branch* only while *future* is its primary.

        The same object-identity discipline as :meth:`_release_if_current`: a
        request that enqueued without owning the slot gets None.
        """
        entry = self._slots.get(branch)
        if entry is None or entry.primary_future is not future:
            return None
        return entry

    def record_deduplicated(self, branch: str, request_id: str) -> bool:
        """Note *request_id* as deduplicated onto the live entry for *branch*.

        Returns False, and records nothing, when *branch* is free.
        """
        entry = self._slots.get(branch)
        if entry is None:
            return False
        entry.deduplicated_request_ids.append(request_id)
        return True

    def eta_seconds(self, branch: str) -> int | None:
        """Best-effort ETA (seconds) for the in-flight merge of *branch*.

        Returns ``max(0, ESTIMATE - elapsed)`` as a coarse hint for pollers.
        This is NOT a guaranteed bound — cold builds vary widely.  Returns
        None when *branch* is not in-flight.
        """
        e = self._slots.get(branch)
        if e is None:
            return None
        elapsed = time.monotonic() - e.enqueued_monotonic
        remaining = _INFLIGHT_MERGE_ETA_ESTIMATE_SECS - elapsed
        if remaining <= 0:
            # Estimate exceeded — return None so callers fall back to a fixed
            # backoff rather than busy-polling with a saturated 0 estimate.
            # (ETA window is 600 s; liveness window is 10800 s — a worktree can
            # legitimately be in-flight long after the ETA estimate runs out.)
            return None
        return int(remaining)

    def attach(self, branch: str, waiter: WaiterRecord) -> bool:
        """Attach *waiter* as a peer on the in-flight entry for *branch*.

        Returns True if the branch is in-flight and the waiter was appended;
        False if the branch is free (caller must dispatch independently).

        Fan-out: registers a guarded done-callback on ``entry.primary_future``
        that mirrors its terminal outcome (result / exception / cancel) onto
        ``waiter.future``.  The guard skips ``waiter.future`` when it is
        already done (soft-cancel / detach race), so the callback never raises
        ``InvalidStateError``.

        Synchronous (no ``await``) — I10 race-freedom guaranteed within a
        single asyncio event loop tick.
        """
        entry = self._slots.get(branch)
        if entry is None:
            return False
        entry.waiters.append(waiter)
        primary = entry.primary_future
        if primary is not None and primary is not waiter.future:
            target = waiter.future

            def _mirror(pf: asyncio.Future) -> None:
                if target.done():
                    return  # guard: pre-resolved / detached future — skip
                if pf.cancelled():
                    target.cancel(*_cancel_args(pf))
                elif (exc := pf.exception()) is not None:
                    target.set_exception(exc)
                else:
                    target.set_result(pf.result())

            primary.add_done_callback(_mirror)
        return True

    def detach(self, branch: str, request_id: str) -> int:
        """Remove the waiter identified by *request_id* from *branch*.

        Returns the remaining waiter count (0 when the last waiter detaches).

        When the count reaches zero the entry is considered abandoned:
        ``primary_future`` is cancelled (if not already done) with a
        :class:`LastWaiterDetached` message naming *request_id*, which fires
        the existing acquire-time release done-callback (slot freed) and
        makes the existing ``_request_abandoned`` checkpoint return True at
        the next worker poll — dropping the queued work with ZERO worker code
        change.

        While ≥ 1 waiter remains the entry proceeds normally (boundary test
        10 substrate).

        Returns 0 for a branch not in-flight (no-op, safe to call).
        Unknown *request_id* is a no-op returning the unchanged count.

        **Resolution race guard:**
        ``primary_future`` may be cancelled by ``detach()`` while the worker
        has already passed an ``_request_abandoned`` checkpoint (returning
        False) but has not yet called ``req.result.set_result()`` /
        ``set_exception()``.  Calling either on a cancelled future raises
        ``InvalidStateError``.

        The established codebase convention — ``if not req.result.done():
        req.result.set_result(...)``, as in
        ``worker.py::SpeculativeMergeWorker._resolve_or_drop_abandoned`` —
        degrades a detach-cancel race to a safe no-op.  **Every worker
        resolution path MUST use the same guard.**  No ``await`` may appear
        between an ``_request_abandoned`` checkpoint returning False and the
        subsequent resolution call.
        """
        entry = self._slots.get(branch)
        if entry is None:
            return 0
        entry.waiters = [w for w in entry.waiters if w.request_id != request_id]
        if not entry.waiters:
            pf = entry.primary_future
            if pf is not None and not pf.done():
                pf.cancel(LastWaiterDetached(request_id))
        return len(entry.waiters)

    def re_snapshot(self, branch: str, new_tip: str) -> bool:
        """Update the snapshot tip for *branch* to *new_tip*.

        Returns True on success; False if *branch* is not in-flight.
        Only the tip moves: the entry keeps its request, future and waiters.
        """
        entry = self._slots.get(branch)
        if entry is None:
            return False
        entry.snapshot_tip = new_tip
        return True

    def set_verifying(self, branch: str, verifying: bool = True) -> None:
        """Set the ``verifying`` flag on the in-flight entry for *branch*.

        No-op when *branch* is not in-flight (safe to call on release race).
        """
        entry = self._slots.get(branch)
        if entry is not None:
            entry.verifying = verifying

    def release(self, branch: str, *, detach_waiters: bool = False) -> None:
        """Remove *branch* from the in-flight registry.

        Public surface for callers that need to release a slot on an
        exceptional path (e.g. enqueue failure before the worker can ever
        resolve the future).  The ``done_callback`` registered inside
        :meth:`acquire` is the normal release path; this method is the
        explicit fallback used by the slot-leak guards in
        :func:`register_and_enqueue_merge_request` and
        :func:`dedupe_merge_request`.

        *detach_waiters* (keyword-only, default False):
        When True, every still-pending waiter future (including the primary,
        which is waiter #1) is cancelled atomically before the slot is
        popped.  Use this on the **abnormal / stale-reap path** where the
        primary is dead and any attached waiters would otherwise hang
        forever.

        Keep *detach_waiters=False* (the default) for the **normal
        terminal resolution path**: the acquire-time done-callback
        (``_release`` alias) fires BEFORE the attach() ``_mirror``
        callbacks; cancelling waiters here would make ``_mirror`` see them
        as already-done and skip delivery — regressing deduplicated waiters
        from receiving the real outcome to being cancelled instead.
        """
        entry = self._slots.pop(branch, None)
        if entry is None:
            return
        if detach_waiters:
            entry.release_waiters()
        self._tell_observer(lambda observer: observer.entry_closed(entry.task_id))

    def _release_if_current(self, branch: str, entry: _InFlightEntry) -> None:
        """Identity-aware acquire-time done-callback.

        Pops *branch* from ``_slots`` only when the stored entry is still
        *entry* (object-identity check via ``is``).

        **Why identity matters.**  ``Future.cancel()`` / ``Future.set_result()``
        schedule done-callbacks via ``loop.call_soon``, so they run on a LATER
        event-loop turn — not synchronously.  The stale-reap path in
        :func:`dedupe_merge_request` calls
        ``release(branch, detach_waiters=True)``, which cancels the stale
        primary future and immediately re-acquires the slot for the same branch
        with a fresh request.  A branch-keyed ``_release(branch)`` would then
        pop the FRESH entry on the next loop turn, leaving the branch with no
        registry slot for the rest of the freshly-dispatched merge — so a
        concurrent :func:`merge_request` would not dedupe and would
        double-dispatch, the exact failure the registry exists to prevent.

        The identity guard makes the late callback a no-op once the slot has
        moved on (``self._slots.get(branch)`` returns the FRESH entry, not
        *entry*).  On the NORMAL terminal-resolution path the slot still IS the
        entry, so it pops exactly as before.
        """
        if self._slots.get(branch) is entry:
            self._slots.pop(branch, None)
            self._tell_observer(lambda observer: observer.entry_closed(entry.task_id))

    # Keep the private alias so callers that hold a reference to ``_release``
    # continue to work, and for the legacy path.  The acquire-time done-callback
    # now uses ``_release_if_current(branch, entry)`` instead (identity-aware).
    _release = release


@dataclass(frozen=True)
class HeldElsewhere:
    """One lock key a merge's task could not take at intake: *holder* holds it as *kind*."""

    key: str
    holder: str
    kind: str


@dataclass(frozen=True)
class MergeHold:
    """What an intake hold took for a merge's task (task 10214).

    *held* are the lock keys taken for the task until its merge resolves;
    *held_by_others* names each key another task holds, once per holder.
    """

    held: tuple[str, ...]
    held_by_others: tuple[HeldElsewhere, ...]

    def as_payload(self) -> dict[str, list]:
        """The ``merge_queued`` event keys: sorted keys, holders grouped per key."""
        holders: dict[str, list[dict[str, str]]] = {}
        for other in self.held_by_others:
            holders.setdefault(other.key, []).append(
                {'task_id': other.holder, 'kind': other.kind},
            )
        return {
            'held_for_merge': sorted(self.held),
            'held_by_others': [
                {'key': key, 'holders': holders[key]} for key in sorted(holders)
            ],
        }


class IntakeHold(Protocol):
    """Takes a merge's file hold at intake, synchronously, before the request is queued.

    :func:`orchestrator.merge_lane.intake.enqueue_merge_request` calls
    :meth:`take` once per enqueue, so the journal record written at the put
    carries the keys, and :meth:`abandon` when the put itself raises.
    """

    def take(self, req: MergeRequest) -> MergeHold | None:
        """Take what is free for *req*'s task; the receipt, or None when nothing was taken."""
        ...

    def abandon(self, req: MergeRequest) -> None:
        """Give back what :meth:`take` took for *req*, whose put failed."""
        ...


@dataclass
class MergeDispatchResult:
    """Structured return value from :func:`dedupe_merge_request`.

    Attributes:
        dispatched: True when the request was enqueued (new work item added).
        in_flight: True when a merge for *branch* was already in-flight and
            the caller was deduplicated rather than enqueued.
        branch: The bare branch name (e.g. ``"591"``).
        inflight_task_id: task_id of the existing in-flight merger, or None
            when dispatched=True.
        eta_seconds: Best-effort ETA (coarse heuristic, NOT a bound), or None
            when dispatched=True or eta is unavailable.
        source: ``'registry'`` (in-memory) or ``'worktree'`` (disk scan),
            indicating which source detected the in-flight merger.  None when
            dispatched=True.
    """

    dispatched: bool
    in_flight: bool
    branch: str
    inflight_task_id: str | None = None
    eta_seconds: int | None = None
    source: str | None = None
    inflight_request_id: str | None = None
    """request_id of the already-in-flight MergeRequest for *branch* (D8).
    Set on dedupe from the _InFlightEntry's stored request_id; None when
    dispatched=True or the entry predates request_id tracking."""

    rejected: bool = False
    """True when the C3 submit gate REJECTed the request: a NEWER SHA was
    submitted for *branch* while its EARLIER SHA is already in verify
    (PRD §5 D3).  The live in-flight entry is left undisturbed.  Mutually
    exclusive with ``dispatched``/``in_flight`` — a rejected result is neither
    enqueued nor deduplicated."""
    reject_code: str | None = None
    """Machine-readable reject code (e.g. ``'duplicate_in_verify'``) when
    ``rejected=True``; None otherwise.  Surfaced as ``code`` in the
    escalation ``merge_request`` MCP error envelope."""
    existing_sha: str | None = None
    """snapshot_tip of the IN-FLIGHT entry the submission collided with (D8:
    correlate with the existing entry, not the rejected submission).  Set on a
    C3 reject; None otherwise."""
    verify_age_secs: int | None = None
    """Age in seconds of the in-flight verify at reject time, sourced from the
    live worker snapshot entry.  Set on a C3 reject; None otherwise."""
    merge_hold: MergeHold | None = None
    """What the intake hold took for a dispatched request's task (task 10214);
    None when no hold was given, it took nothing, or the request was
    deduplicated or rejected."""


class MergeCancelRefusal(StrEnum):
    """Why ``MergeLane.cancel_request`` left a live request alone (task 5248)."""

    NOT_LIVE = 'not_live'
    """The lane holds no undecided request under that id."""
    FINALIZE_WINDOW = 'finalize_window'
    """The request is landing, or is a declared merge train whose CAS is in
    progress or whose outcome is decided; a cancel could abandon a merge that
    still lands."""


@dataclass(frozen=True)
class MergeCancelVerdict:
    """What ``MergeLane.cancel_request`` did with one request id.

    *task_id*/*branch* name the request the lane found, so the caller can
    retire it by branch, *state* is the ``snapshot()`` wire state it was in,
    and *awaited_by_workflow* is the request's own flag; all are empty when
    nothing was found.  *lane_disposes_worktree* is True when the lane disposes
    of the request's merge worktree itself, so the caller must not reap it: for
    every merge train, and for a single the lane is still re-verifying in its
    merge worktree.
    """

    request_id: str
    refusal: MergeCancelRefusal | None
    task_id: str | None = None
    branch: str | None = None
    state: str | None = None
    awaited_by_workflow: bool = False
    lane_disposes_worktree: bool = False

    @property
    def cancelled(self) -> bool:
        return self.refusal is None


@dataclass(frozen=True)
class OperatorMergeCancel:
    """The message an operator's cancel puts on a request's result future.

    ``Future.cancel(msg)`` hands it to whoever awaits the future, inside the
    ``CancelledError`` they get, which is how a TaskWorkflow tells an
    operator's cancel of its merge from its own cancellation.
    """

    request_id: str

    @classmethod
    def carried_by(cls, error: asyncio.CancelledError) -> OperatorMergeCancel | None:
        return next((arg for arg in error.args if isinstance(arg, cls)), None)

    def describe(self) -> str:
        return f"cancelled by an operator's merge_cancel of {self.request_id}"


@dataclass(frozen=True)
class LastWaiterDetached:
    """The message :meth:`InFlightMergeRegistry.detach` cancels a primary future with when its last waiter detaches."""

    request_id: str

    def describe(self) -> str:
        return f'abandoned: its last waiter, {self.request_id}, detached'


@dataclass
class WaiterRecord:
    """Server-side durable-intent waiter record keyed by request_id.

    Registered in the ``merge_request`` MCP tool's closure dict
    ``_waiters[request_id]`` at dispatch time, and cleaned up via a
    ``future.add_done_callback``.  The ``asyncio.shield`` on every awaiting
    path (β1) ensures that cancelling the tool coroutine (MCP client
    disconnect) does NOT cancel ``future`` — only an explicit
    ``merge_cancel`` call (β2) may do so, by looking up this record and
    cancelling ``future`` directly.

    Lifecycle:
      - Created in the dispatched-path of ``merge_request``.
      - Cleaned up automatically when the future resolves/errors/cancels
        (done_callback removes it from ``_waiters``).
      - Consumed by β2 (``merge_cancel``) which looks up ``request_id``
        here to cancel the future explicitly.
    """

    request_id: str
    """Stable per-instance identity of the MergeRequest (e.g. 'mr-a1b2c3d4')."""
    future: asyncio.Future = field(repr=False)
    """The MergeRequest.result future — the one shielded from MCP disconnect."""
    source: str = 'mcp'
    """Origin of the waiter: 'mcp' (via merge_request tool) or 'workflow'."""
    submitted_tip: str | None = None
    """Git SHA of the branch tip at submit time (snapshot_tip), or None if unavailable."""
    branch: str | None = None
    """Bare branch name (e.g. '591') this waiter's merge targets, populated at
    dispatch so ``merge_cancel`` can drive per-branch retirement (release the
    registry slot / find the in-flight worktree) from a request_id alone (task
    ε).  Back-compat optional (the ``_waiters`` dict is keyed by request_id)."""
    task_id: str | None = None
    """Task id of this waiter's merge, which retirement names on its
    ``worktree_reaped`` event (task ε).  Back-compat optional."""


@dataclass(frozen=True)
class MergeContent:
    """A merge request's submit-time facts, replaced whole by its one writer (PRD
    ``plans/one-merge-request-per-task-prd.md`` D5/D11).

    ``content_seq`` counts those replacements; it is distinct from
    :attr:`MergeRequest.generation`, which is 1 on every request.
    """

    branch: QueuedBranch
    tip: str
    worktree: Path
    task_files: tuple[str, ...] | None
    module_configs: tuple[ModuleConfig, ...]
    pre_rebased: bool
    content_seq: int = 1

    def __post_init__(self) -> None:
        if not self.tip:
            raise ValueError(
                f'MergeContent needs a tip (D7: every request has one); got tip={self.tip!r}',
            )
        if self.content_seq < 1:
            raise ValueError(
                f'MergeContent content_seq starts at 1; got content_seq={self.content_seq}',
            )


MergeLaneName: TypeAlias = Literal['high', 'docs', 'normal']
"""Every merge lane, declared in PICK order: ``MergeIntake`` takes the first
non-halted non-empty lane in this order, so the declaration order is the rule.

``'docs'`` is assigned only by the queue, to a docs-only request at intake
(``orchestrator/src/orchestrator/merge_lane/lane_assignment.py``); a submitter
names a :data:`SubmitterLane`."""

SubmitterLane: TypeAlias = Literal['high', 'normal']
"""The lanes a submitter may name: every :data:`MergeLaneName` but the queue-assigned ``'docs'``."""


class MergeRoute(StrEnum):
    """The door a merge request entered the lane by, when not by a workflow's ordinary merge phase.

    Read by :func:`orchestrator.merge_lane.intake._emit_merge_queued`, which
    writes it as the ``merge_queued`` event's ``data['source']``, and by
    ``orchestrator/src/orchestrator/recovered_merge_owner.py::RecoveredMergeOwner``,
    whose log lines and L1 text name the door of a request it owns.
    """

    MCP = 'mcp'
    """The ``merge_request`` MCP tool (a hand carry)."""
    RESTART_RECOVERY = 'restart-recovery'
    """Rebuilt from the journal at start-up
    (``merge_lane/queue_store.py::reconstruct_merge_request``)."""
    STRANDED_REAPER = 'stranded-reaper'
    """The stranded verified-green reaper (``stranded_verified_green.py``)."""
    ARCHITECT_DESYNC = 'architect-desync'
    """The architect's ready-to-merge desync exit (``workflow.py``)."""


@dataclass
class MergeRequest:
    """A request to merge a task branch into main."""

    task_id: str
    branch: QueuedBranch  # typed branch identity (task ν, PRD scope 5); .bare_id == the old bare "591", .full_name == the old f'{prefix}591'
    worktree: Path
    pre_rebased: bool
    task_files: list[str] | None
    module_configs: list[ModuleConfig]
    config: OrchestratorConfig
    result: asyncio.Future[MergeOutcome] = field(repr=False)
    enqueued_at: float = field(default_factory=time.time, kw_only=True)
    merge_first_enqueued_at: float | None = field(default=None, kw_only=True)
    """Wall-clock epoch of the FIRST merge submission of this branch's lineage.

    Sourced from ``metadata.merge_first_enqueued_at`` (persisted, survives
    restart) and populated by :meth:`TaskWorkflow._stamp_first_merge_enqueue`
    at the per-task merge-submit chokepoint (workflow.py α-substrate, task 1886).

    Contrast with :attr:`enqueued_at`, which is re-stamped on every resubmission
    and held in-memory only (lost on restart).  ζ's aging comparator at
    ``MergeIntake.pop_next_pickable`` reads this field; ``None`` for legacy in-flight requests
    created before α was deployed (ζ owns the ``enqueued_at`` fallback for those).
    """
    request_id: str = field(
        default_factory=lambda: f'mr-{uuid.uuid4().hex[:8]}',
        kw_only=True,
    )
    """Stable per-instance identity for this merge request (e.g. 'mr-a1b2c3d4')."""
    snapshot_tip: str | None = field(default=None, kw_only=True)
    """Optional git ref / SHA of the snapshot tip used by α3 merge-status lookups."""
    generation: int = field(default=1, kw_only=True)
    """1 on every request: nothing starts a later generation.  It stays because the
    journal stores it and the lane's rows publish it."""
    lane: MergeLaneName = field(default='normal', kw_only=True)
    """Priority lane for this request.  Lanes are picked in :data:`MergeLaneName`
    order; within a lane FIFO order is preserved."""
    lane_assignment: LaneAssignment | None = field(default=None, kw_only=True)
    """What the queue decided about :attr:`lane` at intake; None while the narrow
    merge gate is off.  Not journaled: a re-enqueue classifies the request again."""
    awaited_by_workflow: bool = field(default=False, kw_only=True)
    """True when a TaskWorkflow awaits this request's result: a single whose
    workflow parks the task at merge-deferred on a 'superseded' outcome
    (``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._handle_superseded``),
    or a declared train, which its tip workflow awaits
    (``TaskWorkflow._maybe_enqueue_group_merge``, task 7309).

    ``MergeLane.cancel_request`` reports it, so the escalation server files no
    second L1 for a cancel the awaiting workflow escalates. The default covers
    the MCP ``merge_request``, the stranded-branch reaper and journal recovery,
    which no workflow awaits. Not journaled: a recovered request's workflow died
    with the process."""
    submitted_by_settle: bool = field(default=False, kw_only=True)
    """True only on the first submission after the settle at merge entry
    (``orchestrator/src/orchestrator/queued_work_settle.py``): the task's own
    commits were replayed onto main and its stack-base record dropped
    (plans/start-on-queued-work-prd.md section 7). Every other submission,
    a retry after that first one included, says False.

    Read by the intake's placement on the request's first sighting
    (``merge_lane/intake_buffers.py::_keeps_its_place``): a settled request
    joins its lane at its first-enqueue age instead of at the back.

    Its restart disposition (INV-15) is in ``merge_lane/restart_state.py``."""
    route: MergeRoute | None = field(default=None, kw_only=True)
    """The door this request entered by; None for an ordinary workflow merge phase.

    Its restart disposition (INV-15) is in ``merge_lane/restart_state.py``."""
    held_lock_keys: tuple[str, ...] = field(default=(), kw_only=True)
    """Lock keys taken for this request's task at intake because no workflow
    held them (task 10214); empty when nothing was taken.

    Its restart disposition (INV-15) is in ``merge_lane/restart_state.py``."""

    @property
    def first_enqueued_at(self) -> float:
        """When this request's lineage was first submitted, else when this request was:
        the age the picker orders footprint conflicts by, and the one the lane records."""
        return self.merge_first_enqueued_at if self.merge_first_enqueued_at is not None else self.enqueued_at

    @property
    def undecided(self) -> bool:
        """No outcome has been delivered to this request, and its waiter has not cancelled it."""
        return not self.result.done()


@dataclass(frozen=True)
class LaneMetadataWrite:
    """Whether ``merge_relane`` persisted the new lane as one task's
    ``metadata.merge_lane`` (task 5246)."""

    task_id: str
    written: bool


@dataclass(frozen=True)
class RelaneOutcome:
    """What an operator's ``merge_relane`` did to a waiting merge (task 5246).

    ``relaned`` is True when the addressed request, or for a train member
    the train carrying it (``via_train``), now belongs to ``lane``.
    ``request_id`` and ``from_lane`` name that queue entry, and ``task_ids``
    lists the tasks it carries: the request's own task, or every member of
    the train.

    That is the LIVE lane, and it lives only as long as the queue entry. A
    solo request's journal record keeps it across a restart, but a train is
    never journaled and is dissolved by a restart drain, so its live lane is
    lost there. The DURABLE lane is ``metadata.merge_lane`` on each of
    ``task_ids``: re-enqueued members inherit it. ``metadata_writes`` reports
    that write per task. It is empty when nothing moved, and a False entry
    means that task will re-enqueue at its old lane.

    Otherwise ``refusal`` says why nothing moved:
    - ``'already_picked'``: the merger has taken the request, so no lane
      orders it any more. ``state`` is its lifecycle state.
    - ``'not_found'``: nothing the lane holds answers to that id, or its
      outcome is already decided. It can be transient while the request
      passes between two of the lane's containers, so re-read
      ``get_merge_queue``.
    - ``'not_docs_only'``: the target is the docs lane, which takes only a
      request the queue classified docs-only and has not returned from it.
    """

    relaned: bool
    lane: MergeLaneName
    request_id: str | None = None
    from_lane: MergeLaneName | None = None
    via_train: str | None = None
    task_ids: tuple[str, ...] = ()
    metadata_writes: tuple[LaneMetadataWrite, ...] = ()
    refusal: Literal['already_picked', 'not_found', 'not_docs_only'] | None = None
    state: str | None = None


class RedriveMember(Protocol):
    """Hands one parked member back: done when *found_on_main*, else pending.

    *landing* is the accepted verdict that credited a found_on_main member, so
    its provenance can say how it was accepted.  ``None`` for a pending
    re-drive, and for a caller that holds no verdict.
    """

    def __call__(
        self, mid: str, found_on_main: bool, sha: str | None, /,
        *, landing: LandingVerdict | None = None,
    ) -> Awaitable[None]: ...


@dataclass(frozen=True)
class TrainCallbacks:
    """Scheduler-backed callbacks for a single train, built in the harness.

    Holds async callables captured over a live scheduler + train_id so
    the merge worker (a pure git engine with no scheduler import) can hand
    back members no train will land.  Built by
    :func:`harness.build_train_callback_factory` and consumed by
    ``SpeculativeMergeWorker.redrive_abandoned_members``, which reads
    ``status_check`` and ``redrive_member``.  A landed train's members are
    stamped through :attr:`GroupMergeRequest.mark_member_done` instead.
    """

    status_check: Callable[[list[str]], Awaitable[dict[str, str]]]
    """Async callback: given member_task_ids, return {task_id: status}."""

    mark_member_done: Callable[[str, str], Awaitable[None]]
    """No production caller: see :func:`harness.build_train_callback_factory`."""

    redrive_member: RedriveMember | None = None
    """Async callback: hand back a member still parked merge-deferred that no
    train will land.  Signature: (mid, found_on_main, sha, *, landing=None) -> None.
    found_on_main=True → mark done with found_on_main provenance (double-landing
    guard), disclosing how *landing* was accepted; False → flip to pending so the
    scheduler re-dispatches a solo merge.
    None when the callback is not available (back-compat with existing callers
    that build TrainCallbacks with only status_check/mark_member_done)."""


# Type alias for the factory that produces per-train callbacks.
# Called with a train_id str; returns a TrainCallbacks for that train.
TrainCallbackFactory = Callable[[str], TrainCallbacks]


@dataclass
class GroupMergeRequest(MergeRequest):
    """A request to atomically merge a linear-stacked train of task branches.

    Extends :class:`MergeRequest` with train-specific fields and async
    callbacks.  The base ``task_id`` / ``branch`` / ``worktree`` are set to
    the TIP task's values so existing logging, event emission, and CAS
    bookkeeping all behave normally.

    The callbacks are populated by the enqueuer (δ₂) and capture the
    scheduler + train_id, keeping the merge worker a pure git engine with no
    direct scheduler dependency.
    """

    train_id: str
    """Unique identifier for this train (e.g. the scheduler's train UUID)."""

    member_task_ids: list[str]
    """Ordered list of task IDs from root to tip (inclusive)."""

    tip_branch: QueuedBranch
    """Branch name of the tip task (alias of ``branch``)."""

    tip_task_id: str
    """Task ID of the tip member (alias of ``task_id``)."""

    status_check: Callable[[list[str]], Awaitable[dict[str, str]]]
    """Async callback: given *member_task_ids*, return ``{task_id: status}``."""

    mark_member_done: Callable[[str, str], Awaitable[None]]
    """Async callback: mark a single member task done with the merge SHA."""


MergeOutcomeStatus: TypeAlias = Literal['done', 'conflict', 'blocked', 'already_merged', 'wip_halted', 'done_wip_recovery', 'wip_recovery_no_advance', 'unmerged_state', 'stash_failed', 'unknown_branch', 'superseded', 'error']


@dataclass
class MergeOutcome:
    """Result delivered to the caller via the Future."""

    status: MergeOutcomeStatus
    reason: str = ''
    conflict_details: str = ''
    recovery_branch: str | None = None
    overlap_files: list[str] | None = None
    dirty_files: list[str] | None = None
    """Dirty TRACKED files in project_root that ``advance_main`` could not park
    before advancing — set only on the ``stash_failed`` outcome (task 2758).

    Distinct from :attr:`overlap_files`, which means "uncommitted WIP that
    overlaps the merge diff" (the ``wip_halted`` case): a stash_failed file
    need not overlap the merge diff at all — it is a project_root main-checkout
    hygiene fault (the shared park failed), not a per-merge-diff conflict."""
    merge_sha: str | None = None
    push_status: str | None = None
    failure_diagnostic: dict[str, str] | None = None
    failure_category: str = ''
    """Structured post-merge VerifyResult category (e.g. 'gui_tsc') for the
    workflow merge-thrash signature.  Empty when no VerifyResult was produced."""
    failure_cause_hint: str = ''
    """Structured post-merge VerifyResult cause_hint for the workflow
    merge-thrash signature.  Empty when no VerifyResult was produced."""
    verify_skipped: bool = False
    """True when the disk guard fired and ``run_scoped_verification`` was never
    called.  Lets callers distinguish a disk-guard short-circuit from an actual
    verification failure in log messages."""
    superseded_by: str | None = None
    """The id of the successor that superseded this request."""
    dedupe_fingerprint: str = ''
    """Carries the preexisting-main-break dedupe fingerprint so the workflow
    can fold N concurrent failing merges into one parent escalation via
    ``submit_or_dedupe``.  Empty for all non-main-health outcomes."""
    disposition: MergeFailureDisposition = MergeFailureDisposition.INDETERMINATE
    """Merge-skew attribution verdict from ``classify_merge_failure_disposition``
    (task 2381 α, mechanism M1 of plans/merge-skew-attribution-prd.md).
    Defaults to INDETERMINATE, preserving today's behaviour for callers that
    do not yet populate it (β routing/surfacing + γ runs.db event depend on
    this field, keying off α alone — no dependency inversion)."""
    skew_evidence: SkewEvidence | None = None
    """The bundle GATHERED by ``classify_merge_failure_disposition``
    (``ClassificationResult.observed_evidence``), carried so the step-18
    ``merge_attempt`` emit can persist bounded evidence into runs.db (task 3178).

    A non-None value is NOT a skew verdict — read ``disposition`` for that; see
    ``ClassificationResult`` for the full contract. The distinction is
    load-bearing HERE because it is what the emit guard keys on: an adjudicated
    INDETERMINATE (evidence exists) emits a row, a skipped or fail-open one
    (nothing gathered) emits none. ``None`` for callers that do not populate
    it."""
    landed_via_chain: int | None = None
    """``1`` on an item landed by a deep merge-ahead chain walk (task 3186 δ),
    and on an entry adopted on a green chain tip, which landed on that tip's
    verdict and so is part of its yield (tasks 7810, 10995); ``None`` for every
    ordinary sequential landing, and for an entry adopted on a non-chain
    verify's verdict — the "iff landed by a chain walk" half of the
    PRD contract.  Each of the k items a walk lands carries its own ``1``, so
    a walk contributes exactly k.

    THE UNIT IS PINNED BY A COMMITTED CONSUMER, not by prose.
    ``scripts/merge-deep-canary-predicate.sh:89-91`` already computes
    ``items_per = sum(landed_via_chain over all merge_finalized) / n_deep``
    and calls the result "items landed per deep verify run".  That arithmetic
    is only correct if the per-walk contributions SUM to the number of items
    the walk landed — which ``1``-per-landed-item satisfies by construction.
    Stamping the chain size k on every one of k items would report k²/n_deep
    instead, and stamping 1-indexed positions would report k(k+1)/2; η1's
    filter (``isinstance(..., int) and >= 1``) is also why a walk that lands
    nothing emits no value at all rather than a ``0``.  See
    test_merge_queue_deep_landing.py, which asserts the encoding through a
    verbatim transcription of that predicate rather than restating it."""
    block_category: MergeBlockCategory = MergeBlockCategory.MERGE_ERROR
    """The category the workflow files a generic ``blocked`` outcome under,
    stated by the producer rather than inferred from ``reason`` (task 7302)."""
    conflict_evidence: ConflictEvidence | None = None
    """The paths a ``conflict`` outcome, a train whose tip merge conflicted, or
    a needs-rebase bounce conflicted on, recorded into runs.db; ``None`` when
    no conflict was probed, the probe failed open, or git could not name the
    paths (task 7302)."""
    conflict_base: ConflictBase | None = None
    """The commit the merge was attempted on; set only on a ``conflict`` outcome, by :meth:`conflicted`, and ``None`` there when no sha named it."""
    stale_candidate: StaleCandidate | None = None
    """The tip a red verify merged and the tip its branch has moved to since,
    set only on a ``blocked`` red whose branch has moved past the verified tip
    (task 3962). The workflow re-verifies at the new tip instead of
    escalating."""
    vouched_by: VouchingVerdict | None = None
    """The verify this request landed on when it was not its own, else
    ``None`` (task 7810). Set only through :meth:`landed_on`."""
    failing_tests: tuple[FailingTest, ...] = ()
    """The confirmed main break's failing tests, for the fix-main filer's owner lookup.
    Set only by the main-health probe (task 12715)."""

    @classmethod
    def conflicted(
        cls, *, details: str, evidence: ConflictEvidence | None, base: ConflictBase | None,
    ) -> MergeOutcome:
        """The one constructor of a ``conflict`` outcome: its facts, and the reason rendered from them."""
        return cls(
            'conflict',
            reason=conflict_reason(base, evidence),
            conflict_details=details,
            conflict_evidence=evidence,
            conflict_base=base,
        )

    def landed_on(self, verdict: VouchingVerdict | None) -> MergeOutcome:
        """This outcome, landed on *verdict*'s green rather than its own verify.

        The ONE write site of :attr:`vouched_by`: every path that lands a
        request on another verify's green reaches it through
        :meth:`attributed` (an entry adopted on a containing verify, the chain
        link, the startup recovery, and any later adoption path).
        """
        if verdict is None:
            return self
        return dataclasses.replace(self, vouched_by=verdict)

    def attributed(self, attribution: LandingAttribution) -> MergeOutcome:
        """This outcome carrying *attribution*, the value its landing journaled."""
        return dataclasses.replace(
            self, landed_via_chain=attribution.landed_via_chain,
        ).landed_on(attribution.vouched_by)


class ItemLifecycleState(StrEnum):
    """The single source of an item's merge-queue lifecycle state
    (merge-queue-reliability PRD scope-4 iota / task 2164, L-1).

    Normalizes today's FOUR redundant state encodings — container
    membership across the five queues (``_queue``/the lane buffers/
    ``_verifier_queue``/the redispatch park/``VerifyDispatcher.dispatch``), the free-form
    ``InflightEntry.phase: str`` field (deleted by task lambda / task 2173 —
    phase is now derived via ``SpeculativeMergeWorker._entry_phase()``), the
    ``merge_lane/pipeline_items.py::InflightStatus`` sentinel enum, and the four worker transient side-fields
    (``_inflight_req``/``_remerging_item``/``_finalizing_head``/
    ``_dispatching_item``) — into ten members tracing the pipeline flow:
    queued -> (lane_buffered ->) merging -> awaiting_verify ->
    (redispatch_parked <->) dispatching -> verifying -> gate_reverify ->
    finalizing -> terminal.

    Members are ``str`` instances (mirrors
    ``merge_lane/pipeline_items.py::InflightStatus`` / :class:`OutcomeKind`). Only THREE members share a wire value with
    an existing live phase string today — ``VERIFYING`` ('verifying', set in
    ``VerifyDispatcher.run_inflight_verify``), ``GATE_REVERIFY`` ('gate_reverify'), and
    ``FINALIZING`` ('finalizing') (the latter two set in
    ``_finalize_inflight``) — so ``==``/``in`` comparisons against THOSE
    THREE raw strings keep working unchanged. The other seven members are
    new vocabulary replacing queue-membership / worker-side-field encodings
    that never had a phase-string form, so there is no existing raw string
    for them to stay compatible with.

    The live pipeline (``VerifyDispatcher.dispatch``) also sets phase values this enum
    does NOT model, so task kappa's downstream repoint is a value REMAP for
    these, not a mechanical rename:

      * ``_verify_phase = 'remerging'`` (cascade-remerge window) is the live
        string for the conceptual MERGING state used by the cascade-remerge
        edges in ``_LEGAL_TRANSITIONS`` below — the wire VALUES differ
        ('remerging' vs 'merging') even though the STATE is the same.
      * The (deleted) ``entry.phase`` values ``'abandoned'``, ``'halted'``,
        and ``'passthrough'`` (pre-dispatch abandon / operator-halt /
        decided-item passthrough branches) never had a member here at all —
        this substrate intentionally does not model them. Task lambda (task
        2173) confirmed all three values only ever appeared on entries
        finalized inline before any reader could observe them, so the
        omission was never a gap.

    This is ONLY the state vocabulary — see
    ``orchestrator.merge_lane.worker.ItemLifecycle`` for the request_id-keyed
    registry, ``orchestrator.merge_lane.worker._LEGAL_TRANSITIONS`` for the
    legal-edge table, and ``ItemLifecycle.transition()`` for the guarded
    mutator. Task iota delivers only this substrate; the sibling task kappa
    wires ``transition()`` at every put/pop call site and repoints
    ``snapshot()`` / the permit audit / liveness checks onto the registry.
    """

    QUEUED = 'queued'
    LANE_BUFFERED = 'lane_buffered'
    MERGING = 'merging'
    AWAITING_VERIFY = 'awaiting_verify'
    REDISPATCH_PARKED = 'redispatch_parked'
    DISPATCHING = 'dispatching'
    VERIFYING = 'verifying'
    GATE_REVERIFY = 'gate_reverify'
    FINALIZING = 'finalizing'
    TERMINAL = 'terminal'


@dataclasses.dataclass(frozen=True)
class DiskGuardOutcome:
    """What the pre-verify disk guard decided.

    ``reason`` is the blocked reason when free space on the merge worktree's
    volume stayed below the floor after pruning stale merge worktrees, and
    ``None`` to proceed with the verify.
    """

    reason: str | None


@dataclass(frozen=True)
class PostMergePyrightResult:
    """Structured return value from
    ``orchestrator/src/orchestrator/merge_lane/gates.py::_check_post_merge_pyright``.

    Attributes:
        failing_subprojects: Prefixes of subprojects whose unscoped
            type-check command exited non-zero (genuine type failure, not
            a timeout or infra error).  Empty list means clean.
        timed_out_subprojects: Prefixes of subprojects whose unscoped
            type-check command timed out.  A subproject can appear in both
            this list and ``failing_subprojects`` when ``block_on_timeout=True``
            (pre-advance gate), or only here when ``block_on_timeout=False``
            (post-advance check).  Empty list means no timeouts.
        detail: Bounded human-readable detail from the first failing
            subproject's output, for inclusion in the escalation reason.
        checked_tree: The tree of the worktree the check ran in, or None
            when git could not name it.
    """

    failing_subprojects: list[str] = field(default_factory=list)
    timed_out_subprojects: list[str] = field(default_factory=list)
    detail: str = ''
    checked_tree: str | None = None

    @property
    def broken(self) -> bool:
        """True when at least one subproject's type-check genuinely failed."""
        return bool(self.failing_subprojects)

    @property
    def timed_out(self) -> bool:
        """True when at least one subproject's type-check timed out."""
        return bool(self.timed_out_subprojects)


@dataclasses.dataclass(frozen=True)
class EscalationRecord:
    """An escalation as the merge lane files it.

    Everything ``escalation.models.Escalation`` needs except the id, which
    the queue mints at filing time.
    """

    task_id: str
    agent_role: str
    severity: str
    level: int
    category: str
    summary: str
    detail: str
    suggested_action: str


@dataclass(frozen=True)
class LaneTimingBudgets:
    """The merge lane's timing budgets, all derived from the merge-verify authorised budget (INV-16).

    Built by :meth:`derive`, which checks every ordering of
    ``orchestrator/src/orchestrator/verify_budget.py::derive_lane_timing``.
    Direct construction checks nothing, so a test can pin small values.
    """

    authorised_command_budget_secs: float
    no_progress_budget_secs: float
    no_progress_probe_secs: float
    worktree_grace_secs: float
    periodic_reap_min_age_secs: float

    @classmethod
    def derive(
        cls, config: OrchestratorConfig, covered: Sequence[ModuleConfig | None],
    ) -> LaneTimingBudgets:
        return cls(**derive_lane_timing(config, covered))

    @classmethod
    def for_registry(cls, config: OrchestratorConfig) -> LaneTimingBudgets:
        """The budgets of the lane verifying the root and every registered module, as load_config checks them."""
        return cls(**derive_registry_lane_timing(config))


@functools.cache
def package_default_lane_timing() -> LaneTimingBudgets:
    """:meth:`LaneTimingBudgets.derive` over the package defaults alone: a bare worker's timing."""
    return LaneTimingBudgets.derive(package_defaults_config(), [None])
