"""The verify dispatcher: the lane's one seam for running a verify.

:class:`VerifyDispatcher` dispatches a merged item onto a free verify host
and launches its in-flight verify on the held lease
(``orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun``),
binds every post-merge verify to the lane's shared context, and runs a parked
gate's history leg. It owns the verify tuning, the verify-attempt and
dead-verify-abort counts and the chain-invalidation flag, and nothing else;
the concerns it drives but does not own are reached through the ports in
``orchestrator/src/orchestrator/merge_lane/dispatch_ports.py``.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import functools
import logging
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Any, ClassVar, overload

from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.batch_rule import RulePlan
from orchestrator.merge_lane.chain_rounds import ChainRounds
from orchestrator.merge_lane.dead_base_ledger import DeadBaseSite, VoidPoint
from orchestrator.merge_lane.dispatch_ports import (
    ChainPlanning,
    DeadBases,
    DispatchCustody,
    DispatchRemerge,
    DispatchWorktrees,
    LaneVerifyContext,
    LeaseContention,
    MainTip,
    MergerAnchor,
    SpeculationPermits,
    VerifyFrontier,
)
from orchestrator.merge_lane.git_read import base_landed_or_none
from orchestrator.merge_lane.halt import HaltState
from orchestrator.merge_lane.inflight_verify import (
    InflightVerifyCall,
    InflightVerifyCounters,
    InflightVerifyLane,
    InflightVerifyRun,
    PlannedChainBuild,
)
from orchestrator.merge_lane.known_red import MainRedRelease
from orchestrator.merge_lane.known_red_arm import KnownRedHandles
from orchestrator.merge_lane.pipeline_items import (
    AnchorPending,
    ChainPlan,
    ChainResult,
    DecidedItem,
    InflightEntry,
    InflightEntrySlot,
    InflightStatus,
    InflightVerifyResult,
    NoHost,
    ParkedDispatch,
    RealMergeItem,
    RemergeBase,
    SpeculativeItem,
    VerifyBaseDivergence,
    VerifyWorktreeHandle,
    item_merge_wt,
    rests_on_base,
)
from orchestrator.merge_lane.ports import ClockPort, VerifyPort
from orchestrator.merge_lane.post_merge_verify import (
    placeholder_local_runner,
    run_post_merge_verify,
)
from orchestrator.merge_lane.remerge_base import DispatchAnchor, RemergeClaim, entry_successor_base
from orchestrator.merge_lane.reverify_gate_decision import DecidedGate
from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember, resolve_tested_tree
from orchestrator.merge_lane.types import (
    GroupMergeRequest,
    ItemLifecycleState,
    LaneTimingBudgets,
    MergeOutcome,
    MergeRequest,
)
from orchestrator.merge_pool_facts import with_chain_as_built
from orchestrator.merge_verify_facts import (
    BaseRelation,
    MergeVerifyDispatchFacts,
    RemergeReason,
    RunnerReason,
    classify_base_relation,
)
from orchestrator.verify_host_policy import merge_host_policy
from orchestrator.verify_runner import HostAllocator, HostLease, LocalRunner, RunnerUnavailable

logger = logging.getLogger('orchestrator.merge_lane')

GATE_INLINE_VERIFY_FACTS = MergeVerifyDispatchFacts(
    runner_reason=RunnerReason.LOCAL_ONLY_RULE, base_relation=BaseRelation.MAIN,
)
"""A gate's inline verify checks the head rebased onto main, on the local-only runner."""

_GATE_ON_HEAD_HOST_FACTS = MergeVerifyDispatchFacts(
    runner_reason=RunnerReason.GATE_ON_HEAD_HOST, base_relation=BaseRelation.MAIN,
)
"""A decided docs gate's inline check on the remote the parked head holds (task 14033)."""


@dataclasses.dataclass(frozen=True)
class _DeadBase:
    """INV-3 at dispatch: the item's base is a known-dead commit, *dead_link*."""

    dead_link: str
    dead_bases: DeadBases
    site: ClassVar[DeadBaseSite] = DeadBaseSite.DISPATCH_VOID

    def announce(self, item: SpeculativeItem, anchor: RemergeBase) -> None:
        self.dead_bases.emit_dead_base_discard(
            item.request, item, self.dead_link, VoidPoint.DISPATCH, anchor,
        )
        logger.info(
            'Task %s: dead-base straggler at dispatch (dead link %s) — '
            're-merging (%s) instead of burning a verify',
            item.request.task_id, self.dead_link, anchor.reason.value,
        )


@dataclasses.dataclass(frozen=True)
class _StaleMerge:
    """Mechanism 2: the item was merged onto a base that is no longer the one to verify on."""

    reason: str
    remerge: DispatchRemerge
    site: ClassVar[DeadBaseSite] = DeadBaseSite.STALE_DISCARD

    def announce(self, item: SpeculativeItem, anchor: RemergeBase) -> None:
        self.remerge.emit_stale_discard(item.request.task_id, self.reason, anchor)
        logger.info(
            'Task %s: discarding stale merge (%s), re-merging (%s)',
            item.request.task_id, self.reason, anchor.reason.value,
        )


@dataclasses.dataclass(frozen=True)
class _Placement:
    """Where one held-lease dispatch verifies: its facts, labels and any planned deep chain."""

    facts: MergeVerifyDispatchFacts
    depth: int
    plan: ChainPlan | None
    rule_plan: RulePlan | None
    divergence: VerifyBaseDivergence | None
    base_on_main: bool


def _owner_member(item: RealMergeItem) -> TreeMember:
    """The verifying entry's owner; a gate-rebased head has no branch tip of its own."""
    return TreeMember(
        request_id=item.request.request_id,
        task_id=item.request.task_id,
        merge_commit=(item.merge_result.merge_commit or '').strip(),
        tip=None if item.gate_rebase_of is not None else item.merged_branch_tip,
        own=True,
    )


def _link_members(chain: ChainResult | None) -> tuple[TreeMember, ...]:
    """Each link a built chain stacked on the owner, in land order."""
    if chain is None:
        return ()
    return tuple(
        TreeMember(request_id=rid, task_id=task_id, merge_commit=commit, tip=tip, own=True)
        for rid, (task_id, commit), tip in zip(
            chain.link_request_ids, chain.links, chain.link_tips, strict=True,
        )
    )


def _build_decision(plan: ChainPlan | None) -> asyncio.Future[None] | None:
    """The undone decision a planned build resolves (task 12569); None with no plan."""
    return None if plan is None else asyncio.get_running_loop().create_future()


def _decide(decided: asyncio.Future[None] | None) -> None:
    """Mark a planned build decided, once; a no-op with no plan or once done."""
    if decided is not None and not decided.done():
        decided.set_result(None)


def _passthrough(
    item: DecidedItem, was_speculative: bool, started_at: float | None = None,
) -> InflightEntry:
    return InflightEntry(
        item=item, lease=None, verify_task=None, merge_wt=None,
        was_speculative=was_speculative, passthrough_outcome=item.immediate_outcome,
        started_at=started_at, permit=item.permit,
    )


def _anchor_reason(item: RealMergeItem, remerged: bool, stacking: DispatchAnchor) -> RemergeReason:
    """The base decision *item*'s verify runs under: its re-merge claim's
    anchor when this dispatch re-merged it, else the base policy's answer."""
    if remerged and item.remerge_base is not None:
        return item.remerge_base.reason
    return stacking.anchor.reason


def _predispatch(item: SpeculativeItem, status: InflightStatus) -> InflightEntry:
    return InflightEntry(
        item=item, lease=None, verify_task=None, merge_wt=None,
        was_speculative=item.speculative, status=status, permit=item.permit,
    )


class VerifyDispatcher:
    """Runs the lane's verifies and owns their tuning and counts.

    The no-progress budget and probe interval come from the lane's
    :class:`LaneTimingBudgets`, fixed at construction. The rest of the tuning
    is class-level with per-instance overrides read live, so a test sets a
    small value on the instance the worker exposes as ``verify_dispatch``.
    """

    VERIFY_ABANDON_POLL_SECS: float = 10.0
    """How often an in-flight verify, and the verifier loop's waits, re-check
    for an abandoned waiter or an operator halt; negligible over a verify."""

    MAX_INFLIGHT_DEAD_VERIFY_ABORTS: int = 3
    """Consecutive no-progress aborts of one task before it resolves 'blocked'
    instead of re-queuing a deterministically hanging verify forever."""

    CONTENDED_LEASE_REQUEUE_WARN_STREAK: int = 5
    """Consecutive contended-lane defers at which the per-defer WARNING is
    raised once to an ERROR (task 2828): ~25 min of continuous contention,
    past any short legitimate holder."""

    CONTENDED_LEASE_DEFER_MIN_PERIOD_SECS: float = 30.0
    """Minimum period between contended-lane defers of one task (task 3003).

    The sleep is ``max(0, period - exc.wait_secs)``, so the bounded-wait
    raisers (reset 30s, lease 300s) add nothing; it exists for
    MergeVerifyLeaseHeld, whose immediate refusal would otherwise spin
    merge -> refuse -> requeue at git speed for the holder's whole window.
    0.0 opts out.
    """

    MAX_CONTENDED_LEASE_DEFER_SECS: float = 14400.0
    """Elapsed-time cap on an unbroken contended-lane defer streak, after which
    the defer resolves 'blocked' (task 3003). It must stay above the longest
    legitimate holder (a 1-2h merge-ahead train), and is elapsed time rather
    than a count because each raiser re-attempts at a different period."""

    ORPHAN_REAP_TIMEOUT_SECS: float = 5.0
    """Bound on an in-flight verify's orphan-guard reap (task 3043): both
    external cancellers await the outer verify, so an unbounded reap against
    an unreachable host would stall shutdown or the head-failure cascade."""

    def __init__(
        self,
        *,
        git_ops: Callable[[], GitOps],
        host_allocator: Callable[[OrchestratorConfig], HostAllocator],
        clock: ClockPort,
        verifier: VerifyPort,
        halt: HaltState,
        lane_context: LaneVerifyContext,
        custody: DispatchCustody,
        frontier: VerifyFrontier,
        chain_planning: ChainPlanning,
        permits: SpeculationPermits,
        remerge: DispatchRemerge,
        main_tip: MainTip,
        dead_bases: DeadBases,
        merger: MergerAnchor,
        worktrees: DispatchWorktrees,
        contention: LeaseContention,
        timing: LaneTimingBudgets,
        chain_rounds: ChainRounds,
    ) -> None:
        self._git_ops = git_ops
        self._host_allocator = host_allocator
        self._clock = clock
        self._verifier = verifier
        self._halt = halt
        self._lane_context = lane_context
        self._custody = custody
        self._frontier = frontier
        self._chain_planning = chain_planning
        self._permits = permits
        self._remerge = remerge
        self._main_tip = main_tip
        self._dead_bases = dead_bases
        self._merger = merger
        self._worktrees = worktrees
        self._chain_rounds = chain_rounds
        self._chain_invalidated = False
        self._announced_parks: dict[str, str | None] = {}
        self._counters = InflightVerifyCounters()
        self._inflight_lane = InflightVerifyLane(
            git_ops=git_ops,
            clock=clock,
            halt=halt,
            tuning=self,
            timing=timing,
            counters=self._counters,
            custody=custody,
            chain_planning=chain_planning,
            chain_rounds=chain_rounds,
            worktrees=worktrees,
            contention=contention,
            event_store=lane_context.event_store,
            escalation_queue=lane_context.escalation_queue,
            retry_budgets=lane_context.retry_budgets,
            # The in-flight verify alone carries the known-red book; gate_inline_verify does not (task 12435).
            post_merge_verify=lambda *args, **kwargs: self.post_merge_verify(
                *args, known_red=lane_context.known_red(), **kwargs,
            ),
            live_trees=lambda: self._frontier.live_trees(),
        )

    def note_chain_invalidated(self) -> None:
        """A head failure tore down its followers: the next speculative dispatch re-merges."""
        self._chain_invalidated = True

    def chain_invalidated(self) -> bool:
        """Whether the next speculative dispatch re-merges as ``chain_invalidated``.

        Raised by :meth:`note_chain_invalidated` and by a dispatch that
        re-merged; cleared by any other dispatch that reaches a verdict path.
        """
        return self._chain_invalidated

    def verify_attempts(self) -> int:
        """Local verify attempts that reached a verify, over the lane's lifetime."""
        return self._counters.verify_attempts

    def dead_verify_aborts(self, task_id: str) -> int:
        """*task_id*'s consecutive no-progress aborts so far."""
        return self._counters.dead_verify_aborts(task_id)

    async def run_inflight_verify(
        self,
        item: RealMergeItem,
        lease: Any,  # HostLease
        depth: int | None = None,
        *,
        chain_items: int = 1,
        chain: ChainResult | None = None,
        verify_wt: VerifyWorktreeHandle | None = None,
        entry_slot: InflightEntrySlot | None = None,
        dispatch_facts: MergeVerifyDispatchFacts | None = None,
        planned_build: PlannedChainBuild | None = None,
    ) -> InflightVerifyResult:
        """Verify *item* on *lease*; see :class:`InflightVerifyCall` for the arguments.

        The positional arity stays three so the ``(item, lease, depth=None,
        **_kw)`` stand-ins across the suite stay compatible.
        A local lease swaps onto the warm lane and counts the attempt; a
        remote one dispatches on ``lease.runner``. A RunnerUnavailable benches
        the host and returns RUNNER_UNAVAILABLE for the caller to re-dispatch.
        """
        call = InflightVerifyCall(
            item=item, lease=lease, depth=depth,
            chain_items=chain_items, chain=chain, verify_wt=verify_wt,
            entry_slot=entry_slot, dispatch_facts=dispatch_facts, planned_build=planned_build,
        )
        return await InflightVerifyRun(self._inflight_lane, call).run()

    @overload
    def post_merge_verify(
        self, git_ops: GitOps, req: MergeRequest, merge_wt: Path, *, known_red: None = None, **per_call: Any,
    ) -> Coroutine[Any, Any, MergeOutcome | None]: ...

    @overload
    def post_merge_verify(
        self, git_ops: GitOps, req: MergeRequest, merge_wt: Path, *,
        known_red: KnownRedHandles | None, **per_call: Any,
    ) -> Coroutine[Any, Any, MergeOutcome | MainRedRelease | None]: ...

    def post_merge_verify(
        self, git_ops: GitOps, req: MergeRequest, merge_wt: Path, *,
        known_red: KnownRedHandles | None = None, **per_call: Any,
    ) -> Coroutine[Any, Any, MergeOutcome | MainRedRelease | None]:
        """The single place that decides which lane handles a single-branch merge verify inherits.

        Only a call carrying *known_red* can end in a ``MainRedRelease`` (task 12439).
        """
        context = self._lane_context
        return run_post_merge_verify(
            git_ops, req, merge_wt, known_red=known_red,
            event_store=context.event_store(),
            quarantine_divergent=context.quarantine_divergent,
            escalation_queue=context.escalation_queue(),
            halt_hook=context.halt_hook,
            dry_run_handles=context.dry_run_handles(),
            main_health_probe_handles=context.main_health_probe(),
            verifier=self._verifier,
            **per_call,
        )

    async def gate_inline_verify(
        self, git_ops: GitOps, req: MergeRequest, merge_wt: Path, *,
        lease: HostLease | None = None, decided_gate: DecidedGate | None = None, **gate_kwargs: Any,
    ) -> MergeOutcome | None:
        """Run a parked gate's inline leg: the only verify a single-branch gate runs itself.

        A full re-verify leaves the gate as a dispatch of the rebased head
        (task 8525), so what a parked gate still verifies is a declared
        history leg on a same tree, or the docs checks of a docs-class main
        delta (task 6661). A *decided_gate* on a remote *lease*, the host the
        parked head still holds, runs there, its plan on the wire spec (task
        14033). A ``RunnerUnavailable`` benches that host by name, leaving its
        release to finalize, and the check re-runs on local. Every other
        inline leg runs on local, unleased, whatever host the head holds.
        """
        def local() -> Coroutine[Any, Any, MergeOutcome | None]:
            return self.post_merge_verify(
                git_ops, req, merge_wt, known_red=None, decided_gate=decided_gate,
                dispatch_facts=with_chain_as_built(GATE_INLINE_VERIFY_FACTS, req, None), **gate_kwargs,
            )
        if decided_gate is None or lease is None or lease.is_local:
            return await local()
        try:
            return await self.post_merge_verify(
                git_ops, req, merge_wt, known_red=None, decided_gate=decided_gate, runner=lease.runner,
                dispatch_facts=with_chain_as_built(_GATE_ON_HEAD_HOST_FACTS, req, None), **gate_kwargs,
            )
        except RunnerUnavailable as exc:
            self._custody.bench_unavailable_runner(lease.name, exc)
            logger.warning(
                'Task %s: the docs gate gave no verdict on %s (%s); benched, re-checking on local',
                req.task_id, lease.name, exc.kind,
            )
        return await local()

    async def dispatch(self, item: SpeculativeItem) -> InflightEntry | ParkedDispatch:
        """Dispatch *item* to a verify host.

        An :class:`InflightEntry` for the caller's frontier, which is a
        passthrough with no lease for an abandoned, halted or decided item, or
        a :class:`ParkedDispatch` for the redispatch park: :class:`NoHost`
        when no slot is free, holding the item this dispatch produced (a
        dispatch-time re-merge's replacement when there was one), or
        :class:`AnchorPending` when its live anchor is still building its
        chain, holding the item untouched (task 12569). A conflict decided on
        a base INV-3 finds dead parks the same way, else is re-merged first and
        its replacement dispatched in its place (task 7250). No return carries
        a cap permit.
        """
        item = self._release_cap_permit(item)
        req = item.request
        announced_tip = self._announced_parks.pop(req.request_id, None)
        if self._custody.request_abandoned(req):
            return await self._abandon_predispatch(item)
        halted = self._halt.is_operator_halted or self._custody.admission_halted()
        if halted and isinstance(item, RealMergeItem):
            return await self._requeue_predispatch(item)
        if isinstance(item, DecidedItem):
            return await self._dispatch_decided(item, halted, announced_tip)
        allocator = self._host_allocator(req.config)
        if allocator.free_host_count(policy=merge_host_policy(req.config)) == 0:
            return NoHost(item)
        return await self._dispatch_on_free_host(item, allocator, announced_tip)

    async def _dispatch_decided(
        self, item: DecidedItem, halted: bool, announced_tip: str | None,
    ) -> InflightEntry | ParkedDispatch:
        """Pass *item*'s outcome through, unless INV-3 finds the base it was decided on dead.

        Only an item that rests on its base (``pipeline_items.py::rests_on_base``) is
        judged, and main is read only with a non-empty ledger.  A conflict
        decided on a dead base is re-merged instead of delivered (task 7250);
        as for a built item, a halt requeues it instead, and a provisional
        anchor parks it, before anything is merged.
        """
        self._chain_invalidated = False
        if not rests_on_base(item) or not self._dead_bases.has_dead_bases():
            return _passthrough(item, item.speculative)
        main_sha = await self._main_tip.main_sha_or_empty('dispatch chain check')
        cause = self._dead_base_cause(item, main_sha)
        if cause is None:
            return _passthrough(item, item.speculative)
        if halted:
            return await self._requeue_predispatch(item)
        stacking = self._remerge.dispatch_anchor(item, main_sha)
        if stacking.tip_pending:
            return self._park_for_the_build(item, stacking.anchor.tip, announced_tip)
        return await self._remerge_decided(item, main_sha, cause, stacking)

    async def _remerge_decided(
        self, item: DecidedItem, main_sha: str, cause: _DeadBase, stacking: DispatchAnchor,
    ) -> InflightEntry | ParkedDispatch:
        """Re-merge *item* onto its claimed base and dispatch the replacement in its place.

        A merged replacement is launched as built: Mechanism 2's inputs did
        not change during the re-merge, so it is not asked again.
        """
        replacement = await self._remerge_stale(item, main_sha, cause)
        if isinstance(replacement, DecidedItem):
            return _passthrough(replacement, item.speculative, self._clock.now())
        allocator = self._host_allocator(item.request.config)
        if allocator.free_host_count(policy=merge_host_policy(item.request.config)) == 0:
            return NoHost(replacement)
        return await self._launch_replacement(
            replacement, allocator, item.speculative, _anchor_reason(replacement, True, stacking),
        )

    def _release_cap_permit(self, item: SpeculativeItem) -> SpeculativeItem:
        """Mechanism 1: hand the merger-ahead cap back on drain, before any branching."""
        if isinstance(item, RealMergeItem) and item.cap_permit is not None:
            self._permits.release_cap_permit(item.cap_permit)
            return dataclasses.replace(item, cap_permit=None)
        return item

    async def _abandon_predispatch(self, item: SpeculativeItem) -> InflightEntry:
        """The waiter gave up before dispatch: no Future resolves, so retirement is the exit."""
        abandoned_wt = item_merge_wt(item)
        if abandoned_wt is not None:
            with contextlib.suppress(BaseException):
                await self._worktrees.cleanup_owned(abandoned_wt)
        self._chain_invalidated = False
        self._custody.record_abandoned_item(item)
        self._custody.retire_item(item.request.request_id)
        return _predispatch(item, InflightStatus.ABANDONED_PREDISPATCH)

    async def _requeue_predispatch(self, item: SpeculativeItem) -> InflightEntry:
        """A halt holds the item back; its Future stays pending for finalize to skip."""
        with contextlib.suppress(BaseException):
            await self._worktrees.cleanup_owned(item_merge_wt(item))
        self._custody.requeue_built_item(item)
        self._chain_invalidated = False
        return _predispatch(item, InflightStatus.REQUEUED_PREDISPATCH)

    async def _dispatch_on_free_host(
        self, item: RealMergeItem, allocator: HostAllocator, announced_tip: str | None,
    ) -> InflightEntry | ParkedDispatch:
        """Re-merge a stale or dead-based item first, then verify what is current.

        An item whose live anchor is still provisional parks before any
        re-merge cause is weighed, so it takes no lease, discards nothing and
        keeps its permit (task 12569). The entry keeps the ORIGINAL
        speculative flag; the permit follows the item, so a replacement
        carries the permit its claim decided.
        """
        was_speculative = item.speculative
        in_verify = self._frontier.has_inflight_verify()
        main_sha = await self._dispatch_main_sha(item, in_verify)
        stacking = self._remerge.dispatch_anchor(item, main_sha)
        if stacking.tip_pending:
            return self._park_for_the_build(item, stacking.anchor.tip, announced_tip)
        cause = self._remerge_cause(item, main_sha, in_verify, stacking)
        if cause is not None:
            replacement = await self._remerge_stale(item, main_sha, cause)
            if isinstance(replacement, DecidedItem):
                self._chain_invalidated = True
                return _passthrough(replacement, was_speculative, self._clock.now())
            item = replacement
        self._chain_invalidated = cause is not None
        anchor_reason = _anchor_reason(item, cause is not None, stacking)
        if cause is None:
            return await self._launch(item, allocator, was_speculative, anchor_reason)
        return await self._launch_replacement(item, allocator, was_speculative, anchor_reason)

    def _park_for_the_build(
        self, item: SpeculativeItem, tip: str | None, announced_tip: str | None,
    ) -> AnchorPending:
        """*item* waits for its anchor's owner to decide its successor base
        (task 12569).  The park is logged at INFO once per request and
        provisional *tip*; the poll's repeat parks behind the tip
        *announced_tip* already named log at DEBUG."""
        self._announced_parks[item.request.request_id] = tip
        logger.log(
            logging.DEBUG if tip == announced_tip else logging.INFO,
            'Task %s: live tip %s is provisional while its owner builds its chain; '
            'parked until the build decides',
            item.request.task_id, tip,
        )
        return AnchorPending(item)

    async def _dispatch_main_sha(self, item: RealMergeItem, in_verify: bool) -> str:
        """Main, read only when a consumer needs it; '' fails the checks open.

        The dead-base check needs it only with a non-empty ledger, and
        Mechanism 2 only for a non-speculative, non-group item with no verify
        in flight, so the steady speculative path reads no main at all.
        """
        needs_main = self._dead_bases.has_dead_bases() or (
            not in_verify and not item.speculative
            and not isinstance(item.request, GroupMergeRequest)
        )
        if not needs_main:
            return ''
        return await self._main_tip.main_sha_or_empty('dispatch chain check')

    def _remerge_cause(
        self, item: RealMergeItem, main_sha: str, in_verify: bool, stacking: DispatchAnchor,
    ) -> _DeadBase | _StaleMerge | None:
        """Why *item* must be re-merged before it is verified, if it must.

        A dead base or a restack comes first. Mechanism 2 waits for an empty
        verify frontier, since a speculative item stacked on an in-flight
        predecessor is the head-failure cascade's to re-merge.
        """
        cause = self._dead_base_or_restack_cause(item, main_sha, stacking)
        if cause is not None or in_verify:
            return cause
        reason = self._stale_merge_reason(item, main_sha)
        return None if reason is None else _StaleMerge(reason, self._remerge)

    def _dead_base_or_restack_cause(
        self, item: RealMergeItem, main_sha: str, stacking: DispatchAnchor,
    ) -> _DeadBase | _StaleMerge | None:
        """INV-3, then the stacking rule: the causes a re-merge's replacement is re-checked against.

        INV-3 (plans/merge-verdict-integrity-prd.md §3.3) is checked
        regardless of in-flight verifies, and even when main could not be
        read: a straggler built on a commit already re-merged away would burn
        a whole verify (the 5260 gap).  Then the stacking rule: an item whose
        tree lacks the base policy's live tip is re-merged onto it
        (plans/merge-lane-policy-prd.md D1 as amended by task 11002).
        """
        dead_base = self._dead_base_cause(item, main_sha)
        if dead_base is None and stacking.restack:
            return _StaleMerge('not_on_live_tip', self._remerge)
        return dead_base

    def _dead_base_cause(self, item: SpeculativeItem, main_sha: str) -> _DeadBase | None:
        """INV-3 alone: the dead base *item* rests on, if it does."""
        dead_link = self._dead_bases.chain_dead_link(item, main_sha)
        return None if dead_link is None else _DeadBase(dead_link, self._dead_bases)

    def _stale_merge_reason(self, item: RealMergeItem, main_sha: str) -> str | None:
        """Mechanism 2's reason, or None.

        A speculative item's base is its predecessor's commit by design, so
        main moving never makes it stale (task 1862 step-4): only a failed
        predecessor or an invalidated chain does. A failed main read skips
        the ``main_advanced`` check rather than comparing against ''.
        """
        if item.speculative:
            if self._remerge.previous_failed():
                return 'previous_failed'
            return 'chain_invalidated' if self._chain_invalidated else None
        if isinstance(item.request, GroupMergeRequest) or not main_sha:
            return None
        return 'main_advanced' if item.base_sha != main_sha else None

    async def _remerge_stale(
        self, item: SpeculativeItem, main_sha: str, cause: _DeadBase | _StaleMerge,
    ) -> SpeculativeItem:
        """Discard *item*'s build, if it made one, and re-merge it onto its claimed base.

        The registry holds the request at MERGING for the re-merge window.
        The replacement's base can die, or its anchor move, while the
        re-merge runs, so it is re-checked once against INV-3 and the
        stacking rule before the window closes (task 12567).  A merger
        holding *item*'s commit (D2) is re-pointed only at the final
        replacement, so it never stacks on an intermediate one that the
        re-check discards.  A decided item built no commit, so no merger
        holds one (task 7250).
        """
        req = item.request
        built = item if isinstance(item, RealMergeItem) else None
        self._custody.note_transition(
            req.request_id, ItemLifecycleState.DISPATCHING, ItemLifecycleState.MERGING, req,
        )
        replacement = await self._recheck_replacement(
            await self._remerge_once(item, main_sha, cause, held_by_merger=built), main_sha,
            held_by_merger=built,
        )
        if built is not None:
            self._merger.reanchor_merger_on(built, replacement)
        self._custody.note_transition(
            req.request_id, ItemLifecycleState.MERGING, ItemLifecycleState.DISPATCHING,
            replacement,
        )
        return replacement

    async def _recheck_replacement(
        self, replacement: SpeculativeItem, main_sha: str, *,
        held_by_merger: RealMergeItem | None,
    ) -> SpeculativeItem:
        """Re-merge *replacement* once more when its base died or its tree lost
        the live tip while it was re-merged; what that returns is final.  A
        decided replacement has no tree to restack, so only a dead base it
        rests on re-merges it (task 7250)."""
        if not rests_on_base(replacement):
            return replacement
        if isinstance(replacement, RealMergeItem):
            stacking = self._remerge.dispatch_anchor(replacement, main_sha)
            cause = self._dead_base_or_restack_cause(replacement, main_sha, stacking)
        else:
            cause = self._dead_base_cause(replacement, main_sha)
        if cause is None:
            return replacement
        return await self._remerge_once(replacement, main_sha, cause, held_by_merger=held_by_merger)

    async def _remerge_once(
        self, item: SpeculativeItem, main_sha: str, cause: _DeadBase | _StaleMerge, *,
        held_by_merger: RealMergeItem | None,
    ) -> SpeculativeItem:
        """Free *item*'s build, claim its base, announce *cause* and re-merge it.

        The discarded build's own commit is recorded dead, so a straggler
        stacked on it is caught by this same dispatch-time check.
        """
        await self._worktrees.cleanup_owned(item_merge_wt(item))
        claim = self._remerge.claim_remerge_base(item, main_sha, item.permit)
        cause.announce(item, claim.anchor)
        if isinstance(item, RealMergeItem):
            self._dead_bases.record_item_commit_dead(item, cause.site, False)
        return await self._remerge_at_dispatch(item, claim, held_by_merger)

    async def _remerge_at_dispatch(
        self, item: SpeculativeItem, claim: RemergeClaim, held_by_merger: RealMergeItem | None,
    ) -> SpeculativeItem:
        """Re-merge *item* onto *claim*; when that raises, a merger holding
        *held_by_merger*'s commit (D2) re-points at the live tip."""
        try:
            return await self._remerge.remerge(item, claim)
        except BaseException:
            if held_by_merger is not None:
                self._merger.notify_merger_of_dead((held_by_merger.merge_result.merge_commit or '',))
            raise

    async def _launch_replacement(
        self, replacement: RealMergeItem, allocator: HostAllocator, was_speculative: bool,
        anchor_reason: RemergeReason,
    ) -> InflightEntry | NoHost:
        """:meth:`_launch` a re-merge's replacement, discarding it when the launch raises."""
        try:
            return await self._launch(replacement, allocator, was_speculative, anchor_reason)
        except BaseException:
            await self._discard_unlaunched_replacement(replacement)
            raise

    async def _discard_unlaunched_replacement(self, replacement: RealMergeItem) -> None:
        """Free the permit and worktree of a re-merge's replacement no entry
        ever held, and record its commit dead so a merger re-pointed onto it moves off."""
        if replacement.permit is not None:
            with contextlib.suppress(BaseException):
                self._permits.release_permit(replacement.permit)
        with contextlib.suppress(BaseException):
            await self._worktrees.cleanup_owned(replacement.merge_wt)
        self._dead_bases.record_item_commit_dead(replacement, DeadBaseSite.DISPATCH_VOID, True)

    async def _launch(
        self, item: RealMergeItem, allocator: HostAllocator, was_speculative: bool,
        anchor_reason: RemergeReason,
    ) -> InflightEntry | NoHost:
        """Acquire a host for *item* and launch its verify; :class:`NoHost` when
        the slot seen free was taken meanwhile (the drift check takes slots too).

        LEASE/PERMIT LEAK GUARD (task 3185): from the acquire until the verify
        task exists, the lease and the speculation permit are held by this
        frame alone, across the awaits of :meth:`_place`. Any raise hands both
        back (``release``, not ``cancel_and_release``: nothing is dispatched
        on the lease yet) and re-raises unchanged. A ``return`` in that window
        would leak the lease. A planned chain's reservation is taken by
        :meth:`_place`'s last, synchronous call, so a raise after it is
        unexpected; the same arm still ends any reservation, idempotently, so
        no link stays hidden from the pick if one does. No merge-chain round
        is minted before :meth:`_start_verify`, so that end names none. From the verify task
        on, lease, permit and reservation follow the entry's own release paths
        (task 7824).
        """
        lease = await allocator.acquire(
            self._local_runner_factory(item), policy=merge_host_policy(item.request.config),
        )
        if lease is None:
            return NoHost(item)
        try:
            placement = await self._place(item, lease, anchor_reason)
        except BaseException:
            with contextlib.suppress(BaseException):
                self._chain_planning.end_chain_reservation(item.request.request_id, None)
            with contextlib.suppress(BaseException):
                await allocator.release(lease)
            if item.permit is not None:
                with contextlib.suppress(BaseException):
                    self._permits.release_permit(item.permit)
            raise
        return self._start_verify(item, lease, placement, was_speculative)

    def _local_runner_factory(self, item: RealMergeItem) -> Callable[[], LocalRunner]:
        """The local runner, built only when the local host is selected; the
        in-flight verify warm-swaps its worktree."""
        return lambda: placeholder_local_runner(item.merge_wt, item.request, self._verifier)

    async def _place(
        self, item: RealMergeItem, lease: HostLease, anchor_reason: RemergeReason,
    ) -> _Placement:
        """Decide this held-lease dispatch's facts, depth label and deep chain plan.

        The depth label is the height of the verify frontier ahead of *item*.
        The plan reserves its links, so it is the last call, after every await:
        no await separates the reservation from the verify task that builds the
        chain (task 7824).
        """
        guard_main = await self._read_guard_main()
        landed = await base_landed_or_none(
            self._git_ops(), item.base_sha, guard_main, reader=f'Task {item.request.task_id}',
        )
        divergence = self._observe_verify_base(item, guard_main, landed)
        stacked_on, rebased_heads = self._frontier.frontier_base_commits()
        facts = MergeVerifyDispatchFacts(
            runner_reason=lease.reason,
            base_relation=classify_base_relation(
                item.base_sha, main_sha=guard_main, base_landed=landed,
                stacked_on=stacked_on, rebased_heads=rebased_heads,
            ),
        )
        depth = self._frontier.frontier_depth()
        deep = self._chain_planning.deep_chain_placement(item, depth, lease.is_local)
        return _Placement(
            facts=facts.with_chain_depth_reason(deep.depth_reason).with_anchor_reason(anchor_reason),
            depth=depth,
            plan=deep.plan,
            rule_plan=deep.rule_plan,
            divergence=divergence,
            base_on_main=landed is True,
        )

    async def _read_guard_main(self) -> str | None:
        """This dispatch's fresh main, or None on any git error (fail-open)."""
        guard_main: str | None = None
        with contextlib.suppress(Exception):
            guard_main = await self._git_ops().get_main_sha()
            self._main_tip.note_main_sha(guard_main)
        return guard_main

    def _observe_verify_base(
        self, item: RealMergeItem, guard_main: str | None, landed: bool | None,
    ) -> VerifyBaseDivergence | None:
        """The PRD §5.3 verify-base detector, skipped when main was unreadable.

        A detector, never a refusal (esc-3206-3): INV-3 enforces soundness at
        adoption. Making the detector raise would be swallowed here, and a
        refusal returning from this window would leak the lease.
        """
        if guard_main is None:
            return None
        with contextlib.suppress(Exception):
            return self._frontier.verify_base_divergence(item, guard_main, landed)
        return None

    def _start_verify(
        self, item: RealMergeItem, lease: HostLease, placement: _Placement,
        was_speculative: bool,
    ) -> InflightEntry:
        """Start the verify task and build the entry that owns it.

        ``chain_items`` is 1 on both arms: the deep arm counts its own links,
        and the frontier is the base, not the chain (``chain_items >= 2`` is
        the deep-verify discriminator). The entry's ``merge_wt`` is the item's
        own ephemeral even on the chain arm, where the verify disposes of it.
        The tested tree's base is resolved here, at dispatch; a planned chain's
        tree is published by its verify task when the build returns. A planned
        entry's successor base stays undecided until then, or until the verify
        task ends first (task 12569). A planned chain mints its merge-chain
        round before the verify task that builds it exists (task 10759).
        """
        verify_wt = VerifyWorktreeHandle(merge_wt=item.merge_wt, spec_warm=False)
        entry_slot = InflightEntrySlot()
        base_tree = self._resolve_base_tree(item, placement.base_on_main)
        decided = _build_decision(placement.plan)
        chain_id = None if placement.plan is None else self._chain_rounds.mint(
            item.request, placement.plan, placement.rule_plan,
        )
        planned_build = None if placement.plan is None else PlannedChainBuild(
            placement.plan,
            functools.partial(self._publish_build, entry_slot, base_tree, decided),
            chain_id=chain_id,
        )
        verify_task = asyncio.ensure_future(
            self._custody.release_at_verdict(
                functools.partial(
                    self.run_inflight_verify,
                    item, lease, depth=placement.depth,
                    chain_items=1, verify_wt=verify_wt, entry_slot=entry_slot,
                    dispatch_facts=placement.facts, planned_build=planned_build,
                ),
                entry_slot,
            ),
        )
        if decided is not None:
            verify_task.add_done_callback(lambda _task: _decide(decided))
        entry = InflightEntry(
            item=item,
            lease=lease,
            verify_task=verify_task,
            merge_wt=item.merge_wt,
            was_speculative=was_speculative,
            started_at=self._clock.now(),
            permit=item.permit,
            verify_wt=verify_wt,
            verify_base_divergence=placement.divergence,
            chain_plan=placement.plan,
            rule_plan=placement.rule_plan,
            successor_base_decided=decided,
            chain_id=chain_id,
        )
        entry_slot.entry = entry
        if placement.plan is None:
            self._publish_tree(entry_slot, base_tree, None)
        return entry

    def _publish_build(
        self, entry_slot: InflightEntrySlot, base_tree: TestedTree | None,
        decided: asyncio.Future[None] | None, chain: ChainResult | None,
    ) -> None:
        """Publish what a planned build produced, decide the merger's hold on
        it, then mark the build *decided*.

        The chain, then the tree, go on the entry first, so a successor the
        merger stacks on the chain tip finds that tree among the live trees.
        *decided* is set last, in a ``finally``, so a dispatch it wakes finds
        both on the entry, and a raising decision still wakes it (task 12569).
        """
        try:
            if chain is not None:
                self._publish_chain(entry_slot, chain)
            self._publish_tree(entry_slot, base_tree, chain)
            self._chain_planning.decide_successor_base(entry_slot)
        finally:
            _decide(decided)

    def _publish_chain(self, entry_slot: InflightEntrySlot, chain: ChainResult) -> None:
        """Publish *chain* on the entry, once; never raises, as :meth:`_publish_tree`
        never does. A refused chain is logged and the entry keeps the one it has."""
        try:
            entry_slot.publish_chain(chain)
        except Exception:
            logger.exception('chain tip %s not recorded; the entry keeps its chain', chain.tip)

    def _resolve_base_tree(self, item: RealMergeItem, base_on_main: bool) -> TestedTree | None:
        """The owner-only tree of *item*, its base resolved now (PRD §6.1).

        Never raises: a tree that cannot be resolved is logged, and the entry
        keeps ``tree`` None.
        """
        try:
            return resolve_tested_tree(
                base_commit=item.base_sha,
                base_on_main=base_on_main,
                live_trees=self._frontier.live_trees(),
                own_members=(_owner_member(item),),
            )
        except Exception:
            logger.exception(
                'Task %s: tested tree not recorded; the entry carries none',
                item.request.task_id,
            )
            return None

    def _publish_tree(
        self, entry_slot: InflightEntrySlot, base_tree: TestedTree | None,
        chain: ChainResult | None,
    ) -> None:
        """Publish *base_tree* extended by *chain*'s links, once, before the verify runs.

        Never raises. One caller, :meth:`_start_verify`, runs after the
        lease-holding verify task is scheduled, so a raise there would orphan
        that task. The other, :meth:`_publish_build`, runs inside that task,
        where a raise would fail the verify over a record. A tree that cannot
        be recorded is logged and the entry keeps ``tree`` None.
        """
        if base_tree is None:
            return
        owner = base_tree.owner
        try:
            tree = dataclasses.replace(
                base_tree, members=(*base_tree.members, *_link_members(chain)),
            )
            entry = entry_slot.entry
            if entry is not None:
                tree.require_verifies(owner.request_id, entry_successor_base(entry) or '')
            entry_slot.publish_tree(tree)
        except Exception:
            logger.exception(
                'Task %s: tested tree not recorded; the entry carries none', owner.task_id,
            )
