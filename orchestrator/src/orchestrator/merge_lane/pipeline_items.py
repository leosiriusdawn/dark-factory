"""The merge pipeline's item model: what the lane carries from a merge, through its verify, to its landing.

A merged or decided item (:data:`SpeculativeItem`), the chain and the host
verify dispatched for it (:class:`InflightEntry`), that verify's result, and
the candidate its landing advances main onto.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, TypeAlias, TypeGuard, assert_never

from shared.merge_evidence import MergeEvidenceViolation, VerdictFacts

from orchestrator.git_ops import MergeResult
from orchestrator.merge_lane.batch_rule import RulePlan
from orchestrator.merge_lane.cas_cursor import CasCursor, RebasedTip
from orchestrator.merge_lane.gate_measurement import GateId
from orchestrator.merge_lane.reverify_gate_decision import GateClearance, ReverifyDispatch
from orchestrator.merge_lane.tested_tree import TestedTree, TestedTreeViolation
from orchestrator.merge_lane.typecheck_coverage import TypecheckCoverage
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_lane.vouching_verdict import LandingAttribution, Vouch, VouchingVerdict
from orchestrator.merge_verify_facts import ChainDepthReason, ChainTruncationReason, RemergeReason
from orchestrator.remote_gate import GateIdentityPair, RunnerUnavailableKind
from orchestrator.verify import VerifyResult

if TYPE_CHECKING:
    from orchestrator.merge_lane.known_red_pass import KnownRedVerdict
    from orchestrator.merge_test_schedule.record import ScheduledDispatch
    from orchestrator.verify_runner import HostLease

logger = logging.getLogger('orchestrator.merge_lane')


@dataclass
class SoloVerifyResult:
    """Result of verifying a single train member's un-stacked delta in isolation.

    Returned by :func:`reverify_member_solo`.  ``passed=True`` means the
    member's own delta passes the post-merge verify in a fresh solo worktree;
    ``passed=False`` means it failed (or the solo worktree could not be created
    / the rebase conflicted — treated as a failer by the attribution logic).

    ``merge_sha`` is the rebased tip SHA of the solo branch (used by
    ``advance_main`` when the member passes and needs to land); None on failure.

    ``solo_wt`` and ``solo_branch`` carry the isolated worktree path and branch
    name so ``_attribute_train_failure`` can call ``advance_main`` for passers
    without re-materialising the worktree (keeps the verify cost at ≤N+1).
    """
    member_id: str
    passed: bool
    merge_sha: str | None
    reason: str = ''
    solo_wt: Path | None = None
    solo_branch: str | None = None


@dataclass(eq=False)
class SpecPermit:
    """Opaque speculation-slot permit token (MQ-refactor zeta / task 2159).

    Returned by ``PermitLedger.acquire()`` (see
    ``merge_speculation_controller.py``) and stored on the pipeline item /
    in-flight entry that owns it. ``eq=False`` leaves ``__eq__``/``__hash__``
    at their ``object`` defaults — IDENTITY, not field-value — comparison, so
    a ``PermitLedger``'s ``live`` set treats every acquired token as a
    distinct member even though two permits' fields may compare equal.

    ``released`` starts False and is flipped to True exactly once, by
    ``PermitLedger.release`` — which checks this flag FIRST, so a second
    release of the same token is a silent no-op rather than an over-release
    or an assertion failure (kills the known CancelledError-after-put
    double-release race).
    """

    released: bool = False


@dataclass(eq=False)
class CapPermit:
    """Opaque merge-ahead-cap permit token (MQ-refactor theta / task 2161).

    The ``_merge_ahead_cap`` analogue of :class:`SpecPermit`: returned by a
    :class:`~orchestrator.merge_lane.speculation_controller.PermitLedger`
    constructed with ``token_factory=CapPermit`` and stored on the
    :class:`RealMergeItem` that owns it (``.cap_permit``). Byte-for-byte
    mirror of :class:`SpecPermit` -- same ``eq=False`` IDENTITY (not
    field-value) comparison so a ledger's ``live`` set treats every acquired
    token as a distinct member, and the same once-only ``released`` flip
    that makes a second release of the same token a silent no-op rather than
    an over-release or an assertion failure.
    """

    released: bool = False


@dataclass(frozen=True)
class RemergeBase:
    """Where a recovery re-merge is anchored: the live frontier ``tip``, or
    real main at merge time when ``tip`` is None.

    ``tip`` is set exactly when ``reason`` is LIVE_TIP, so a fall to main
    never records a main SHA that the re-merge would read again anyway.
    """

    tip: str | None
    reason: RemergeReason

    def __post_init__(self) -> None:
        if (self.tip is not None) != (self.reason is RemergeReason.LIVE_TIP):
            raise ValueError(
                'RemergeBase.tip is set iff reason is live_tip; got '
                f'reason={self.reason.value!r} tip={self.tip!r}',
            )

    @property
    def speculative(self) -> bool:
        return self.tip is not None

    def to_wire(self) -> dict[str, str | None]:
        return {'anchor_reason': self.reason.value, 'anchor_base': self.tip}


def fell_to_main(anchor: RemergeBase | None) -> TypeGuard[RemergeBase]:
    """True for the anchor of a recovery re-merge that fell to main, the one
    recovery item the §5.3 carve-out still exempts
    (plans/merge-lane-policy-prd.md D1)."""
    return anchor is not None and not anchor.speculative


@dataclass
class RealMergeItem:
    """Internal message passed from Merger coroutine to Verifier coroutine:
    a merge actually happened and needs verification + CAS-advance of main.

    The REAL arm of the MQ-refactor ο item union (mirrors ``classify_and_merge``'s
    :class:`MergedOk`).  Structurally disjoint from :class:`DecidedItem` — this
    class has no ``immediate_outcome``/``already_delivered``/``failure_diagnostic``
    fields, so the task-1990 I2 "REAL xor DECIDED" __post_init__ check retires
    into type structure: the illegal shape can no longer be constructed.
    """

    request: MergeRequest
    merge_result: MergeResult          # the successful merge result
    merge_wt: Path                     # Merge worktree
    base_sha: str                      # main SHA at merge time (actual or speculative)
    speculative: bool                  # True → merged against pending N's SHA
    started_monotonic: float | None = None  # time.monotonic() at entry; None → unset, _elapsed_ms returns None
    merged_branch_tip: str | None = None  # branch HEAD rev-parsed by the merger; passed to _finalize_advanced_merge
    cap_permit: CapPermit | None = None  # θ: merge-ahead-cap token owned by PermitLedger; non-None for non-speculative, non-train successful merges (Mechanism 1)
    permit: SpecPermit | None = None  # ζ: speculation-slot token owned by PermitLedger; threaded/released by η
    # Where a recovery re-merge was anchored, stamped only at _remerge's single
    # exit (plans/merge-lane-policy-prd.md D1); None for every other item.  A
    # rebuild that re-anchors base_sha (gate rebase, CAS retry) passes None, so
    # the anchor never outlives the base it describes.
    remerge_base: RemergeBase | None = None
    # The commit a gate-rebased head supersedes, set only by
    # rebased_head.py::rebased_head_item (plans/merge-lane-policy-prd.md D3).
    gate_rebase_of: str | None = None
    # The CAS retries a gate-rebased head spent before it was re-dispatched, set
    # by rebased_head.py::rebased_head_item and kept across every re-merge of the
    # item by carry_cas_retries, so one budget spans the request.
    cas_retries: int = 0
    # The gates that could not measure this merge; the row that closes it names them.
    gates_unmeasured: tuple[GateId, ...] = ()


@dataclass
class DecidedItem:
    """Internal message passed from Merger coroutine to Verifier coroutine:
    a terminal MergeOutcome was already decided — delivered as a passthrough
    (no real verify task) in submission order.

    The DECIDED arm of the MQ-refactor ο item union (mirrors
    ``classify_and_merge``'s :class:`Decided`).  Structurally disjoint from
    :class:`RealMergeItem` — this class has no
    ``merge_result``/``merge_wt``/``merged_branch_tip``/``cap_permit``
    fields, so the task-1990 I2 "REAL xor DECIDED" __post_init__ check retires
    into type structure: the illegal shape can no longer be constructed.
    """

    request: MergeRequest
    immediate_outcome: MergeOutcome    # conflict / already_merged / train-handoff / retry outcome
    base_sha: str                      # main SHA at merge time (actual or speculative)
    speculative: bool                  # True → merged against pending N's SHA
    started_monotonic: float | None = None  # time.monotonic() at entry; None → unset, _elapsed_ms returns None
    already_delivered: bool = False  # True → merger resolved req.result OOB; verifier skips set_result but still runs n_failed/slot bookkeeping
    failure_diagnostic: dict[str, str] | None = None  # Populated on non-conflict merge failure
    permit: SpecPermit | None = None  # ζ: speculation-slot token owned by PermitLedger; threaded/released by η
    # Mirrors RealMergeItem.remerge_base: _remerge's single exit stamps it on
    # whichever arm its body returned.
    remerge_base: RemergeBase | None = None


SpeculativeItem: TypeAlias = RealMergeItem | DecidedItem
"""Union of the two pipeline-item variants passed from Merger to Verifier
(task ο / MQ-refactor).  Retained under its original task-1990 name so every
existing ``item: SpeculativeItem`` annotation and ``isinstance(item,
SpeculativeItem)`` check keeps working unchanged — only the CONSTRUCTORS
changed, from the single product dataclass to :class:`RealMergeItem` /
:class:`DecidedItem`."""


def item_merge_wt(item: SpeculativeItem) -> Path | None:
    """Return the merge worktree owned by *item*, if any.

    Centralizes the "clean up the owned worktree, if this item has one"
    pattern shared by the various cleanup/drain call sites: a
    :class:`RealMergeItem` always owns a merge worktree; a
    :class:`DecidedItem` never does (it short-circuited before any merge
    worktree existed).  The ``assert_never`` fallthrough makes pyright flag
    any future third variant that isn't handled here.
    """
    match item:
        case RealMergeItem():
            return item.merge_wt
        case DecidedItem():
            return None
        case _:
            assert_never(item)


def rests_on_base(item: SpeculativeItem) -> bool:
    """Whether INV-3 judges *item* by its ``base_sha`` (task 7250): a real merge, or a conflict decided on a speculative base.

    It does not name every verdict that depends on its base.  A merge-screen
    bounce and a drop-guard block are read off the speculative merge commit
    too, and are still delivered when that base died.
    """
    match item:
        case RealMergeItem():
            return True
        case DecidedItem():
            return item.speculative and item.immediate_outcome.status == 'conflict'
        case _:
            assert_never(item)


def carry_cas_retries(replacement: SpeculativeItem, *, prior: SpeculativeItem) -> SpeculativeItem:
    """A re-merge of *prior*'s request keeps the CAS retries that request already spent.

    Every re-merge of a built item passes through here, whatever voided it, so
    a request's one CAS budget spans all of its merges.  Only the budget
    travels, because ``gate_rebase_of`` names a commit the re-merge discarded.
    """
    match replacement, prior:
        case RealMergeItem(), RealMergeItem(cas_retries=spent):
            return dataclasses.replace(replacement, cas_retries=spent)
    return replacement


@dataclass
class MergedOk:
    """A merge actually happened — returned by ``classify_and_merge`` on success.

    The REAL arm of the classify_and_merge sum type (mirrors SpeculativeItem's
    REAL-xor-DECIDED shape).  ``branch_tip`` is the rev-parsed HEAD of the
    source branch captured during the already-merged check, unifying the
    three separate tip-captures previously duplicated across
    ``_do_merge``/``_merger_loop``/``_remerge`` into one value that feeds
    ``merged_branch_tip`` downstream.
    """

    merge_result: MergeResult
    merge_wt: Path | None
    branch_tip: str | None
    gates_unmeasured: tuple[GateId, ...] = ()


@dataclass
class Decided:
    """A terminal MergeOutcome was reached — returned by ``classify_and_merge``
    on any non-success path (missing branch, already-merged, conflict,
    non-conflict failure, or drop-guard).

    The DECIDED arm of the classify_and_merge sum type.  ``merge_result`` is
    populated only for the conflict / non-conflict-failure paths (it carries
    the failed ``MergeResult`` so ``_remerge``'s speculation-race retry gate
    can inspect ``.success``/``.conflicts``/``.details``/``.pre_merge_sha``);
    it is ``None`` for the branch-presence / already-merged / drop-guard
    paths, which never attempt a merge.
    """

    outcome: MergeOutcome
    merge_result: MergeResult | None = None


@dataclass
class ChainResult:
    """Result of a deep merge-ahead chain build (``plans/deep-merge-ahead-prd.md``
    §Contract, task β).

    Returned by :func:`orchestrator.merge_lane.worker.build_chain`, which
    sequentially merges the members it is given, in their order, onto the
    dispatching item's merge commit inside ONE scratch worktree, truncating
    at the first member refused or not merging cleanly.  Sibling of the ``classify_and_merge`` sum type
    (:class:`MergedOk` / :class:`Decided`) — same family, one level up: those
    describe a single item's merge, this describes a whole speculative chain.

    Field semantics:

    * ``links`` — ``(task_id, merge_commit)`` in LAND order.  A PREFIX of
      the members the build was given, in their order: never a subset with a
      hole, because δ lands these in order through the existing CAS advance
      and a hole would break the in-order invariant.
    * ``tip`` — the SHA the chain ends at.  Equals ``head_merge_commit`` when
      ``links`` is empty, so a zero-link result still names a verifiable tip.
    * ``truncated_at`` — ``task_id`` of the first member that did NOT chain,
      or ``None`` when every member merged.  On ``'lane_base_mismatch'`` it
      names the FIRST member, which was never attempted.
    * ``truncated_reason`` — ``'conflict'`` (genuine textual conflict — an
      expected, benign chain outcome), ``'train_request'`` (a
      ``merge_lane/types.py::GroupMergeRequest``, which ``_do_train_merge`` owns),
      ``'stacked_on_unlanded_base'`` (the item's branch carries a recorded
      stack base that never landed on main — benign: it takes the sequential
      path, where ``classify_and_merge`` un-stacks it first),
      ``'already_merged'`` (the item's work is ALREADY in the base, so
      ``git merge --no-ff`` was a no-op — benign: it caps the chain but
      signals no fault, and the item's real verdict is rendered by the
      sequential path's ``_is_genuinely_merged`` guard), ``'screen_failed'``
      (the chain-tip merge screen,
      ``orchestrator/src/orchestrator/merge_lane/chain_screen.py::screened_chain``,
      cut the built chain before the first link whose cumulative prefix failed
      a static check — benign: that link's own per-item screen judges it later),
      ``'merge_error'`` (a non-conflict merge failure: missing ref, hook
      rejection), or ``'lane_base_mismatch'`` (the acquired lane's HEAD was not
      ``head_merge_commit``, or could not be read, so nothing was stacked —
      a lane-provisioning fault, distinct from ``'merge_error'``, which is
      an ITEM's merge failing).  **Only ``'merge_error'`` and
      ``'lane_base_mismatch'`` denote genuine faults** — conflict /
      train_request / stacked_on_unlanded_base / already_merged /
      screen_failed are benign caps and are deliberately NOT collapsed into
      them, so a reader of truncation reasons is not inflated with non-faults.  The vocabulary is
      ``orchestrator/src/orchestrator/merge_verify_facts.py::ChainTruncationReason``
      and its faults ``::CHAIN_FAULT_REASONS``.  The chain arm carries it, with
      ``truncated_at``, onto the ``merge_verify`` event as
      ``chain_truncated_reason`` / ``chain_truncated_at``, the same way
      ``build_ms`` becomes ``chain_build_ms``.
    * ``lane`` / ``lane_warm`` — the ONE scratch worktree holding ``tip``.
    * ``build_ms`` — wall-clock milliseconds the build cost, stamped by
      ``_build_planned_chain``'s build (``_build_deep_chain``) rather than by
      ``build_chain`` itself, so it measures the whole build inside the
      verify task: lane acquisition, the sequential merges, and the
      ``asyncio.timeout`` wrapper's own overhead.  It is build time on the
      verify's host lease, not a dispatch stall (task 7824).  ``None`` on any
      result ``build_chain`` returned directly to a caller that did not stamp
      it.  γ emits it as the ``chain_build_ms`` field on the same
      ``merge_verify`` event that carries ``chain_items``, so build time is
      never misread as verify time.

    **Decision #4 — the ``truncated_at`` item MUST NOT have any outcome
    emitted for it.**  A chain conflict at position j may be a conflict with
    an *unlanded* predecessor, so item j is not genuinely conflicted; it takes
    its normal sequential path later.  ``build_chain`` therefore never
    resolves a future, never calls ``_emit_merge_attempt``, and never calls
    ``_note_conflict_detected`` for any item in the snapshot.

    **Lane ownership.**  A NON-EMPTY result HOLDS ``lane``, and the caller
    MUST release it via
    :func:`orchestrator.merge_lane.liveness.release_chain_build_lane` (passing
    ``warm=lane_warm``) once done with the tip.  An EMPTY result never holds a
    lane (``lane is None``, ``lane_warm is False``), so a caller that skips
    the release on the empty path cannot leak one.
    """

    links: list[tuple[str, str]]
    tip: str
    truncated_at: str | None = None
    truncated_reason: ChainTruncationReason | None = None
    lane: Path | None = None
    lane_warm: bool = False
    build_ms: int | None = None
    link_request_ids: tuple[str, ...] = ()
    """The ``request_id`` of each link, parallel to ``links``."""
    link_tips: tuple[str, ...] = ()
    """The branch tip each link merged, the second parent of its merge commit,
    parallel to ``links`` (PRD ``plans/merge-pool-batches-prd.md`` §6.1)."""

    @property
    def depth(self) -> int:
        """Number of chained links — items ADDITIONAL to the dispatching one.

        Off by one from the ``chain_items`` telemetry field on purpose: the
        dispatching item is chain item #1 and is not a link, so γ emits
        ``1 + depth`` (merge_lane/inflight_verify.py::InflightVerifyRun._resolve_target's chain arm).
        A 2-link chain is ``depth == 2`` and ``chain_items == 3``.
        """
        return len(self.links)


@dataclass(frozen=True)
class ChainPlan:
    """A chain decided and reserved at dispatch, which the dispatch's verify task builds (task 7824).

    *links* are the requests reserved to chain behind the dispatching item,
    in pick order, and *base* the dispatching item's merge commit the chain
    anchors on.
    """

    links: tuple[MergeRequest, ...]
    base: str
    verify_is_local: bool

    def __post_init__(self) -> None:
        if not self.links or not self.base:
            raise ValueError(
                f'a chain plan needs at least one link and a base; got '
                f'{len(self.links)} link(s), base={self.base!r}',
            )

    @property
    def depth(self) -> int:
        """The chain's items, the dispatching item being #1."""
        return 1 + len(self.links)


@dataclass(frozen=True)
class DeepPlacement:
    """What the deep gate decided for one dispatch: the chain it planned and
    reserved, if any, and why the policy chose its depth (``None`` when it
    was not asked). The dispatch's verify task builds *plan*. *rule_plan* is
    the batch rule's plan for the same dispatch, which *plan*'s links follow
    (tasks 11053, 11055); ``None`` when the rule was not asked.
    """

    plan: ChainPlan | None
    depth_reason: ChainDepthReason | None
    rule_plan: RulePlan | None = None


NO_DEEP_PLACEMENT = DeepPlacement(plan=None, depth_reason=None)


class InflightStatus(StrEnum):
    """Sentinel status values for :class:`InflightEntry` / :class:`InflightVerifyResult`.

    A single str-compatible Enum (task 1990 / MQ-invariants ε) shared by both
    dataclasses' ``status`` fields — ``InflightEntry.status`` carries the two
    PREDISPATCH members, or DROPPED / REQUEUED once a verify has vacated the
    entry (see :attr:`InflightEntry.vacated`), or VERIFIED_PENDING_LANDING,
    which the verify stamps on its own entry when its lease is released at
    the verdict (task 8526); ``InflightVerifyResult.status`` carries only
    DROPPED / REQUEUED / RUNNER_UNAVAILABLE / MAIN_RED_RELEASE. MAIN_RED_RELEASE
    (task 12439) is a red every failing check of which fails on main: the owner
    is re-queued unblamed, and finalize disposes of it as REQUEUED.
    Members are ``str`` instances (mirrors ``event_store.EventType`` /
    ``verify_runner.DriftVerdict``), so every existing ``==`` / ``in``
    comparison against the raw sentinel strings keeps working unchanged.
    """

    DROPPED = 'DROPPED'
    REQUEUED = 'REQUEUED'
    MAIN_RED_RELEASE = 'MAIN_RED_RELEASE'
    RUNNER_UNAVAILABLE = 'RUNNER_UNAVAILABLE'
    ABANDONED_PREDISPATCH = 'ABANDONED_PREDISPATCH'
    REQUEUED_PREDISPATCH = 'REQUEUED_PREDISPATCH'
    VERIFIED_PENDING_LANDING = 'VERIFIED_PENDING_LANDING'


@dataclass(frozen=True)
class HeldWorktree:
    """A worktree whose release its taker now owes (task 11485).

    ``spec_warm`` says pool-release versus ``git worktree remove``: together
    the two fields are exactly the pair ``_release_or_cleanup`` takes.
    """

    merge_wt: Path
    spec_warm: bool


@dataclass
class VerifyWorktreeHandle:
    """The ownership record of the worktree an entry's verify holds (tasks 3186, 11485).

    The handle names that worktree until someone takes over its release
    through :meth:`take`, which hands it out once and empties the handle.
    Take-once is load-bearing: ``WarmLanePool.release`` is not owner-keyed,
    so a second release of a lane another verify has re-acquired would free
    it under that verify.

    Every releaser goes through ``take()`` except finalize: the verify's own
    disposal and its ``finally``, an entry adopted on a containing verify's
    vouch (TIP_ADOPTED), and the teardowns of the cascade, the gate re-anchor and
    the shutdown drain.  A verdict or RunnerUnavailable exit hands the
    worktree on WITHOUT taking it: the verify's result carries the same path,
    and finalize releases that copy and leaves the handle naming it.  The
    guard therefore rests on finalize and teardown being exclusive per entry:
    the cascade and the gate re-anchor tear down only successors no finalize
    has reached, and the one finalized entry the shutdown drain reaches, a
    head parked on its gate, is released path by path, so a handle still
    naming the gate's worktree never releases it a second time.

    A mutable box because ``VerifyDispatcher.dispatch`` creates the verify
    task BEFORE the :class:`InflightEntry` that wraps it, so both are handed
    the same handle and the warm swap publishes to every reader through it.
    The swap is why it must exist: ``InflightEntry.merge_wt`` is the
    PRE-verify ``_merge-<uuid>``, which ``_acquire_warm_verify_worktree``
    replaces with a ``_merge-verify`` or pooled ``_spec-`` lane and removes
    from disk, so only the handle names the lane the verify actually holds.

    Fields
    ------
    merge_wt  : the worktree the verify holds — seeded with the item's own
                ephemeral at dispatch, overwritten by the warm swap, cleared
                by ``take()``.
    spec_warm : ``True`` when *merge_wt* is a warm-seeded lane, i.e. it goes
                back to the POOL instead of being removed.
    acquiring : ``True`` only inside :meth:`acquiring_window`, while the
                verify acquires a worktree it has not published yet, so a
                pool lane it already holds may be named by nothing
                (``spec_lane_audit``).
    """

    merge_wt: Path | None = None
    spec_warm: bool = False
    acquiring: bool = False

    @contextlib.contextmanager
    def acquiring_window(self) -> Iterator[None]:
        """Mark the verify as acquiring for the block, which ends once it has published."""
        self.acquiring = True
        try:
            yield
        finally:
            self.acquiring = False

    def take(self) -> HeldWorktree | None:
        """Hand the held worktree's release to the caller, once; ``None`` when none is held."""
        if self.merge_wt is None:
            return None
        held = HeldWorktree(merge_wt=self.merge_wt, spec_warm=self.spec_warm)
        self.merge_wt = None
        self.spec_warm = False
        return held


@dataclass(frozen=True)
class VerifyBaseFacts:
    """The dispatch-time base facts a verify's merge-skew classifier attributes
    a failure against (task 2383 β).

    ``main_sha`` is the item's FROZEN merge-time ``base_sha``, never a fresh
    read of main (task 2357).  ``merge_base_sha`` is ``git merge-base`` of
    ``main_sha`` and the item's ``merged_branch_tip``; ``None`` (unresolvable)
    skips classification, degrading to INDETERMINATE (I3, fail-open).
    """

    main_sha: str
    merge_base_sha: str | None


class VerifyBaseDivergenceKind(StrEnum):
    """Which item a :class:`VerifyBaseDivergence` caught off the tip: an
    ordinary stacked dispatch, or a recovery re-merge whose re-anchored tip
    was, by dispatch, neither tip: it died, was vacated or was superseded
    (plans/merge-lane-policy-prd.md D12)."""

    OFF_FROZEN_TIP = 'off_frozen_tip'
    REANCHORED_OFF_TIP = 'reanchored_off_tip'


@dataclass(frozen=True)
class VerifyBaseDivergence:
    """A real-verify dispatched on an unlanded base off both the frozen-prefix
    tip and the newest live tip (PRD §5.3, tasks 5302 and 9482).

    Recorded once, at dispatch, against that moment's freshly read main, so a
    later move of main can never create or change one.  ``verify_depth`` is
    the frozen-prefix height the verify joined; ``observed_at`` is the lane
    clock's reading at dispatch; ``base_landed`` is False when git said main
    does not contain the base and None when it could not decide; ``kind`` says
    which item it caught.
    """

    request_id: str
    task_id: str
    base_sha: str
    expected_tip: str
    verify_depth: int
    observed_at: float
    base_landed: bool | None
    kind: VerifyBaseDivergenceKind = VerifyBaseDivergenceKind.OFF_FROZEN_TIP

    def to_wire(self) -> dict[str, str | int | float | None]:
        return {
            'request_id': self.request_id,
            'task_id': self.task_id,
            'base_sha': self.base_sha,
            'expected_tip': self.expected_tip,
            'verify_depth': self.verify_depth,
            'observed_at': self.observed_at,
            'base_landed': self.base_landed,
            'kind': self.kind.value,
        }


@dataclass(frozen=True)
class LandingCandidate:
    """A verified tree the finalize CAS loop is landing on main (task 6155).

    ``cursor`` is where the landing stands in its CAS loop
    (``cas_cursor.py::CasCursor``): the commit it moves main onto, the main
    the CAS expects, which ``item.base_sha`` always equals, and the retries
    it has spent.  ``verified_commit`` is the merge commit whose verify passed.
    ``merge_wt`` and ``spec_warm`` travel together, as ``_release_or_cleanup``
    needs both. ``docs_superseded`` holds the pre-rebase commits this
    candidate superseded through ``GateClearance.docs_delta`` gate clearances
    (task 6661); landing releases them from the INV-3 dead-base ledger.
    ``own_verify_passed`` says ``merge_wt`` holds a finished build of
    ``verified_commit`` (see :func:`own_verify_passed`); only then is there a
    ``built_commit`` to offer the warm base (task 6696).
    ``chain_vouch`` is the verdict the chain links land on: the entry's green
    chain tip's (task 7810), or the containing verify's when that verify
    adopted the entry (task 10995); ``None`` when there is no chain.
    ``typecheck_coverage`` is the passed type gate this landing may rest on,
    which decides its post-landing type-check (task 10998).
    ``schedule_dispatch`` is the rotating merge test schedule's plan of the
    verdict this landing rests on, which records the landing as one move of
    main (task 12427); ``None`` in mode off and when no verdict carried one.
    ``known_red`` is the verdict's known-red facts, which the landing clears the
    book by (task 12439); ``None`` outside merge_known_red.mode on.
    """

    item: RealMergeItem
    cursor: CasCursor
    merge_wt: Path
    spec_warm: bool
    warm_results: Mapping[str, str]
    verified_commit: str
    docs_superseded: tuple[str, ...] = ()
    own_verify_passed: bool = False
    chain_vouch: VouchingVerdict | None = None
    typecheck_coverage: TypecheckCoverage | None = None
    schedule_dispatch: ScheduledDispatch | None = None
    known_red: KnownRedVerdict | None = None

    def __post_init__(self) -> None:
        if self.item.base_sha != self.cursor.expected_main:
            raise ValueError(
                f'a landing candidate expects main at {self.cursor.expected_main!r} '
                f'but its item is based on {self.item.base_sha!r}'
            )

    @property
    def built_commit(self) -> str | None:
        return self.verified_commit if self.own_verify_passed else None

    def reanchored(
        self, cursor: CasCursor, *, docs_superseded: tuple[str, ...],
    ) -> LandingCandidate:
        """The same verified tree at *cursor*, having superseded *docs_superseded*.

        An item whose base moved is rebuilt on the main *cursor* expects.  The
        rebuild copies every field but ``remerge_base`` (task 1990's I3): the
        anchor ``_remerge`` recorded describes the old base, and left set on a
        fell-to-main anchor it would keep the §5.3 carve-out on a base it never
        justified.
        """
        item = self.item
        if item.base_sha != cursor.expected_main:
            item = dataclasses.replace(item, base_sha=cursor.expected_main, remerge_base=None)
        return dataclasses.replace(
            self, item=item, cursor=cursor, docs_superseded=docs_superseded,
        )


@dataclass(frozen=True)
class PendingGate:
    """A head's gate on its rebased tree, running while the head stays
    parked at the front of ``_inflight`` (task 6155).

    The gate decides, and runs at most a history leg; a full re-verify comes
    back as a ``ReverifyDispatch``, and the head is then dispatched as its
    rebased commit (task 8525).  ``candidate`` is what the CAS was landing
    when it rebased; ``rebased_sha`` onto ``rebased_onto`` is what the gate
    judges.  ``started_at`` is when the gate was parked, on the worker
    clock's wall ``now()`` scale.
    """

    task: asyncio.Task[MergeOutcome | GateClearance | ReverifyDispatch]
    candidate: LandingCandidate
    rebased_sha: str
    rebased_onto: str
    started_at: float | None = None

    @property
    def tip(self) -> RebasedTip:
        """The rebased tip as the advance that rebased it reported it: from the
        main the parked candidate's CAS expected, onto ``rebased_onto``."""
        return RebasedTip(self.rebased_sha, self.candidate.cursor.expected_main, self.rebased_onto)


@dataclass
class InflightEntry:
    """An in-flight verify entry held in SpeculativeMergeWorker._inflight deque.

    One entry per item that has been dispatched to a host and has a background
    asyncio verify task running (or a passthrough/sentinel that needs serial
    finalization in submission order).

    Ordering invariant
    ------------------
    The deque head is always finalized before the next entry is processed.
    This guarantees that main is advanced in SUBMISSION ORDER regardless of
    which background verify task finishes first.

    This invariant covers main-advancement ordering; it does NOT guarantee
    that result-Future delivery is strictly ordered across item types.
    Passthrough entries (verify_task=None, immediate_outcome set) are finalized
    INLINE during DISPATCH-FILL — meaning a later passthrough can resolve its
    Future before an earlier real-verify entry resolves its Future.  Because
    passthroughs never advance main (they are conflict / already_merged / skip),
    this does not violate the main-advancement order guarantee.  No known
    consumer depends on strict cross-item Future-resolution ordering.

    Fields
    ------
    item           : the SpeculativeItem being verified
    lease          : the HostLease held for this verify (None for passthroughs,
                     and once the verify released it at its verdict)
    verify_task    : the asyncio.Task wrapping VerifyDispatcher.run_inflight_verify (None for passthroughs)
    merge_wt       : the merge worktree path.  The PRE-verify fact UNTIL an
                     adoption publishes the post-verify one onto it (tasks
                     3186, 10995): ``VerifyDispatcher.run_inflight_verify`` never writes this field,
                     so for every non-adopted entry it stays the ephemeral
                     ``_merge-<uuid>`` the item was merged in, and the
                     post-verify path is ``vr.merge_wt``.
    verify_wt      : the :class:`VerifyWorktreeHandle` naming the worktree this
                     entry's verify holds until a releaser takes it (tasks
                     3186, 11485).  ``None`` for a passthrough entry and for
                     the hand-built entries in the test suite; readers must
                     tolerate that.
    spec_warm      : warmth of ``merge_wt`` once adoption has published it —
                     the value ``_finalize_inflight`` hands
                     ``_release_or_cleanup`` when there is no ``vr`` to read it
                     from.  Meaningless (and never read) unless
                     ``lands_on_vouch``.
    was_speculative: True if item.speculative was True at dispatch time (for slot release)
    passthrough_outcome: set for immediate-outcome entries (conflict/already_merged/skip_verify)
                         that are enqueued without a real verify task so finalize can deliver
                         them in submission order
    verify_result  : set when the verify has completed (pass=None; fail=VerifyResult)
    status         : optional sentinel.  ABANDONED_PREDISPATCH / REQUEUED_PREDISPATCH are
                     set by VerifyDispatcher.dispatch; DROPPED / REQUEUED by the entry's own verify
                     when it vacates the entry (see :attr:`vacated`, task 4582);
                     VERIFIED_PENDING_LANDING by the verify when it releases the
                     lease at its verdict (task 8526).
    verdict_host   : the host a released verdict came from, or ``None``;
                     written with that status only by
                     :meth:`release_lease_at_verdict`.
    chain          : the :class:`ChainResult` this dispatch's verify was
                     REDIRECTED onto (task 3185, PRD γ), or ``None`` on the
                     ordinary adjacent-verify path.  The verify publishes it
                     through :meth:`InflightEntrySlot.publish_chain` when its
                     build returns (task 7824), so it is ``None`` until then
                     and stays ``None`` on a degraded build.  Its READER is
                     SpeculativeMergeWorker._land_chain_prefix (task 3186, PRD
                     δ), the in-order CAS walk that lands ``links`` once the
                     tip has passed; a red or errored tip still adopts nothing
                     (see VerifyDispatcher.run_inflight_verify's chain arm).  NOTE the lane
                     referenced here is already RELEASED by the time
                     _finalize_inflight sees this entry: VerifyDispatcher.run_inflight_verify
                     returns it to the pool in its own ``finally``, so this
                     field is never a release handle.
    vouch          : the :class:`Vouch` of the green verify whose tested tree
                     contains this entry, when that verify adopted it (tasks
                     3186, 10995), else ``None``; the entry lands on that
                     verdict (task 7810) and :attr:`lands_on_vouch` is derived
                     from it.  Any entry ahead of a green stacked verify can
                     carry one, not only the head.  Its own verify was
                     cancelled, or its verdict already returned, so
                     ``_finalize_inflight`` tolerates the cancellation and
                     declines an undelivered red (the PRD's "Head-fail +
                     tip-pass" row).  Never set on a chain LINK, which has no
                     ``InflightEntry``.
    verify_base    : the :class:`VerifyBaseFacts` this entry's verify forwarded
                     to classification, published by the verify itself
                     through :class:`InflightEntrySlot` (task 5447).  ``None``
                     until resolved, and always ``None`` for passthroughs.
    gate           : the :class:`PendingGate` this head is parked on while its
                     rebased tree is judged, or ``None`` (task 6155).  While
                     it is set the entry keeps its lease and permit, and the
                     next ``_finalize_inflight`` call resumes the CAS from it,
                     or dispatches the rebased head (task 8525).
    verify_base_divergence: the :class:`VerifyBaseDivergence` recorded when
                     this entry's verify was dispatched off the frozen tip, or
                     ``None`` (task 5302).
    tree           : the :class:`TestedTree` this entry verifies, published once
                     through :meth:`InflightEntrySlot.publish_tree`; ``None`` for
                     passthroughs and hand-built entries, and for a chaining
                     entry until its build returns.
    verdict_facts  : the :class:`VerdictFacts` of this entry's verify verdict,
                     published once by the verify at its verdict through
                     :meth:`InflightEntrySlot.publish_verdict_facts`
                     (plans/merge-pool-batches-prd.md §6.2); ``None`` for
                     passthroughs, before the verdict, and for a verify that
                     raised or was cancelled.  Held until the entry is
                     finalized.
    chain_plan     : the :class:`ChainPlan` this dispatch reserved and its
                     verify task builds (task 7824), written once at dispatch
                     and read there to defer the look-ahead decision to the
                     build; it holds only the reserved links. ``None`` when
                     the dispatch planned no chain.
    rule_plan      : the batch rule's plan for this dispatch, recorded
                     on its ``merge_observation`` row; ``None`` when the rule
                     was not asked (tasks 11053, 11055).
    successor_base_decided: done once this dispatch's planned chain build
                     returned, built or degraded, or once its verify task
                     ended first (task 12569); ``None`` when the dispatch
                     planned no chain, so it exists iff :attr:`chain_plan`
                     does.  Until it is done the successor base is provisional
                     (remerge_base.py::undecided_build).
    chain_id       : the merge-chain round this dispatch minted
                     (merge_lane/chain_rounds.py, task 10759); ``None`` when
                     it planned no chain or the round's record was refused.
    """

    item: SpeculativeItem
    lease: Any | None                       # HostLease | None
    verify_task: asyncio.Task | None        # type: ignore[type-arg]
    merge_wt: Path | None
    was_speculative: bool
    passthrough_outcome: MergeOutcome | None = None
    verify_result: VerifyResult | None = None  # None = pass; VerifyResult = fail/skip
    status: InflightStatus | None = None    # sentinel: see InflightStatus
    started_at: float | None = None         # time.time() at dispatch construction (≈ verify start)
    permit: SpecPermit | None = None        # ζ: speculation-slot token owned by PermitLedger; threaded/released by η
    chain: ChainResult | None = None        # γ (task 3185): the deep chain this verify was redirected onto
    vouch: Vouch | None = None              # tasks 3186, 10995: the green verify this entry lands on
    verify_wt: VerifyWorktreeHandle | None = None  # the worktree the verify holds until taken (3186, 11485)
    spec_warm: bool = False                 # tasks 3186, 10995: warmth of an ADOPTED entry's published merge_wt
    verify_base: VerifyBaseFacts | None = None
    gate: PendingGate | None = None
    verify_base_divergence: VerifyBaseDivergence | None = None
    verdict_host: str | None = None
    tree: TestedTree | None = None
    verdict_facts: VerdictFacts | None = None
    chain_plan: ChainPlan | None = None
    rule_plan: RulePlan | None = None
    successor_base_decided: asyncio.Future[None] | None = None
    chain_id: str | None = None

    @property
    def lands_on_vouch(self) -> bool:
        """True when a green verify containing this entry adopted it (tasks 3186, 10995)."""
        return self.vouch is not None

    @property
    def landing_attribution(self) -> LandingAttribution:
        """How this entry's landing counts (task 7810): toward a deep verify's
        yield when it dispatched a non-empty chain or a chain tip adopted it,
        and on the adopting verdict when adopted."""
        vouch = self.vouch
        deep = vouch is not None and vouch.deep
        via_chain = deep or (self.chain is not None and bool(self.chain.links))
        return LandingAttribution(
            landed_via_chain=1 if via_chain else None,
            vouched_by=vouch.verdict if vouch is not None else None,
        )

    @property
    def pending_task(self) -> asyncio.Task[object] | None:
        """The task finalize waits for: the parked gate's, else the verify's."""
        return self.gate.task if self.gate is not None else self.verify_task

    @property
    def in_verify_frontier(self) -> bool:
        """True while finalize still has a verdict to act on for the entry.

        Its own verify's, a gate re-verify's, or the vouch of a containing verify
        that adopted it, even once the adoption cancelled its own verify and
        left verify_task None (tasks 6155, 13903).  A passthrough has none.
        """
        return self.pending_task is not None or self.lands_on_vouch

    @property
    def vacated(self) -> bool:
        """True once the verify dropped or requeued this entry's request and
        released its lease; only the head-of-line finalize remains."""
        return self.status in (InflightStatus.REQUEUED, InflightStatus.DROPPED)

    @property
    def verify_host(self) -> str | None:
        """The host of this entry's verify: the held lease's, else the one it
        released at its verdict (task 8526); ``None`` when it has neither."""
        return self.lease.name if self.lease is not None else self.verdict_host

    def release_lease_at_verdict(self) -> HostLease:
        """Clear and return the held lease, leaving the entry
        VERIFIED_PENDING_LANDING on :attr:`verdict_host` (task 8526).

        The one writer of that status and that field, so neither is ever set
        without the other.
        """
        lease = self.lease
        if lease is None:
            raise ValueError(f'{self.item.request.task_id}: no lease to release at the verdict')
        self.lease = None
        self.verdict_host = lease.name
        self.status = InflightStatus.VERIFIED_PENDING_LANDING
        return lease

    def __post_init__(self) -> None:
        """Enforce the I2-shadow invariant (task 1990 / MQ-invariants ε).

        A passthrough entry (immediate-outcome delivery, no real verify) must
        wrap a DECIDED item — i.e. passthrough_outcome is set only when the
        wrapped item is a :class:`DecidedItem` (task ο).  A planned chain and
        its build decision exist together (task 12569).
        """
        if self.passthrough_outcome is not None and not isinstance(self.item, DecidedItem):
            raise ValueError(
                'InflightEntry.passthrough_outcome requires item to be a DecidedItem; got '
                f'passthrough_outcome={self.passthrough_outcome!r} on an item of type '
                f'{type(self.item).__name__}',
            )
        if (self.chain_plan is None) != (self.successor_base_decided is None):
            plan = None if self.chain_plan is None else f'base {self.chain_plan.base!r}'
            raise ValueError(
                'InflightEntry.successor_base_decided exists iff chain_plan does; got '
                f'task={self.item.request.task_id!r} chain_plan={plan} '
                f'successor_base_decided={self.successor_base_decided!r}',
            )


@dataclass(frozen=True)
class ParkedDispatch:
    """``VerifyDispatcher.dispatch`` started no verify, so the loop parks
    ``item`` on the redispatch park.

    ``item`` is what the dispatch produced, so a dispatch-time re-merge's
    replacement rather than the item it superseded, and its merger-ahead cap
    is already released.  ``reason`` names the kind on the wire: the worker
    counts its parks by it (``snapshot()['parked_dispatches']``).
    """

    reason: ClassVar[str]
    item: SpeculativeItem

    def __post_init__(self) -> None:
        if isinstance(self.item, RealMergeItem) and self.item.cap_permit is not None:
            raise ValueError(
                f'{type(self).__name__}.item must hold no cap_permit: dispatch released it; got '
                f'task={self.item.request.task_id!r} cap_permit={self.item.cap_permit!r}',
            )


@dataclass(frozen=True)
class NoHost(ParkedDispatch):
    """``VerifyDispatcher.dispatch`` found no free verify host: park ``item``,
    a built merge, since a decided item needs no host."""

    reason = 'no_host'
    item: RealMergeItem


@dataclass(frozen=True)
class AnchorPending(ParkedDispatch):
    """``item``'s live anchor is still building its planned chain, so its
    successor base is undecided: park ``item``, holding its permit, with no
    lease and no re-merge, until the build decides (task 12569)."""

    reason = 'anchor_pending'


@dataclass
class InflightEntrySlot:
    """The :class:`InflightEntry` wrapping a verify, handed to that verify (task 4582).

    Built empty before the verify task for the reason
    :class:`VerifyWorktreeHandle` gives, and filled by ``VerifyDispatcher.dispatch`` once
    the entry exists, before the verify first runs, so a verify that requeues
    or drops its request vacates its OWN entry, and publishes its base facts
    onto it.
    """

    entry: InflightEntry | None = None

    @property
    def lands_on_vouch(self) -> bool:
        """True when a containing green verify adopted the entry; False for an empty slot."""
        return self.entry is not None and self.entry.lands_on_vouch

    def publish_verify_base(self, facts: VerifyBaseFacts) -> None:
        """Record *facts* on the entry for ``snapshot()`` (task 5447).

        An empty slot means the fill-before-the-verify-runs ordering broke:
        warn, as ``_vacate_inflight_entry`` does, rather than leave
        ``verify_base`` silently ``None``.
        """
        if self.entry is None:
            logger.warning(
                'verify_base %s not published: _dispatch_item never filled '
                'the entry slot before the verify ran', facts,
            )
            return
        self.entry.verify_base = facts

    def publish_chain(self, chain: ChainResult) -> None:
        """Record the chain the verify built on the entry, once (task 7824).

        An empty slot warns and returns, as :meth:`publish_verify_base` does;
        a second publication is refused, as :meth:`publish_tree` refuses one.
        """
        if self.entry is None:
            logger.warning(
                'chain tip %s not published: the entry slot was never filled', chain.tip,
            )
            return
        published = self.entry.chain
        if published is not None:
            raise ValueError(
                f'published once: the entry already has a chain (task='
                f'{self.entry.item.request.task_id!r}, published tip={published.tip!r}, '
                f'refused tip={chain.tip!r})',
            )
        self.entry.chain = chain

    def publish_tree(self, tree: TestedTree) -> None:
        """Record the entry's tested tree, once (plans/merge-pool-batches-prd.md §6.1).

        An empty slot warns and returns, as :meth:`publish_verify_base` does.
        """
        if self.entry is None:
            logger.warning(
                'tested tree %s not published: the entry slot was never filled',
                tree.to_wire(),
            )
            return
        if self.entry.tree is not None:
            raise TestedTreeViolation(
                'published once',
                'the entry already has a tested tree',
                f'task={self.entry.item.request.task_id!r}',
            )
        self.entry.tree = tree

    def publish_verdict_facts(self, facts: VerdictFacts) -> None:
        """Record the facts of the entry's verify verdict, once (plans/merge-pool-batches-prd.md §6.2).

        An empty slot warns and returns, as :meth:`publish_tree` does.
        """
        if self.entry is None:
            logger.warning(
                'verdict facts %s not published: the entry slot was never filled',
                facts.to_event_data(),
            )
            return
        if self.entry.verdict_facts is not None:
            raise MergeEvidenceViolation(
                'published once',
                'the entry already has verdict facts',
                f'task={self.entry.item.request.task_id!r}',
            )
        self.entry.verdict_facts = facts


@dataclass
class InflightVerifyResult:
    """Result returned by VerifyDispatcher.run_inflight_verify.

    Fields
    ------
    outcome     : None if verification passed; MergeOutcome if it failed/was skipped.
    merge_wt    : the (possibly warm-swapped) merge worktree path; may be None if
                  the verify was aborted/dropped before starting.
    warm_results: dict[str, bool] of per-test results from warm verify (for shadow compare);
                  empty dict if the warm path was not taken.
    status      : None on normal completion; sentinel InflightStatus member for
                  special cases (see __post_init__ for the enforced subset):
                  InflightStatus.DROPPED             — sole-waiter abandoned; merge_wt cleaned
                  InflightStatus.REQUEUED             — operator halt; req re-queued on _queue
                  InflightStatus.MAIN_RED_RELEASE     — every failing check fails on main
                                        (merge_lane/known_red_arm.py::Release); req re-queued
                                        unblamed on _queue, disposed of as REQUEUED (task 12439)
                  InflightStatus.RUNNER_UNAVAILABLE — remote runner raised RunnerUnavailable;
                                        merge_wt NOT cleaned at the raise site — it is carried
                                        to _finalize_inflight, which disposes of it via
                                        _release_or_cleanup before _remerge allocates the
                                        replacement _merge-<uuid> (task 3251).  spec_warm is
                                        carried with it, because that disposal routes on it.
    reason      : str(exc) from the RunnerUnavailable exception when status is
                  InflightStatus.RUNNER_UNAVAILABLE; None on all other paths.  Used by
                  the unavailability tracker + alarm to name the actual failure cause
                  in escalation summaries.
    kind, identity: the RunnerUnavailable's ``kind`` and ``identity`` when status
                  is InflightStatus.RUNNER_UNAVAILABLE; the defaults elsewhere.
    tip_vouch   : the verdict a green chain tip renders for the requests it
                  adopts (task 7810); ``None`` on every other exit.
    typecheck_coverage: the passed verify's type gate, on the commit it
                  verified (the tip on a chain), when its runner reported the
                  tree; ``None`` otherwise (task 10998).
    schedule_dispatch: the rotating merge test schedule's plan of the delivered
                  verdict, which its landing records as one move (task 12427);
                  ``None`` in mode off or when no verdict was delivered.
    known_red   : a passed verdict's known-red facts (merge_lane/known_red_pass.py::KnownRedVerdict),
                  re-read before its advance and cleared by at its landing (task 12439);
                  ``None`` outside merge_known_red.mode on.
    """

    outcome: MergeOutcome | None
    merge_wt: Path | None
    warm_results: dict[str, str] = dataclasses.field(default_factory=dict)
    status: InflightStatus | None = None  # None | DROPPED | REQUEUED | RUNNER_UNAVAILABLE | MAIN_RED_RELEASE
    reason: str | None = None  # str(RunnerUnavailable exc) when status=RUNNER_UNAVAILABLE
    spec_warm: bool = False   # True when merge_wt is a warm _spec- lane (not an ephemeral wt)
    kind: RunnerUnavailableKind = 'transport'
    identity: GateIdentityPair | None = None
    tip_vouch: VouchingVerdict | None = None
    typecheck_coverage: TypecheckCoverage | None = None
    schedule_dispatch: ScheduledDispatch | None = None
    known_red: KnownRedVerdict | None = None

    def __post_init__(self) -> None:
        """Enforce status is restricted to the 4 verify-result sentinels (task
        1990 review parity with SpeculativeItem / InflightEntry; MAIN_RED_RELEASE, task 12439).

        InflightVerifyResult is a verify-outcome message; ABANDONED_PREDISPATCH
        and REQUEUED_PREDISPATCH are InflightEntry-only predispatch sentinels
        (set before a verify even starts) and must never appear here. Raw
        strings equal to a valid member (e.g. 'DROPPED') satisfy this via
        InflightStatus's str-compatibility, matching existing test fixtures.
        """
        if self.status is not None and self.status not in (
            InflightStatus.DROPPED,
            InflightStatus.REQUEUED,
            InflightStatus.RUNNER_UNAVAILABLE,
            InflightStatus.MAIN_RED_RELEASE,
        ):
            raise ValueError(
                'InflightVerifyResult.status must be one of None, '
                'InflightStatus.DROPPED, InflightStatus.REQUEUED, '
                'InflightStatus.RUNNER_UNAVAILABLE, or InflightStatus.MAIN_RED_RELEASE (ABANDONED_PREDISPATCH / '
                f'REQUEUED_PREDISPATCH are InflightEntry-only); got {self.status!r}',
            )


def own_verify_passed(vr: InflightVerifyResult | None, *, lands_on_vouch: bool) -> bool:
    """Did this entry's own verify pass, leaving its lane a finished build?

    An adopted entry lands on a containing verify's authority while its own
    verify was cancelled or declined, so its lane may hold a partial build
    (task 6696 ruling 1 condition (1)).
    """
    return vr is not None and vr.outcome is None and not lands_on_vouch


def chain_links_vouch(
    vr: InflightVerifyResult | None, vouch: Vouch | None,
) -> VouchingVerdict | None:
    """The verdict the chain links land on: own green tip's (task 7810), else the adopting verify's (task 10995)."""
    own = vr.tip_vouch if vr is not None else None
    if own is not None or vouch is None:
        return own
    return vouch.verdict


def landing_typecheck_coverage(
    vr: InflightVerifyResult | None, vouch: Vouch | None,
) -> TypecheckCoverage | None:
    """The landing's type-gate coverage: its own verify's, else the adopting verify's (task 10998)."""
    own = vr.typecheck_coverage if vr is not None else None
    if own is not None or vouch is None:
        return own
    return vouch.coverage
