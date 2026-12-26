"""Merge queue: single worker owns all main-branch advancement.

Replaces the previous asyncio.Lock serialization with a queue + dedicated
worker coroutine.  Tasks submit MergeRequest objects and await a Future.
The worker merges, verifies, and CAS-advances main one request at a time.

Conflicts are rejected immediately — the caller resolves them outside the
queue (in its own worktree) and re-submits.  CAS failures (external actor
moved main) trigger front-of-queue re-enqueue for lower conflict risk.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import dataclasses
import enum
import functools
import itertools
import logging
import math
import os
import re
import time
import traceback
import uuid
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Iterable,
    Iterator,
    Mapping,
    MutableMapping,
    MutableSet,
    Sequence,
)
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, Protocol

from escalation.models import Escalation
from shared.asyncio_tasks import CancelRounds, cancel_all_within_rounds
from shared.branch_names import QueuedBranch, queued_branch_ref_candidates
from shared.mcp_post import open_mcp_client, post_mcp_tool_call
from shared.merge_evidence import Evidence

from orchestrator.branch_stack import UnstackOutcome
from orchestrator.delivered_checks import gate_mark_done_on_delivered_checks
from orchestrator.deployed_sha import DeployedSha
from orchestrator.dry_run_unblock import run_dry_run_unblock
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import (
    PERSISTENT_MERGE_WORKTREE_NAME,
    AdvanceOutcome,
    GitOps,
    MergeResult,
    MergeVerifyLeaseContended,
    MergeVerifyLeaseHeld,
)
from orchestrator.git_run import WorktreeMissing, run_in_worktree_triple
from orchestrator.guard_state import PersistentSet, guard_path
from orchestrator.host_disk import volume_free_bytes
from orchestrator.log_coalesce import ExponentialLogCoalescer
from orchestrator.main_health_actions import MainHealthNextAction
from orchestrator.main_health_fix_owner import (
    FixSpawnContext,
    MainBreak,
    MainFixTaskFiler,
    build_main_fix_task_arguments,
    ensure_main_fix_owner,
)
from orchestrator.main_probe_turns import MainProbeTurns
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.batch_rule import Candidate, Caps, Kind, RulePlan, plan_members
from orchestrator.merge_lane.batch_state import AloneReason, BatchState, EntryVerdict
from orchestrator.merge_lane.cas_cursor import (
    CasCursor,
    CasExhausted,
    GateSpan,
    RebasedTip,
    rebased_tip,
)
from orchestrator.merge_lane.cas_loop import (
    CasAdvanced,
    advance_past_lost_cas,
    cas_exhausted_reason,
    close_gate,
    open_gate,
)
from orchestrator.merge_lane.chain_reservation import ChainReservations
from orchestrator.merge_lane.coalesce_unwind import restore_pre_stack_tips
from orchestrator.merge_lane.contained_entries import (
    contained_entries,
    entries_to_adopt,
    run_rests_on_main,
)
from orchestrator.merge_lane.conviction import ConvictionLane, apply_pending_convictions
from orchestrator.merge_lane.dead_base_ledger import (
    DeadBaseKiller,
    DeadBaseLedger,
    DeadBaseSite,
    VoidPoint,
)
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
    VerifyRetryBudgets,
)
from orchestrator.merge_lane.disposition import (
    MergeFailureDisposition,
)
from orchestrator.merge_lane.docs_landing import (
    DocsAbandoned,
    DocsHeld,
    DocsMerge,
    DocsReturned,
    DocsRoute,
    docs_route,
    land_docs_request,
)
from orchestrator.merge_lane.drift import DriftCheck, DriftCheckPorts
from orchestrator.merge_lane.drift_state import DriftStateStore
from orchestrator.merge_lane.durable_state import (
    MERGE_QUEUE_RESIDENCY_BOUND,
    BudgetKind,
    LaneDurableState,
)
from orchestrator.merge_lane.finalize_head_liveness import (
    PhantomHeadEvidence,
    PhantomHeadMonitor,
    alarm_phantom_finalize_head,
    assess_finalize_head,
)
from orchestrator.merge_lane.gates import (
    DROPPED_PLAN_TARGETS_REASON_PREFIX,
    POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX,
    _check_plan_targets_in_tree,
    _check_post_merge_equivalence,
    _check_post_merge_pyright,
    _elapsed_ms,
    _emit_merge_attempt,
    _finalize_advanced_merge,
    _GenerationChainContext,
    _map_advance_failure,
    _resolve_second_parent,
    _reverify_rebased_tree,
    _run_unscoped_typechecks,
)
from orchestrator.merge_lane.git_read import second_parents
from orchestrator.merge_lane.halt import AdmissionHalt, HaltKind, HaltState, OperatorHalt
from orchestrator.merge_lane.host_quarantine import HostQuarantine
from orchestrator.merge_lane.intake import (
    MERGE_LANES,
    SUBMITTER_LANES,
    enqueue_merge_request,
    normalize_lane,
    pipeline_depth_field,
)
from orchestrator.merge_lane.intake_buffers import (
    IntakeLifecycle,
    MergeArrivalQueue,
    MergeIntake,
    RelaneRefused,
    answers_to,
    ignore_pick,
)
from orchestrator.merge_lane.known_red import KnownRedBook
from orchestrator.merge_lane.known_red_arm import (
    AncestryPrefetch,
    ControlRunner,
    KnownRedHandles,
    known_red_handles,
    no_prefetch,
)
from orchestrator.merge_lane.known_red_arm import (
    known_red_status as known_red_block,
)
from orchestrator.merge_lane.known_red_pass import clear_at_landing, cover_holds
from orchestrator.merge_lane.landed_outbox import LandedOutbox, LandedRow, MergeProvenance
from orchestrator.merge_lane.landing_evidence import branch_is_degenerate, patch_content_contained
from orchestrator.merge_lane.lane_assignment import LaneAssignment
from orchestrator.merge_lane.lineage_shadow import (
    Chooser,
    LineageReads,
    LineageShadow,
    built_items_of,
    event_store_emit,
)
from orchestrator.merge_lane.liveness import (
    _HEARTBEAT_POLL_S,
    _MERGE_AHEAD_BOUND,
    _MERGE_WORKER_LOOP_DIED_SENTINEL,
    INFLIGHT_MERGE_WORKTREE_LIVENESS_SECS,
    acquire_chain_build_lane,
    alarm_serial_lane_breach,
    check_serial_lane_tripwire,
    newest_content_mtime,
    release_chain_build_lane,
    verify_tree_cpu_ticks,
)
from orchestrator.merge_lane.lookahead_hold import LookaheadHold
from orchestrator.merge_lane.main_health_probe import (
    MAIN_HEALTH_RED_REASON_PREFIX,
    MainHealthProbeHandles,
    file_main_health_escalation,
    spawn_main_health_probe,
)
from orchestrator.merge_lane.member_redrive import MemberRedriveOutcome, MemberRedriver
from orchestrator.merge_lane.outcome_facts import ConflictBase, ConflictEvidence
from orchestrator.merge_lane.ports import (
    NULL_FINALIZED_SINK,
    NULL_UNAWAITED_LANDING_SINK,
    ClockPort,
    ContainmentPredicate,
    EscalationPort,
    FreeSpaceProbe,
    MergeFinalizedSink,
    ProductionClock,
    ProductionVerifier,
    TaskMetadataPort,
    UnawaitedLandingSink,
    VerifyPort,
    escalation_port,
    task_metadata_port,
)
from orchestrator.merge_lane.post_merge_verify import (
    placeholder_local_runner,
    run_post_merge_verify,
)
from orchestrator.merge_lane.queue_store import (
    MergeQueueStore,
    survives_restart,
)
from orchestrator.merge_lane.rebased_head import (
    is_gate_reanchor,
    rebased_head_commits,
    rebased_head_item,
)
from orchestrator.merge_lane.remerge_base import (
    DispatchAnchor,
    RemergeClaim,
    choose_remerge_base,
    claim_remerge_base,
    dispatch_anchor,
    entry_bases,
    entry_successor_base,
    frontier_tip,
    undecided_build,
)
from orchestrator.merge_lane.request_ledger import (
    RequestLedger,
    report_stuck_requests,
)
from orchestrator.merge_lane.reverify_gate_decision import (
    DecidedGate,
    GateClearance,
    ReverifyDispatch,
)
from orchestrator.merge_lane.root_control import run_control
from orchestrator.merge_lane.rule_rates import RateWindow
from orchestrator.merge_lane.scan_lane import ScanProbe, ScanQueue, ScanRunner
from orchestrator.merge_lane.screen import Bounce, ScreenPort, ScreenSite, screen_or_proceed
from orchestrator.merge_lane.shadow import (
    _maybe_schedule_shadow_compare,
    _run_cold_shadow_verify,
)
from orchestrator.merge_lane.spec_lane_audit import spec_lane_leak_violations
from orchestrator.merge_lane.speculation_controller import (
    LiveTip,
    PermitLedger,
    SpeculationController,
    fresh_dequeue_offer,
)
from orchestrator.merge_lane.suspension import MERGE_WORKER_SHUTDOWN_REASON
from orchestrator.merge_lane.tested_tree import TestedTree
from orchestrator.merge_lane.tip_relation import (
    TipRelation,
    classify_tip_relation,
    resolve_divergent,
)
from orchestrator.merge_lane.train_cancel import (
    TrainAbandoned,
    TrainAbandonPoint,
    TrainLandingWindow,
    TrainMergeAbandoned,
    declared_train_refusal,
    train_cancel_cause,
)
from orchestrator.merge_lane.train_selection import select_train_members
from orchestrator.merge_lane.typecheck_coverage import TypecheckCoverage
from orchestrator.merge_lane.types import (
    NO_DEEP_PLACEMENT,
    AnchorPending,
    CapPermit,
    ChainPlan,
    ChainResult,
    Decided,
    DecidedItem,
    DeepPlacement,
    EscalationRecord,
    GroupMergeRequest,
    HeldWorktree,
    InflightEntry,
    InflightEntrySlot,
    InFlightMergeRegistry,
    InflightStatus,
    InflightVerifyResult,
    ItemLifecycleState,
    LandingCandidate,
    LaneTimingBudgets,
    LeaseActivity,
    LeaseRow,
    MainHealthAutoHealRegistry,
    MergeBounceRegistry,
    MergeCancelRefusal,
    MergeCancelVerdict,
    MergedOk,
    MergeLaneName,
    MergeOutcome,
    MergeReadyPredicate,
    MergeRequest,
    NoHost,
    OperatorMergeCancel,
    OutcomeKind,
    ParkedDispatch,
    PendingGate,
    RealMergeItem,
    RelaneOutcome,
    RemergeBase,
    SoloVerifyResult,
    SpecPermit,
    SpeculativeItem,
    SubmitterLane,
    TrainCallbackFactory,
    VerifyBaseDivergence,
    VerifyInFlight,
    VerifyInFlightKind,
    VerifyWorktreeHandle,
    carry_cas_retries,
    chain_links_vouch,
    fell_to_main,
    item_merge_wt,
    landing_typecheck_coverage,
    lease_activity,
    own_verify_passed,
    package_default_lane_timing,
)
from orchestrator.merge_lane.verify_base_detector import (
    alarm_verify_base_divergence,
    detect_verify_base_divergence,
)
from orchestrator.merge_lane.verify_cancellation import (
    RecordedDispatches,
    VerifyCancel,
    VerifyCancelCause,
    VerifyDurationWindow,
    merge_verify_cancelled_data,
)
from orchestrator.merge_lane.verify_dispatch import VerifyDispatcher
from orchestrator.merge_lane.verify_failure_outcome import (
    DISK_PRESSURE_CAUSE,
    DryRunInvestigationHandles,
    spawn_merge_verify_dry_run,
    transient_infra_reason,
)
from orchestrator.merge_lane.vouching_verdict import (
    ORDINARY_LANDING,
    LandingAttribution,
    Vouch,
    VouchingVerdict,
    resting_verdict,
)
from orchestrator.merge_pool_config import MergePoolConfig
from orchestrator.merge_test_schedule import record as schedule_record
from orchestrator.merge_verify_facts import (
    CHAIN_FAULT_REASONS,
    BaseRelation,
    ChainDepthReason,
    ChainTruncationReason,
    classify_base_relation,
)
from orchestrator.narrow_gate_class import GateMiss
from orchestrator.narrow_gate_delta import train_exclusions
from orchestrator.provenance_conflict import evidence_proven_stale
from orchestrator.rebase_recovery import WedgedWorktreeError
from orchestrator.scheduler import StaleEvidenceRejection
from orchestrator.streaks import StreakCounter
from orchestrator.task_priority import TaskPriority, TaskPriorityLookup
from orchestrator.task_status import TERMINAL_STATUSES, WORKFLOW_PRESERVE_STATUSES
from orchestrator.teardown import complete_despite_cancellation
from orchestrator.verify import (
    run_scoped_verification,
)
from orchestrator.verify_cancel import elide_middle
from orchestrator.verify_runner import (
    HostAllocator,
    HostLease,
    LocalRunner,
    RunnerUnavailable,
    VerifyRunner,
)
from orchestrator.warm_base_pin_alarm import WarmBasePinAlarm

if TYPE_CHECKING:
    from orchestrator.config import ModuleConfig, OrchestratorConfig

logger = logging.getLogger('orchestrator.merge_lane')


NEEDS_REBASE_REASON_PREFIX = 'Suffix item needs rebase onto frozen-prefix tip'
"""Prefix of the ``MergeOutcome.reason`` string emitted by the η=1892
graph-time bounce logic when a suffix item conflicts with the frozen-prefix
tip (see :meth:`MergeIntake.bounce_conflicting_suffix_items`).

Escalation outcomes carry ``status='blocked'`` with this prefix so they ride
the existing generic ``blocked`` → ``_mark_blocked(escalate_to_human)``
steward route.  The prefix distinguishes this category from other blocked
outcomes for operators and λ analytics — no workflow.py change needed.

Two cases produce this prefix:
* **Real rebase conflict** — the mechanical rebase onto the frozen tip fails;
  the item is removed from the lane buffer and escalated to the steward.
* **Bounce-cap exceeded** — the branch has been bounced
  ``merge_pool.bounce_cap`` times already (read at each bounce, so a config
  reload retunes it); escalated WITHOUT attempting a further rebase (prevents
  an A↔B flapping conflict from burning rebase attempts without limit,
  mirroring the 1688 thrash-signature pattern).  The count is keyed by branch
  name in :class:`MergeBounceRegistry`, so a clean rebase that advances the
  HEAD still counts toward the cap.
"""

MAX_AUTO_CHAINED_GENERATIONS = 2
"""Maximum number of consecutive auto-chained generations per branch lineage (γ2 / PRD D3).

When the branch tip advances during verify (tip-advanced pathology), the worker
auto-chains a gen-(n+1) MergeRequest for the delta.  After this many consecutive
advances the chain is broken and the request is escalated to humans via a 'blocked'
outcome using the :data:`POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX`.  Not configurable."""

_DEAD_BASE_COMMITS_CAP = 256
"""FIFO cap for the INV-3 dead-base ledger (``_dead_base_commits``).

A merge commit is recorded dead when it is failed/ejected/superseded/re-merged
(so it will never be on main), letting :meth:`SpeculativeMergeWorker._chain_dead_link`
detect a speculative item whose ``base_sha`` points at it (a broken chain).  A
dead commit only needs to stay catchable until its stragglers re-dispatch —
which the prompt-invalidation cascade + the dispatch/adoption dead-base checks
do promptly — so evicting very old entries is safe: a false-negative on an
ancient dead commit is unreachable in practice (such an item is long since
re-merged).  A test builds a smaller ledger with ``DeadBaseLedger(cap=...)``."""

#: How many deaths and reported differences the lineage shadow remembers (task 13293).
_LINEAGE_SHADOW_CAP = 1024

_TRAIN_PREDECESSOR_SETTLE_POLL_SECS = 0.05
"""Poll interval for :meth:`SpeculativeMergeWorker._await_unadvanced_predecessor`.

Deliberately a poll rather than an await on the predecessor's result Future:
that Future is owned by the verifier and may be cancelled or resolved with an
exception, both of which surface through an ``await`` as exceptions that are
indistinguishable from the merger's OWN cancellation.  A poll reads
``done()`` and nothing else, and lets the loop honour ``self._running`` so a
``stop()`` never leaves the merger parked.  At 20 wake-ups/second against a
wait measured in minutes the cost is a rounding error.
"""

_TRAIN_PREDECESSOR_SETTLE_FALLBACK_SECS = 1800.0
"""Settle-wait bound used when the request's config carries no
``verify_command_timeout_secs`` — matches that field's own default."""

_TRAIN_PREDECESSOR_SETTLE_SLACK_SECS = 120.0
"""Added to the predecessor's verify budget so the settle wait expires only
AFTER the verify it is waiting on has itself timed out — the wait must not be
the thing that gives up first."""

_DEBUG_ASSERTS: bool = os.environ.get('ORCH_DEBUG_ASSERTS', '') == '1'
"""Module-level single-writer debug-assert flag (task 1999 / MQ-invariants ξ, I7).

Seeded from the ``ORCH_DEBUG_ASSERTS`` env var at import time; gates
:meth:`SpeculativeMergeWorker._assert_single_writer`.  Read as a module
global (not re-read from ``os.environ`` per call) so tests/conftest can flip
it via ``monkeypatch.setattr(merge_queue, '_DEBUG_ASSERTS', True)`` without
import-order fragility.  Off by default: zero production overhead beyond a
single module-bool branch at each call site."""



TRAIN_INCOMPLETE_REASON_PREFIX = 'Train merge rejected: not all members are merge-deferred'
"""Prefix of the ``MergeOutcome.reason`` string emitted when a
``GroupMergeRequest`` is dispatched but one or more member tasks are not
in the ``merge-deferred`` status.  Workflow-side classifiers pattern-match
this prefix to distinguish a pre-condition failure (no git work done, safe
to retry after the offending member catches up) from a post-merge block."""

TRAIN_REBASE_CONFLICT_REASON_PREFIX = 'Train merge rejected: tip branch rebase conflict'
"""Prefix of the ``MergeOutcome.reason`` string emitted when the tip-branch
rebase-onto-main step of a ``GroupMergeRequest`` fails with conflicts.
``rebase_onto_main`` ATTEMPTED a guarded ``git rebase --abort``; that can
fail, so this is not proof of a clean tree.  The downstream classifier
surfaces this to the enqueuer so the tip task can be re-rebased in its own
worktree before the train is re-submitted."""

TRAIN_VERIFY_FAILED_REASON_PREFIX = (
    'Train union verify failed (re-verifying members as singles)'
)
"""Prefix tagged onto ``MergeOutcome.reason`` when the post-merge verify of a
train (union of all member commits) fails with a structured failure_category
AND the failure is NOT a pre-existing main-health-red break.

This precise set of conditions identifies an "interaction candidate" — a
verify-red that *could* be caused by a cross-member interaction rather than a
single broken member.  Workflow δ intercepts this prefix and falls back to
re-verifying each member as a solo branch before blocking or escalating.

Outcomes that must NOT be tagged (and are NOT):
  - main-health-red (``reason`` starts with ``MAIN_HEALTH_RED_REASON_PREFIX``):
    the break pre-exists on bare main; per-member re-verify would be spurious.
  - transient-infra / disk-guard (``failure_category == ''``): no structured
    failure; re-verify would be unreliable.
  - rebase-conflict (``reason`` starts with ``TRAIN_REBASE_CONFLICT_REASON_PREFIX``):
    git-level conflict, not a test failure.
"""

TRAIN_PARTIAL_FLIP_REASON_PREFIX = 'Train partially flipped'
"""Prefix of the ``MergeOutcome.reason`` string emitted when a train lands
(main advances successfully) but one or more ``mark_member_done`` callbacks
raise after the advance.  The outcome status STAYS ``'done'`` — the git state
is correct — but this prefix signals downstream reconciliation / the steward
that some member tasks still need their status flipped.  Downstream classifiers
pattern-match this prefix to distinguish a fully-clean landing
(``reason=None``) from a partial-flip that requires manual / automated
cleanup."""


# ---------------------------------------------------------------------------
# Auto-heal eligibility gate
# ---------------------------------------------------------------------------

# Conservative allowlist of verify.py category strings that are mechanical
# (small diff, deterministic cause) and therefore safe to auto-spawn a fix
# task for.  The category strings are those emitted by
# ``verify_classify.classify_failure``; compile_error covers the rustc/tsc class.
#
# Deliberately EXCLUDED — not eligible for auto-heal:
#   test_failure:         multi-file; needs human judgement on test expectations
#   unknown_test_failure: ambiguous signal; may be flaky
#   infra_timeout:        infra problem; auto-spawning cannot fix infra
#   flock_error:          transient lock contention; auto-spawning cannot fix
AUTO_HEAL_MECHANICAL_CATEGORIES: frozenset[str] = frozenset({'compile_error'})


def is_auto_heal_eligible(
    category: str | None, cause_hint: str | None,
) -> bool:
    """Return True when the failure class is safe for automated fix spawning.

    The allowlist is intentionally conservative — compile_error (the rustc/tsc
    class, a small bounded diff; lint_error/type_error are excluded) — and
    expands only after production evidence of clean auto-heals per class.

    ``cause_hint`` is accepted for future per-hint filtering but is not
    currently used; the gate is purely category-based.
    """
    return (category or '') in AUTO_HEAL_MECHANICAL_CATEGORIES


def lane_for_task_metadata(metadata: dict | None) -> SubmitterLane:
    """Return the submitter lane named by ``metadata['merge_lane']``.

    Anything outside ``SUBMITTER_LANES`` (unknown, missing, ``None`` or an
    empty dict) reads as 'normal'.  A queue-assigned lane such as 'docs' is
    refused with a WARNING: intake classification is its only assigner.
    """
    value = (metadata or {}).get('merge_lane', '')
    if value in SUBMITTER_LANES:
        return value
    if value in MERGE_LANES:
        logger.warning(
            'merge_queue: metadata.merge_lane=%r refused: the queue assigns the '
            '%s lane to docs-only requests; reading it as normal', value, value,
        )
    return 'normal'


MAIN_HEALTH_AUTO_HEAL_MAX_ATTEMPTS: int = 1
"""Maximum number of auto-heal attempts allowed per sha-independent failure signature.

A value of 1 means: attempt the first auto-heal, but if the same signature
recurs afterwards (heal → re-break loop), hard-escalate instead of spawning
another fix task.  Promotes to config if tuning is needed.
"""


_HALT_ADVANCE_RESULTS: tuple[str, ...] = (
    'wip_overlap', 'pop_conflict', 'unmerged_state', 'pop_conflict_no_advance',
    'stash_failed',
)
"""``advance_main`` result codes that can trigger a WIP halt.

``stash_failed`` (task 2758) is a shared main-checkout-hygiene fault:
``advance_main`` could not park project_root's dirty tracked WIP, so it
halts the queue (single escalation) instead of blocking N tasks one at a
time.  Its membership here is a correctness requirement, not a preference —
an ABANDONED stash_failed request must take the same "skip the halt for an
abandoned request" early-out as ``unmerged_state``/``pop_conflict_no_advance``
(see the abandoned-request handling below), otherwise the mapper would
engage a halt with no workflow coroutine to own it (an orphan halt).

``park_lock_contended`` (task 3060) is DELIBERATELY EXCLUDED — do not
"helpfully" add it.  It reports a foreign git process transiently holding
project_root's ``index.lock`` (dominantly a ``git commit --only`` holding it
across its pre-commit hook), which self-clears; ``advance_main`` has already
stood off for the whole ``git.merge_park_lock_grace_seconds`` budget and
modified nothing before returning it, so it maps to a per-task
``MergeOutcome('blocked')`` that retries on re-dispatch.  Adding it here
would reinstate the 2+/day queue halt task 3060 exists to remove — and would
also fail ``test_merge_queue.py::TestHaltAdvanceResults::
test_contains_expected_results``, which asserts EXACT frozenset equality
against a literal 5-element set.

Shared by ``SpeculativeMergeWorker._finalize_inflight`` and
``_land_chain_prefix`` to avoid silent divergence: if the set of
halt-triggering results ever changes, this one constant updates both."""


_SPECULATION_RACE_MARKER = 'not something we can merge'
"""LOAD-BEARING exact substring match on git porcelain output.

Do NOT paraphrase this string. Git emits it verbatim when a ref cannot be
resolved to a mergeable object (e.g. the branch was force-pushed away between
the speculative merge build and the re-merge attempt). The exact phrase is what
distinguishes a speculation-race failure from other git non-conflict errors.
"""


def _is_speculation_race(stderr: str) -> bool:
    """True when *stderr* from a failed merge contains the speculation-race signature.

    Uses a load-bearing exact substring match against ``_SPECULATION_RACE_MARKER``
    (the git porcelain phrase ``not something we can merge``).
    """
    return _SPECULATION_RACE_MARKER in stderr


def _shutdown_outcome() -> MergeOutcome:
    """A fresh copy of the outcome a request still live at shutdown is
    resolved with, the one ``is_merge_worker_shutdown`` matches.

    Built per call because MergeOutcome is mutable.
    """
    return MergeOutcome('blocked', reason=MERGE_WORKER_SHUTDOWN_REASON)


async def _ensure_verify_disk_space(
    git_ops: GitOps,
    merge_wt: Path,
    min_free_bytes: int,
    task_id: str,
    keep_worktrees: Collection[Path] | None = None,
    *,
    free_space_probe: FreeSpaceProbe,
) -> str | None:
    """Pre-verify disk guard.  Returns a blocked-reason string (prefixed with
    ``TRANSIENT_INFRA_REASON_PREFIX``) when free space on *merge_wt*'s volume
    is still below *min_free_bytes* after pruning stale ``_merge-*`` worktrees
    — the caller should clean up the merge worktree and short-circuit to the
    L1 infra_issue path WITHOUT running a doomed build.  Returns ``None`` to
    proceed with verify (either there was already enough space, or pruning
    freed enough).

    Fails open: any ``OSError`` from *free_space_probe* returns ``None``.  A
    merge must never be blocked because we couldn't stat the volume — the
    post-verify ENOSPC retry/escalate path is the backstop for builds that
    pass this guard (≥ threshold free) but still exhaust the disk mid-run.

    Scope: post-merge verify only.  The non-merge task-verify path
    (``run_verification`` during implement→verify) still classifies a
    disk-full failure by return code and can route to the steward; guarding
    that path is deliberately out of scope here.
    """
    gib = 1024**3
    try:
        free = free_space_probe(merge_wt)
    except OSError as exc:
        logger.warning(
            'Task %s: pre-verify disk guard: free-space probe of %s failed (%s); '
            'failing open (proceeding with verify)',
            task_id, merge_wt, exc,
        )
        return None
    if free >= min_free_bytes:
        return None
    logger.warning(
        'Task %s: pre-verify disk guard: %.2f GiB free < %.2f GiB threshold; '
        'pruning stale _merge-* worktrees before verify',
        task_id, free / gib, min_free_bytes / gib,
    )
    keep = {merge_wt, *(keep_worktrees or ())}
    pruned = await git_ops.prune_stale_merge_worktrees(keep=keep)
    try:
        free = free_space_probe(merge_wt)
    except OSError as exc:
        logger.warning(
            'Task %s: pre-verify disk guard: post-prune free-space probe of %s failed '
            '(%s); failing open (proceeding with verify)',
            task_id, merge_wt, exc,
        )
        return None
    if free >= min_free_bytes:
        logger.info(
            'Task %s: pre-verify disk guard: pruning %d stale merge '
            'worktree(s) freed enough space (%.2f GiB free); proceeding',
            task_id, len(pruned), free / gib,
        )
        return None
    return transient_infra_reason(
        DISK_PRESSURE_CAUSE,
        f'pre-verify disk guard found only '
        f'{free / gib:.2f} GiB free (threshold {min_free_bytes / gib:.2f} GiB) '
        f'after pruning {len(pruned)} stale merge worktree(s); skipping '
        f'post-merge verify to avoid a doomed build under disk pressure.',
    )


PRODUCTION_VERIFIER: ProductionVerifier = ProductionVerifier(
    scoped=lambda: run_scoped_verification,
    unscoped=lambda: _run_unscoped_typechecks,
    post_merge_pyright=lambda: _check_post_merge_pyright,
    post_merge_equivalence=lambda: _check_post_merge_equivalence,
    disk_guard=lambda: _ensure_verify_disk_space,
    cold_shadow_verify=lambda: _run_cold_shadow_verify,
    dry_run=lambda: run_dry_run_unblock,
    free_space_probe=volume_free_bytes,
)
PRODUCTION_CLOCK: ClockPort = ProductionClock(
    content_mtime=lambda: newest_content_mtime, cpu_ticks=lambda: verify_tree_cpu_ticks,
)


def _item_commit(item: SpeculativeItem) -> str | None:
    """The merge commit *item* built, or None for a decided item."""
    return item.merge_result.merge_commit if isinstance(item, RealMergeItem) else None


ABANDONED_REASON_PREFIX = 'Post-merge verify timed out'
"""Prefix of the ``MergeOutcome.reason`` string emitted by the merge-queue
loop-breaker.  Downstream classifiers (task steward, dashboard) use this to
recognise a task that has been abandoned after repeated post-merge verify
timeouts rather than a first-time verify failure.  Kept as a module-level
constant so tests and any future callers share a single source of truth."""


WORKTREE_MISSING_REASON_PREFIX = 'Worktree missing'
"""Prefix of the ``MergeOutcome.reason`` string emitted when the task worktree
has been removed out-of-band (typically by a human marking the task ``done``
and cleaning up).  ``TaskWorkflow._submit_to_merge_queue`` recognises this
prefix and re-checks task status: if terminal, it short-circuits to
``WorkflowOutcome.DONE`` instead of cascading into ``_mark_blocked``."""


def degenerate_branch_outcome(branch: str, tip: str) -> MergeOutcome:
    """The terminal answer for *branch*, parked at *tip*, its recorded ``branch_base_sha`` (task 4324)."""
    return MergeOutcome(
        'blocked',
        reason=(
            f'{branch} has no commits beyond its recorded branch_base_sha {tip[:12]}, '
            'so there is nothing to merge; whether earlier work landed was not '
            'checked (search main for its merge marker)'
        ),
    )


async def _classify_branch_presence(
    git_ops: GitOps,
    event_store: EventStore | None,
    task_id: str,
    branch: str,
    t0: float | None,
    *,
    worktree: Path | None = None,
) -> MergeOutcome | None:
    """Terminal outcome when *branch* has no live ref in this repo, else None.

    Classifies a queued *branch* (the bare name, e.g. ``"4011"``) by whether
    its ``{branch_prefix}{branch}`` ref still exists:

        ref present            -> None  (proceed with normal merge)
        ref absent + marker    -> already_merged   (merged then cleaned up)
        ref absent + no marker + worktree HEAD beyond main
                               -> None  (proceed; merge_to_main uses HEAD fallback)
        ref absent + no marker -> unknown_branch    (never existed; likely a misroute)

    The ``unknown_branch`` case fires when a ``merge_request`` for one repo's
    branch is mis-routed to another repo's escalation MCP (e.g. a reify
    ``task/4011`` reaching the dark-factory queue): the branch was never created
    here, so its ref never existed and no merge marker can be on main.

    A bare ``merge_dequeued`` left as the latest event for a task makes the
    dashboard render it as ``in_flight`` (a phantom).  Emitting the matching
    terminal ``merge_attempt`` here means the latest event is terminal, so the
    dashboard excludes it and the mis-routing caller gets a clear signal.
    ``unknown_branch`` is a diagnostic terminal outcome, so emitting it is
    consistent with ``_emit_merge_attempt``'s contract (only infrastructure
    ``blocked`` outcomes are intentionally suppressed there).

    *branch* is resolved via :meth:`GitOps.resolve_queued_branch_ref` which
    tolerates three shapes: bare task id (``'4778'``), already-prefixed
    (``'task/4778'``), and full non-task names (``'cost-min-prd'``).  When a
    live ref is found the method returns ``None`` (proceed).

    For the already-merged check, the same candidate refs are tried in the
    same order (``shared/src/shared/branch_names.py::queued_branch_ref_candidates``)
    because a merged+deleted branch has no live ref and the merge-commit
    subject on main reflects whichever form ``merge_to_main`` used at merge
    time.  A prefixed input (``branch='task/4778'``) probes only
    ``'task/4778'``, so it still classifies as ``already_merged`` rather than
    collapsing to ``unknown_branch``.

    The ``unknown_branch`` reason reports the candidate forms tried so
    operators can see exactly what was submitted and what was attempted
    during triage.

    **Worktree-HEAD fallback**: when *worktree* is supplied (keyword-only) and
    the ref is absent with no merge marker, BEFORE emitting unknown_branch this
    function checks whether the worktree's HEAD carries commits beyond main via
    :meth:`GitOps.worktree_head_beyond_main` (the shared helper also used by
    :meth:`GitOps.merge_to_main`).  When that helper returns a non-None SHA
    (i.e. HEAD is not an ancestor of main), this function returns ``None``
    (proceed) without emitting a merge_attempt, allowing ``merge_to_main``'s
    worktree-HEAD fallback to land those commits.
    If *worktree* is None, the worktree is unreadable, or HEAD is already an
    ancestor of main, the function falls through to the original
    ``unknown_branch`` outcome — failing safe to today's behavior.
    """
    # ── Live-ref check via canonical resolver ─────────────────────────────
    if await git_ops.resolve_queued_branch_ref(branch) is not None:
        return None  # common case: ref present (bare, prefixed, or full name)

    # ── No live ref: check for an already-merged marker on main ───────────
    # A merged+deleted branch has no live ref, so the resolver returned None;
    # the merge-commit subject is under whichever candidate merge_to_main used.
    candidates = queued_branch_ref_candidates(branch, git_ops.config.branch_prefix)
    for candidate in candidates:
        if await git_ops.find_merge_marker(candidate) is not None:
            _emit_merge_attempt(
                event_store, task_id, OutcomeKind.already_merged, duration_ms=_elapsed_ms(t0),
            )
            return MergeOutcome('already_merged')

    # ── Worktree-HEAD fallback: ref absent, no marker, but work is present ─
    # If a worktree was provided and its HEAD carries commits beyond main,
    # this is NOT a misroute — the ref was lost while the work is still live.
    # Return None (proceed) so merge_to_main can merge via the worktree HEAD.
    #
    # Misroute guard: when the worktree HEAD is on an ATTACHED branch (i.e.
    # not in detached-HEAD state), we verify the branch name matches the
    # expected branch before proceeding.  A different attached branch means
    # this is a genuine misroute (wrong worktree was passed) — fall through to
    # unknown_branch in that case.  A detached HEAD indicates the ref was
    # deleted while the work sat as a bare commit (the intended scenario), so
    # it skips the name check and trusts the SHA directly.
    if worktree is not None and worktree.exists():
        rc_sym, sym_ref, _ = await run_in_worktree_triple(
            ['git', 'symbolic-ref', 'HEAD'], cwd=worktree,
        )
        sym_ref = sym_ref.strip()
        is_detached = (rc_sym != 0)

        # For an attached HEAD, the symbolic ref must end with one of the
        # branch's candidate refs.  A mismatch is a misroute — skip fallback.
        branch_matches = is_detached or any(
            sym_ref.endswith('/' + candidate) for candidate in candidates
        )

        # Use the shared helper so the proceed-decision here and the
        # merge-source-selection in merge_to_main share one source of truth
        # for "worktree HEAD carries commits beyond main".  The branch_matches
        # guard short-circuits before the async helper on a misrouted worktree.
        if branch_matches and await git_ops.worktree_head_beyond_main(worktree) is not None:
            # HEAD carries commits beyond main — this is not a misroute.
            # Return None (proceed); merge_to_main uses the worktree-HEAD
            # fallback as the merge source.
            return None

    # ── Genuine misroute ───────────────────────────────────────────────────
    _emit_merge_attempt(
        event_store, task_id, OutcomeKind.unknown_branch, duration_ms=_elapsed_ms(t0),
    )
    return MergeOutcome(
        'unknown_branch',
        reason=f"branch not found in repo (tried {' and '.join(map(repr, candidates))})",
    )


def _emit_train_event(
    event_store: EventStore | None,
    event_type: EventType,
    *,
    task_id: str,
    train_id: str,
    member_task_ids: list[str] | None = None,
    data: dict | None = None,
) -> None:
    """Emit a train lifecycle event.  No-op when *event_store* is None."""
    if event_store is None:
        return
    payload: dict = {'train_id': train_id}
    if member_task_ids is not None:
        payload['member_task_ids'] = member_task_ids
    if data:
        payload.update(data)
    event_store.emit(event_type, task_id=task_id, phase='merge', data=payload)


async def _maybe_auto_chain_generation(
    req: MergeRequest,
    advanced_sha: str,
    git_ops: GitOps,
    event_store: EventStore | None,
    *,
    merged_branch_tip: str | None,
    counts: MutableMapping[str, int],
    queue: asyncio.Queue,
    max_auto_generations: int,
    task_priority: TaskPriorityLookup | None = None,
) -> MergeOutcome | None:
    """Check whether a post-merge equivalence failure was caused by a tip advance,
    and if so, enqueue a gen-(n+1) MergeRequest for the delta (γ2).

    Returns:
    - ``MergeOutcome('superseded', ...)`` if the tip advanced and the chain is
      within the bound — a gen-(n+1) request has been placed on *queue*.
    - ``MergeOutcome('blocked', ...)`` if the chain-generation bound is exceeded
      (consecutive tip advances > *max_auto_generations*) — the branch counter
      is reset.  Uses POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX so the
      existing workflow blocked-handler routes to _mark_blocked(escalate_to_human=True).
    - ``None`` if the tip has NOT advanced (genuine drop; caller should block
      as before).

    The *counts* dict is mutated in-place: incremented on a chain, reset on
    bound-exceeded.  A clean 'done' landing pops the branch key (handled by
    the caller: _finalize_advanced_merge).

    NOTE: this function is only reachable when :data:`AUTO_CHAIN_GENERATIONS_ENABLED`
    is ``True`` (the kill-switch in _finalize_advanced_merge gates the call site).
    The in-flight-registry SLOT HANDOFF for gen-(n+1) (re-acquiring the branch
    slot without tripping the gen-1 done-callback double-release, plus threading
    InFlightMergeRegistry from the harness into the workers) belongs to γ3's
    ATTACH_AND_CHAIN scope and is the second precondition guarded by the
    kill-switch.

    KNOWN RACE (accepted until γ3 slot-handoff lands):
    :func:`_inflight_entry_is_stale` has a sub-tick window in this code path.
    After gen-1's future resolves as ``'superseded'`` and gen_next is enqueued,
    the registry slot still holds gen-1's request_id until the done-callback
    ``_release`` fires (scheduled via ``call_soon``).  An inbound
    ``merge_request`` arriving in that window sees a registry slot pointing at
    gen-1's id (absent from the live snapshot, which now shows gen_next's id),
    causing :func:`_inflight_entry_is_stale` to judge the slot stale and reap
    it — dispatching a third concurrent request alongside *gen_next* (double
    dispatch).  Resolving this requires γ3's ATTACH_AND_CHAIN to update the
    registry entry's ``request_id`` to gen_next atomically with the enqueue,
    so the slot always tracks the live generation.  While the kill-switch is
    OFF (the production default) this code path is unreachable, so the race is
    accepted.
    """
    if not merged_branch_tip:
        return None

    # Rev-parse the branch's current HEAD in its worktree.
    rc, head_out, _ = await run_in_worktree_triple(['git', 'rev-parse', 'HEAD'], cwd=req.worktree)
    if rc != 0:
        # Fail-open: treat as genuine drop so the caller blocks as today.
        return None
    current_head = head_out.strip()

    if current_head == merged_branch_tip:
        # Tip has not moved — genuine drop.
        return None

    # Classify the topological relationship.
    rel = await classify_tip_relation(current_head, merged_branch_tip, git_ops)
    if rel is TipRelation.DIVERGENT:
        rel = await resolve_divergent(current_head, merged_branch_tip, git_ops)

    if rel is not TipRelation.SUPERSET:
        # SUBSET (patch-contained) or SAME: no new content — genuine drop.
        return None

    # Tip advanced.  Enforce the per-branch generation bound.
    new_count = counts.get(req.branch.bare_id, 0) + 1
    if new_count > max_auto_generations:
        counts.pop(req.branch.bare_id, None)
        return MergeOutcome(
            'blocked',
            reason=(
                f'{POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX}: '
                f'branch tip advanced past the merged snapshot for the '
                f'{max_auto_generations}-generation auto-chain bound '
                f'(consecutive tip advances). Manual review required.'
            ),
        )

    # Within bound — build the gen-(n+1) request and enqueue it.
    gen_next = dataclasses.replace(
        req,
        result=asyncio.get_running_loop().create_future(),
        request_id=f'mr-{uuid.uuid4().hex[:8]}',
        generation=req.generation + 1,
        snapshot_tip=current_head,
        pre_rebased=False,
    )

    # Set the counter BEFORE enqueue so the cleanup callback can safely
    # pop it on any terminal path — including if the worker finalizes
    # gen_next before the post-await resumes (closes the set-after-pop race).
    counts[req.branch.bare_id] = new_count

    # Register a fire-and-forget cleanup callback that pops the per-branch
    # lineage counter on EVERY terminal outcome EXCEPT 'superseded'.
    # 'superseded' means _maybe_auto_chain_generation already enqueued a
    # gen-(n+2) successor and incremented counts[branch] for it; popping
    # there would reset the MAX_AUTO_CHAINED_GENERATIONS bound to 0 every
    # generation.  This is a SECOND, independent add_done_callback alongside
    # the _on_finalized registered by enqueue_merge_request (which emits
    # merge_finalized) — both coexist on gen_next.result.  The callback fires whichever path
    # finalizes gen_next.
    _branch = req.branch.bare_id  # close over the bare branch name (dict key)
    def _cleanup_chain_counter(fut: asyncio.Future) -> None:
        try:
            if fut.cancelled():
                # Cancellation — lineage ends; pop the counter.
                counts.pop(_branch, None)
            elif fut.exception() is not None:
                # Unhandled exception — lineage ends; pop the counter.
                counts.pop(_branch, None)
            else:
                outcome: MergeOutcome = fut.result()
                if outcome.status != 'superseded':
                    # Terminal that doesn't hand off to a gen-(n+2) successor
                    # (e.g. 'done', 'blocked', 'conflict', 'cancelled', …):
                    # release the lineage counter.  'done' is also caught here
                    # but is already popped by _finalize_advanced_merge — the
                    # pop() is idempotent so both callbacks are harmless.
                    counts.pop(_branch, None)
                # 'superseded': lineage continues; keep the counter.
        except Exception:
            logger.warning(
                '_maybe_auto_chain_generation: _cleanup_chain_counter failed '
                'for branch=%s', _branch, exc_info=True,
            )

    gen_next.result.add_done_callback(_cleanup_chain_counter)
    await enqueue_merge_request(queue, gen_next, event_store, task_priority=task_priority)
    return MergeOutcome('superseded', superseded_by=gen_next.request_id, merge_sha=advanced_sha)


_FINALIZE_WINDOW_STATES = frozenset({ItemLifecycleState.FINALIZING})
"""The states in which ``SpeculativeMergeWorker._finalize_inflight`` may be mid-CAS.
Its CAS loop consults the cancel only on a halt result, so a cancel there could
abandon a merge that still lands.  GATE_REVERIFY is not among them: main has not
moved, and the loop checks the cancel before it CASes again."""


def _train_cancel_refusal(
    req: MergeRequest, state: ItemLifecycleState,
    coalescing_ids: frozenset[str], landing: TrainLandingWindow,
) -> MergeCancelRefusal | None:
    """Why an operator may not cancel *req* for being, or joining, a merge train; None for a plain single.

    A coalesce train, or a single the coalescing pass is stacking right now
    (*coalescing_ids*), is refused: a coalesce train has no safe unwind on
    cancel, so its members would stay merge-deferred on their stacked tips, and
    the pass would absorb a stacking single whatever its future says.
    Coalescing is being removed by task 13389, which deletes this arm.  A
    declared train is cancellable until its CAS (task 7309,
    ``train_cancel.py::declared_train_refusal``).
    """
    if req.request_id in coalescing_ids or (
        isinstance(req, GroupMergeRequest)
        and req.train_id.startswith(_COALESCE_TRAIN_ID_PREFIX)
    ):
        return MergeCancelRefusal.TRAIN_CANCEL_UNSUPPORTED
    if isinstance(req, GroupMergeRequest):
        return declared_train_refusal(req.request_id, state, landing)
    return None


def _split_coalesce_exclusions(
    candidates: Sequence[MergeRequest],
    reason_of: Callable[[MergeRequest], str | None],
    exclusions: list[dict[str, str]],
) -> list[MergeRequest]:
    """The *candidates* *reason_of* leaves eligible; each excluded one is logged and appended to *exclusions*."""
    eligible: list[MergeRequest] = []
    for candidate in candidates:
        reason = reason_of(candidate)
        if not reason:
            eligible.append(candidate)
            continue
        exclusions.append({'request_id': candidate.request_id, 'reason': reason})
        logger.info(
            'Coalesce exclusion: request_id=%s task_id=%s branch=%s reason=%s',
            candidate.request_id, candidate.task_id, candidate.branch.bare_id, reason,
        )
    return eligible


def _coalesce_suppressed(eligible: Sequence[MergeRequest], exclusions: list[dict[str, str]]) -> bool:
    """Log a near-train the *exclusions* cut below two members, auditable without an event; always False.

    The pass starts from at least two candidates, so only an exclusion can leave fewer.
    """
    logger.info(
        'Coalesce near-train suppressed: exclusion gate left only %d '
        'eligible candidate(s) (need ≥2); tasks will merge solo. '
        'exclusions=%r',
        len(eligible),
        exclusions,
    )
    return False


_MERGE_CANCEL_RETIRE_REASON = 'merge_cancel_retire'
"""Reason string for the C1 worktree removal driven by ``merge_cancel``
retirement (task ε) — distinguishes a cancel-retirement reap from the C3
REPLACE ``'c3_replace_drop_queued'`` reap in ``worktree_reaped`` events."""


class _RetireWorktreeP(Protocol):
    """Narrow protocol for the git_ops worktree surface used by retirement.

    Only :meth:`find_inflight_merge_worktree` and
    :meth:`remove_merge_worktree_guarded` are called on *git_ops* inside
    :func:`retire_cancelled_merge_request` (it never cleans up, unlike the C3
    gate).  Declaring the parameter with this Protocol — rather than the
    concrete :class:`~orchestrator.git_ops.GitOps` — lets test stubs that
    implement only these two methods satisfy the type-checker without
    inheriting from the full ``GitOps`` class (mirrors the rationale of the
    wider :class:`_FindInflightWorktreeP` used by
    :func:`coalesce_or_enqueue_merge_request`).
    """

    async def find_inflight_merge_worktree(self, branch: str) -> Path | None: ...
    async def remove_merge_worktree_guarded(self, path: Path, *, reason: str) -> str: ...


async def retire_cancelled_merge_request(
    *,
    request_id: str,
    branch: str | None,
    task_id: str | None,
    registry: InFlightMergeRegistry | None,
    git_ops: _RetireWorktreeP | None,
    event_store: EventStore | None,
    reap_worktree: bool = True,
) -> str | None:
    """Fully retire a just-cancelled live merge entry before ``merge_cancel`` returns.

    Called by ``merge_cancel`` immediately AFTER ``rec.future.cancel()`` on the
    pending-waiter path so an immediate resubmit gets a FRESH entry and never
    coalesces onto / observes the cancelled corpse (PRD §4 C3 last row / §5 D3,
    task ε).  Two consequences the cancel would otherwise run LATER via
    ``call_soon`` done-callbacks are performed here, before returning:

    1. **Slot release (identity-guarded).**  ``registry.release(branch,
       detach_waiters=True)`` — but ONLY when the branch slot still belongs to
       *request_id*.  A concurrent/immediate resubmit may have reclaimed the
       freed slot; an unconditional release would drop that fresh entry and
       cancel its future — the exact double-dispatch the registry exists to
       prevent.  Mirrors
       :meth:`InFlightMergeRegistry._release_if_current`'s object-identity guard.

    2. **Worktree release (C1).**  The branch's in-flight worktree is routed
       through the α/C1 lease-enforced primitive
       ``remove_merge_worktree_guarded(reason='merge_cancel_retire')`` and a
       ``worktree_reaped`` event is emitted — mirroring the C3 REPLACE arm.  A
       live-leased tree is SKIPPED (never yanked); the reaper collects true
       leaks later (PRD D4).  *reap_worktree* False skips this step for a
       request whose lane still works in its tree and disposes of it itself
       (``MergeCancelVerdict.lane_disposes_worktree``).

    *registry* and *git_ops* are each None-guarded (degrade to a no-op) so the
    helper is safe to call with a partially-wired harness.  When *branch* is
    None (a WaiterRecord predating branch/task_id population) both steps are
    skipped and the helper returns None.

    Returns the C1 removal outcome (e.g. ``'removed'`` / ``'skipped_lease_held'``)
    when a worktree was found and reaped, else None.
    """
    outcome: str | None = None

    if branch is not None:
        # (1) Identity-guarded slot release: only release when the slot still
        # belongs to *request_id* (a resubmit may already have reclaimed it).
        if registry is not None:
            entry = registry.entry(branch)
            if entry is None or entry.request_id == request_id:
                registry.release(branch, detach_waiters=True)

        # (2) Route the in-flight worktree through the C1 primitive and emit
        # worktree_reaped (mirrors the C3 REPLACE arm, merge_queue.py:4186-4203).
        #
        # GUARDED: a git/IO failure in the find/remove/emit below must NOT
        # propagate out of merge_cancel.  By this point the future is already
        # cancelled and the slot released (steps above), so an escaping
        # exception would hand the MCP caller an exception instead of the
        # documented {cancelled: True, state: 'abandoned'} contract — even
        # though the cancel itself succeeded.  Log loudly (loud-over-silent)
        # and fall through; the reaper collects any worktree left behind by
        # the failed reap later (PRD D4).
        if git_ops is not None and reap_worktree:
            try:
                wt = await git_ops.find_inflight_merge_worktree(branch)
                if wt is not None:
                    outcome = await git_ops.remove_merge_worktree_guarded(
                        wt, reason=_MERGE_CANCEL_RETIRE_REASON,
                    )
                    if event_store is not None:
                        event_store.emit(
                            EventType.worktree_reaped,
                            task_id=task_id,
                            phase='merge',
                            data={
                                'branch': branch,
                                'path': str(wt),
                                'reason': _MERGE_CANCEL_RETIRE_REASON,
                                'outcome': outcome,
                            },
                        )
            except Exception:
                # CancelledError (BaseException) is intentionally NOT caught —
                # a cancellation of the retirement coroutine itself must
                # propagate.
                logger.warning(
                    'retire_cancelled_merge_request: worktree reap failed for '
                    'branch %r (request_id=%r); the cancel still stands '
                    '(fail-safe, I3) — the reaper collects any orphan later',
                    branch, request_id,
                    exc_info=True,
                )

    return outcome


def _first_copy_per_request(entries: list[dict]) -> tuple[list[dict], list[str]]:
    """Keep the first entry dict per ``request_id`` (task 4582).

    ``snapshot()`` emits head-of-line first, so the first copy of a request_id
    is its deepest pipeline stage. Returns ``(kept, dropped_request_ids)``;
    each kept dict is a copy whose ``position`` is its index in *kept*.
    """
    kept: list[dict] = []
    dropped: list[str] = []
    seen: set[str] = set()
    for entry in entries:
        rid = entry['request_id']
        if rid in seen:
            dropped.append(rid)
            continue
        seen.add(rid)
        kept.append({**entry, 'position': len(kept)})
    return kept, dropped


def _task_ids_by_host(rows: Iterable[LeaseRow]) -> dict[str, list[str]]:
    """``{host: [task_id, ...]}`` over *rows*, in row order."""
    by_host: dict[str, list[str]] = {}
    for row in rows:
        by_host.setdefault(row.host, []).append(row.task_id)
    return by_host


def _verifying_by_host(rows: Iterable[LeaseRow]) -> dict[str, list[str]]:
    """``occupancy.verifying_by_host``: :func:`_task_ids_by_host` of the rows that count verifying."""
    return _task_ids_by_host(row for row in rows if row.counts_verifying)


def _leased_by_host(rows: Iterable[LeaseRow]) -> dict[str, list[str]]:
    """``occupancy.inflight_by_host``: :func:`_task_ids_by_host` of the rows that hold a lease."""
    return _task_ids_by_host(row for row in rows if row.holds_lease)


def _lease_part(row: LeaseRow) -> str:
    """``host=task_id``, annotated ``(activity[,quarantined])`` unless it counts verifying."""
    occupant = f'{row.host}={row.task_id}'
    if row.counts_verifying:
        return occupant
    flags = (row.activity.value, 'quarantined') if row.host_quarantined else (row.activity.value,)
    return f'{occupant}({",".join(flags)})'


def _occupancy_suffix(rows: Sequence[LeaseRow], *, hosts_total: int) -> str:
    """The heartbeat's `` | verifying N/M hosts: ...`` segment; '' with no row.

    N counts the hosts of :func:`_verifying_by_host`, and every row is named,
    so a held lease with nothing running on its host reads
    ``laptop=5300(finished)``, and an entry released at its verdict
    ``laptop=5300(verified_pending_landing)``.
    """
    if not rows:
        return ''
    parts = ' '.join(_lease_part(row) for row in rows)
    return f' | verifying {len(_verifying_by_host(rows))}/{hosts_total} hosts: {parts}'


class _DuplicateRenderLog:
    """WARNs about a request_id the pipeline census rendered more than once,
    once per episode. The census (``SpeculativeMergeWorker._pipeline_entries``)
    runs for snapshot() on every heartbeat and MCP poll, and for
    pipeline_depth() on every enqueue and dequeue, so a duplicate that
    persists is named when it appears, not on every call (task 4582).
    """

    def __init__(self) -> None:
        self._duplicated: frozenset[str] = frozenset()

    def report(self, duplicate_rids: list[str]) -> None:
        """Record this census's duplicates; WARN about those new since the last."""
        duplicated = frozenset(duplicate_rids)
        fresh = sorted(duplicated - self._duplicated)
        self._duplicated = duplicated
        if fresh:
            logger.warning(
                'merge pipeline census (snapshot()/pipeline_depth()): '
                'request_id(s) %s rendered more than once — a '
                'pipeline container holds a stale reference to a request '
                'already rendered at a deeper stage; keeping the head-of-line copy',
                fresh,
            )


# δ/1720 merge-ready confidence gate constants.
# Prefix used when constructing coalesce-formed train IDs in
# _maybe_coalesce_waiting_singles.  Used as the single source of truth
# so the merger-loop recording hook can identify coalesce-formed trains
# without a separate flag field on GroupMergeRequest.
_COALESCE_TRAIN_ID_PREFIX = 'coalesce-'

# Terminal merge outcomes in this set are treated as "risky" by the default
# predicate — a waiting single whose branch's most-recent merge_finalized
# event has one of these states is excluded from train formation.
_COALESCE_RISKY_TERMINAL_STATES: frozenset[str] = frozenset({'blocked', 'error'})

# Exclusion reason for a waiting single no TaskWorkflow awaits (task 4953):
# nothing would park it merge-deferred, so a train holding it could never land.
COALESCE_EXCLUDED_NO_AWAITING_WORKFLOW = 'no_awaiting_workflow'

# Exclusion reason for a waiting single the narrow merge gate would verify
# narrowly (task 5411, docs/narrow-merge-gate.md): a train would make it pay the
# full gate it was routed away from.
COALESCE_EXCLUDED_NARROW_MERGE_GATE = 'narrow_merge_gate'

class _GateHost(Protocol):
    """The worker handles a rebased tip's re-verify gate runs on (:func:`_gate_rebased_tip`)."""

    _git_ops: GitOps
    _event_store: EventStore | None
    _post_merge_verify_timeouts: MutableMapping[str, int]
    _post_merge_verify_enospc_retries: MutableMapping[str, int]
    MAX_POST_MERGE_VERIFY_TIMEOUTS: int
    MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES: int


class _TrainMergeHost(_GateHost, Protocol):
    """Narrow Protocol exposing per-worker state required by ``_do_train_merge``.

    The only implementer is :class:`SpeculativeMergeWorker`, which composes
    :class:`~orchestrator.merge_lane.halt.HaltState` and defines every
    attribute / constant listed here.
    A second implementer, a frozen test-local copy of the serial worker that
    MQ-refactor task nu (R7b) retired from production, was discarded by task
    5034 (PRD plans/merge-lane-quality-prd.md task δ). The Protocol stays as
    the narrow statement of what the train pipeline touches.
    """

    # ── Task-store / verify / clock dependencies (git, events: _GateHost) ─
    _task_metadata: TaskMetadataPort
    _verifier: VerifyPort
    _clock: ClockPort
    _host_quarantine: HostQuarantine
    _escalation_queue: Any
    _screen: ScreenPort | None

    # ── Per-task counters (mutated by shared helpers) ─────────────────────
    # Per-task NARROWED (failed-only) classified-infra-transient retry
    # counter (task 2835) — decoupled from _post_merge_verify_enospc_retries
    # above so an unrelated prior ENOSPC event never starves a narrowed
    # retry's separate, larger budget.
    _post_merge_verify_narrowed_retries: MutableMapping[str, int]
    _cas_retries: dict[str, int]
    # The declared train whose CAS is in progress (task 7309).
    _train_landing: TrainLandingWindow

    # ── Class-level thresholds ────────────────────────────────────────────
    MAX_POST_MERGE_VERIFY_NARROWED_RETRIES: int
    MAX_CAS_RETRIES: int

    # ── WIP halt / abandon helpers ────────────────────────────────────────
    def halt_for_wip(self, reason: str) -> None: ...
    def unhalt_wip(self, reason: str | None = None) -> None: ...
    def operator_halt(self, reason: str, *, holder: str | None = None) -> None: ...
    def _abandon_outcome(self, task_id: str, count: int) -> MergeOutcome: ...

    # ── verify hosts ──────────────────────────────────────────────────────
    def ensure_host_allocator(self, config: OrchestratorConfig) -> HostAllocator: ...
    def bench_unavailable_runner(self, name: str, exc: RunnerUnavailable) -> None: ...
    async def _cancel_and_release_tracked(self, lease: HostLease | None) -> bool: ...
    async def _teardown_verify_task(
        self,
        lease: Any | None,
        verify_task: asyncio.Task[Any] | None,
        task_id: str,
        *,
        cancel: VerifyCancel | None,
        shutdown_defensive: bool = False,
    ) -> None: ...

    # ── restart drain and snapshot (tasks 5371, 5245) ─────────────────────
    def _held_verify_on(self, request_id: str, host: str) -> contextlib.AbstractContextManager[None]: ...


async def reverify_member_solo(
    git_ops: GitOps,
    member_id: str,
    solo_wt: Path,
    solo_branch: str,
    tip_sha: str,
    config: OrchestratorConfig,
    task_files: list[str] | None,
    module_configs: list[ModuleConfig],
    event_store: EventStore | None = None,
    verifier: VerifyPort = PRODUCTION_VERIFIER,
    *,
    escalation_queue: Any = None,
) -> SoloVerifyResult:
    """Run post-merge verification on a single train member's un-stacked solo branch.

    Wraps :func:`run_post_merge_verify` (which provides disk-guard, ENOSPC
    prune-retry, and timeout loop-breaker semantics) but does NOT advance main.
    Fresh per-call ``timeouts`` / ``enospc_retries`` dicts are used so solo
    attempts do not count against the tip's existing timeout budgets.  The
    limits are the worker's own (``SpeculativeMergeWorker``'s
    ``MAX_POST_MERGE_VERIFY_TIMEOUTS`` / ``MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES``),
    so an infra-transient or ENOSPC red earns a member the same retry budget
    as a worker merge.

    Returns a :class:`SoloVerifyResult`:
      - ``passed=True``  when ``run_post_merge_verify`` returns ``None``.
        The solo worktree and branch are **left intact** so that
        ``_attribute_train_failure`` can call ``advance_main`` against the live
        worktree without re-materialising it (keeps verify cost ≤N+1).
        ``solo_wt`` and ``solo_branch`` are populated in the result for handoff.
      - ``passed=False`` when it returns a :class:`MergeOutcome`.
        Both the worktree (``cleanup_merge_worktree``) and the bare branch
        (``git_ops.delete_solo_branch``) are torn down before returning.
        A failer is never landed, so its solo is no longer needed.

    Args:
        git_ops:        GitOps instance for the current repo.
        member_id:      The member's task id (used for logging and the result).
        solo_wt:        Path to the isolated solo worktree (from
                        :meth:`~GitOps.materialize_member_solo`).
        solo_branch:    Name of the temporary solo branch (e.g. ``_solo-b2``).
        tip_sha:        Rebased tip SHA of the solo branch (the "merge SHA"
                        for the verify run and for the returned result).
        config:         OrchestratorConfig carrying verify command / disk limits.
        task_files:     Task-scoped files list for scoped verify (may be None).
        module_configs: Module-level configs for multi-module projects.
        event_store:    Optional EventStore for telemetry (may be None).
        verifier:       Forwarded to :func:`run_post_merge_verify`; tests
                        inject a fake through it.
        escalation_queue: Forwarded to :func:`run_post_merge_verify`, so a
                        flake the main-health probe suppresses can still file
                        the INV-4 storm escalation.

    Returns:
        :class:`SoloVerifyResult` with passed/failed verdict and reason.
    """
    req = MergeRequest(
        task_id=member_id,
        # A known full ref outside the task namespace (GitOps.delete_solo_branch).
        branch=QueuedBranch.of_ref(solo_branch, config.git.branch_prefix),
        worktree=solo_wt,
        pre_rebased=True,
        task_files=task_files,
        module_configs=module_configs,
        config=config,
        result=asyncio.get_running_loop().create_future(),
    )

    outcome = await run_post_merge_verify(
        git_ops, req, solo_wt,
        timeouts={},
        enospc_retries={},
        max_timeouts=SpeculativeMergeWorker.MAX_POST_MERGE_VERIFY_TIMEOUTS,
        max_enospc=SpeculativeMergeWorker.MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES,
        event_store=event_store,
        merge_sha=tip_sha,
        verifier=verifier,
        escalation_queue=escalation_queue,
    )
    if outcome is None:
        # Pass: hand off the live worktree+branch to _attribute_train_failure.
        return SoloVerifyResult(
            member_id=member_id,
            passed=True,
            merge_sha=tip_sha,
            reason='',
            solo_wt=solo_wt,
            solo_branch=solo_branch,
        )

    # Fail: tear down the solo worktree and branch — failer is never landed.
    try:
        await git_ops.cleanup_merge_worktree(solo_wt)
    except Exception:
        logger.warning(
            'reverify_member_solo: cleanup_merge_worktree failed for member %s',
            member_id, exc_info=True,
        )
    try:
        await git_ops.delete_solo_branch(solo_branch)
    except Exception:
        logger.warning(
            'reverify_member_solo: delete_solo_branch failed for member %s',
            member_id, exc_info=True,
        )
    return SoloVerifyResult(
        member_id=member_id,
        passed=False,
        merge_sha=None,
        reason=outcome.reason,
        # solo_wt and solo_branch are set to None to reflect that they
        # have already been torn down above.  A caller that iterated
        # failer results and trusted these fields would double-clean or
        # operate on a stale path.
        solo_wt=None,
        solo_branch=None,
    )


async def _already_merged_is_genuine(
    git_ops: GitOps,
    req: MergeRequest,
    branch_head: str,
    actual_main: str,
) -> bool:
    """Corroborate an ``is_ancestor(effective_tip, main)`` hit before skipping.

    ``effective_tip`` (``req.snapshot_tip or branch_head``) being an ancestor
    of main is NECESSARY but NOT SUFFICIENT to conclude the task's work is
    merged (task 5026).  A branch cut from main has a *base* commit that is
    trivially an ancestor of current main; if ``effective_tip`` resolves to
    that base — via a stale ``snapshot_tip`` captured while the branch was
    still zero-commit, or a ``None`` snapshot falling back to a worktree HEAD
    parked on a recycled lane at/under main — ``is_ancestor`` returns True
    even though the branch's real unique commit was never landed.  The
    short-circuit then returns a terminal ``already_merged`` that permanently
    ejects the task from the queue with its work still unmerged.

    This is the SAME false positive the reconciler already rejects for the
    degenerate zero-commit-branch shape (harness Guard-2, #1823): require
    POSITIVE evidence the work is on main before declaring already-merged.

    Returns ``True`` (genuinely merged — safe to skip) when ANY of:

      * the LIVE branch ref (or, when the ref is absent, the worktree HEAD) is
        itself an ancestor of main — the branch tip actually landed; OR
      * a merge-subject marker for this branch exists on main
        (``find_merge_marker``, ungated) — the work landed via a no-ff merge
        even though the branch tip diverged afterwards (the task-1917
        ``honors_snapshot_tip`` shape: ``snapshot_tip`` is the merged tip, the
        worktree/branch was rewritten to a divergent commit post-merge, and the
        on-main merge subject is what proves the work is safely on main).  The
        marker is keyed off the BRANCH, so it stays correct when
        ``task_id != branch``; OR
      * a commit on main cites this task id (``find_task_citation_commit``) —
        catches squash/cite merges whose subject is not the no-ff form.

    Returns ``False`` (false positive — caller must NOT skip) only when the
    branch still carries unique commits absent from main AND nothing on main
    cites the task.  Proceeding to merge in that case is always safe: if the
    commits truly were merged under a different sha the downstream rebase/merge
    no-ops, and a genuine merge cannot ghost-loop because a real merge leaves a
    citation that flips this guard back to ``True`` on the next pass.

    Note: on a project that has DISABLED citations (empty
    ``commit_citation_pattern``) ``find_task_citation_commit`` always returns
    None, so the rare post-merge-divergence shape degrades to a redundant
    (harmless) re-merge rather than a skip — the same limitation the reconciler
    carries.
    """
    branch_ref = await git_ops.resolve_queued_branch_ref(req.branch.full_name)
    branch_sha = (
        await git_ops.resolve_branch_sha(branch_ref)
        if branch_ref is not None else None
    )
    # Prefer the LIVE branch ref as the branch's real tip; fall back to the
    # worktree HEAD when the ref is absent (detached / lost-ref work).  This
    # deliberately does NOT consult the possibly-stale ``effective_tip``.
    candidate_tip = branch_sha or branch_head
    if await git_ops.is_ancestor(candidate_tip, actual_main):
        return True
    # candidate tip carries commits beyond main — only genuinely merged if
    # main carries positive evidence the work landed.  Prefer the branch-keyed
    # merge-subject marker (ungated: the branch ref legitimately still exists
    # here) so this stays correct when task_id != branch; fall back to the
    # task-id citation (parity with harness Guard-2, #1823) for squash/cite
    # merges whose subject is not the no-ff form.
    if branch_ref is not None and await git_ops.find_merge_marker(
        branch_ref, gate_on_existing_ref=False,
    ) is not None:
        return True
    citation = await git_ops.find_task_citation_commit(
        req.task_id,
        pattern_template=git_ops.config.commit_citation_pattern,
    )
    return citation is not None


async def _degenerate_branch_decision(
    worker: _TrainMergeHost,
    req: MergeRequest,
    *,
    tip: str | None,
    main_sha: str,
    started_monotonic: float | None,
) -> Decided | None:
    """The blocked decision for a branch whose *tip* never left its recorded base; else None (task 4324).

    A degenerate branch's live *tip* is its recorded ``branch_base_sha``, an
    old main commit, so every ancestry or patch-id check finds it on main.
    Its tip is always an ancestor of main, so a tip that is not costs no
    task-store read. Unreadable metadata reads as non-degenerate.

    Callers ask before anything that can fall through to a merge: merging a
    zero-commit branch no-ops and reports an unrelated main commit as its
    landing. Degeneracy is decisive, as in GUARD 1 of
    ``orchestrator/src/orchestrator/merge_lane/landing_evidence.py::branch_work_landed``;
    no landing evidence is sought, and the blocked reason says so.
    """
    git_ops = worker._git_ops
    if tip is None or not await git_ops.is_ancestor(tip, main_sha):
        return None
    metadata = await worker._task_metadata.read(req.branch.bare_id)
    if not await branch_is_degenerate(git_ops, req.branch.full_name, metadata, branch_tip_sha=tip):
        return None
    logger.warning(
        'Task %s: %s never advanced past its recorded base %s -- nothing to merge',
        req.task_id, req.branch.full_name, tip[:12],
    )
    _emit_merge_attempt(
        worker._event_store, req.task_id, OutcomeKind.degenerate_branch,
        duration_ms=_elapsed_ms(started_monotonic),
    )
    return Decided(degenerate_branch_outcome(req.branch.full_name, tip))


async def _unstack_before_merge(git_ops: GitOps, req: MergeRequest) -> Decided | None:
    """Strip a never-landed stack base from *req*'s branch (task 5618).

    Returns the terminal ``blocked`` decision when the branch cannot be
    un-stacked, None when the merge may proceed on the branch's own delta.
    A train is never un-stacked: its tip's recorded base is a co-member, and
    stripping that base would drop the co-member from the landing.
    """
    if isinstance(req, GroupMergeRequest):
        return None
    result = await git_ops.unstack_from_unlanded_base(req.branch.full_name)
    if result.outcome is UnstackOutcome.UNSTACKED:
        logger.info('Task %s: merging its own delta after un-stacking', req.task_id)
    if not result.stops_merge:
        return None
    reason = result.merge_block_reason()
    logger.warning('Task %s: %s', req.task_id, reason)
    return Decided(MergeOutcome('blocked', reason=reason))


async def _forget_landed_stack_bases(git_ops: GitOps, req: GroupMergeRequest) -> None:
    """Drop every member's stack-base record once the train has landed (task 5618).

    No landed member is un-stacked again, and a record pins its base commit
    against gc.  Never raises: main has already advanced, and a record left
    behind costs one ref.
    """
    try:
        await git_ops.forget_stack_bases(req.member_task_ids)
    except Exception:
        logger.warning(
            "Train %s: could not clear its members' stack-base records",
            req.train_id, exc_info=True,
        )


async def _screen_merged_item(
    worker: _TrainMergeHost,
    req: MergeRequest,
    result: MergedOk | Decided,
    *,
    started_monotonic: float | None,
) -> MergedOk | Decided:
    """Screen the merger's merged item before it reaches verify; a bounce becomes a :class:`Decided`.

    Only the merger loop calls this, so the remerge paths, which share
    :func:`classify_and_merge`, never screen. The bounce is delivered as the
    drop guard's is: no verify, no host lease
    (plans/merge-pre-verify-screen-prd.md decisions 1 and 7).
    """
    if worker._screen is None or not isinstance(result, MergedOk):
        return result
    merge_result = result.merge_result
    assert merge_result.merge_commit is not None
    decision = await screen_or_proceed(
        worker._screen, task_id=req.task_id, merged_sha=merge_result.merge_commit.strip(),
        base_sha=merge_result.pre_merge_sha, config=req.config, site=ScreenSite.MERGER,
    )
    if not isinstance(decision, Bounce):
        return result
    if result.merge_wt is not None:
        await worker._git_ops.cleanup_merge_worktree(result.merge_wt)
    _emit_merge_attempt(
        worker._event_store, req.task_id, OutcomeKind.screen_failed,
        duration_ms=_elapsed_ms(started_monotonic),
    )
    return Decided(decision.outcome)


def _speculative_frontier(
    worker: _TrainMergeHost, *, speculative: bool,
) -> SpeculativeMergeWorker | None:
    """The worker whose verify frontier a *speculative* merge stacks on, else ``None``.

    ``speculative=True`` is only ever passed for a SpeculativeMergeWorker
    caller; the isinstance check is a static-typing narrowing, not a
    behavioural gate.
    """
    return worker if speculative and isinstance(worker, SpeculativeMergeWorker) else None


async def _conflict_base(
    sha: str, frontier: SpeculativeMergeWorker | None, depth: int,
) -> ConflictBase | None:
    """The commit *sha* a conflicted merge was attempted on, related to main and *frontier*.

    *frontier* is the worker whose verify frontier a speculative merge was
    stacked on at *depth*. With none, the merge was built on main HEAD
    (``merge_to_main`` with no ``base_sha``), so it is MAIN by construction
    rather than re-read against a main that may have moved since.

    Recording the base never costs the conflict its outcome: with no *sha*
    there is no base, and a main that cannot be read leaves the relation
    unknown.
    """
    if not sha:
        return None
    if frontier is None:
        return ConflictBase(sha, BaseRelation.MAIN, 0)
    stacked_on, rebased_heads = frontier._frontier_base_commits()
    relation = classify_base_relation(
        sha,
        main_sha=(await frontier._main_sha_or_empty('conflict base relation')) or None,
        stacked_on=stacked_on,
        rebased_heads=rebased_heads,
    )
    return ConflictBase(sha, relation, depth)


async def classify_and_merge(
    worker: _TrainMergeHost,
    req: MergeRequest,
    base_sha: str,
    *,
    speculative: bool,
    started_monotonic: float | None,
    content_contained: ContainmentPredicate = patch_content_contained,
) -> MergedOk | Decided:
    """Shared pre-merge guard + merge + drop-guard pipeline (MQ-refactor kappa).

    The shared core used by both callers,
    ``SpeculativeMergeWorker._merger_loop`` and
    ``SpeculativeMergeWorker._remerge``: branch-presence guard →
    un-stack from an unlanded base (task 5618) → degenerate-branch (task 4324)
    / already-merged detection → merge → conflict / non-conflict-failure →
    drop-guard.  Returns :class:`MergedOk` on success or :class:`Decided`
    wrapping the terminal :class:`MergeOutcome` otherwise.

    Divergences between the three call sites are preserved via parameters
    rather than per-caller branches inside this function:

    * ``speculative`` selects the merge base (``base_sha`` vs current main)
      and whether a ``speculative_merge`` event is emitted.
    * ``base_sha`` doubles as the merge base (when ``speculative``) and the
      drop-guard base (always).
    * Worker CAPABILITY — ``isinstance(worker, SpeculativeMergeWorker)`` —
      gates the drift-bookkeeping (``_note_conflict_detected``) and the rich
      failure diagnostic (``_build_merge_failure_diagnostic`` +
      ``_render_failure_diagnostic``).  A non-``SpeculativeMergeWorker``
      caller would get neither -- a plain ``MergeOutcome('blocked',
      reason=details)``.  The serial worker's test-local copy was the last
      such caller; task 5034 discarded it, so that branch is now unreachable.

    ``req.snapshot_tip`` (an orthogonal per-request field, not a parameter of
    this function) is honored uniformly for already-merged detection
    regardless of caller or ``speculative`` — this is an intentional
    CONVERGENCE, not a preserved divergence.  Pre-kappa, ``_do_merge``
    preferred ``snapshot_tip`` over worktree HEAD while ``_merger_loop``'s
    inline copy used worktree HEAD unconditionally.  Non-speculative
    ``_merger_loop`` requests CAN carry a ``snapshot_tip`` — e.g. the
    auto-chain-generation successor built by ``_maybe_auto_chain_generation``
    (:1669, ``snapshot_tip=current_head``) is enqueued generically and may be
    dispatched to either worker — so unifying the basis here is a deliberate
    fix, not an oversight.  See
    ``test_non_speculative_request_honors_snapshot_tip`` in
    test_merge_guard_pipeline.py.

    The verify-timeout loop-breaker and the ``_request_abandoned`` silent
    dequeue-drop are worker-lifecycle concerns and stay inline at each call
    site — they are not part of this pipeline.
    """
    git_ops = worker._git_ops
    event_store = worker._event_store

    # 1. Branch-presence guard.  Terminal outcomes (unknown_branch /
    # already_merged-via-marker) emit their own merge_attempt internally —
    # do not re-emit here.
    guard = await _classify_branch_presence(
        git_ops, event_store, req.task_id, req.branch.bare_id, started_monotonic,
        worktree=req.worktree,
    )
    if guard is not None:
        return Decided(guard)

    # 1b. Un-stack a single request from an unlanded base (task 5618).
    unstacked = await _unstack_before_merge(git_ops, req)
    if unstacked is not None:
        return unstacked

    # 2. Already-merged detection (ghost-loop fix).  effective_tip prefers
    # snapshot_tip when set, drift-proof vs a worktree HEAD that may have
    # been rebased to an orphaned lineage after snapshotting.  This basis is
    # shared across ALL callers/speculative values — see the docstring's
    # snapshot_tip paragraph for why that is an intentional convergence.
    rc, branch_head_raw, err = await run_in_worktree_triple(
        ['git', 'rev-parse', 'HEAD'], cwd=req.worktree,
    )
    if rc != 0:
        logger.warning(
            'Task %s: rev-parse HEAD failed: %s', req.task_id, err.strip(),
        )
        return Decided(MergeOutcome(
            'blocked', reason=f'rev-parse HEAD failed: {err.strip()}',
        ))
    branch_head = branch_head_raw.strip()
    actual_main = await git_ops.get_main_sha()
    effective_tip = req.snapshot_tip or branch_head
    if await git_ops.is_ancestor(effective_tip, actual_main):
        degenerate = await _degenerate_branch_decision(
            worker, req, tip=await git_ops.resolve_branch_sha(req.branch.full_name),
            main_sha=actual_main, started_monotonic=started_monotonic,
        )
        if degenerate is not None:
            return degenerate
        if await git_ops.has_uncommitted_work(req.worktree):
            # Guard: an agent may have started work since snapshotting —
            # don't skip the merge just because the tip already landed.
            logger.warning(
                'Task %s: branch is ancestor of main but worktree has '
                'uncommitted changes — not skipping merge', req.task_id,
            )
        elif not await _already_merged_is_genuine(
            git_ops, req, branch_head, actual_main,
        ):
            # False-positive guard (task 5026): effective_tip is an ancestor of
            # main, but the LIVE branch still carries unmerged unique commits
            # and no commit on main cites the task — effective_tip was a stale
            # base (zero-commit branch base / recycled-lane worktree HEAD /
            # stale snapshot_tip), NOT proof the work landed.  Do NOT emit a
            # terminal already_merged (which would eject the task from the
            # queue with its work unmerged); fall through and merge.
            logger.warning(
                'Task %s: effective_tip %s is an ancestor of main but the '
                'branch still has unmerged commits with no on-main citation '
                '— treating already-merged as a FALSE POSITIVE and merging',
                req.task_id, effective_tip[:12],
            )
        else:
            logger.info(
                'Task %s: branch already on main — skipping merge',
                req.task_id,
            )
            _emit_merge_attempt(
                event_store, req.task_id, OutcomeKind.already_merged,
                duration_ms=_elapsed_ms(started_monotonic),
            )
            return Decided(MergeOutcome('already_merged'))
    elif not await git_ops.has_uncommitted_work(req.worktree):
        # 2b. Rebased-landing backstop (task 2945).  effective_tip is NOT an
        # ancestor of main (the is_ancestor block above missed), but a branch
        # whose content landed on main as a rebased/cherry-picked commit
        # (advance_main's rebased_pending_reverify path — the dominant landing
        # mode under hour-long verifies) has a tip that is NOT a literal
        # ancestor even though its work is fully present by patch-id.  Catch it
        # here so a duplicate/late resubmission does not burn a head-of-line
        # verify on a guaranteed no-op merge (RCA 2026-07-22).
        #
        # has_uncommitted_work is in the CONDITION so it short-circuits BEFORE
        # the `git cherry` subprocess: a dirty worktree (an agent may have
        # committed/staged new work since the content landed) vetoes the skip,
        # exactly as on the is_ancestor path above.
        #
        # Consult the LIVE branch tip (resolve_branch_sha on the canonical
        # full_name, worktree-HEAD fallback), NOT the possibly-stale
        # effective_tip — mirrors _already_merged_is_genuine's task-5026 choice
        # at the semantic level (live ref, not the snapshot).  A single
        # resolve_branch_sha(req.branch.full_name) is used rather than
        # _already_merged_is_genuine's resolve_queued_branch_ref ->
        # resolve_branch_sha pair: req.branch.full_name is the branch's real
        # ref (resolved at intake/recovery), so one resolve suffices and its
        # None maps to the same worktree-HEAD fallback below, saving the extra
        # `git rev-parse` subprocesses.  This branch runs on the COMMON merge
        # path (non-ancestor clean branch = the majority case), so that saving
        # is worth taking here (review 2945).
        # Fail-open: see orchestrator/src/orchestrator/merge_lane/ports.py::ContainmentPredicate.
        # A branch that gained a novel commit after snapshotting is not
        # contained, so it falls through to step 3's merge (never a
        # partial-containment skip).
        branch_sha = await git_ops.resolve_branch_sha(req.branch.full_name)
        candidate_tip = branch_sha or branch_head
        if await content_contained(candidate_tip, actual_main, git_ops):
            degenerate = await _degenerate_branch_decision(
                worker, req, tip=branch_sha,
                main_sha=actual_main, started_monotonic=started_monotonic,
            )
            if degenerate is not None:
                return degenerate
            logger.info(
                'Task %s: branch content already on main via a rebased/'
                'cherry-picked landing (patch-id contained) — skipping merge',
                req.task_id,
            )
            _emit_merge_attempt(
                event_store, req.task_id, OutcomeKind.already_merged,
                duration_ms=_elapsed_ms(started_monotonic),
            )
            return Decided(MergeOutcome('already_merged'))

    # 3. Merge (speculative or normal).
    frontier = _speculative_frontier(worker, speculative=speculative)
    depth = 0
    if frontier is not None:
        depth = frontier._verify_frontier_depth()
        # NOTE: _emit_speculative str-converts every data value (see its
        # `{k: str(v) ...}` coercion below), so depth lands here as a str
        # (e.g. "2") — unlike the merge_verify event's depth (dispatch, in
        # verify_runner.py), which is a native int. The merge_verify-only
        # legacy-label readers (chain_telemetry.py::_is_legacy_deep_label et al.)
        # accept a str depth defensively, for foreign/legacy runs.db rows; a
        # consumer aggregating depth across both event types must not assume
        # a single type.
        frontier._emit_speculative(
            EventType.speculative_merge, req.task_id, base_sha=base_sha, depth=depth,
        )
    merge_result = await git_ops.merge_to_main(
        req.worktree, req.branch.full_name, base_sha=base_sha if speculative else None,
    )

    # Steps 4-7 run inside a try/except: an unexpected exception anywhere in
    # the post-merge pipeline (e.g. merge_commit is None despite a reported
    # success, or a drop-guard/diagnostic helper raises) must still clean up
    # the merge worktree before propagating.  Mirrors the pre-extraction
    # callers' merge_result_local-based safety net, which this function now
    # owns in full since it owns the merge_to_main call.
    try:
        # 4. Conflict → reject immediately (caller resolves outside queue).
        if merge_result.conflicts:
            logger.info('Task %s: merge conflicts detected', req.task_id)
            evidence = _conflict_evidence(merge_result)
            _emit_merge_attempt(
                event_store, req.task_id, OutcomeKind.conflict,
                duration_ms=_elapsed_ms(started_monotonic),
                conflict_evidence=evidence,
            )
            if isinstance(worker, SpeculativeMergeWorker):
                # ι=1894: record drift = main_position − base at merge-start.
                # Safe under kappa's unification (now reachable from both
                # _merger_loop's initial attempt and _remerge's re-attempt
                # for the same request_id): _note_conflict_detected pops
                # _drift_base defensively, and conflict is a terminal
                # outcome, so the two call sites can never both fire for one
                # request_id — see _note_conflict_detected's docstring.
                worker._note_conflict_detected(req.request_id)
            if merge_result.merge_worktree:
                await git_ops.cleanup_merge_worktree(merge_result.merge_worktree)
            base = await _conflict_base(merge_result.pre_merge_sha or base_sha, frontier, depth)
            return Decided(
                MergeOutcome.conflicted(
                    details=merge_result.details, evidence=evidence, base=base,
                ),
                merge_result=merge_result,
            )

        # 5. Non-conflict failure.
        if not merge_result.success:
            if merge_result.merge_worktree:
                await git_ops.cleanup_merge_worktree(merge_result.merge_worktree)
            if isinstance(worker, SpeculativeMergeWorker):
                diag = await worker._build_merge_failure_diagnostic(
                    req,
                    base_sha=merge_result.pre_merge_sha or base_sha,
                    base_label='speculative' if speculative else 'main_head',
                    git_stderr=merge_result.details,
                )
                rendered = worker._render_failure_diagnostic(diag)
                return Decided(
                    MergeOutcome(
                        'blocked',
                        reason=f'{merge_result.details}\n{rendered}',
                        failure_diagnostic=diag,
                    ),
                    merge_result=merge_result,
                )
            return Decided(
                MergeOutcome('blocked', reason=merge_result.details),
                merge_result=merge_result,
            )

        # 6. Drop-guard: every file the task planned must survive the merge.
        assert merge_result.merge_commit is not None
        merge_commit = merge_result.merge_commit.strip()
        drop_result = await _check_plan_targets_in_tree(
            merge_commit, git_ops, base_sha, task_id=req.task_id,
        )
        if drop_result.dropped:
            if merge_result.merge_worktree:
                await git_ops.cleanup_merge_worktree(merge_result.merge_worktree)
            logger.warning(
                'Task %s: merge dropped plan targets: %s',
                req.task_id, drop_result.dropped,
            )
            _emit_merge_attempt(
                event_store, req.task_id, OutcomeKind.dropped_plan_targets,
                duration_ms=_elapsed_ms(started_monotonic),
            )
            reason = (
                f'{DROPPED_PLAN_TARGETS_REASON_PREFIX}: '
                f'{", ".join(drop_result.dropped)}. '
                f'Conflict resolution likely dropped planned work. '
                f'Review the merge commit and restore missing files.'
            )
            return Decided(MergeOutcome('blocked', reason=reason))

        # 7. Success.
        return MergedOk(
            merge_result=merge_result,
            merge_wt=merge_result.merge_worktree,
            branch_tip=branch_head,
        )
    except Exception:
        if merge_result.merge_worktree:
            logger.debug(
                'Task %s: classify_and_merge: cleaning up merge worktree '
                'after post-merge error', req.task_id,
            )
            with contextlib.suppress(Exception):
                await git_ops.cleanup_merge_worktree(merge_result.merge_worktree)
        raise


# ---------------------------------------------------------------------------
# Deep merge-ahead chain builder (task 3184, PRD β —
# ``plans/deep-merge-ahead-prd.md``)
#
# THREE INVARIANTS A FUTURE EDITOR MUST NOT BREAK:
#
# 1. PURITY.  ``build_chain`` is pure w.r.t. queue state: it never calls
#    ``MergeIntake.pop_next_pickable``, ``_note_transition``, ``_emit_merge_attempt``,
#    ``classify_and_merge``, ``_note_conflict_detected``, or any ``set_result``
#    chokepoint (``_resolve_and_release``, ``_resolve_or_drop_abandoned``,
#    ``_oob_deliver``, ``_resolve_merging_requests``).  PRD decision #4: a
#    chain conflict at position j MUST NOT fire item j's conflict path — j may
#    conflict only with an *unlanded* predecessor, and takes its normal
#    sequential path later.
#
# 2. ONE WORKTREE.  Exactly one ``acquire_chain_build_lane`` per invocation
#    (a warm ``_spec-`` lane for a local verify, an ephemeral ``_merge-*`` for
#    a remote one); the merge loop reuses that lane via
#    ``GitOps.merge_branch_into_worktree``.  (``merge_to_main`` would provision
#    a fresh worktree per item.)
#
# 3. BASE.  Nothing is merged until the chain-build lane's HEAD is confirmed
#    to be ``head_merge_commit``: the tip is what δ's ``_land_chain_prefix``
#    CAS-advances main onto, so a lane that any acquisition step (worktree
#    add, ``reset --hard``, the repo's ``seed-warm-lane.sh``) left off-base is
#    refused, never stacked on.  The check is ``build_chain``'s own: the
#    other ``acquire_spec_lane`` consumers (the speculative verifies) get no
#    such guard from it.
# ---------------------------------------------------------------------------


async def build_chain(
    git_ops: GitOps,
    members: Sequence[MergeRequest],
    head_merge_commit: str,
    *,
    verify_is_local: bool = True,
) -> ChainResult:
    """Speculatively merge *members* onto the dispatching item's merge commit.

    Merges every member it is given, in that order, sequentially into ONE
    scratch worktree, truncating at the first member that is refused (a
    train, or a branch stacked on an unlanded base) or does not merge
    cleanly.  The members are what the placement chose from the pool (the
    batch rule of ``plans/merge-pool-batches-prd.md`` 6.5, task 11055): in
    pool order, and not necessarily adjacent in it.  Mirrors the free-function
    convention of :func:`classify_and_merge` (collaborators injected rather
    than reached for).

    **Sole caller: γ (task 3185).**
    :meth:`SpeculativeMergeWorker._build_planned_chain`, reached from the
    dispatched item's verify task (``InflightVerifyRun._build_planned_chain``,
    task 7824) for a chain :meth:`SpeculativeMergeWorker._deep_chain_placement`
    planned, is the only thing that calls this, and it bounds the call the way
    the caller-cost note below requires: one deadline on the worker's clock
    (``ClockPort.deadline``, an ``asyncio.timeout`` in production;
    ``MergeDeepConfig.chain_build_timeout_secs``) wrapped around the whole invocation,
    with a timeout, an unexpected exception, an unavailable lane and a
    zero-link result all mapped to "no chain this round" (today's adjacent
    verify) rather than to a failure.  The gate ALSO hoists α's kill switch
    above this call — at the shipped ``chain_cap`` default of 0 it returns
    before the O(n) queue scan, so nothing here is reached at all, and the
    empty-members short circuit below is a second, independent guard rather
    than the load-bearing one.

    Building a chain still LANDS nothing here.  A green tip's links land one
    layer up, by :meth:`SpeculativeMergeWorker._land_chain_prefix` (task 3186,
    PRD δ) — the in-order CAS walk that reads ``links`` out of the
    ``InflightEntry`` — and that walk is the ONLY place links land.  A
    red or errored tip still requeues on both of
    :meth:`VerifyDispatcher.run_inflight_verify`'s remaining
    non-adopting arms.

    See the module section comment above for the three invariants (purity,
    one-worktree and base) this function exists to uphold.

    **Caller cost — the caller must bound this.**  One call blocks on one lane
    acquisition (for a local verify a warm lane's ``git reset --hard``,
    ``git clean -xfd`` and CoW seed; for a remote one a ``git worktree add``)
    plus up to *depth* sequential real ``git merge`` subprocesses, plus one
    ``git diff`` per conflicted file on the conflict arm — i.e. ~O(seconds)
    at ``chain_cap > 0``, with no internal deadline.  There is deliberately
    none here: an internal timeout would abandon a half-built lane
    mid-``git merge``, and the honest bound belongs to the policy layer.  So
    when γ (task 3185) wires this in, it must EITHER run the build off the
    critical dispatch path (a background task whose result is consumed on a
    later round) OR wrap the call in an :func:`asyncio.timeout`.  A deadline
    is safe to impose from outside: a cancel during acquisition is given
    back by git_ops.py::GitOps.acquire_spec_lane (warm lane) or
    git_ops.py::GitOps._create_merge_worktree (ephemeral), and once the lane
    is held the ``except BaseException`` arm below releases it.  Either way
    one WARNING, ``build_chain: interrupted during <acquire|merge> phase``,
    names the phase.  Every build that reaches the merge loop logs
    ``elapsed_ms``, ``acquire_ms`` and ``merge_ms`` on its one-line summary.

    Task 7824 took both options: a deadline, and off the dispatch path, with
    the chain decided and its links reserved at dispatch and built inside the
    dispatched item's verify task, so ``_verifier_loop`` stays live.

    Args:
        git_ops: Live :class:`~orchestrator.git_ops.GitOps` instance.
        members: The requests to merge, in the order to merge them: the
            plan's links, the batch's members after the dispatching item.
        head_merge_commit: The base to stack on — the dispatching item's
            merge commit.  The acquired lane is
            confirmed to be checked out there before anything is merged;
            otherwise the result is empty with
            ``truncated_reason='lane_base_mismatch'``.
        verify_is_local: Whether the chain tip will be verified on this host,
            from the dispatch's host lease.  It decides which lane the chain is
            built in; see
            :func:`~orchestrator.merge_lane.liveness.acquire_chain_build_lane`.

    Returns:
        A :class:`~orchestrator.merge_lane.types.ChainResult`.  A non-empty result
        HOLDS its lane and the caller MUST release it via
        :func:`~orchestrator.merge_lane.liveness.release_chain_build_lane`; an
        empty result never holds one.
    """
    depth = len(members)
    if depth == 0:
        # Nothing to do: return BEFORE touching git — no lane acquisition, no
        # subprocess.
        return ChainResult(links=[], tip=head_merge_commit)

    # Wall-clock for the whole build, reported on the summary line below; the
    # docstring's Caller-cost note lists what it spends.  Measured from before
    # the acquisition so the lane provisioning is included.
    started = time.monotonic()

    # Exactly one lane for the whole chain (invariant 2 above).  `config` is
    # read off the members rather than taken as a parameter: every
    # MergeRequest carries one, and that is the established idiom (see
    # merge_liveness._acquire_warm_verify_worktree).
    try:
        lane, warm = await acquire_chain_build_lane(
            git_ops, members[0].config, head_merge_commit,
            verify_is_local=verify_is_local,
        )
    except BaseException as exc:
        _log_build_interrupted('acquire', exc, started, depth=depth, built=0, acquire_ms=None)
        raise
    acquired = time.monotonic()
    if lane is None:
        return ChainResult(links=[], tip=head_merge_commit)

    links: list[tuple[str, str]] = []
    link_request_ids: list[str] = []
    # `tip` starts at the base so a zero-link result still names a verifiable tip.
    tip = head_merge_commit
    truncated_at: str | None = None
    truncated_reason: ChainTruncationReason | None = None
    try:
        chainable = members
        lane_head = await _lane_head(lane)
        if lane_head != head_merge_commit:
            # Invariant 3.  No early return: the empty `links` takes the one
            # release below, after the summary line records the refused build.
            logger.warning(
                'build_chain: lane_base_mismatch — lane %s HEAD=%.8s, expected '
                '%.8s; stacked nothing (depth=%d)',
                lane.name, lane_head, head_merge_commit, depth,
            )
            chainable = ()
            truncated_at = members[0].task_id
            truncated_reason = 'lane_base_mismatch'
        for req in chainable:
            # ── DO NOT EMIT AN OUTCOME FOR `truncated_at` ────────────────
            # PRD decision #4: item j may conflict only with an *unlanded*
            # predecessor, so it takes its normal sequential path later and
            # its verdict is not ours to render.  Firing
            # `_emit_merge_attempt` / `_note_conflict_detected` /
            # `set_result` here would also produce a deterministic reason
            # string on EVERY round, hence an identical
            # `merge_outcome_signature` round after round, which trips
            # workflow.py's `consecutive_merge_thrash` ladder into a
            # false-positive human escalation — the same failure class as
            # MergeVerifyLeaseContended, documented in
            # merge_liveness._acquire_warm_verify_worktree's Raises section.
            # Truncation is recorded in the returned ChainResult and nowhere
            # else.
            refusal = await _link_refusal(git_ops, req)
            if refusal is not None:
                # Truncate rather than skip past it — see the prefix note below.
                truncated_at = req.task_id
                truncated_reason = refusal
                break
            # bare_id so merge_branch_into_worktree's resolve_queued_branch_ref /
            # branch_prefix handling matches the sequential path exactly.
            res = await git_ops.merge_branch_into_worktree(lane, req.branch.bare_id)
            if not res.success or res.merge_commit is None:
                # Truncate. Do NOT retry, and do NOT skip past this member to
                # try later ones: the chain must be a PREFIX of the members,
                # because δ lands `links` in order through the existing CAS
                # advance and a hole would break the in-order invariant.
                truncated_at = req.task_id
                # Deliberately NOT collapsed into one reason: a textual
                # conflict is an expected, benign chain outcome (the replay
                # study saw 0/190 real ones), while a non-conflict merge
                # failure — missing ref, hook rejection — is a genuine fault
                # ε's telemetry must be able to see separately.
                #
                # Order matters: `already_up_to_date` is ALSO conflicts=False,
                # so checking it second would swallow it into the fault
                # bucket.  An already-landed item is BENIGN — its work is
                # already in the base and it takes its normal sequential path,
                # where `_is_genuinely_merged` renders the real verdict — so
                # reporting it as a fault would inflate a reader of truncation
                # reasons with non-faults and hide the real ones.
                if res.already_up_to_date:
                    truncated_reason = 'already_merged'
                elif res.conflicts:
                    truncated_reason = 'conflict'
                else:
                    truncated_reason = 'merge_error'
                break
            links.append((req.task_id, res.merge_commit))
            link_request_ids.append(req.request_id)
            tip = res.merge_commit
        link_tips = await second_parents(git_ops, [commit for _, commit in links])
    except BaseException as exc:
        # A cancellation mid-build must not strand a pool lane in ASSIGNED
        # (mirrors merge_to_main's except BaseException cleanup).
        _log_build_interrupted(
            'merge', exc, started,
            depth=depth, built=len(links), acquire_ms=int((acquired - started) * 1000),
        )
        await complete_despite_cancellation(
            release_chain_build_lane(git_ops, lane, warm=warm),
        )
        raise
    merged = time.monotonic()

    # One line per chain build, not per item — this runs on the dispatch path.
    # Logged BEFORE the empty-links return so every build that reached the
    # merge loop is observable, not just the ones that produced links: a
    # truncation at position 0 is the single most interesting outcome and was
    # previously the only one that left no trace at all.  The fault reasons
    # (`CHAIN_FAULT_REASONS`: an item's `merge_error` — missing ref, hook
    # rejection — and the lane's `lane_base_mismatch`) as opposed to the
    # benign caps (conflict / already_merged / train_request /
    # stacked_on_unlanded_base) escalate to WARNING.  A chain-arm merge_verify
    # row carries chain_truncated_reason / chain_truncated_at
    # (merge_verify_facts.py::ChainTruncation), but a zero-link build degrades
    # to the adjacent verify, whose row carries none, so a position-0 fault is
    # visible only here and in the merge_observation row's chain_build.
    #
    # `elapsed_ms` is on the line for the reason in the Caller-cost note of the
    # docstring: the blocking cost of a round is otherwise invisible from the
    # interface, and it must be observable BEFORE the cap is raised above 0.
    logger.log(
        logging.WARNING if truncated_reason in CHAIN_FAULT_REASONS else logging.INFO,
        'build_chain: depth=%d built=%d tip=%s truncated_at=%s reason=%s '
        'lane=%s elapsed_ms=%d acquire_ms=%d merge_ms=%d',
        depth, len(links), tip[:8], truncated_at, truncated_reason, lane.name,
        (time.monotonic() - started) * 1000,
        (acquired - started) * 1000, (merged - acquired) * 1000,
    )

    if not links:
        # An empty result never holds a lane, so a caller that skips the
        # release on the empty path cannot leak one.
        await complete_despite_cancellation(
            release_chain_build_lane(git_ops, lane, warm=warm),
        )
        return ChainResult(
            links=[], tip=tip,
            truncated_at=truncated_at, truncated_reason=truncated_reason,
        )

    return ChainResult(
        links=links, tip=tip,
        truncated_at=truncated_at, truncated_reason=truncated_reason,
        lane=lane, lane_warm=warm, link_request_ids=tuple(link_request_ids),
        link_tips=link_tips,
    )


def _log_build_interrupted(
    phase: Literal['acquire', 'merge'], exc: BaseException, started: float, *,
    depth: int, built: int, acquire_ms: int | None,
) -> None:
    """The one WARNING naming the :func:`build_chain` phase *exc* cut short.

    A deadline surfaces one frame up as a bare ``TimeoutError`` that cannot
    see the phase; *exc* still propagates unchanged.
    """
    logger.warning(
        'build_chain: interrupted during %s phase after %d ms '
        '(%s; depth=%d built=%d acquire_ms=%s)',
        phase, (time.monotonic() - started) * 1000, type(exc).__name__,
        depth, built, acquire_ms,
    )


async def _lane_head(lane: Path) -> str | None:
    """The commit *lane* has checked out, or ``None`` when it cannot be read."""
    rc, out, _ = await run_in_worktree_triple(['git', 'rev-parse', 'HEAD'], cwd=lane)
    return out.strip() if rc == 0 else None


async def _link_refusal(
    git_ops: GitOps, req: MergeRequest,
) -> ChainTruncationReason | None:
    """Why :func:`build_chain` may not chain *req* before any merge is tried, or None.

    A train (:class:`GroupMergeRequest`) carries ``tip_branch`` +
    ``member_task_ids`` + member callbacks and is landed by
    ``_do_train_merge``; chaining it as a plain item would land a train
    without its member bookkeeping.  It is checked first because a train
    tip's recorded stack base is a co-member, not a foreign base.

    A branch stacked on a base that never landed would land the base's
    commits under the link's name, and un-stacking it here would rewrite a
    queued branch from inside a pure builder, so it is refused and left to
    ``classify_and_merge`` on the sequential path, which un-stacks it.
    """
    if isinstance(req, GroupMergeRequest):
        return 'train_request'
    if await git_ops.unlanded_stack_base(req.branch.full_name) is not None:
        return 'stacked_on_unlanded_base'
    return None


async def _journal_landed_then_advance(
    outbox: LandedOutbox | None,
    git_ops: Any,
    *,
    task_id: str,
    branch_tip_sha: str | None,
    advanced_sha: str,
    merge_wt: Path | None,
    request_id: str | None = None,
    attribution: LandingAttribution = ORDINARY_LANDING,
    **advance_kwargs: Any,
) -> AdvanceOutcome:
    """Record a LandedRow, THEN advance main — single-sourced write-ahead
    ordering (PRD WA-1) shared by BOTH CAS advance sites (single-branch
    ``_finalize_inflight`` and train ``_do_train_merge``).

    The row also says which request is landing (*request_id*) and how its
    landing counts (*attribution*, the value the caller also stamps on its
    outcome), so startup recovery can finalize a landing that a SIGTERM cut
    off between this advance and the request's resolve (task 7810).

    *advanced_sha* is the pre-advance SHA about to become main — the value
    knowable write-ahead, not ``advance_main``'s return value — and doubles
    as ``advance_main``'s first positional argument; *merge_wt* is the
    second. Remaining per-site ``**advance_kwargs`` pass through unchanged,
    keeping the advance call byte-identical to before this helper existed.
    A ``None`` *outbox* (no ``project_root``, e.g. bare-worker tests) no-ops
    the record — the advance still proceeds.

    A ``None`` *merge_wt* is legal and meaningful, not merely tolerated:
    ``advance_main``'s second parameter is the worktree it would REBASE in
    when the merge commit is no longer a descendant of main, so passing
    ``None`` opts out of the rebase-retry entirely and turns that case into
    an immediate ``'not_descendant'``. That is exactly what task 3186 (PRD δ)
    wants for a chain-prefix link: the tip verdict was rendered against THESE
    commits, so rebasing one would land a tree nothing verified.

    CAUTION — the row is recorded UNCONDITIONALLY before the outcome of
    ``advance_main`` is known. If the returned :class:`AdvanceOutcome`'s
    ``result`` is anything other than ``'advanced'`` (e.g. ``'cas_failed'``,
    ``'not_descendant'``, ``'unmerged_state'``, ``'pop_conflict_no_advance'``),
    the task never actually landed on main, yet its row still persists in
    the outbox. A recorded row therefore means "write-ahead intent", NOT
    "confirmed landed" — this helper (and both its call sites) never
    ``.consume()`` on failure. Any consumer of :class:`LandedOutbox` /
    :class:`MergeProvenance` (e.g. a startup reconciler or a scheduler
    consult-before-dispatch gate) MUST treat row presence as provisional:
    verify the task actually landed (or cross-check ``advanced_sha`` against
    real main history) before relying on it, and ``.consume()`` a row only
    once the task is independently confirmed done.
    """
    if outbox is not None:
        outbox.record(LandedRow(
            task_id=task_id,
            branch_tip_sha=branch_tip_sha or '',
            advanced_sha=advanced_sha,
            landed_at=time.time(),
            request_id=request_id,
            attribution=attribution,
        ))
    return await git_ops.advance_main(advanced_sha, merge_wt, **advance_kwargs)


async def reconcile_landed_row(
    row: LandedRow,
    *,
    git_ops: Any,
    scheduler: Any,
    outbox: LandedOutbox,
    main_sha: str,
    provenance_conflict_sink: Any = None,
    project_root: str | Path | None = None,
    check_timeout_secs: float | None = None,
    delivered_checks_enabled: bool = True,
) -> str:
    """Reconcile a single :class:`LandedRow` against RC-1/RC-2/RC-3 (task 2155, W1 γ).

    A landed row is write-ahead INTENT, not confirmed landed (see
    ``_journal_landed_then_advance``'s docstring) — this is the shared
    per-row routine that closes the crash window between a merge advancing
    main and the task being marked done. Returns a disposition string used
    by :func:`reconcile_landed_outbox` to tally its report:

    * ``'pruned_not_landed'`` (RC-1) — ``row.advanced_sha`` is NOT an
      ancestor of ``main_sha``: the process crashed between the fsync'd
      record and the CAS advance, so the task never actually landed. Do NOT
      mark done; prune the row so the task re-dispatches through normal
      channels (no phantom done).
    * ``'already_done_pruned'`` (RC-3) — ``advanced_sha`` IS an ancestor of
      ``main_sha`` and the task's status is terminal
      (:data:`~orchestrator.task_status.TERMINAL_STATUSES`: ``done`` or
      ``cancelled``): prune only, no done-write. A task the steward cancelled
      AFTER its merge landed but BEFORE the done-write must not be
      resurrected to ``'done'`` by this reconciler. Checked before the RC-2
      branch below so neither an already-done task nor any other
      steward-owned status is ever re-marked.
    * ``'skipped_parked'`` (RC-3, task 4646) — ``advanced_sha`` IS an
      ancestor of ``main_sha`` and the task is parked: its status is in
      ``WORKFLOW_PRESERVE_STATUSES - TERMINAL_STATUSES`` (``deferred``,
      ``blocked`` or ``merge-deferred``). RC-3 writes nothing and keeps the
      row, the durable proof that the task's merge landed. The row leaves
      once the task is terminal, when the next startup pass consumes it. A
      ``blocked`` task's done-flip is the stranded sweep's, a
      still-``'merge-deferred'`` train member's stays the train-merge
      worker's, and leaf η's landed reconciler (task 4651, not yet landed,
      ``docs/prds/landed-not-done-recovery.md``) is to own the other
      ``merge-deferred`` tasks. The hold's age bound, and the exit for every
      parked status, is ``orchestrator/src/orchestrator/parked_landed_rows.py``.
    * ``'marked_done'`` (RC-2) — ``advanced_sha`` IS an ancestor of
      ``main_sha`` and the task's status is NOT in
      ``WORKFLOW_PRESERVE_STATUSES``: the process crashed between the CAS
      advance and the done-write. Drive the task done via the existing
      ``merged`` done-write path, THEN consume the row — that ordering
      means a crash between the two re-drives cleanly on the next startup
      (the row survives to retry): if ``mark_done`` raises, the row is left
      unconsumed and the exception propagates to :func:`reconcile_landed_outbox`'s
      per-row ``try/except`` (tallied under ``'errors'``) rather than being
      silently pruned. A ``consume()`` failure AFTER ``mark_done`` already
      SUCCEEDED is different: it is swallowed (logged at WARNING) rather
      than propagated, and the disposition still reports ``'marked_done'``
      (reviewer_comprehensive amendment, task 2156) — see the inline
      try/except below for why.
    * ``'skipped'`` — ``scheduler.get_status`` returned ``None`` (a
      transient MCP failure): fail-safe, leave the row unconsumed for the
      next startup to retry rather than guessing done-or-not (no
      phantom-done, no premature prune).
    * ``'pruned_stale_evidence'`` (task 13178) — the found_on_main
      provenance-integrity gate refused the RC-2 done-write
      (``StaleEvidenceRejection``) and the rejection's own dates PROVE
      ``row.advanced_sha`` predates the task's ``reopen_at``
      (:func:`~orchestrator.provenance_conflict.evidence_proven_stale`). That
      refusal is permanent: the evidence commit is fixed and ``reopen_at``
      only moves forward. So once *provenance_conflict_sink* has durably
      filed its born-at-L2 ``provenance_conflict``, the row is consumed and
      the write is never retried, so :func:`reconcile_landed_task` no
      longer withholds the task. The harness's already-landed dispatch gate
      still holds a non-deterministic task under its own arbitration hold
      while that L2 is pending.
    * ``'stale_conflict'`` (task 2677) — the same refusal when it proves
      nothing (the gate failed closed on an unresolvable evidence date), or
      when no escalation queue is bound yet so the L2 is not durable. The
      row is left unconsumed and the task gated. With
      *provenance_conflict_sink* ``None`` (bare callers/tests) the exception
      is RE-RAISED instead, preserving the pre-task-2677
      propagate-and-tally-as-``'errors'`` behavior. A ``should_skip``
      pre-check keyed on ``row.advanced_sha`` short-circuits a repeat pass
      here while the memo'd L2 is pending.

      Operator runbook: a proven-stale row was disposed of when its L2 was
      filed, so resolving that L2 retries nothing. If the reopen was wrong
      and the landing should complete the task, the arbitrating session
      issues the done-write itself with
      ``done_provenance.stale_evidence_override`` (PRD
      ``plans/found-on-main-provenance-integrity-prd.md`` R5). Only a row
      held on an unproven verdict is retried, on the first pass after its L2
      is resolved (e.g. via ``resolve_issue``).
    * ``'delivered_checks_withheld'`` (task 3057) — the delivered-capability
      guard refused the RC-2 done-write: git ancestry proves the branch tip
      reached ``main_sha``, but the task's declared
      ``metadata.delivered_checks`` are NOT verifiably present in that tree,
      so stamping ``kind='merged'`` here would write a hollow done. Like
      ``'skipped'``/``'stale_conflict'`` the row is left UNCONSUMED — the task
      is not done, and the row is the only surviving record of the
      crash-window intent — and :func:`reconcile_landed_task` maps this
      disposition to ``False`` so the task stays DISPATCHABLE and an agent
      actually delivers the capability. Deliberately NOT folded into
      ``'skipped'``, which maps to ``True`` (do not dispatch) and would
      convert a misattribution into a permanent strand.

      The guard is OPT-IN: it runs only when BOTH *project_root* and
      *check_timeout_secs* are supplied (the harness arms them from live
      config — see ``Harness._reconcile_landed_outbox`` /
      ``Harness._landed_dispatch_gate``). Their ``None`` defaults leave every
      other caller byte-identical to the pre-3057 behavior.
      *delivered_checks_enabled* forwards ``config.delivered_checks.enabled``
      so the fleet-wide kill switch stays single-sourced in
      :func:`~orchestrator.delivered_checks.gate_mark_done_on_delivered_checks`
      rather than being re-implemented here. The already-resolved *main_sha*
      is threaded to the guard so it audits the SAME main the RC-1 ancestry
      test used — re-resolving could evaluate a different (newer) main than
      the decision being gated, and would cost an extra git round-trip.
    """
    if not await git_ops.is_ancestor(row.advanced_sha, main_sha):
        outbox.consume(row.task_id)
        return 'pruned_not_landed'

    status = await scheduler.get_status(row.task_id)
    if status is None:
        return 'skipped'
    if status in WORKFLOW_PRESERVE_STATUSES:
        return _settle_preserved_status(row, status, outbox=outbox)
    # A LandedRow carries no task metadata, so no reopen_at is passed. Keying
    # on the evidence commit keeps a stale sibling's memo from holding a
    # re-landing at fresh evidence.
    if (
        provenance_conflict_sink is not None
        and provenance_conflict_sink.should_skip(
            row.task_id, evidence_commit=row.advanced_sha,
        )
    ):
        return 'stale_conflict'
    # task 3057 — delivered-capability guard on the RC-2 done-write. Ancestry
    # above proves the branch TIP reached main; it never proves THIS task's
    # declared capability rode along with it. Placed last so the cheap
    # dispositions ('skipped'/'already_done_pruned'/'skipped_parked'/'stale_conflict') still
    # short-circuit with zero check work, and structurally immediately before
    # the mark_done it guards so a later refactor cannot drift them apart.
    # *delivered_checks_enabled* is part of the ARMING condition, not merely
    # forwarded to the gate (task 3057 review): the metadata pre-read below
    # runs BEFORE the shared decision, and its two fail-safe arms return
    # 'delivered_checks_withheld' without ever reaching the gate. Gating only
    # on the two params would therefore let a transient `scheduler.get_task`
    # failure refuse the RC-2 done-write even with the fleet-wide kill switch
    # off. Disarmed must mean pre-3057 behaviour exactly.
    if (
        delivered_checks_enabled
        and project_root is not None
        and check_timeout_secs is not None
    ):
        try:
            task = await scheduler.get_task(row.task_id)
        except Exception:
            logger.warning(
                'reconcile_landed_row: task %s metadata unreadable — '
                'withholding the RC-2 done-write (fail-safe); row retained '
                'for the next pass',
                row.task_id, exc_info=True,
            )
            return 'delivered_checks_withheld'
        if task is None:
            logger.warning(
                'reconcile_landed_row: task %s has no scheduler record — '
                'withholding the RC-2 done-write (fail-safe); row retained '
                'for the next pass',
                row.task_id,
            )
            return 'delivered_checks_withheld'
        if await gate_mark_done_on_delivered_checks(
            row.task_id,
            (task.get('metadata') or {}),
            project_root=project_root,
            check_timeout_secs=check_timeout_secs,
            main_sha=main_sha,
            enabled=delivered_checks_enabled,
            site='landed-reconcile-rc2',
            log=logger,
        ) is not None:
            return 'delivered_checks_withheld'
    try:
        await scheduler.mark_done(row.task_id, kind='merged', sha=row.advanced_sha)
    except StaleEvidenceRejection as exc:
        return _settle_stale_rejection(
            row, exc, outbox=outbox,
            provenance_conflict_sink=provenance_conflict_sink,
        )
    try:
        outbox.consume(row.task_id)
    except Exception:
        # mark_done ABOVE already succeeded, so the task IS genuinely done —
        # this guard exists so that fact can never be un-done by a failure
        # in the prune step. LandedOutbox.consume()/_save_raw already fails
        # open on OSError internally (logs at ERROR, counts save_failures,
        # never raises), so this is defense-in-depth for any OTHER
        # exception. Without this guard, the exception would propagate to
        # `reconcile_landed_task` and then to the scheduler's
        # `_consult_landed_outbox` (task 2156), whose per-candidate
        # try/except treats a raise as "not gated" (fails open) — that
        # would dispatch an agent for a task that was just marked done,
        # the exact ghost-dispatch this feature exists to prevent
        # (reviewer_comprehensive amendment #1). The stale row is harmless:
        # it self-heals on the next reconcile pass, which will find the
        # task's status already terminal and re-prune it via the RC-3
        # 'already_done_pruned' branch above.
        logger.warning(
            'reconcile_landed_row: mark_done succeeded for task_id=%s but '
            'outbox.consume() raised — task is done; leaving the row for '
            'the next pass to prune rather than risk a ghost re-dispatch',
            row.task_id, exc_info=True,
        )
    return 'marked_done'


def _settle_preserved_status(row: LandedRow, status: str, *, outbox: LandedOutbox) -> str:
    """RC-3: prune a terminal task's row, keep a parked one's; see :func:`reconcile_landed_row`."""
    if status in TERMINAL_STATUSES:
        outbox.consume(row.task_id)
        return 'already_done_pruned'
    return 'skipped_parked'


def _settle_stale_rejection(
    row: LandedRow,
    exc: StaleEvidenceRejection,
    *,
    outbox: LandedOutbox,
    provenance_conflict_sink: Any,
) -> str:
    """Dispose of an RC-2 ``done_evidence_stale`` refusal; see :func:`reconcile_landed_row`."""
    if provenance_conflict_sink is None:
        raise exc
    escalation_id = provenance_conflict_sink.record_from_rejection(
        exc, gate_source='landed-reconcile-rc2',
    )
    if escalation_id is not None and evidence_proven_stale(exc):
        outbox.consume(row.task_id)
        logger.warning(
            'reconcile_landed_row: task %s done_evidence_stale — evidence %s '
            '(%s) predates reopen_at %s; filed provenance_conflict %s and '
            'pruned the landed row, so the write will not be retried',
            row.task_id, exc.evidence_commit, exc.evidence_committed_at,
            exc.reopen_at, escalation_id,
        )
        return 'pruned_stale_evidence'
    logger.warning(
        'reconcile_landed_row: task %s done_evidence_stale — evidence %s '
        '(%s), reopen_at %s; staleness unproven or the provenance_conflict '
        'is not durable (escalation %s), so the landed row is retained and '
        'the write retried once that escalation resolves or a queue binds',
        row.task_id, exc.evidence_commit, exc.evidence_committed_at,
        exc.reopen_at, escalation_id,
    )
    return 'stale_conflict'


async def reconcile_landed_task(
    task_id: str,
    *,
    git_ops: Any,
    scheduler: Any,
    outbox: LandedOutbox,
    provenance_conflict_sink: Any = None,
    project_root: str | Path | None = None,
    check_timeout_secs: float | None = None,
    delivered_checks_enabled: bool = True,
) -> bool:
    """Single-task landed-outbox consult for the scheduler dispatch gate (task 2156, W1 δ / SD-1).

    Guards the git ancestry round-trip behind a cheap in-memory outbox hit.
    For the single-branch happy path a landed row now exists only for the
    brief window between a merge advancing main and the task being marked
    done — ``_finalise_merged_done`` (workflow.py) consumes it via
    ``MergeProvenance.consume`` the moment ``mark_done`` succeeds (task
    2681/ζ). The only rows that outlive that window are the RC-3-backstopped
    paths — crash-interrupted completions and the (out-of-scope) train-member
    callbacks — which persist until a startup reconcile prunes them, the
    first one after the task is terminal for a parked task's row (see
    :func:`reconcile_landed_outbox`). Either way the overwhelmingly
    common case (no row) returns ``False`` with zero git I/O and zero
    scheduler calls — keeping the per-candidate cost of the scheduler's
    dispatch-gate consult to one dict lookup on the hot path.

    When a row IS present, resolves ``main_sha`` and delegates to the shared
    :func:`reconcile_landed_row` (task 2155, W1 γ) — the SAME RC-1/RC-2/RC-3
    routine the startup reconciler uses, so the scheduler consult and the
    startup reconciler converge through one done-write path and can never
    diverge.

    Returns ``True`` ⟺ ``row.advanced_sha`` is an ancestor of ``main`` and
    the landing still settles the task ⟺ the task must NOT be dispatched —
    the disposition (drive to done via ``'marked_done'``, preserve via
    ``'already_done_pruned'``, keep a parked task's row via
    ``'skipped_parked'`` — task 4646: the work already landed, so an agent
    must not be dispatched to redo it — fail-safe wait via ``'skipped'``, or
    gate via ``'stale_conflict'`` — task 2677: a contested task under
    provenance-conflict arbitration must never dispatch) has already
    happened inline via ``reconcile_landed_row``.
    Returns ``False`` when there is no row, when the row's disposition is
    ``'pruned_not_landed'`` — the task never actually landed (crash before
    the CAS advance), so it stays normally dispatchable and its stale row
    has already been pruned — when it is ``'pruned_stale_evidence'``
    (task 13178): the landing predates a deliberate reopen, so the task
    must run again — or when it is ``'delivered_checks_withheld'``
    (task 3057): the RC-2 done-write was refused because the task's declared
    ``metadata.delivered_checks`` are not verifiably on main, and the correct
    recovery is precisely to DISPATCH so an agent delivers them. Gating there
    would wedge the task forever, converting a would-be misattribution into a
    permanent strand. The three delivered-checks params are forwarded
    verbatim to :func:`reconcile_landed_row`; leaving *project_root* /
    *check_timeout_secs* at their ``None`` defaults keeps the guard unarmed
    and this function byte-identical to its pre-3057 behavior.
    """
    row = outbox.lookup(task_id)
    if row is None:
        return False
    main_sha = await git_ops.get_main_sha()
    disposition = await reconcile_landed_row(
        row, git_ops=git_ops, scheduler=scheduler, outbox=outbox, main_sha=main_sha,
        provenance_conflict_sink=provenance_conflict_sink,
        project_root=project_root,
        check_timeout_secs=check_timeout_secs,
        delivered_checks_enabled=delivered_checks_enabled,
    )
    return disposition not in (
        'pruned_not_landed', 'pruned_stale_evidence', 'delivered_checks_withheld',
    )


@dataclasses.dataclass(frozen=True)
class LandedReconcileReport:
    """What one :func:`reconcile_landed_outbox` pass decided.

    *counts* tallies every disposition, each key present even at zero.
    *parked* holds the rows kept as ``'skipped_parked'``, in scan order.
    """

    counts: Mapping[str, int]
    parked: tuple[LandedRow, ...]


async def reconcile_landed_outbox(
    outbox: LandedOutbox,
    git_ops: Any,
    scheduler: Any,
    provenance_conflict_sink: Any = None,
    project_root: str | Path | None = None,
    check_timeout_secs: float | None = None,
    delivered_checks_enabled: bool = True,
) -> LandedReconcileReport:
    """Scan *outbox* at startup and reconcile every unconsumed row (task 2155, W1 γ).

    Resolves ``main_sha`` once for the whole scan, then delegates each row to
    :func:`reconcile_landed_row`, tallying dispositions into the returned
    :class:`LandedReconcileReport`'s ``counts`` (mirrors
    ``recover_pending_merges``'s count-report shape) and handing back the
    rows it kept for parked tasks as ``parked`` (task 4646). A
    per-row try/except (fail-open, mirroring ``recover_pending_merges``)
    ensures one bad row never aborts the scan — its exception is logged and
    tallied under ``'errors'`` while the remaining rows still get reconciled.
    *provenance_conflict_sink* (task 2677), when given, is threaded straight
    through to :func:`reconcile_landed_row` so a ``done_evidence_stale``
    rejection reports the honest ``'pruned_stale_evidence'`` or
    ``'stale_conflict'`` disposition below instead of falling into the
    generic ``'errors'`` tally; ``None``
    preserves the pre-task-2677 propagate-and-tally-as-``'errors'`` behavior.

    RESOLVED (task 2681/ζ, extended by task 2280 — was a KNOWN LIMITATION of
    task 2155): every done-write path now consumes its row inline on
    completion. The single-branch happy path (``_finalise_merged_done``,
    workflow.py) landed first in 2681; task 2280 extended the same
    ``MergeProvenance.consume`` call to the train paths — the
    ``mark_member_done`` and found_on_main ``redrive_member`` callbacks in
    ``harness.py``'s ``build_train_callback_factory``, the workflow inline
    ``_mark_member_done`` closure, and the ``_attribute_train_failure``
    solo-passer landing (both workflow.py). Each fires
    ``MergeProvenance.consume`` the moment its ``Scheduler.mark_done`` succeeds
    — via the same process-global façade the worker binds its outbox to — so a
    long-running orchestrator no longer accumulates one row per
    successfully-landed task (single-branch OR train-landed) across its uptime.

    RC-3 here (``'already_done_pruned'``) is therefore now a PURE crash-recovery
    backstop, not the primary cleanup for any landed task: it fires only for a
    landing the process crashed part-way through — died after the terminal
    ``mark_done`` but before the inline consume ran. Such a row is still
    self-cleaning at the next boot and never a phantom-done risk — and is
    additionally guarded against an RC-2 re-done by the server-side
    reopen-freshness gate. A parked task's row is kept instead
    (``'skipped_parked'``) and returned in ``parked``, so the caller can age it.

    The three delivered-checks params (task 3057) are forwarded verbatim to
    :func:`reconcile_landed_row`, which arms its RC-2 capability guard only
    when BOTH *project_root* and *check_timeout_secs* are supplied. A refused
    done-write is tallied under ``'delivered_checks_withheld'`` — a
    first-class disposition, NOT an error — and its row is deliberately left
    unconsumed so the next pass re-evaluates it. The key is always present in
    the report (initialised to 0) so a reader never has to distinguish
    "absent" from "none withheld".
    """
    counts = {
        'pruned_not_landed': 0,
        'marked_done': 0,
        'already_done_pruned': 0,
        'skipped': 0,
        'stale_conflict': 0,
        'pruned_stale_evidence': 0,
        'delivered_checks_withheld': 0,
        'skipped_parked': 0,
        'errors': 0,
    }
    parked: list[LandedRow] = []
    main_sha = await git_ops.get_main_sha()
    for row in outbox.all():
        try:
            disposition = await reconcile_landed_row(
                row, git_ops=git_ops, scheduler=scheduler, outbox=outbox, main_sha=main_sha,
                provenance_conflict_sink=provenance_conflict_sink,
                project_root=project_root,
                check_timeout_secs=check_timeout_secs,
                delivered_checks_enabled=delivered_checks_enabled,
            )
            counts[disposition] += 1
            if disposition == 'skipped_parked':
                parked.append(row)
        except Exception:
            logger.warning(
                'reconcile_landed_outbox: failed to reconcile row task_id=%s',
                row.task_id, exc_info=True,
            )
            counts['errors'] += 1
    return LandedReconcileReport(counts=MappingProxyType(counts), parked=tuple(parked))


def _delivered_landing(result: asyncio.Future[Any]) -> bool:
    """Whether a done request *result* delivered a landing: resolved, not cancelled, status 'done'."""
    if result.cancelled() or result.exception() is not None:
        return False
    return result.result().status == 'done'


def _conflict_evidence(merge_result: MergeResult) -> ConflictEvidence | None:
    """What a conflicted merge records; ``None`` when git could not name its paths."""
    if merge_result.conflicted_paths is None:
        return None
    return ConflictEvidence(conflicted_paths=merge_result.conflicted_paths)


def _emit_train_attempt(
    event_store: EventStore | None,
    req: GroupMergeRequest,
    outcome: OutcomeKind,
    *,
    started_monotonic: float,
    attempt: int | None = None,
    gate_clearance: GateClearance | None = None,
    conflict_evidence: ConflictEvidence | None = None,
) -> None:
    """Emit a ``merge_attempt`` for *req*'s train, tagged with its train id and members."""
    _emit_merge_attempt(
        event_store, req.task_id, outcome,
        attempt=attempt, duration_ms=_elapsed_ms(started_monotonic),
        train_id=req.train_id, member_task_ids=req.member_task_ids,
        gate_clearance=gate_clearance, conflict_evidence=conflict_evidence,
    )


def _derail_on_train_verify_failure(
    event_store: EventStore | None,
    req: GroupMergeRequest,
    verify_outcome: MergeOutcome,
    *,
    started_monotonic: float,
) -> MergeOutcome:
    """Derail the train on a red verify of its tree, the first verify or a re-verify alike.

    A structured red (non-empty ``failure_category``) that is not a red bare
    main (``MAIN_HEALTH_RED_REASON_PREFIX``) may be a cross-member
    interaction rather than one broken member, so its reason is tagged with
    ``TRAIN_VERIFY_FAILED_REASON_PREFIX`` for δ attribution.  Rebase-conflict,
    disk-guard, transient-infra and unscoped-pyright reds carry no
    ``failure_category`` and stay untagged.
    """
    reason = verify_outcome.reason
    if (
        verify_outcome.failure_category != ''
        and not reason.startswith(MAIN_HEALTH_RED_REASON_PREFIX)
    ):
        logger.info(
            'Train %s: verify gate interaction-candidate — tagging reason for δ attribution',
            req.train_id,
        )
        reason = f'{TRAIN_VERIFY_FAILED_REASON_PREFIX}: {reason}'
        verify_outcome = MergeOutcome(
            verify_outcome.status,
            reason=reason,
            failure_category=verify_outcome.failure_category,
            failure_cause_hint=verify_outcome.failure_cause_hint,
            block_category=verify_outcome.block_category,
        )
    logger.info('Train %s: verify gate blocked: %s', req.train_id, reason)
    _emit_train_event(
        event_store, EventType.train_derailed,
        task_id=req.task_id, train_id=req.train_id,
        member_task_ids=req.member_task_ids,
        data={'derail_reason': reason},
    )
    _emit_train_attempt(
        event_store, req, OutcomeKind.verify_failed, started_monotonic=started_monotonic,
    )
    return verify_outcome


async def _screen_train_tip(
    worker: _TrainMergeHost,
    req: GroupMergeRequest,
    merge_result: MergeResult,
    *,
    started_monotonic: float,
) -> MergeOutcome | None:
    """Screen a declared train's merged tip before its verify; ``None`` lets the verify run.

    A bounce derails the train with the screen's own outcome, UNTAGGED: it
    never goes through :func:`_derail_on_train_verify_failure`, so it is not
    read as a cross-member interaction (plans/merge-pre-verify-screen-prd.md
    decision 7).
    """
    if worker._screen is None:
        return None
    assert merge_result.merge_commit is not None
    decision = await screen_or_proceed(
        worker._screen, task_id=req.task_id, merged_sha=merge_result.merge_commit.strip(),
        base_sha=merge_result.pre_merge_sha, config=req.config, site=ScreenSite.TRAIN,
    )
    if not isinstance(decision, Bounce):
        return None
    if merge_result.merge_worktree:
        await worker._git_ops.cleanup_merge_worktree(merge_result.merge_worktree)
    logger.info('Train %s: merge screen bounced the tip on %s', req.train_id, decision.check_ids)
    _emit_train_event(
        worker._event_store, EventType.train_derailed,
        task_id=req.task_id, train_id=req.train_id,
        member_task_ids=req.member_task_ids,
        data={'derail_reason': decision.outcome.reason},
    )
    _emit_train_attempt(
        worker._event_store, req, OutcomeKind.screen_failed, started_monotonic=started_monotonic,
    )
    return decision.outcome


@dataclasses.dataclass(frozen=True)
class _TrainAdvance:
    """How a train's CAS loop (:func:`_advance_train`) ended."""

    advance: AdvanceOutcome
    """The outcome ``_do_train_merge``'s landing / failure mapping consumes."""
    landing_base: str
    """The main the candidate tree sits on: the expected main of the final
    advance, or the main a gate-cleared rebase was rebased onto."""
    reverify_failure: MergeOutcome | None = None
    """The red re-verify of a rebased tip, which ends the loop without landing."""

    def __post_init__(self) -> None:
        if self.reverify_failure is not None and self.advance.result != 'rebased_pending_reverify':
            raise ValueError(
                f'a re-verify failure only follows a rebased_pending_reverify '
                f'advance, not {self.advance.result!r}'
            )

    @classmethod
    def exhausted(cls, exhausted: CasExhausted) -> _TrainAdvance:
        """The loop ran out of retries: it ends as a lost CAS."""
        return cls(AdvanceOutcome('cas_failed'), landing_base=exhausted.cursor.expected_main)


async def _gate_rebased_tip(
    host: _GateHost,
    req: MergeRequest,
    merge_wt: Path,
    span: GateSpan,
    *,
    verify: Callable[..., Awaitable[MergeOutcome | None]],
    dispatch_reverify: bool = False,
    keep_worktrees: Collection[Path] | None = None,
) -> MergeOutcome | GateClearance | ReverifyDispatch:
    """Run ``gates.py::_reverify_rebased_tree`` over *span* on *host*'s handles.

    The one call either CAS loop makes to the gate, so its anchor always
    comes from a :class:`GateSpan` (``cas_cursor.py::CasCursor.span_to``,
    task 6232) and the worker's handles reach it the same way from both.
    """
    return await _reverify_rebased_tree(
        host._git_ops, req, merge_wt,
        verified_merge_sha=span.verified_merge_sha,
        rebased_from=span.rebased_from,
        rebased_onto=span.rebased_onto,
        merge_sha=span.merge_sha,
        timeouts=host._post_merge_verify_timeouts,
        enospc_retries=host._post_merge_verify_enospc_retries,
        max_timeouts=host.MAX_POST_MERGE_VERIFY_TIMEOUTS,
        max_enospc=host.MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES,
        keep_worktrees=keep_worktrees,
        run_post_merge_verify=verify,
        event_store=host._event_store,
        dispatch_reverify=dispatch_reverify,
    )


def _log_contended_advance(subject: str, cursor: CasCursor, budget: int) -> None:
    """Log an advance that follows a lost CAS or a rebase; the first, uncontended one is silent."""
    if cursor.spent:
        logger.info(
            '%s: advancing main to %.8s from %.8s (retry %d/%d)',
            subject, cursor.sha, cursor.expected_main, cursor.spent, budget,
        )


@dataclasses.dataclass(frozen=True)
class _TrainCasPorts:
    """``cas_loop.py::CasLoopPorts`` for one train: its write-ahead advance and its tagged rows."""

    worker: _TrainMergeHost
    req: GroupMergeRequest
    merge_wt: Path
    branch_tip_sha: str | None
    started_monotonic: float

    async def advance(self, cursor: CasCursor) -> AdvanceOutcome:
        """One CAS attempt, lost-CAS retries included, behind the abandonment checkpoint.

        A train whose result future was cancelled raises :class:`TrainMergeAbandoned` here,
        before anything is journalled.  Otherwise the train enters its landing
        window with no await in between, and leaves it again only when main did
        not move to this tree (``cas_failed``, ``rebased_pending_reverify``).
        """
        if self.req.result.cancelled():
            raise TrainMergeAbandoned(TrainAbandonPoint.BEFORE_CAS)
        self.worker._train_landing.enter(self.req.request_id)
        _log_contended_advance(f'Train {self.req.train_id}', cursor, self.worker.MAX_CAS_RETRIES)
        adv = await _journal_landed_then_advance(
            getattr(self.worker, '_landed_outbox', None), self.worker._git_ops,
            task_id=self.req.task_id,
            branch_tip_sha=self.branch_tip_sha,
            advanced_sha=cursor.sha,
            merge_wt=self.merge_wt,
            request_id=self.req.request_id,
            branch=self.req.branch.full_name,
            max_attempts=self.req.config.max_advance_attempts,
            expected_main=cursor.expected_main,
            reverify_on_rebase=True,
        )
        if adv.result in ('cas_failed', 'rebased_pending_reverify'):
            self.worker._train_landing.leave(self.req.request_id)
        return adv

    async def main_sha(self) -> str:
        return await self.worker._git_ops.get_main_sha()

    def record(
        self, kind: OutcomeKind, *, attempt: int, gate_clearance: GateClearance | None = None,
    ) -> None:
        _emit_train_attempt(
            self.worker._event_store, self.req, kind,
            attempt=attempt, started_monotonic=self.started_monotonic,
            gate_clearance=gate_clearance,
        )

    def retry_spent(self, cursor: CasCursor) -> None:
        """Nothing to keep: a train lands inline in one call, and after a
        restart its members recover as separate requests."""


@dataclasses.dataclass(frozen=True)
class _LandingCasPorts:
    """``cas_loop.py::CasLoopPorts`` for one single-branch landing: its write-ahead
    advance, the merge metrics' retry count, and its ``merge_attempt`` rows."""

    worker: SpeculativeMergeWorker
    req: MergeRequest
    merge_wt: Path
    merged_branch_tip: str | None
    started_monotonic: float | None
    attribution: LandingAttribution

    @classmethod
    def for_landing(
        cls, worker: SpeculativeMergeWorker, entry: InflightEntry, candidate: LandingCandidate,
    ) -> _LandingCasPorts:
        item = candidate.item
        return cls(
            worker, item.request, candidate.merge_wt, item.merged_branch_tip,
            item.started_monotonic, entry.landing_attribution,
        )

    async def advance(self, cursor: CasCursor) -> AdvanceOutcome:
        _log_contended_advance(f'Task {self.req.task_id}', cursor, self.worker.MAX_CAS_RETRIES)
        # Write-ahead (PRD WA-1): the LandedRow names the sha about to land,
        # re-recorded on every pass (idempotent last-write-wins, WA-2).
        adv = await _journal_landed_then_advance(
            self.worker._landed_outbox, self.worker._git_ops,
            task_id=self.req.task_id,
            branch_tip_sha=self.merged_branch_tip,
            advanced_sha=cursor.sha,
            merge_wt=self.merge_wt,
            request_id=self.req.request_id,
            attribution=self.attribution,
            branch=self.req.branch.full_name,
            max_attempts=self.req.config.max_advance_attempts,
            expected_main=cursor.expected_main,
            reverify_on_rebase=True,
        )
        if adv.result in ('cas_failed', 'rebased_pending_reverify'):
            self.worker._note_merge_retry()
        return adv

    async def main_sha(self) -> str:
        return await self.worker._git_ops.get_main_sha()

    def record(
        self, kind: OutcomeKind, *, attempt: int, gate_clearance: GateClearance | None = None,
    ) -> None:
        _emit_merge_attempt(
            self.worker._event_store, self.req.task_id, kind,
            attempt=attempt, duration_ms=_elapsed_ms(self.started_monotonic),
            gate_clearance=gate_clearance,
        )

    def retry_spent(self, cursor: CasCursor) -> None:
        self.worker._landing_retries_spent[self.req.request_id] = cursor.spent


async def _settle_train_round(
    ports: _TrainCasPorts,
    step: CasAdvanced | CasExhausted,
    *,
    train_verify: Callable[..., Awaitable[MergeOutcome | None]],
) -> _TrainAdvance | CasCursor:
    """How one CAS round of a train ends: the :class:`_TrainAdvance` that ends
    its loop, or the cursor of a rebased tip its gate cleared.

    A train's gate re-verifies inline, on the train's own leased verify.
    """
    if isinstance(step, CasExhausted):
        return _TrainAdvance.exhausted(step)
    if step.advance.result != 'rebased_pending_reverify':
        return _TrainAdvance(step.advance, landing_base=step.cursor.expected_main)
    req = ports.req
    tip = rebased_tip(step.advance, req.task_id)
    opened = open_gate(ports, step.cursor, tip, budget=ports.worker.MAX_CAS_RETRIES)
    if isinstance(opened, CasExhausted):
        return _TrainAdvance.exhausted(opened)
    gate = await _gate_rebased_tip(
        ports.worker, req, ports.merge_wt, opened.span, verify=train_verify,
    )
    assert not isinstance(gate, ReverifyDispatch), (
        f'a train gate re-verifies inline; got a ReverifyDispatch for {req.task_id}'
    )
    if isinstance(gate, MergeOutcome):
        return _TrainAdvance(
            step.advance, landing_base=opened.cursor.verified_base, reverify_failure=gate,
        )
    logger.info(
        'Train %s: rebased tip %.8s cleared the re-verify gate (%s); advancing '
        '(retry %d/%d)',
        req.train_id, tip.rebased_sha, gate, opened.cursor.spent, ports.worker.MAX_CAS_RETRIES,
    )
    return close_gate(ports, opened.cursor, tip, gate)


async def _advance_train(
    worker: _TrainMergeHost,
    req: GroupMergeRequest,
    *,
    merge_commit: str,
    merge_wt: Path,
    main_sha: str,
    branch_tip_sha: str | None,
    train_verify: Callable[..., Awaitable[MergeOutcome | None]],
    started_monotonic: float,
) -> _TrainAdvance:
    """CAS-advance main to the train's verified tree, re-verifying it whenever main moved.

    The loop is ``merge_lane/cas_loop.py``'s, the one the single-branch path
    runs, on the train's ports (:class:`_TrainCasPorts`).  Every pass
    journals the candidate write-ahead and advances with
    ``reverify_on_rebase=True``, so ``advance_main`` never lands a tree it
    rebased itself.  A lost CAS retries the same candidate against a re-read
    main; a rebased tip goes through :func:`_gate_rebased_tip`, measured from
    the main the candidate was verified on, never from the re-read main
    (task 5070).  A cleared gate makes the rebased tip the next candidate; a
    red re-verify ends the loop.  Every lost CAS and every rebase spends one
    retry of ``worker.MAX_CAS_RETRIES``, and running out ends the loop as
    ``'cas_failed'``.  Each CAS holds the train in its landing window, which
    refuses an operator's cancel (task 7309), and a cancelled train stops
    before its next CAS.
    """
    ports = _TrainCasPorts(worker, req, merge_wt, branch_tip_sha, started_monotonic)
    cursor = CasCursor.start(merge_commit, verified_on=main_sha)
    while True:
        step = await advance_past_lost_cas(ports, cursor, budget=worker.MAX_CAS_RETRIES)
        settled = await _settle_train_round(ports, step, train_verify=train_verify)
        if isinstance(settled, _TrainAdvance):
            return settled
        cursor = settled


async def _until_done_or_abandoned(
    task: asyncio.Task[MergeOutcome | None], abandoned: asyncio.Future[Any] | None,
) -> None:
    """Wait until *task* is done, or until *abandoned* is cancelled.

    A future resolved any other way is no abandonment: the wait goes on for
    *task* alone.
    """
    if abandoned is not None and not abandoned.done():
        await asyncio.wait({task, abandoned}, return_when=asyncio.FIRST_COMPLETED)
    if task.done() or (abandoned is not None and abandoned.cancelled()):
        return
    await asyncio.wait({task})


class _VerifyReaper(Protocol):
    """The teardown :func:`_run_verify_reaped` hands a still-live verify task to."""

    def __call__(
        self, task: asyncio.Task[MergeOutcome | None], /, *, cancel: VerifyCancel | None,
    ) -> Awaitable[None]: ...


async def _run_verify_reaped(
    verify: Coroutine[Any, Any, MergeOutcome | None],
    *,
    reap: _VerifyReaper,
    abandoned: asyncio.Future[Any] | None = None,
    host: str | None = None,
) -> MergeOutcome | None:
    """Run *verify* as its own task, for a merger that awaits it inline.

    Interrupted, the still-live task is handed to *reap*, the caller's
    teardown through ``SpeculativeMergeWorker._teardown_verify_task``, so a
    remote verify is aborted on its host before the local task unwinds; then
    the interruption propagates.  The verify's own outcome or exception is
    returned or raised as is.

    The verify races the request's *abandoned* future (task 7309): cancelled
    while the verify still runs, the verify is reaped with an
    ABANDONED :class:`VerifyCancel` on *host*, which writes one
    ``merge_verify_cancelled`` row, and :class:`TrainMergeAbandoned` is
    raised.  A verify that already finished is never torn down.
    """
    task = asyncio.create_task(verify)
    try:
        await _until_done_or_abandoned(task, abandoned)
    except BaseException:
        await reap(task, cancel=None)
        raise
    if task.done():
        return task.result()
    await reap(task, cancel=VerifyCancel(
        VerifyCancelCause.ABANDONED, started_at=None, host=host,
    ))
    raise TrainMergeAbandoned(TrainAbandonPoint.DURING_VERIFY)


class _TrainVerifyHost:
    """The host a train's verifies run on: the slot it leased, or unleased local."""

    def __init__(
        self,
        worker: _TrainMergeHost,
        allocator: HostAllocator,
        local_factory: Callable[[], LocalRunner],
        lease: HostLease | None,
        req: GroupMergeRequest,
    ) -> None:
        self._worker = worker
        self._allocator = allocator
        self._local_factory = local_factory
        self._lease = lease
        self._task_id = req.task_id
        self._request_id = req.request_id
        self._abandoned = req.result

    @classmethod
    async def acquire(
        cls, worker: _TrainMergeHost, req: GroupMergeRequest, merge_wt: Path,
    ) -> _TrainVerifyHost:
        """Lease a host slot for *req* under the project's
        ``verify_host_policy``, never waiting for one. No free slot leaves the
        train unleased on local.
        """
        allocator = worker.ensure_host_allocator(req.config)
        factory = functools.partial(placeholder_local_runner, merge_wt, req, worker._verifier)
        lease = await allocator.acquire(factory, policy=req.config.verify_host_policy)
        return cls(worker, allocator, factory, lease, req)

    @property
    def name(self) -> str:
        return self._allocator.local_name if self._lease is None else self._lease.name

    @property
    def runner(self) -> VerifyRunner | None:
        """The remote to dispatch the verify to; None verifies on local."""
        if self._lease is None or self._lease.is_local:
            return None
        return self._lease.runner

    async def fall_back_to_local(self, exc: RunnerUnavailable) -> None:
        """Bench the remote this train leased, by *exc*'s kind, and move to local.

        The remote is benched through the worker's INV-A chokepoint, so the
        reprobe sweep can re-admit it. Local is leased when free, else unleased.
        """
        assert self._lease is not None and not self._lease.is_local, self._lease
        await self._allocator.quarantine_and_release(self._lease)
        self._worker.bench_unavailable_runner(self._lease.name, exc)
        self._lease = self._allocator.acquire_local(self._local_factory)

    async def run_verify(
        self, verify: Coroutine[Any, Any, MergeOutcome | None],
    ) -> MergeOutcome | None:
        """Run *verify* on this host as its own task.

        Every train verify, the CAS-retry re-verifies and the local fallback
        included, restarts the drain's deadline clock and is reported on this
        host while it runs. Interrupted, or its train's result future cancelled
        (:class:`TrainMergeAbandoned`), the verify is aborted on its host and
        reaped through the worker's teardown chokepoint while it is still live.
        """
        with self._worker._held_verify_on(self._request_id, self.name):
            return await _run_verify_reaped(
                verify,
                reap=functools.partial(
                    self._worker._teardown_verify_task,
                    self._lease, task_id=self._task_id, shutdown_defensive=True,
                ),
                abandoned=self._abandoned,
                host=self.name,
            )

    async def release(self, *, aborted: bool) -> None:
        """Give the slot back.

        An *aborted* train's slot goes back through the worker's tracked
        cancel-release: a refused cancel parks the slot until the host probes
        clean, and a host that never does is quarantined. Any verify it held
        was already aborted and reaped by :meth:`run_verify`.
        """
        if self._lease is None:
            return
        if aborted:
            await self._worker._cancel_and_release_tracked(self._lease)
        else:
            await self._allocator.release(self._lease)


def _worker_post_merge_verify(
    worker: _TrainMergeHost,
) -> Callable[..., Coroutine[Any, Any, MergeOutcome | None]]:
    """``run_post_merge_verify`` on *worker*'s verify port, retry counters and escalation hooks."""
    return functools.partial(
        run_post_merge_verify,
        timeouts=worker._post_merge_verify_timeouts,
        enospc_retries=worker._post_merge_verify_enospc_retries,
        max_timeouts=worker.MAX_POST_MERGE_VERIFY_TIMEOUTS,
        max_enospc=worker.MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES,
        max_narrowed=worker.MAX_POST_MERGE_VERIFY_NARROWED_RETRIES,
        narrowed_retries=worker._post_merge_verify_narrowed_retries,
        event_store=worker._event_store,
        quarantine_divergent=worker._host_quarantine.quarantine_divergent,
        halt_hook=worker.operator_halt,
        escalation_queue=worker._escalation_queue,
        verifier=worker._verifier,
    )


@contextlib.asynccontextmanager
async def _leased_train_verify(
    worker: _TrainMergeHost, req: GroupMergeRequest, merge_wt: Path,
) -> AsyncIterator[Callable[..., Awaitable[MergeOutcome | None]]]:
    """Lease a verify host for *req* and yield its verify on that host.

    The yielded callable is ``run_post_merge_verify`` on the worker's
    injected VerifyPort. A remote that turns out unreachable is benched and
    the same verify re-runs on local. A verify interrupted mid-run is aborted
    on its host and reaped through the worker's teardown chokepoint before
    the slot is cancelled and released. The lease is held until the block
    exits: released plainly on a normal exit, cancelled and released on any
    exception.
    """
    verify_once = _worker_post_merge_verify(worker)
    host = await _TrainVerifyHost.acquire(worker, req, merge_wt)

    async def train_verify(*args: Any, **kwargs: Any) -> MergeOutcome | None:
        runner = host.runner
        try:
            return await host.run_verify(verify_once(*args, runner=runner, **kwargs))
        except RunnerUnavailable as exc:
            if runner is None:
                raise
            logger.warning(
                'Train %s: verify host %s unavailable (%s: %s); re-running the verify on local',
                req.train_id, host.name, exc.kind, exc,
            )
            await host.fall_back_to_local(exc)
            return await host.run_verify(verify_once(*args, runner=host.runner, **kwargs))

    try:
        yield train_verify
    except BaseException:
        await host.release(aborted=True)
        raise
    await host.release(aborted=False)


async def _rebase_tip_onto_main(git_ops: GitOps, req: GroupMergeRequest) -> str | None:
    """Rebase the train tip onto main; the derail reason when it did not land, else None."""
    prefix = f'{TRAIN_REBASE_CONFLICT_REASON_PREFIX}: tip branch {req.branch.bare_id!r}'
    try:
        if await git_ops.rebase_onto_main(req.worktree):
            return None
    except WedgedWorktreeError as wedged:
        return f'{prefix} could not be rebased onto current main: {wedged}'
    return f'{prefix} conflicts with current main; rebase aborted — resolve in the tip worktree'


def _train_abandoned(req: GroupMergeRequest, point: TrainAbandonPoint) -> TrainAbandoned:
    """The outcome of a train whose result future was cancelled, stopped at *point*."""
    logger.info('Train %s: %s; abandoned at %s', req.train_id, train_cancel_cause(req.result), point)
    return TrainAbandoned(point)


async def _do_train_merge(
    worker: _TrainMergeHost,
    req: GroupMergeRequest,
) -> MergeOutcome | TrainAbandoned:
    """Atomic train-merge pipeline run by SpeculativeMergeWorker (typed by
    :class:`_TrainMergeHost`, the ``worker`` parameter's type above).

    BEHAVIOUR-ADDING (task 1596): trains now inherit the full shared post-merge
    core already used by single-branch merges — specifically:
      • disk-guard pre-verify short-circuit (run_post_merge_verify)
      • verify-timeout loop-breaker (worker._post_merge_verify_timeouts)
      • post-merge content-equivalence gate (_finalize_advanced_merge)
      • unscoped pyright gate (_finalize_advanced_merge)
      • push_main (outcome.push_status propagated from _finalize_advanced_merge)
      • wip-halt + escalation routing for non-'advanced' advance results
        (_map_advance_failure via worker.halt_for_wip)

    DEFENSIBLE DELTAS — behaviours intentionally absent from the train path
    despite being present in ``SpeculativeMergeWorker``'s own single-branch
    advance path:

    1. The CAS loop of ``merge_lane/cas_loop.py``, the core the single-branch
       path shares, driven by :func:`_advance_train` with the gate awaited
       inline (:func:`_gate_rebased_tip`).  The train passes
       ``reverify_on_rebase=True``: a main that moved under the train verify
       rebases the train's merge worktree, and the rebased tip goes through
       ``gates.py::_reverify_rebased_tree``, whose footprint is the tip
       worktree's stacked delta, i.e. every member's files.  Under
       ``_disjoint_skip_blockers`` a moved main costs at most one re-verify
       (always one on a ``merge_verify_breadth='full'`` project or after a
       direct commit), never a derail.

    2. Pyright redundant-but-harmless: the train always rebases its tip onto
       main before merging, so the type surface is fresh.  The post-merge
       unscoped pyright run is therefore redundant in the common case but is
       kept for uniformity and because the cost is low relative to the safety
       guarantee.

    3. No drop-guard (_check_plan_targets_in_tree): the drop guard targets
       conflict-RESOLUTION drops (a human resolved and accidentally removed work).
       Trains abort cleanly on rebase conflict (TRAIN_REBASE_CONFLICT), so there
       is no conflict-resolution step from which targets can be dropped.  The
       post-merge equivalence check covers rebase-rewrite.

    4. No ``skip_verify``: the train always rebases its tip and needs the full
       workspace-green gate.  The single-task ``skip_verify`` path is triggered
       by a pre-rebased branch; trains always start from a fresh rebase.

    5. A lost CAS (``cas_failed``) is retried against a re-read main, bounded
       by ``MAX_CAS_RETRIES`` together with item 1's gate retries.  Only
       exhaustion maps to ``blocked`` + ``train_derailed``, keeping the reason
       ``'Train merge advance failed: cas_failed'`` beside a ``cas_exhausted``
       merge_attempt.

    6. ``wip_halted`` / ``done_wip_recovery`` / ``wip_recovery_no_advance`` /
       ``unmerged_state`` / ``stash_failed`` → halt-owning L1 escalation for
       trains (task 1599): ``_map_advance_failure`` can return any of these five
       statuses.  For a *single* task the ``workflow.py`` handlers
       (``_handle_wip_conflict`` / ``_handle_wip_recovery`` / etc.) file the
       halt-owning L1 and return without waiting (tasks 3537 and 4838).  For a
       train, the
       GroupMergeRequest consumer gates on the orphan-halt probe:

           merge_worker.is_wip_halted AND halt_owner_esc_id is None

       When the probe fires, ``_escalate_train_halt`` builds a per-status L1
       (category='wip_conflict', 'unmerged_state', or 'stash_failed'), calls
       ``_submit_halt_owning_escalation`` (submit → set_halt_owner), and
       returns ``_mark_blocked(skip_escalation=True)`` — the tip stays BLOCKED
       and re-dispatches once the L1 is resolved and the queue is unhalted.

       This closes the asymmetry from the original implementation:
       • Resolving the L1 now auto-unhalts the queue via
         ``harness._on_escalation_resolved → unhalt_wip()`` (because
         ``set_halt_owner`` was called).
       • ``harness._rehydrate_merge_halt`` re-owns the L1 (category in
         ``orchestrator/src/orchestrator/merge_halt_escalation.py::MERGE_HALT_CATEGORIES``)
         across restarts — restart-survival parity with single tasks, with no
         harness change.

       One intentional remaining difference from the single-task path:
       ``done_wip_recovery`` blocks the tip rather than returning DONE — the
       merge landed on main but members were NOT flipped, a split-brain that
       cannot safely map to the single-task DONE return.

    Implements PRD δ₁ spec §9.6:
    (a) Status pre-check — all members must be ``merge-deferred``.
    (b) Tip rebase — ``rebase_onto_main`` rebases the tip onto current main;
        on conflict it aborts the rebase (worktree left clean) and returns False.
    (c) Merge — ``merge_to_main`` performs the --no-ff merge of the TIP branch
        (which, by stacking, already carries all member commits).
    (d) Workspace verify — ``run_scoped_verification`` with ``is_merge_verify=True``
        enforces the workspace-wide post-merge green gate (scenario 5).  It
        runs on a host leased from the worker's allocator under the project's
        ``verify_host_policy``, whatever the member count, or unleased on
        local when no slot is free.  A transport fault on the
        remote re-runs the verify on local and is never a derail.
    (e) CAS advance — :func:`_advance_train`'s bounded loop atomically
        updates the main ref, re-verifying a tip rebased onto a moved main
        (item 1) and retrying a lost CAS (item 5).
    (f) Member callbacks — ``req.mark_member_done`` is called for each member
        ONLY after advance + _finalize_advanced_merge succeed (invariant: members
        flip iff main lands AND post-merge gates pass).  On that same
        condition, and before any flip, every member's stack-base record is
        dropped (:func:`_forget_landed_stack_bases`).

    Abandonment checkpoints (task 7309).  A train whose result future was
    cancelled stops at the next checkpoint and returns :class:`TrainAbandoned` naming it: on
    entry, before any git work; after the merge and screen, before a verify
    host is leased; during the verify, which races the cancel
    (:func:`_run_verify_reaped`); and before every CAS
    (:meth:`_TrainCasPorts.advance`).  Each reads ``req.result`` itself and
    removes the merge worktree it made; main never moves, and no member flips.
    """
    if req.result.cancelled():
        return _train_abandoned(req, TrainAbandonPoint.BEFORE_MERGE)
    # Unpack worker state so the rest of the function reads like the single-task path.
    git_ops = worker._git_ops
    event_store = worker._event_store

    t0 = time.monotonic()
    logger.info(
        'Train %s: starting atomic merge of %d members via tip branch %s',
        req.train_id, len(req.member_task_ids), req.branch.bare_id,
    )

    # Telemetry: emit train_started once per *attempt*.  Because the workflow
    # re-parks an incomplete train (MERGE_DEFERRED) for retry, the same
    # train_id can fire train_started on each scheduler iteration until all
    # members are ready.  Consumers should treat train_started as
    # "merge-attempt started" and correlate by (train_id, timestamp) rather
    # than expecting a single occurrence per train lifecycle.
    #
    # base_sha_t0 is a best-effort telemetry read (main at the START of this
    # attempt); it is NOT the CAS expected_main used for the actual advance
    # (that is read after rebase at the (c) anchor below).  A transient git
    # failure here must not abort the core merge path, hence the try/except.
    try:
        base_sha_t0: str = await git_ops.get_main_sha()
    except Exception:
        base_sha_t0 = ''
    _emit_train_event(
        event_store, EventType.train_started,
        task_id=req.task_id, train_id=req.train_id,
        member_task_ids=req.member_task_ids,
        data={
            'member_count': len(req.member_task_ids),
            'base_sha': base_sha_t0,
            'train_scope': 'workspace' if req.config.merge_verify_workspace else 'union',
        },
    )

    # Loop-breaker: if this train's tip has timed out in post-merge verify
    # MAX_POST_MERGE_VERIFY_TIMEOUTS times in a row, abandon without any git
    # work — the same threshold single-branch merges use (see
    # worker.MAX_POST_MERGE_VERIFY_TIMEOUTS).  A stuck verify can otherwise
    # burn merge-queue capacity for 30+ minutes per attempt.
    prior_timeouts = worker._post_merge_verify_timeouts.get(req.task_id, 0)
    if prior_timeouts >= worker.MAX_POST_MERGE_VERIFY_TIMEOUTS:
        logger.warning(
            'Train %s: abandoning merge — %d consecutive post-merge '
            'verify timeouts (threshold=%d)',
            req.train_id, prior_timeouts,
            worker.MAX_POST_MERGE_VERIFY_TIMEOUTS,
        )
        _emit_train_attempt(
            event_store, req, OutcomeKind.abandoned_verify_timeouts,
            attempt=prior_timeouts, started_monotonic=t0,
        )
        return worker._abandon_outcome(req.task_id, prior_timeouts)

    # (a) Status pre-check: all members must be 'merge-deferred'.
    statuses = await req.status_check(req.member_task_ids)
    incomplete = [
        (mid, statuses.get(mid, '<missing>'))
        for mid in req.member_task_ids
        if statuses.get(mid) != 'merge-deferred'
    ]
    if incomplete:
        # Emit train_member_deferred for each incomplete member (retryable, NOT a derail).
        for mid, status in incomplete:
            deferred_reason = f"status is {status!r}, expected merge-deferred"
            remaining = [m for m in req.member_task_ids if m != mid]
            _emit_train_event(
                event_store, EventType.train_member_deferred,
                task_id=req.task_id, train_id=req.train_id,
                data={
                    'deferred_task_id': mid,
                    'deferred_reason': deferred_reason,
                    'remaining_members': remaining,
                },
            )
        first_id, first_status = incomplete[0]
        reason = (
            f'{TRAIN_INCOMPLETE_REASON_PREFIX}: member {first_id!r} is '
            f'{first_status!r} (expected merge-deferred)'
        )
        logger.info('Train %s: %s', req.train_id, reason)
        _emit_train_attempt(event_store, req, OutcomeKind.train_incomplete, started_monotonic=t0)
        return MergeOutcome('blocked', reason=reason)

    # (b) Rebase tip onto current main so the --no-ff merge is clean.
    reason = await _rebase_tip_onto_main(git_ops, req)
    if reason is not None:
        logger.info('Train %s: %s', req.train_id, reason)
        _emit_train_event(
            event_store, EventType.train_derailed,
            task_id=req.task_id, train_id=req.train_id,
            member_task_ids=req.member_task_ids,
            data={'derail_reason': reason},
        )
        _emit_train_attempt(event_store, req, OutcomeKind.train_rebase_conflict, started_monotonic=t0)
        return MergeOutcome('blocked', reason=reason)

    # (c) Read current main HEAD AFTER rebase (so CAS expected_main is fresh).
    main_sha = await git_ops.get_main_sha()

    # (d) --no-ff merge of the tip branch (carries all member commits by stacking).
    merge_result = await git_ops.merge_to_main(req.worktree, req.branch.full_name)
    if merge_result.conflicts or not merge_result.success:
        if merge_result.merge_worktree:
            await git_ops.cleanup_merge_worktree(merge_result.merge_worktree)
        reason = merge_result.details or 'Merge failed'
        logger.info('Train %s: merge failed: %s', req.train_id, reason)
        _emit_train_event(
            event_store, EventType.train_derailed,
            task_id=req.task_id, train_id=req.train_id,
            member_task_ids=req.member_task_ids,
            data={'derail_reason': reason},
        )
        if merge_result.conflicts:
            evidence = _conflict_evidence(merge_result)
            _emit_train_attempt(
                event_store, req, OutcomeKind.conflict, started_monotonic=t0,
                conflict_evidence=evidence,
            )
            return MergeOutcome('blocked', reason=reason, conflict_evidence=evidence)
        _emit_train_attempt(event_store, req, OutcomeKind.merge_failed, started_monotonic=t0)
        return MergeOutcome('blocked', reason=reason)

    # Enforce invariants explicitly — plain assert is stripped under python -O,
    # and a None merge_commit would silently pass the wrong SHA to member callbacks.
    if merge_result.merge_commit is None:
        if merge_result.merge_worktree:
            await git_ops.cleanup_merge_worktree(merge_result.merge_worktree)
        raise RuntimeError(
            f'Train {req.train_id}: merge_to_main reported success '
            f'but merge_commit is None'
        )
    merge_commit = merge_result.merge_commit.strip()
    merge_wt = merge_result.merge_worktree
    if merge_wt is None:
        raise RuntimeError(
            f'Train {req.train_id}: merge_to_main reported success '
            f'but merge_worktree is None'
        )
    screened = await _screen_train_tip(worker, req, merge_result, started_monotonic=t0)
    if screened is not None:
        return screened
    if req.result.cancelled():
        await git_ops.cleanup_merge_worktree(merge_wt)
        return _train_abandoned(req, TrainAbandonPoint.BEFORE_VERIFY)

    # (e) Workspace-wide post-merge verify via the shared helper, on the
    # worker's injected VerifyPort and a leased host (_leased_train_verify).
    # run_post_merge_verify runs the pre-verify disk guard, the scoped
    # verification (with ENOSPC prune-retry), and the timeout loop-breaker
    # bookkeeping.  Returns None when verify passes; returns a MergeOutcome
    # (and cleans up merge_wt) on a controlled failure.
    # Routing note (λ, task 2589, T1): this ultimately threads role='merge'
    # and force_workspace=req.config.merge_verify_workspace into
    # run_scoped_verification (via LocalRunner._run, verify_runner.py) —
    # no control-flow change here.  When merge_verify_workspace is True,
    # this call now consumes the breadth-aware plan run_scoped_verification
    # builds for role='merge': merge_verify_breadth=='full' fans out to
    # every REGISTERED module's full suite per-module; =='scoped' (the
    # shipped default) stays the pre-λ opaque global workspace command.
    try:
        async with _leased_train_verify(worker, req, merge_wt) as train_verify:
            verify_outcome = await train_verify(git_ops, req, merge_wt, merge_sha=merge_commit)
            if verify_outcome is not None:
                return _derail_on_train_verify_failure(
                    event_store, req, verify_outcome, started_monotonic=t0,
                )

            # (f) CAS-advance main.
            # branch_tip_sha is best-effort (resolve_branch_sha returns str | None;
            # _do_train_merge has no MergedOk.branch_tip like the single-branch path).
            # Performance (amendment, task 2154): this costs one extra git subprocess
            # per train CAS-advance. Nothing upstream in this function already holds
            # a resolved tip SHA to reuse — rebase_onto_main returns bool only, and
            # the raw MergeResult from merge_to_main has no branch_tip field (that
            # field lives only on MergedOk, single-branch's classify_and_merge
            # result; see git_ops.py:368). The resolve is therefore an accepted,
            # intentional best-effort cost rather than a deferred TODO.
            _train_branch_tip = await git_ops.resolve_branch_sha(req.branch.full_name)
            train_advance = await _advance_train(
                worker, req,
                merge_commit=merge_commit,
                merge_wt=merge_wt,
                main_sha=main_sha,
                branch_tip_sha=_train_branch_tip,
                train_verify=train_verify,
                started_monotonic=t0,
            )
    except TrainMergeAbandoned as abandoned:
        # The lease was released as aborted on the way out of the block.
        await git_ops.cleanup_merge_worktree(merge_wt)
        return _train_abandoned(req, abandoned.point)
    if train_advance.reverify_failure is not None:
        return _derail_on_train_verify_failure(
            event_store, req, train_advance.reverify_failure, started_monotonic=t0,
        )
    adv_outcome = train_advance.advance
    adv = adv_outcome.result

    await git_ops.cleanup_merge_worktree(merge_wt)

    if adv != 'advanced':
        logger.info('Train %s: advance_main returned %r', req.train_id, adv)
        _emit_train_attempt(event_store, req, OutcomeKind.advance_failed, started_monotonic=t0)
        if adv == 'cas_failed':
            # _advance_train exhausted MAX_CAS_RETRIES.  Return a simple
            # blocked rather than routing through _map_advance_failure (which
            # does not handle cas_failed).
            _emit_train_event(
                event_store, EventType.train_derailed,
                task_id=req.task_id, train_id=req.train_id,
                member_task_ids=req.member_task_ids,
                data={'derail_reason': f'Train merge advance failed: {adv}'},
            )
            return MergeOutcome('blocked', reason=f'Train merge advance failed: {adv}')
        # All other codes (wip_overlap, pop_conflict, unmerged_state, …) route
        # through the shared failure mapper so the train gets the same
        # wip-halt + escalation routing as the single-task path.
        #
        # NOTE — behaviour-asymmetry (documented in docstring delta #6):
        # _map_advance_failure can return wip_halted (wip_overlap) or
        # done_wip_recovery (pop_conflict).  For single tasks workflow.py
        # handles these with _handle_wip_conflict / _handle_wip_recovery.
        # For trains the GroupMergeRequest consumer falls through to
        # _mark_blocked(escalate_to_human=True) in both cases — intentional
        # safe-by-escalation behaviour; auto-recovery parity is a follow-up
        # (requires changes to workflow.py, outside task 1596 scope).
        outcome = await _map_advance_failure(
            git_ops, adv,
            task_id=req.task_id,
            merge_commit_fallback=merge_commit,
            halt=worker.halt_for_wip,
            unhalt=worker.unhalt_wip,
            cas_retries=worker._cas_retries,
            advanced_sha=adv_outcome.advanced_sha,
        )
        _emit_train_event(
            event_store, EventType.train_derailed,
            task_id=req.task_id, train_id=req.train_id,
            member_task_ids=req.member_task_ids,
            data={'derail_reason': f'Train merge advance failed: {adv}'},
        )
        return outcome

    # advance succeeded — run equivalence + pyright + push via shared finalize.
    # merge_wt has already been cleaned up above (caller contract for finalize).
    # t0 is passed as started_monotonic so finalize's duration_ms is accurate
    # for the whole train attempt, not just the post-advance window.
    #
    # PRD D9: trains are bit-identical, multi-waiter merges — γ2 auto-chaining
    # applies ONLY to single-branch MergeRequest paths.  chain_ctx=None is
    # passed explicitly here so the invariant is visible at the call site and
    # not left implicit.
    outcome = await _finalize_advanced_merge(
        git_ops, req, event_store,
        merge_commit_fallback=merge_commit,
        base_sha=train_advance.landing_base,
        started_monotonic=t0,
        cas_retries=worker._cas_retries,
        timeouts=worker._post_merge_verify_timeouts,
        enospc_retries=worker._post_merge_verify_enospc_retries,
        log_label=' (train)',
        train_id=req.train_id,
        member_task_ids=req.member_task_ids,
        chain_ctx=None,  # PRD D9: trains never auto-chain
        advanced_sha=adv_outcome.advanced_sha,
    )
    if outcome.status != 'done':
        # Equivalence or pyright gate fired — main landed but post-merge gates
        # failed.  Emit derailed and return without flipping members.
        logger.info('Train %s: finalize blocked: %s', req.train_id, outcome.reason)
        _emit_train_event(
            event_store, EventType.train_derailed,
            task_id=req.task_id, train_id=req.train_id,
            member_task_ids=req.member_task_ids,
            data={'derail_reason': outcome.reason},
        )
        return outcome  # no member flips

    await _forget_landed_stack_bases(git_ops, req)

    # outcome.merge_sha: post-rebase advanced SHA resolved by finalize (rebase-robust).
    advanced_sha: str = outcome.merge_sha  # type: ignore[assignment]

    _emit_train_event(
        event_store, EventType.train_merged,
        task_id=req.task_id, train_id=req.train_id,
        member_task_ids=req.member_task_ids,
        data={'merge_commit_sha': advanced_sha, 'base_sha': train_advance.landing_base},
    )

    # (g) Flip all members done — ONLY after advance + finalize succeed.
    # Each callback is wrapped in try/except so a single scheduler blip does
    # NOT abort the remaining flips (split-brain prevention) and does NOT
    # surface as a 'blocked' outcome that contradicts the landed git state.
    failed: list[tuple[str, str]] = []
    for member_id in req.member_task_ids:
        try:
            await req.mark_member_done(member_id, advanced_sha)
        except Exception as exc:
            failed.append((member_id, repr(exc)))
            logger.exception(
                'Train %s: mark_member_done failed for member %s after main '
                'advanced to %s',
                req.train_id, member_id, advanced_sha,
            )

    if failed:
        # Cap detail to first 3 failures; a wide train with many failed callbacks
        # would otherwise produce an unboundedly large reason string.
        _MAX_DETAIL = 3
        detail_items = [f'{mid}: {err}' for mid, err in failed[:_MAX_DETAIL]]
        overflow = len(failed) - _MAX_DETAIL
        if overflow > 0:
            detail_items.append(f'... and {overflow} more')
        reason = (
            f'{TRAIN_PARTIAL_FLIP_REASON_PREFIX}: train landed at '
            f'{advanced_sha[:12]} but {len(failed)}/{len(req.member_task_ids)} '
            f'member(s) failed to flip — manual cleanup required: '
            + '; '.join(detail_items)
        )
        logger.warning('Train %s: %s', req.train_id, reason)
        _emit_train_attempt(event_store, req, OutcomeKind.train_partial_flip, started_monotonic=t0)
        return MergeOutcome('done', merge_sha=advanced_sha, reason=reason)

    # _finalize_advanced_merge already emitted merge_attempt 'done'; return its
    # outcome directly so push_status is propagated to the caller.
    logger.info(
        'Train %s: landed at %s; %d members marked done',
        req.train_id, advanced_sha[:12], len(req.member_task_ids),
    )
    return outcome


class _WorkerDocsLandingPorts:
    """``docs_landing.py::DocsLandingPorts`` over *worker*, for one landing of *req* begun at *started_monotonic*."""

    def __init__(self, worker: SpeculativeMergeWorker, req: MergeRequest, started_monotonic: float) -> None:
        self._worker = worker
        self._req = req
        self._started = started_monotonic
        self._allocator = worker.ensure_host_allocator(req.config)
        self._branch_tip: str | None = None

    async def lease_host(self) -> HostLease:
        """The fastest free host by ``verify_host_policy``; only when none is free, the local host once free."""
        lease = await self._allocator.acquire(self._local_factory(), policy=self._req.config.verify_host_policy)
        return lease if lease is not None else await self._local_when_free()

    async def fall_back_to_local(self, lease: HostLease, exc: RunnerUnavailable) -> HostLease:
        """Quarantine-release and bench remote *lease*, as ``_TrainVerifyHost.fall_back_to_local`` does, then lease local."""
        await self._allocator.quarantine_and_release(lease)
        self._worker.bench_unavailable_runner(lease.name, exc)
        return await self._local_when_free()

    def _local_factory(self) -> Callable[[], LocalRunner]:
        return functools.partial(placeholder_local_runner, self._req.worktree, self._req, self._worker._verifier)

    async def _local_when_free(self) -> HostLease:
        """The local host, waited for while the snapshot reads this request 'awaiting_host'."""
        self._worker._docs_awaiting_host = self._req.request_id
        try:
            return await self._allocator.acquire_local_when_free(self._local_factory())
        finally:
            self._worker._docs_awaiting_host = None

    async def release_host(self, lease: HostLease) -> None:
        await self._allocator.release(lease)

    async def main_sha(self) -> str:
        return await self._worker._git_ops.get_main_sha()

    async def merge_onto(self, req: MergeRequest, main_sha: str) -> DocsMerge | Decided:
        merged = await _screen_merged_item(self._worker, req, await classify_and_merge(
            self._worker, req, main_sha, speculative=False, started_monotonic=self._started,
        ), started_monotonic=self._started)
        if isinstance(merged, Decided):
            return merged
        merge_commit = merged.merge_result.merge_commit
        assert merge_commit is not None and merged.merge_wt is not None
        self._branch_tip = merged.branch_tip
        self._worker._register_owned_merge_worktree(merged.merge_wt)
        return DocsMerge(merged.merge_wt, merge_commit.strip(), merged.merge_result.pre_merge_sha or main_sha)

    async def verify(
        self, req: MergeRequest, merge: DocsMerge, lease: HostLease, gate: DecidedGate,
    ) -> MergeOutcome | None:
        with self._worker._held_verify_on(req.request_id, lease.name):
            red = await _worker_post_merge_verify(self._worker)(
                self._worker._git_ops, req, merge.merge_wt, merge_sha=merge.merge_sha,
                runner=None if lease.is_local else lease.runner, decided_gate=gate,
            )
        if red is not None:
            self._worker._deregister_owned_merge_worktree(merge.merge_wt)
        return red

    async def advance(self, req: MergeRequest, merge: DocsMerge, expected_main: str) -> AdvanceOutcome:
        return await _journal_landed_then_advance(
            self._worker._landed_outbox, self._worker._git_ops,
            task_id=req.task_id,
            branch_tip_sha=self._branch_tip,
            advanced_sha=merge.merge_sha,
            merge_wt=merge.merge_wt,
            request_id=req.request_id,
            branch=req.branch.full_name,
            max_attempts=req.config.max_advance_attempts,
            expected_main=expected_main,
            reverify_on_rebase=True,
        )

    async def settle(self, req: MergeRequest, merge: DocsMerge, advance: AdvanceOutcome) -> MergeOutcome:
        worker = self._worker
        await worker._cleanup_owned_merge_worktree(merge.merge_wt)
        if advance.result != 'advanced':
            return await _map_advance_failure(
                worker._git_ops, advance.result,
                task_id=req.task_id,
                merge_commit_fallback=merge.merge_sha,
                halt=worker.halt_for_wip,
                unhalt=worker.unhalt_wip,
                cas_retries=worker._cas_retries,
                advanced_sha=advance.advanced_sha,
            )
        return await _finalize_advanced_merge(
            worker._git_ops, req, worker._event_store,
            merge_commit_fallback=merge.merge_sha,
            base_sha=merge.base_sha,
            started_monotonic=self._started,
            cas_retries=worker._cas_retries,
            timeouts=worker._post_merge_verify_timeouts,
            enospc_retries=worker._post_merge_verify_enospc_retries,
            log_label=' (docs lane)',
            merged_branch_tip=self._branch_tip,
            advanced_sha=advance.advanced_sha,
        )

    async def discard(self, merge: DocsMerge) -> None:
        await self._worker._cleanup_owned_merge_worktree(merge.merge_wt)

    def abandoned(self, req: MergeRequest) -> bool:
        return self._worker._request_abandoned(req)

    def halted(self) -> bool:
        return self._worker._new_work_halted()

    def retry_spent(self, req: MergeRequest, total: int) -> None:
        """The same per-request LANDING_RETRY count the CAS loop keeps, under one MAX_CAS_RETRIES budget."""
        self._worker._landing_retries_spent[req.request_id] = total


class MergeMetrics:
    """Pure in-memory accumulator for ι=1894 operator metrics.

    Tracks two metrics surfaced on the heartbeat snapshot and dashboard:

    * **retries_per_landing** — (merge re-attempts) / (clean landings).
      Returns ``None`` while ``landings == 0`` to avoid division by zero.
      A "retry" is any CAS round that did not immediately advance main:
      ``cas_failed`` (transient atomic-swap loss) and
      ``rebased_pending_reverify`` (main advanced, fresh re-verify needed)
      both count.  See ``_note_merge_retry`` for the rationale.
    * **drift_at_detection** — how far main advanced (in landed-merge units)
      between when a request was based and when its conflict was caught.
      Stored as a bounded ring of samples; summary exposes count/last/mean/max.

    ``main_position`` is the landings counter — each clean landing advances
    main by at least one merge, so it is a deterministic in-process measure of
    "how far main advanced" without any git calls in the hot path.

    Thread / concurrency safety: SpeculativeMergeWorker runs single-threaded
    under asyncio; all methods are synchronous and side-effect-free in the
    sense that they produce no I/O — safe to call from any asyncio coroutine.

    Args:
        drift_window: Maximum number of drift samples to retain (FIFO ring).
            Oldest samples are dropped when the buffer exceeds this size.
            Default 50 (about one working hour of continuous merge activity).
    """

    def __init__(self, drift_window: int = 50) -> None:
        self._landings: int = 0
        self._retries: int = 0
        self._drift_window = drift_window
        self._drift_samples: collections.deque[int] = collections.deque(
            maxlen=drift_window
        )

    # ── counters ─────────────────────────────────────────────────────────────

    @property
    def landings(self) -> int:
        """Number of clean landings recorded so far."""
        return self._landings

    @property
    def retries(self) -> int:
        """Number of merge retries recorded so far."""
        return self._retries

    @property
    def main_position(self) -> int:
        """Current main position in units of clean landings.

        Equivalent to ``landings`` — each clean landing advances main by at
        least one merge, making this a deterministic proxy for "how far main
        has advanced" without any git calls in the hot path.
        """
        return self._landings

    @property
    def retries_per_landing(self) -> float | None:
        """Retries ÷ landings.  ``None`` when ``landings == 0``."""
        if self._landings == 0:
            return None
        return self._retries / self._landings

    # ── mutators ─────────────────────────────────────────────────────────────

    def record_landing(self) -> None:
        """Increment the clean-landing counter (advances main_position by 1)."""
        self._landings += 1

    def record_retry(self) -> None:
        """Increment the retry counter."""
        self._retries += 1

    def record_drift(self, n: int) -> None:
        """Append one drift sample.  Oldest sample is dropped when buffer full."""
        self._drift_samples.append(n)

    # ── summaries ────────────────────────────────────────────────────────────

    def drift_summary(self) -> dict:
        """Return ``{count, last, mean, max}`` from the retained drift samples.

        All values are ``None`` when no drift has been recorded.
        """
        samples = list(self._drift_samples)
        if not samples:
            return {'count': 0, 'last': None, 'mean': None, 'max': None}
        return {
            'count': len(samples),
            'last': samples[-1],
            'mean': sum(samples) / len(samples),
            'max': max(samples),
        }

    def as_snapshot(self) -> dict:
        """Return the serialisable snapshot dict for embedding in worker.snapshot().

        Shape::

            {
                'retries_per_landing': float | None,
                'drift_at_detection':  {count, last, mean, max},
                'landings_total':      int,
                'retries_total':       int,
            }
        """
        return {
            'retries_per_landing': self.retries_per_landing,
            'drift_at_detection': self.drift_summary(),
            'landings_total': self._landings,
            'retries_total': self._retries,
        }


# ── No-landings circuit-breaker (θ=1893, PRD §5.5) ──────────────────────────

# PROVISIONAL thresholds — PRD §11: calibrate from ι's landings_total metric.
# These are module-level defaults that the constructor can override (tests
# inject small values).  A follow-up task will calibrate from production data.
_NO_LANDINGS_WINDOW_SAMPLES: int = 30  # 30 samples × 60 s = 30 min > worst-case ~25 min
# serialized reify verify, so a healthy slow pipeline registers ≥1 landing in
# the window; only a true 0-landing spiral (with falling disk) trips.
_NO_LANDINGS_DISK_FREE_FLOOR_BYTES: int = 50 * 1024 * 1024 * 1024  # 50 GiB absolute floor


@dataclasses.dataclass(frozen=True)
class BreakerTrip:
    """Immutable decision record returned by NoLandingsCircuitBreaker.observe().

    ``action`` is either ``'halt'`` (trip just fired) or ``'resume'`` (breaker
    just cleared).  The remaining fields carry the window context used to build
    the operator escalation message.

    Fields
    ------
    action          : ``'halt'`` or ``'resume'``
    window_samples  : configured window size (number of samples)
    landings_in_window : **Dual meaning** — on ``action='halt'``: always 0
                        (landings were flat across the window, which is the trip
                        condition); on ``action='resume'``: the delta since trip
                        time (``landings_total − landings_at_trip``), which may
                        span much more than one window when disk-recovery (not a
                        clean landing) triggers resume.  Consumers of resume
                        records should treat this as ``landings_since_trip``.
    free_start      : free-bytes at the START of the evaluated window (on halt)
                      or the free-bytes recorded at trip time (on resume).
    free_end        : free-bytes at the END of the evaluated window (last sample)
    reason          : human-readable one-liner for log/escalation messages
    """

    action: str
    window_samples: int
    landings_in_window: int
    free_start: int
    free_end: int
    reason: str


class NoLandingsCircuitBreaker:
    """Detect and contain the residual merge-churn spiral (PRD §5.5).

    Accumulates a rolling window of (landings_total, free_bytes) samples.
    ``observe()`` returns a ``BreakerTrip`` decision when conditions change,
    or ``None`` when no state transition occurs.

    **Trip conditions (AND)**:
    * rolling ``landing-rate == 0``: ``last.landings == first.landings`` over
      the full ``window_samples``
    * disk strictly falling: every consecutive free_bytes is strictly less than
      its predecessor across the full window
    * disk under pressure: window-end ``free_bytes < disk_free_floor_bytes``
      (trip only fires below the floor; mirrors resume's ``>= floor`` so a
      trip above the floor is impossible and self-resume cannot occur)

    **Resume conditions (OR)**:
    * a clean landing: ``landings_total`` increased above the value at trip time
    * disk recovered: ``free_bytes >= disk_free_floor_bytes`` (absolute floor,
      independent of the trip-level free_bytes)

    **Anti-flap**:
    * sample buffer is CLEARED on every resume — a fresh full window of
      flat+falling samples is required before the next trip can fire

    Args
    ----
    window_samples       : Number of consecutive samples needed to trip.
    disk_free_floor_bytes: Absolute disk-free floor in bytes.  Dispatch
                           auto-resumes once ``free_bytes`` rises back above
                           this floor, regardless of the free-bytes level at
                           which the trip occurred.  Defaults to 50 GiB,
                           aligned with ``warm_lane_min_free_gib`` (50 GiB)
                           admission threshold.

    Notes
    -----
    * Pure / synchronous — no I/O, no asyncio.  Fully unit-testable.
    * Thread safety: SpeculativeMergeWorker runs single-threaded under asyncio;
      all methods here are synchronous and produce no I/O.
    * Tripped state is *sticky*: once ``_tripped`` is True, ``observe()`` only
      returns a ``BreakerTrip`` for the resume transition — not for every call.
    """

    def __init__(
        self,
        window_samples: int = _NO_LANDINGS_WINDOW_SAMPLES,
        disk_free_floor_bytes: int = _NO_LANDINGS_DISK_FREE_FLOOR_BYTES,
    ) -> None:
        self._window_samples = window_samples
        self._disk_free_floor_bytes = disk_free_floor_bytes
        # Rolling buffer of (landings_total, free_bytes) tuples, bounded to
        # window_samples entries (oldest drops automatically via maxlen).
        self._samples: collections.deque[tuple[int, int]] = collections.deque(
            maxlen=window_samples
        )
        self._tripped: bool = False
        # Stashed at trip time for resume comparison
        self._landings_at_trip: int = 0
        self._free_at_trip: int = 0

    # ── public interface ─────────────────────────────────────────────────────

    @property
    def is_tripped(self) -> bool:
        """True when the breaker has fired and dispatch is expected to be halted."""
        return self._tripped

    @property
    def disk_free_floor_bytes(self) -> int:
        """Absolute disk-free floor in bytes.

        The breaker trips only when free-bytes falls strictly below this value
        and auto-resumes once free-bytes rises back to or above it.  Exposed as
        a public property so callers (e.g. Harness escalation messages, capacity
        sanity checks) do not need to reach into the private ``_disk_free_floor_bytes``
        attribute.
        """
        return self._disk_free_floor_bytes

    def reset(self) -> None:
        """Clear tripped state and sample buffer so the breaker re-arms from scratch.

        Used by the harness when it detects that the scheduler was externally
        resumed (i.e. the scheduler is no longer paused but the breaker still
        thinks it is tripped).  After ``reset()``, a fresh full window of
        flat+falling samples is required before the breaker trips again.
        """
        self._tripped = False
        self._landings_at_trip = 0
        self._free_at_trip = 0
        self._samples.clear()

    def observe(self, landings_total: int, free_bytes: int) -> BreakerTrip | None:
        """Feed one sample; return a BreakerTrip decision or None.

        Args
        ----
        landings_total : monotonically non-decreasing landing counter from
                         ``worker.snapshot()['metrics']['landings_total']``.
        free_bytes     : current disk free bytes on the warm-lane volume
                         (``shutil.disk_usage(worktree_base).free``).

        Returns
        -------
        ``BreakerTrip(action='halt', ...)``
            Trip just fired — caller should halt dispatch.
        ``BreakerTrip(action='resume', ...)``
            Breaker just cleared — caller should resume dispatch.
        ``None``
            No state change.
        """
        self._samples.append((landings_total, free_bytes))

        if self._tripped:
            return self._check_resume(landings_total, free_bytes)
        else:
            return self._check_trip()

    # ── private helpers ──────────────────────────────────────────────────────

    def _check_trip(self) -> BreakerTrip | None:
        """Evaluate trip conditions over the last window_samples entries.

        Returns a BreakerTrip(action='halt') when ALL THREE conditions hold:
          1. Landing-rate == 0: landings_total is identical across the window.
          2. Disk strictly falling: every consecutive pair of free_bytes values
             is strictly decreasing (no plateau allowed).
          3. Disk under pressure: the most recent free_bytes is strictly less
             than disk_free_floor_bytes (trip only when disk is already below
             the floor, never while disk is healthy above it).

        The trip/resume floor symmetry is intentional: trip fires when
        ``last_free < disk_free_floor_bytes`` and resume fires when
        ``free_bytes >= disk_free_floor_bytes``, so a trip can only occur
        below the floor and self-resume is structurally impossible (the
        halted host cannot transition from tripped-below to untripped-above
        without passing through the floor).  This eliminates the
        halt+escalate+auto-resume flap that occurs when disk is healthy.

        Returns None otherwise.  Sets internal ``_tripped`` state on first trip.
        """
        if len(self._samples) < self._window_samples:
            return None  # not enough data yet

        # Evaluate over the last window_samples entries
        window = list(self._samples)[-self._window_samples:]
        first_landings, first_free = window[0]
        last_landings, last_free = window[-1]

        # Condition 1: landing-rate == 0 (landings count unchanged)
        landings_flat = (last_landings == first_landings)

        # Condition 2: disk strictly falling (every pair strictly less)
        #
        # Calibration note: the warm-lane admission gate (warm_lane_disk_guard /
        # warm_lane_min_free_gib, default 50 GiB, same as the floor default) throttles
        # new warm-lane worktree acquisitions below the floor.  Because acquisitions are
        # throttled near the floor, the disk fall may plateau around the boundary rather
        # than continuing to fall monotonically, which can break this strict-fall
        # condition.  If production telemetry shows that genuine spirals below 50 GiB
        # fail to produce 30 consecutive strictly-falling samples (because the admission
        # gate keeps disk oscillating at the floor), consider relaxing to
        # non-increasing-with-net-decline: ``window[0][1] > window[-1][1]`` with no
        # individual pair required to be strictly less.  See PRD §11 calibration.
        disk_falling = all(
            window[i + 1][1] < window[i][1]
            for i in range(len(window) - 1)
        )

        # Condition 3: disk under pressure — only trip when window-end free is
        # strictly below the absolute floor (mirrors _check_resume's >= floor).
        # A host with healthy disk above the floor must never trip so it can
        # never immediately self-resume (the flap elimination).
        disk_pressure = last_free < self._disk_free_floor_bytes

        if not (landings_flat and disk_falling and disk_pressure):
            return None

        # All three conditions met — trip
        self._tripped = True
        self._landings_at_trip = last_landings
        self._free_at_trip = last_free

        reason = (
            f'No-landings circuit-breaker tripped: 0 landings over '
            f'{self._window_samples} samples; disk free fell '
            f'{first_free:,} → {last_free:,} bytes'
            f'; free below floor {self._disk_free_floor_bytes:,}'
        )
        return BreakerTrip(
            action='halt',
            window_samples=self._window_samples,
            landings_in_window=0,
            free_start=first_free,
            free_end=last_free,
            reason=reason,
        )

    def _check_resume(self, landings_total: int, free_bytes: int) -> BreakerTrip | None:
        """Check resume conditions (called only while _tripped is True).

        Resume when EITHER (OR semantics, PRD §5.5):
          * clean landing: landings_total > landings-at-trip
          * disk recovered: free_bytes >= disk_free_floor_bytes  (absolute floor)

        The absolute floor is independent of the trip-level free_bytes — it
        resumes once disk is back above the configured floor regardless of where
        the trip occurred.  Anti-flap is provided by the buffer-clear-on-resume:
        a fresh full window of flat+falling samples is required before the next
        trip can fire.

        **Corner case**: if ``disk_free_floor_bytes`` exceeds the volume's total
        capacity, ``free_bytes`` can never reach the floor, so the disk-recovery
        branch is structurally unreachable.  In that case only a clean landing
        can resume.  The Harness logs a one-shot WARNING when it detects this
        condition (floor > total) via ``shutil.disk_usage``.

        On resume, _tripped is cleared so ``observe()`` re-enters the
        trip-detection path.
        """
        clean_landing = landings_total > self._landings_at_trip
        disk_recovered = free_bytes >= self._disk_free_floor_bytes

        if not (clean_landing or disk_recovered):
            return None  # neither condition met — stay tripped

        # Resume — clear the sample buffer so a fresh full window is required
        # before the next trip can fire.  This is the cross-cycle anti-flap
        # guarantee: without the clear, stale pre-resume samples would still be
        # in the deque, reducing the effective window for the next trip
        # evaluation.  (PRD §5.5 "hysteresis to prevent flap".)
        self._tripped = False
        self._samples.clear()
        reason = (
            'No-landings circuit-breaker cleared: '
            + (
                f'landing detected (landings_total={landings_total} > {self._landings_at_trip})'
                if clean_landing
                else (
                    f'disk recovered ({free_bytes:,} >= '
                    f'absolute floor {self._disk_free_floor_bytes:,})'
                )
            )
        )
        return BreakerTrip(
            action='resume',
            window_samples=self._window_samples,
            landings_in_window=landings_total - self._landings_at_trip,
            free_start=self._free_at_trip,
            free_end=free_bytes,
            reason=reason,
        )


class IllegalLifecycleTransition(RuntimeError):
    """Raised by :meth:`ItemLifecycle.transition` when a requested move is
    not a legal edge in the module-level ``_LEGAL_TRANSITIONS`` table, the
    caller's belief about the item's current state disagrees with the
    registry, or *request_id* is unregistered (merge-queue-reliability PRD
    scope-4 iota / task 2164, L-1).

    A dedicated exception type — raised explicitly, never via a bare
    ``assert`` (stripped under ``python -O``, the same hazard
    :meth:`PermitLedger.release` documents) — so the L-1 single-source guard
    survives optimized runs and callers/tests can catch precisely this
    failure mode.
    """


class ItemLifecycle:
    """Single source of truth for every in-flight item's lifecycle state,
    keyed by :attr:`MergeRequest.request_id` (merge-queue-reliability PRD
    scope-4 iota / task 2164, L-1).

    Replaces today's four redundant state encodings — container membership
    across the five queues, the free-form ``InflightEntry.phase: str`` field
    (now deleted by task lambda / task 2173 — phase is derived via
    :meth:`SpeculativeMergeWorker._entry_phase`), the :class:`InflightStatus`
    sentinel enum, and the four worker transient side-fields
    (``_inflight_req``/``_remerging_item``/``_finalizing_head``/
    ``_dispatching_item``, now likewise deleted by task kappa-b / task 2435)
    — with one :class:`ItemLifecycleState` per request_id, guarded on
    mutation by :meth:`transition` against the module-level
    ``_LEGAL_TRANSITIONS`` table.

    Task iota (this task) delivers only this substrate — ``register``/
    ``current``/``transition``. The sibling task kappa wires ``transition()``
    at every put/pop call site across the five queues and repoints
    ``snapshot()`` / the permit audit / liveness checks onto this registry.

    Concurrency model: storage is a plain ``dict`` with no locking. That is
    safe only because ``register``/``current``/``transition`` contain no
    ``await`` points, so each call runs atomically to completion under the
    single merge-queue asyncio event loop before another coroutine can
    interleave. This class is NOT thread-safe — the ``from_state``
    cross-check in :meth:`transition` defends against mis-wiring/logic
    races between coroutines sharing that one loop, not against concurrent
    access from a thread pool or a second event loop.
    """

    def __init__(self) -> None:
        self._states: dict[str, ItemLifecycleState] = {}

    def register(
        self,
        request_id: str,
        initial: ItemLifecycleState = ItemLifecycleState.QUEUED,
    ) -> None:
        """Seed *request_id* at *initial* (default QUEUED — every item enters
        the pipeline via the external queue).

        Raises ``ValueError`` if *request_id* is already registered — a
        duplicate ``register()`` call is a programming error. The
        request_id namespace is per-attempt: conflict auto-chain
        regeneration mints a NEW request_id for a fresh attempt
        (``_maybe_auto_chain_generation``) rather than re-registering an
        existing one, so a genuine duplicate here means two callers raced
        to register the same attempt.

        Deliberately ``ValueError``, not :class:`IllegalLifecycleTransition`:
        the latter models an illegal EDGE in ``_LEGAL_TRANSITIONS`` (or a
        from_state/registry disagreement) for an item already tracked by the
        registry, so kappa can catch it precisely at each wired transition
        call site. A duplicate ``register()`` is not an edge violation at
        all — there is no *from_state* and no row in the table to violate —
        it is a registry-identity precondition failure, the same category
        ``dict``/``set`` APIs signal with ``ValueError``/``KeyError`` rather
        than a domain-specific exception. Keeping the two distinct lets a
        caller that wants only L-1 edge violations ``except
        IllegalLifecycleTransition`` without also swallowing an unrelated
        double-registration bug.
        """
        if request_id in self._states:
            raise ValueError(
                f'ItemLifecycle.register: request_id {request_id!r} is already '
                f'registered (current state: {self._states[request_id]!r})'
            )
        self._states[request_id] = initial

    def current(self, request_id: str) -> ItemLifecycleState | None:
        """The current state for *request_id*, or ``None`` if unregistered."""
        return self._states.get(request_id)

    def non_terminal_items(self) -> dict[str, ItemLifecycleState]:
        """Return a fresh ``{request_id: state}`` mapping of every registered
        item NOT currently at TERMINAL (merge-queue-reliability PRD scope-4
        kappa-b / task 2435, ARC 1).

        This is the registry's bulk-iteration counterpart to :meth:`current`
        (single-key read) — the accessor kappa-b's ``snapshot()``/liveness
        repoint and boundary test B8 need to derive the full non-terminal
        request_id census (``set(non_terminal_items())``) without a second,
        bespoke reconstruction of registry membership.

        Always a NEW ``dict`` — never a view onto ``self._states`` — so a
        caller mutating the result can never corrupt the registry.
        """
        return {
            rid: state
            for rid, state in self._states.items()
            if state != ItemLifecycleState.TERMINAL
        }

    def transition(
        self,
        request_id: str,
        from_state: ItemLifecycleState,
        to_state: ItemLifecycleState,
    ) -> None:
        """Move *request_id* from *from_state* to *to_state*.

        Raises :class:`IllegalLifecycleTransition` — an explicit ``raise``,
        never a bare ``assert`` (stripped under ``python -O``, the same
        hazard :meth:`PermitLedger.release` documents) — and leaves the
        registry's stored state UNCHANGED when:

          * *request_id* is not registered;
          * the registry's actual current state disagrees with the caller's
            *from_state* (defense-in-depth cross-check — a mis-wiring or a
            race must never silently advance from the wrong base); or
          * ``(from_state, to_state)`` is not a legal edge in the
            module-level ``_LEGAL_TRANSITIONS`` table (defined below this
            class) — covers both skip-stage moves and moves out of the
            absorbing TERMINAL state.

        Updates the registry to *to_state* only once all three checks pass.
        """
        if request_id not in self._states:
            raise IllegalLifecycleTransition(
                f'ItemLifecycle.transition: request_id {request_id!r} is not '
                f'registered (cannot transition {from_state!r} -> {to_state!r})'
            )
        current = self._states[request_id]
        if current != from_state:
            raise IllegalLifecycleTransition(
                f'ItemLifecycle.transition: request_id {request_id!r} caller '
                f'believes from_state={from_state!r} but registry has '
                f'current={current!r} (single-source disagreement)'
            )
        if to_state not in _LEGAL_TRANSITIONS[from_state]:
            raise IllegalLifecycleTransition(
                f'ItemLifecycle.transition: illegal edge {from_state!r} -> {to_state!r} '
                f'for request_id {request_id!r}'
            )
        self._states[request_id] = to_state


_LEGAL_TRANSITIONS: dict[ItemLifecycleState, frozenset[ItemLifecycleState]] = {
    ItemLifecycleState.QUEUED: frozenset({
        ItemLifecycleState.LANE_BUFFERED,
        ItemLifecycleState.MERGING,
        ItemLifecycleState.TERMINAL,
    }),
    ItemLifecycleState.LANE_BUFFERED: frozenset({
        ItemLifecycleState.MERGING,
        ItemLifecycleState.TERMINAL,
    }),
    ItemLifecycleState.MERGING: frozenset({
        ItemLifecycleState.AWAITING_VERIFY,
        ItemLifecycleState.REDISPATCH_PARKED,
        ItemLifecycleState.DISPATCHING,
        ItemLifecycleState.QUEUED,
        ItemLifecycleState.TERMINAL,
    }),
    ItemLifecycleState.AWAITING_VERIFY: frozenset({
        ItemLifecycleState.DISPATCHING,
        ItemLifecycleState.REDISPATCH_PARKED,
        ItemLifecycleState.TERMINAL,
    }),
    ItemLifecycleState.REDISPATCH_PARKED: frozenset({
        ItemLifecycleState.DISPATCHING,
        ItemLifecycleState.TERMINAL,
    }),
    ItemLifecycleState.DISPATCHING: frozenset({
        ItemLifecycleState.VERIFYING,
        ItemLifecycleState.REDISPATCH_PARKED,
        ItemLifecycleState.QUEUED,
        ItemLifecycleState.MERGING,
        ItemLifecycleState.TERMINAL,
    }),
    ItemLifecycleState.VERIFYING: frozenset({
        ItemLifecycleState.GATE_REVERIFY,
        ItemLifecycleState.FINALIZING,
        ItemLifecycleState.MERGING,
        ItemLifecycleState.QUEUED,
        ItemLifecycleState.REDISPATCH_PARKED,
        ItemLifecycleState.TERMINAL,
    }),
    ItemLifecycleState.GATE_REVERIFY: frozenset({
        ItemLifecycleState.FINALIZING,
        ItemLifecycleState.VERIFYING,
        ItemLifecycleState.MERGING,
        ItemLifecycleState.QUEUED,
        ItemLifecycleState.REDISPATCH_PARKED,
        ItemLifecycleState.TERMINAL,
    }),
    ItemLifecycleState.FINALIZING: frozenset({
        ItemLifecycleState.TERMINAL,
        ItemLifecycleState.MERGING,
        ItemLifecycleState.GATE_REVERIFY,
    }),
    ItemLifecycleState.TERMINAL: frozenset(),
}
"""Legal-edge table for :meth:`ItemLifecycle.transition` (merge-queue-
reliability PRD scope-4 iota / task 2164, L-1). Defined after
:class:`ItemLifecycle` and looked up at call time (mirrors
:data:`_NON_TERMINAL_OUTCOMES` above, defined after :class:`OutcomeKind` for
the same reason), so the class body never references it eagerly.

Encodes the pipeline flow traced from snapshot construction and the
(now-deleted) phase-mutation call sites that used to set
``entry.phase = 'finalizing'``/``'gate_reverify'``, with an initial
``InflightEntry.phase = 'verifying'`` at dispatch (task lambda / task 2173
deleted the field itself; the states below are unchanged): queued ->
(lane_buffered ->) merging -> awaiting_verify -> (redispatch_parked <->)
dispatching -> verifying -> gate_reverify -> finalizing -> terminal, plus
same-request_id in-place retry loops evidenced by the redispatch park: the
redispatch bounce (DISPATCHING<->REDISPATCH_PARKED), a head re-merged at its
finalize (FINALIZING -> MERGING -> REDISPATCH_PARKED), and the head-failure
cascade. The cascade parks a follower stacked on the failed head directly
(VERIFYING/GATE_REVERIFY -> REDISPATCH_PARKED, task 11002) and re-merges any
other (VERIFYING/GATE_REVERIFY -> MERGING -> REDISPATCH_PARKED). A cascade
follower is never FINALIZING: only the head finalizes, and it is popped off
the frontier before it does.

MQ-reliability kappa (task 2169) adds two further backward edges,
DISPATCHING -> QUEUED and VERIFYING -> QUEUED, for the re-arm sites that put
an in-flight request BACK on the external input queue with its request_id and
result Future intact. Since task 3204 those sites all run through the single
:meth:`SpeculativeMergeWorker._requeue_request` chokepoint, whose docstring
enumerates them. Unlike the forward edges above, the re-arm is wired via the
dynamic-current-state helper :meth:`SpeculativeMergeWorker._note_requeue`
rather than a hardcoded *from_state*, so a registered item legally lands back
at QUEUED regardless of which of the two states it was requeued from. Task
5371 adds MERGING -> QUEUED for the third: a train the merger dequeued but
whose verify an admission halt forbids it to start
(``SpeculativeMergeWorker._stand_down_train``).

kappa also adds the DISPATCHING <-> MERGING pair for the dispatch-time
staleness/chain-invalidation remerge inside ``VerifyDispatcher.dispatch`` (Mechanism 2):
an item already transitioned to DISPATCHING at the verifier's dispatch call
site discovers its base is stale, is recorded at MERGING for the duration of
the ``_remerge()`` call (formerly tracked by the now-deleted
``_remerging_item`` field — task 2435 kappa-b), then
moves back to DISPATCHING once ``_remerge()`` returns — either to fall
through to a passthrough outcome (-> TERMINAL, wired by a later step) or to
proceed to a normal host-acquire + verify dispatch (-> VERIFYING via
``_inflight_append``). This is a DIFFERENT remerge window than the
head-failure cascade documented above — that one never revisits DISPATCHING,
it re-enters via the redispatch park (-> REDISPATCH_PARKED) for a fresh
dispatch attempt instead.

kappa also adds FINALIZING -> GATE_REVERIFY. ``_finalize_inflight`` sets the
registry to FINALIZING unconditionally at entry (previously mirroring its
own ``entry.phase = 'finalizing'`` set BEFORE the CAS loop's first
``advance_main`` attempt — that write was deleted by task lambda / task 2173;
the registry set at entry is now the sole source of truth), so a same-call
``rebased_pending_reverify`` result
moves the registry FINALIZING -> GATE_REVERIFY, not VERIFYING ->
GATE_REVERIFY (the latter edge, above, models a *fresh* dispatch that lands
directly on a gate re-verify with no intervening finalize attempt — not
exercised by current wiring, but kept for symmetry / future call sites).
Both edges coexist without conflict since ``ItemLifecycle.transition``
validates the caller's *from_state* against the registry's actual current
state independently of which edge licenses the move.

Task 8525 adds GATE_REVERIFY -> REDISPATCH_PARKED and VERIFYING ->
REDISPATCH_PARKED: a head whose gate re-verify becomes a dispatch is parked
as its rebased commit, and each successor torn down behind it is parked
unmerged, to re-anchor on that commit at its own dispatch.  It also adds
GATE_REVERIFY -> QUEUED: a head whose rebased commit gets no worktree is
re-queued to merge afresh.

TERMINAL is absorbing (empty out-set): conflict auto-chain regeneration
mints a NEW request_id for the regenerated attempt
(``_maybe_auto_chain_generation``), so a request's lifecycle is always
forward-to-TERMINAL under its OWN id — a "restart" is a different registry
key entirely, never a backward edge on this one.
"""


def _request_id_of(obj: MergeRequest | SpeculativeItem | InflightEntry) -> str:
    """Return the stable request_id for *obj* (merge-queue-reliability PRD
    scope-4 kappa / task 2169).

    ``SpeculativeMergeWorker._live_items`` holds three different shapes
    across a request's pipeline lifetime — a :class:`MergeRequest`
    pre-merge, a :class:`SpeculativeItem` (``RealMergeItem | DecidedItem``)
    in-flight to the verifier, an :class:`InflightEntry` once dispatched —
    all keyed by the SAME request_id, so ``_register_item``/``_note_transition``
    callers can pass whichever shape they are currently holding without a
    per-call-site type check.
    """
    if isinstance(obj, InflightEntry):
        return obj.item.request.request_id
    if isinstance(obj, MergeRequest):
        return obj.request_id
    return obj.request.request_id


def _request_of(obj: MergeRequest | SpeculativeItem | InflightEntry) -> MergeRequest:
    """Return the underlying :class:`MergeRequest` for *obj* (task 3082).

    The object-level counterpart of :func:`_request_id_of` — same three-shape
    dispatch, same reason for the three shapes existing (see that function's
    docstring). Kept literally beside it so a future FOURTH ``_live_items``
    shape has exactly one place to be taught.

    Callers: :meth:`SpeculativeMergeWorker._live_request`, the intake's
    lifecycle port, which needs the live object's ``result`` future — not just
    its id — to tell a re-drain of the LIVE ORIGINAL apart from a duplicate
    twin; and :meth:`SpeculativeMergeWorker._verifies_in_flight`, which needs
    its config.
    """
    if isinstance(obj, InflightEntry):
        return obj.item.request
    if isinstance(obj, MergeRequest):
        return obj
    return obj.request


_LIFECYCLE_TRANSITION_REJECTED_SENTINEL_PREFIX = '__merge_lifecycle_transition_rejected__'


def _lifecycle_transition_rejected_sentinel(request_id: str) -> str:
    """Return the per-request dedup sentinel task_id for rejected-transition alarms."""
    return f'{_LIFECYCLE_TRANSITION_REJECTED_SENTINEL_PREFIX}{request_id}'


def _alarm_illegal_lifecycle_transition(
    escalation_queue: Any,
    request_id: str,
    from_state: ItemLifecycleState,
    to_state: ItemLifecycleState,
    exc: IllegalLifecycleTransition,
    *,
    event_store: Any = None,
) -> None:
    """Submit a dedup'd L1 escalation for a rejected :class:`ItemLifecycle`
    transition (merge-queue-reliability PRD scope-4 kappa / task 2169).

    Modeled verbatim on
    :func:`orchestrator.merge_lane.request_ledger._alarm_merge_request_stuck`.
    Fires at most ONCE per open episode per request_id (dedup'd via
    ``has_open_l1``). Called by :meth:`SpeculativeMergeWorker._note_transition`
    when a wired put/pop call site's belief about an item's lifecycle state
    disagrees with the registry — a wiring-bug signal, not itself a merge
    failure. OBSERVATION + ESCALATION only: never mutates queue/inflight
    state or halts the pipeline (PRD design decision 4: invariants escalate
    loudly, degrade never).

    * ``level=1`` (L1 blocking).
    * ``category='merge_lifecycle_transition_rejected'``
    * ``task_id=_lifecycle_transition_rejected_sentinel(request_id)``

    None-safe: returns immediately when *escalation_queue* is None.
    Dedup: returns immediately when an open L1 already exists for the sentinel.
    """
    if escalation_queue is None:
        return

    sentinel = _lifecycle_transition_rejected_sentinel(request_id)

    # Dedup: don't re-alarm while an open L1 already exists for this request.
    if escalation_queue.has_open_l1(sentinel):
        return

    summary = (
        f'ItemLifecycle rejected a transition for request_id {request_id!r}: '
        f'{from_state!r} -> {to_state!r}'
    )
    detail = (
        f'request_id: {request_id}\n'
        f'attempted transition: {from_state!r} -> {to_state!r}\n'
        f'ItemLifecycle.transition() error: {exc}\n'
        '\n'
        'A wired put/pop call site disagreed with the ItemLifecycle registry '
        '(unregistered request_id, an edge outside _LEGAL_TRANSITIONS, or a '
        'stale from_state belief). The registry state was left UNCHANGED and '
        'no pipeline state was mutated (PRD design decision 4: invariants '
        'escalate loudly, degrade never) — this is a wiring-bug signal, not '
        'itself a merge failure.'
    )

    esc = Escalation(
        id=escalation_queue.make_id(sentinel),
        task_id=sentinel,
        agent_role='orchestrator-merge-lifecycle-monitor',
        severity='blocking',
        level=1,
        category='merge_lifecycle_transition_rejected',
        summary=summary,
        detail=detail,
        suggested_action=(
            f'Inspect the ItemLifecycle wiring for request_id {request_id!r} '
            f'around the {from_state!r} -> {to_state!r} call site; the '
            'registry and the actual pipeline state have diverged.'
        ),
    )
    escalation_queue.submit(esc)

    if event_store is not None:
        event_store.emit(
            EventType.escalation_created,
            data={
                'request_id': request_id,
                'from_state': str(from_state),
                'to_state': str(to_state),
            },
        )


# Registry states in which the lane holds an item with no in-flight entry
# for it: the restart drain counts these as in flight (task 5371).
_HELD_STATES = frozenset({ItemLifecycleState.MERGING, ItemLifecycleState.DISPATCHING})
# Registry states whose every entry starts fresh work a restart would kill —
# a gate re-verify is a whole new verify — so the restart drain measures a
# deadline from the LATEST entry into one, never the first dispatch.
_RESTAMPED_STATES = _HELD_STATES | {ItemLifecycleState.GATE_REVERIFY, ItemLifecycleState.FINALIZING}
# Registry states of a request back on the queue, waiting for the merger: not
# in flight, so nothing should wait for it to settle (task 5371).
_REQUEUED_STATES = frozenset({ItemLifecycleState.QUEUED, ItemLifecycleState.LANE_BUFFERED})
# Phases (``_entry_phase`` values) of an entry whose verify or finalize is in
# progress: what a finalize head needs to count as frozen or verifying.
_VERIFY_PHASES = frozenset({
    ItemLifecycleState.VERIFYING.value,
    ItemLifecycleState.GATE_REVERIFY.value,
    ItemLifecycleState.FINALIZING.value,
})
# Statuses with which an entry's own verify settled its request: re-queued
# (operator halt, or released unblamed past a known-red check) or dropped
# (tasks 4582, 4151).
_VERIFY_SETTLED_STATUSES = frozenset({
    InflightStatus.REQUEUED, InflightStatus.MAIN_RED_RELEASE, InflightStatus.DROPPED,
})


def _settled_by_own_verify(entry: InflightEntry, finished: InflightStatus | None) -> bool:
    """The entry's own verify already requeued, released or dropped its request
    (tasks 4582, 4151), so a teardown must dispose of the entry and not re-park it."""
    return entry.vacated or finished in _VERIFY_SETTLED_STATUSES


# Outcome of a coalesce train dissolved, unstarted, by an admission halt.
_COALESCE_DISSOLVED_REASON = (
    'Coalesce train dissolved before its verify started (restart-drain '
    'admission halt); its members were re-driven to solo merges'
)

_REGISTRY_STATE_TO_WIRE: dict[ItemLifecycleState, str] = {
    ItemLifecycleState.QUEUED: 'queued',
    ItemLifecycleState.LANE_BUFFERED: 'queued',
    ItemLifecycleState.MERGING: 'merging',
    ItemLifecycleState.AWAITING_VERIFY: 'awaiting_verify',
    ItemLifecycleState.REDISPATCH_PARKED: 'awaiting_host',
    ItemLifecycleState.DISPATCHING: 'dispatching',
    ItemLifecycleState.VERIFYING: ItemLifecycleState.VERIFYING.value,
    ItemLifecycleState.GATE_REVERIFY: ItemLifecycleState.GATE_REVERIFY.value,
    ItemLifecycleState.FINALIZING: ItemLifecycleState.FINALIZING.value,
}
"""Registry-state -> snapshot()-wire-string map for MergeRequest/SpeculativeItem
entries surfaced directly from ``_live_items`` (merge-queue-reliability PRD
scope-4 kappa-b / task 2435). ``InflightEntry`` entries do NOT use this table —
they keep going through :meth:`SpeculativeMergeWorker._entry_phase`, already
registry-driven since task lambda (2173).

Two members diverge from their own ``.value`` (the historical wire strings
predate the registry): ``LANE_BUFFERED`` ('lane_buffered' -> 'queued', the
same wire string as plain ``QUEUED`` — snapshot() has never distinguished
lane-buffered-but-undispatched from freshly-queued) and
``REDISPATCH_PARKED`` ('redispatch_parked' -> 'awaiting_host', matching the
1c redispatch-window container section's existing wire string). ``MERGING``
maps to 'merging' for BOTH the initial dequeue-time merge (formerly
``_inflight_req``) and the dispatch-time chain-invalidation remerge (formerly
``_remerging_item``, wired 'remerging') — DD6 collapses the two historical
wire strings into one now that both are the same registry state.
``DISPATCHING`` is net-new (task-2068 census gap closed). ``TERMINAL`` is
deliberately absent — callers only look up non-terminal states (retired
items are dropped from ``_live_items`` by
:meth:`SpeculativeMergeWorker._retire_item`), so a lookup miss here would
signal a real wiring bug rather than something to paper over with a
fallback.
"""


# ── Variable-depth speculative verify placement (task 2359, sibling of task
# 2340's depth telemetry) ─────────────────────────────────────────────────
#
# select_probe_depth() is the PURE decision core: given the operator knobs
# (probe_fraction/probe_depths/suppress_flake_rate) and the worker's current
# round/availability/flake-rate inputs, decide whether THIS second-slot
# dispatch round should probe a deeper already-built speculative stack, and
# if so, at which depth. No I/O, no clock, no RNG -- fully deterministic in
# its inputs, mirroring the codebase's existing pure-helper testing style
# (e.g. _verify_frontier_depth() delegating to _frozen_inflight_entries()).
# The stateful counterpart, SpeculativeMergeWorker._probe_verify_placement,
# owns the live round counter / rolling fail-rate window / built-depth
# introspection and resolves the probed depth's already-built base commit.


def select_probe_depth(
    probe_fraction: float,
    probe_depths: list[int],
    round_index: int,
    available_built_depth: int,
    recent_fail_rate: float | None,
    suppress_flake_rate: float,
) -> int | None:
    """Decide whether round *round_index* should probe a deeper stack.

    Returns the probed cumulative depth ``d`` (a member of *probe_depths*),
    or ``None`` when this round should use the normal adjacent depth-1
    placement instead. Order of checks:

      1. ``probe_fraction <= 0.0`` -> ``None`` unconditionally. This is the
         task's byte-identical guarantee: at the default fraction (0.0),
         every call returns ``None`` regardless of the other arguments, so
         callers always fall through to the pre-task-2359
         ``_verify_frontier_depth()`` path.
      2. Flake-rate suppression: if *recent_fail_rate* is not ``None`` and
         ``recent_fail_rate >= suppress_flake_rate`` -> ``None``
         unconditionally. Checked immediately after the fraction<=0
         short-circuit -- i.e. *before* the frequency gate/depth cycling
         below -- so a suppressed round returns without advancing the
         depth cycle (a suppressed round is not "spent"; the next
         non-suppressed firing still resumes the cycle at the same
         ``probe_index`` it would have reached anyway, since
         ``probe_index`` is derived from ``round_index``, not from a
         separate advancing counter). A ``None`` fail rate (no rolling-
         window data yet) never suppresses.
      3. Deterministic frequency gate: ``period = max(1, math.ceil(1 /
         probe_fraction))``; a round only fires when ``round_index % period
         == 0``. ``ceil`` (not ``round``) is required for the firing rate to
         actually stay <= probe_fraction: ``1/period <= probe_fraction`` iff
         ``period >= 1/probe_fraction``, which ``ceil`` guarantees for every
         fraction in (0, 1]. ``round`` would violate the bound across a wide
         mid-to-high range -- e.g. fraction=0.4 rounds ``1/0.4``=2.5 DOWN to
         period 2 (50% firing, not 40%), and fraction=0.7 rounds ``1/0.7``
         ~= 1.43 down to period 1 (100% firing, not 70%). No RNG/seed
         plumbing -- reproducible in unit tests by construction.
      4. Depth cycling: on a firing round, ``probe_index = round_index //
         period`` selects ``probe_depths[probe_index % len(probe_depths)]``,
         so consecutive firings advance through *probe_depths* in order
         (wrapping).
      5. Availability fallback: if the sampled depth ``d`` exceeds
         *available_built_depth* (the deepest already-built speculative
         stack), return ``None`` instead of ``d``. A probe only ever
         targets an ALREADY-built cumulative commit -- it must never
         trigger building or rebasing a deeper stack to satisfy itself
         (task 1890's frozen-prefix invariant).

    Pure/synchronous -- no I/O, no clock, no RNG.
    """
    if probe_fraction <= 0.0:
        return None
    if recent_fail_rate is not None and recent_fail_rate >= suppress_flake_rate:
        return None
    period = max(1, math.ceil(1 / probe_fraction))
    if round_index % period != 0:
        return None
    probe_index = round_index // period
    d = probe_depths[probe_index % len(probe_depths)]
    if d > available_built_depth:
        return None
    return d


# ── deep merge-ahead (PRD γ, task 3185): the SECOND second-slot policy ───────
#
# Whether a dispatch may chain at all.  Which requests ride with it is the
# batch rule's (merge_lane/batch_rule.py, plans/merge-pool-batches-prd.md 6.5),
# asked by SpeculativeMergeWorker._deep_chain_placement.


def may_chain(*, speculative: bool, frontier_depth: int | None) -> bool:
    """Whether a dispatch may build a deep chain (``plans/merge-lane-policy-prd.md`` D5).

    Its item is speculative, or no other entry is in the verify frontier; a
    *frontier_depth* of ``None`` is unknown and never licenses a non-speculative chain.
    """
    return speculative or frontier_depth == 0


def _rule_links(plan: RulePlan, snapshot: tuple[MergeRequest, ...]) -> tuple[MergeRequest, ...]:
    """The requests of *snapshot* that *plan* batches behind its front, in pool order."""
    by_id = {request.request_id: request for request in snapshot}
    return tuple(by_id[member.request_id] for member in plan.members[1:])


@dataclasses.dataclass(frozen=True)
class _ClaimedVerify:
    """A running verify an adoption claimed: its entry, its task, and the
    lease that left the entry for the adoption to release (task 10995)."""

    entry: InflightEntry
    task: asyncio.Task
    lease: HostLease | None


@dataclasses.dataclass(frozen=True)
class ProbePlacement:
    """Result of a firing variable-depth speculative verify probe (task 2359).

    Returned by :meth:`SpeculativeMergeWorker._probe_verify_placement` when
    ``select_probe_depth()`` selects a deeper stack to probe this round.

    KNOWN PHASE-1 LIMITATION (reviewer_comprehensive amendment, task 2359):
    ``depth``/``base`` are ATTRIBUTION facts only -- the verify that consumes
    this placement still runs against the dispatched item's OWN (typically
    shallower) ``merge_wt``, never against *base*'s worktree content. So the
    resulting ``merge_verify`` record's ``depth=d`` says "a depth-d stack
    was already built and healthy at this dispatch's decision time", NOT
    "this specific verify exercised d cumulative layers of diff" -- the two
    coincide only when the dispatched item happens to itself be the depth-d
    tip. Chain readers key on ``chain_items``, so a probe-era ``depth``
    label is counted as a legacy row, never bucketed
    (shared/src/shared/chain_telemetry.py::_is_legacy_deep_label).

    Attributes:
        depth: The probed cumulative stack depth (a member of
            ``probe_depths``) -- flows into the merge_verify event's
            ``depth`` field via task 2340's existing plumbing, OVERRIDING
            the normal ``_verify_frontier_depth()`` label for this dispatch.
        base: The merge_commit of the already-built item at that cumulative
            depth (the depth-d built cumulative tip) -- the base this
            probed verify is attributed to. A DIFFERENT commit than the
            dispatched item's own merge_commit whenever the probe fires at
            d > 1 (see the limitation note above).
    """

    depth: int
    base: str


class _LookAhead(enum.Enum):
    """How the merger's look-ahead after a speculative merge ended."""

    PICKED = 'picked'
    PENDING = 'pending'
    SHUTDOWN = 'shutdown'


class SpeculativeMergeWorker:
    """Two-coroutine speculative merge-verify pipeline.

    The Merger coroutine creates merge commits; the Verifier coroutine runs
    verification and CAS-advances main.  While the Verifier processes merge N,
    the Merger speculatively merges N+1 against N's merge SHA.  If N succeeds,
    N+1 is already a descendant and its CAS works immediately.  If N fails,
    the Verifier re-merges N+1 against actual main.

    Speculation depth is configurable via ``speculation_depth`` (K = number of
    verify runners, default ``_MERGE_AHEAD_BOUND`` = 1).  One K value sizes
    both ``_speculation_slot`` and ``_merge_ahead_cap`` so the two caps remain
    in sync as runner count grows.  The default (K=1) reproduces the original
    depth-1 behaviour byte-identically.
    """

    MAX_CAS_RETRIES: int = 5
    # After this many consecutive post-merge verify TIMEOUTS for the same
    # task, the merge queue stops trying and returns an 'abandoned' blocked
    # outcome.  Kept as a class attribute so tests can monkeypatch it.
    MAX_POST_MERGE_VERIFY_TIMEOUTS: int = 2
    # After a post-merge verify fails with an ENOSPC signature, prune stale
    # _merge-* worktrees and retry the verify at most this many times before
    # escalating as transient infra.  Kept as a class attribute so tests can
    # monkeypatch it.
    MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES: int = 1
    # Budget for the SEPARATE, narrowed (failed-only) classified-infra-
    # transient retry loop (task 2835) — decoupled from the ENOSPC budget
    # above so it is affordable to make larger: a narrowed retry re-runs only
    # the did-not-pass subset (cheap per retry), unlike the ENOSPC budget
    # which bounds a full re-verify.  LIVE in production (task 3059): the
    # retry payload is built in-process from attempt-0's OWN VerifyResult
    # (build_attempt0_payload), so a retry_failed_only=True request that
    # corroborates its tree OID gets this budget, not the small
    # MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES one.  A request whose payload
    # cannot be built or corroborated still falls back to the ENOSPC budget —
    # the gate is ACTUAL narrowing, never the raw flag.
    # Kept as a class attribute so tests can monkeypatch it.
    MAX_POST_MERGE_VERIFY_NARROWED_RETRIES: int = 2
    # Rationale: merge_lane/finalize_head_liveness.py::PhantomHeadMonitor.
    PHANTOM_FINALIZE_HEAD_CONFIRM_SECS: float = 600.0
    # task 3003 amend (reviewer_comprehensive, robustness): what makes the
    # streak above CONTINUOUS.  MAX_CONTENDED_LEASE_DEFER_SECS measures elapsed
    # time from the streak's FIRST defer, which is only a contention budget if
    # the defers in between were actually consecutive.  They need not be: a
    # deferred request can leave the defer loop entirely without ever
    # re-reaching the except arm that clears the streak — its requeued dispatch
    # can remerge into a conflict (DecidedItem passthrough), be abandoned, or
    # die at shutdown — and the per-worker dicts live for the orchestrator
    # process (~8 h between fleet redeploys).  Without this, a single defer at
    # T0 followed hours later by ONE brief transient contention for the same
    # task_id would cap out on the FIRST defer of the fresh streak, resolving
    # exactly the false-positive 'blocked' this task was chartered to remove.
    #
    # So the streak is treated as BROKEN when the gap since its last defer is
    # far larger than the defer cadence can explain: a gap that big means
    # something other than a defer happened in between.  FACTOR x the expected
    # inter-attempt period (whichever is larger — the configured throttle or
    # this raiser's own bounded wait, so the 300 s lease acquire is not
    # mis-judged by a 30 s yardstick), floored so a test/operator opting out of
    # the throttle (PERIOD = 0.0) cannot collapse the window to zero and break
    # a genuinely continuous streak on its second defer.  Both are class
    # attributes so tests can monkeypatch them (mirrors MAX_*/WARN_STREAK).
    CONTENDED_LEASE_STREAK_STALE_FACTOR: float = 4.0
    CONTENDED_LEASE_STREAK_STALE_FLOOR_SECS: float = 60.0
    # task 3622: number of periodic reaper SWEEPS (a COUNT, not seconds) of
    # slack added on top of LaneTimingBudgets.periodic_reap_min_age_secs to
    # derive the
    # ESCALATION age floor — see _resource_audit_escalation_age_secs().
    #
    # A leaked worktree between the DETECTION floor
    # (LaneTimingBudgets.worktree_grace_secs) and the DESTRUCTION floor
    # (LaneTimingBudgets.periodic_reap_min_age_secs) is a condition the periodic sweep
    # (_maybe_reap_orphaned_merge_worktrees) is already SCHEDULED to clear, so
    # paging a human about it reports work that is about to happen anyway.
    # Escalation therefore waits until that scheduled remediation has
    # demonstrably FAILED, which is what this sweep count buys.
    #
    # The count is DERIVED, not picked.  The periodic sweep destroys any
    # unowned `_merge-*` past periodic_reap_min_age_secs on its NEXT firing,
    # and it fires at most once per self._reap_interval_s — so ONE interval is
    # the guaranteed-opportunity bound (the tree is certain to have been
    # offered to the reaper at least once).  The SECOND interval covers
    # exactly one fail-open cleanup_merge_worktree failure and its retry (the
    # 'failed for %s — leaving for a later sweep' continue in
    # reap_orphaned_merge_worktrees, which logs and moves on rather than
    # raising).  Reaching the resulting floor means the reaper demonstrably
    # had >= 2 SCHEDULED opportunities and the tree is STILL on disk — a
    # genuine "nobody is going to clean this up".
    #
    # SCHEDULED, not attempted: two assumptions are stated here rather than
    # left implicit (task 3622 review).
    #   1. The sweep is driven ONLY from _heartbeat_loop's _HEARTBEAT_POLL_S
    #      (30 s) tick, so the real sweep cadence is
    #      max(_reap_interval_s, _HEARTBEAT_POLL_S).  At the shipped 300 s
    #      interval the two agree and one interval really is one sweep; a
    #      deployment that set _reap_interval_s BELOW the poll period would
    #      get a floor lower than the true two-sweep bound.
    #   2. _maybe_reap_orphaned_merge_worktrees consumes its rate-limit slot
    #      (_last_reap_at = now) BEFORE awaiting the sweep, and _heartbeat_loop
    #      bounds that await with _reap_sweep_timeout_s (120 s) — so a sweep
    #      that times out or raises burns an opportunity WITHOUT ever reaching
    #      the tree, logging only 'merge queue heartbeat: periodic reap failed'.
    # Both err in the same direction: the floor can over-count how many times
    # the reaper actually TRIED, so escalation may fire somewhat early.  Neither
    # can suppress an escalation indefinitely, which is the only failure mode
    # that would matter here (loud-over-silent).  A max(..., _HEARTBEAT_POLL_S)
    # floor is deliberately NOT applied: it would buy nothing at any shipped
    # value while forcing every test to run at >= 30 s-per-sweep scale.
    # _alarm_resource_audit's suggested_action names case 2 explicitly so an
    # operator does not grep for a cleanup failure that was never logged.
    #
    # Expressed in sweeps rather than seconds so it tracks the reaper's
    # cadence: a deployment that changes _reap_interval_s moves the escalation
    # floor with it instead of silently changing how many chances the reaper
    # gets.  Kept as a class attribute so tests can monkeypatch it
    # per-instance (e.g. worker.RESOURCE_AUDIT_REAP_GRACE_SWEEPS = 1.0),
    # matching the RESOURCE_AUDIT_*/MAX_* convention above.
    RESOURCE_AUDIT_REAP_GRACE_SWEEPS: float = 2.0
    # MQ-invariants iota (task 1994): number of CONSECUTIVE
    # _check_resource_audit heartbeats a resource-conservation violation
    # (speculation_accounting_violations / worktree_ledger_violations) must
    # persist before the dedup'd L1 escalation (_alarm_resource_audit) fires.
    # Every violating call still RUNS both audits, bumps the streak, and
    # feeds the escalation predicate; its LOG line is coalesced on the
    # RESOURCE_AUDIT_LOG_COALESCE_CAP_POLLS schedule below (task 3203) —
    # the first violating poll and every change to the violation set log a
    # WARNING immediately, so nothing this streak gates on is ever delayed.
    # This constant only gates the louder escalation, so a transient/racy
    # single-poll blip (e.g. a register/deregister race) never pages, while
    # a genuine leak trips well within a handful of heartbeat intervals.
    # Kept as a class attribute so tests can monkeypatch (e.g.
    # worker.RESOURCE_AUDIT_ESCALATION_STREAK = 1) for fast, deterministic
    # coverage. Mirrors the MAX_* monkeypatch convention above.
    RESOURCE_AUDIT_ESCALATION_STREAK: int = 3
    # task 3203: floor on the resource-audit log cadence, in heartbeat polls.
    # _check_resource_audit's report line is coalesced by an
    # ExponentialLogCoalescer: the interval between repeats of an UNCHANGED
    # violation set doubles (polls 1, 2, 4, 8, ...) until it pins here.
    # DERIVATION: _HEARTBEAT_POLL_S = 30.0, so 120 polls is one hour — a
    # never-fixed leak still leaves an hourly trace rather than falling
    # silent, and 'is it still broken?' stays answerable from the journal.
    # Before this, a leak held for two hours emitted 246 identical WARNINGs
    # (one measured incident emitted 897); it now emits 9 and 12 lines
    # respectively. Kept as a class attribute so tests can monkeypatch it
    # per-instance, matching the RESOURCE_AUDIT_* convention above — the
    # gate re-reads it through `self` on every observe, so an override set
    # after __init__ takes effect.
    RESOURCE_AUDIT_LOG_COALESCE_CAP_POLLS: int = 120
    # task 2359: bounded rolling window (count of most-recent post-merge
    # verify outcomes) feeding _recent_verify_fail_rate() -- the flake-rate
    # signal that suppresses variable-depth speculative probing while the
    # pipeline is already thrashing (see select_probe_depth()). Kept as a
    # class attribute so tests can monkeypatch it small for fast,
    # deterministic eviction coverage. Mirrors the RESOURCE_AUDIT_*/MAX_*
    # monkeypatch convention above.
    RECENT_VERIFY_OUTCOME_WINDOW: int = 20
    # How long stop() and run()'s exit wait in all for their detached tasks once
    # they cancel them, split 2/3 then 1/3 between two cancels by cancel_all_within_rounds;
    # overridable per instance (task 5817).
    DETACHED_TASK_DRAIN_SECS: float = 4.0

    def __init__(
        self,
        git_ops: GitOps,
        queue: MergeArrivalQueue,
        event_store: EventStore | None = None,
        on_merge_landed: Callable[[str, str, str], Awaitable[object]] | None = None,
        speculation_depth: int = _MERGE_AHEAD_BOUND,
        escalation_queue: Any = None,
        train_callback_factory: TrainCallbackFactory | None = None,
        merge_ready_predicate: MergeReadyPredicate | None = None,
        merge_store: MergeQueueStore | None = None,
        scheduler: Any = None,
        mcp: Any = None,
        usage_gate: Any = None,
        cost_store: Any = None,
        provenance_conflict_sink: Any = None,
        verifier: VerifyPort = PRODUCTION_VERIFIER,
        clock: ClockPort = PRODUCTION_CLOCK,
        remote_runners: Sequence[VerifyRunner] | None = None,
        deployed_sha: DeployedSha | None = None,
        verify_hosts: Sequence[str] = (),
        runner_quarantine: set[str] | None = None,
        host_holder_reader: Callable[[], Mapping[str, str]] | None = None,
        on_host_readmitted: Callable[[str], None] | None = None,
        task_priority: TaskPriorityLookup | None = None,
        screen: ScreenPort | None = None,
        shadow_coordinator: MergeFinalizedSink = NULL_FINALIZED_SINK,
        unawaited_landing_sink: UnawaitedLandingSink = NULL_UNAWAITED_LANDING_SINK,
        merge_evidence: MergeEvidenceConfig | None = None,
        scan_runner: ScanRunner | None = None,
        known_red_book: KnownRedBook | None = None,
        root_control_run: ControlRunner = run_control,
        known_red_prefetch: AncestryPrefetch = no_prefetch,
        merge_pool: MergePoolConfig | None = None,
        note_pick: Callable[[TaskPriority], None] = ignore_pick,
        timing: LaneTimingBudgets | None = None,
        durable_state: LaneDurableState | None = None,
    ):
        self._git_ops = git_ops
        # The lane timing budgets (task 9140, INV-16): production derives them
        # from the merge-verify budget at worker start; a bare worker takes the
        # package defaults' derivation.
        self._timing = package_default_lane_timing() if timing is None else timing
        self._queue = queue
        # The merge pre-verify screen (task 7919); None screens nothing at any site.
        self._screen = screen
        self._event_store = event_store
        # Task η (AFK coverage gap): harness-owned handles for the
        # merge-verify dry-run investigation spawn.  The worker holds none of
        # these itself in any other capacity — they exist solely to be
        # bundled into self._dry_run_handles below and threaded opaquely into
        # run_post_merge_verify by VerifyDispatcher.post_merge_verify
        # (mirrors the train_callback_factory opaque-injection pattern
        # above: the worker never imports the scheduler).  All four default
        # to None so every existing bare git_ops+queue test constructor stays
        # byte-identical.
        self._scheduler = scheduler
        self._mcp = mcp
        self._usage_gate = usage_gate
        self._cost_store = cost_store
        self._background_tasks: set[asyncio.Task] = set()
        # The known-red book (task 12435): its detached controls run in the worker's background set.
        self._known_red: KnownRedHandles | None = known_red_handles(
            known_red_book, self._background_tasks, run=root_control_run,
            prefetch=known_red_prefetch,
            would_scan=lambda own_members, facts, tree, result: self._scan_queue.would_scan(
                own_members, facts, tree, result,
            ),
        )
        self._main_probe_turns = MainProbeTurns()
        self._dry_run_handles = DryRunInvestigationHandles(
            scheduler=scheduler, mcp=mcp, usage_gate=usage_gate,
            cost_store=cost_store, background_tasks=self._background_tasks,
        )
        # Post-merge notification hook — called with (task_id, base_sha,
        # advanced_sha) after each 'done' merge.  Wrapped in try/except so a
        # coordinator bug never blocks or fails the merge.  See task 1592.
        #
        # This is also the PRIMARY in-process trigger for the offline
        # deep-test lane (PRD docs/prds/offline-deep-test-lane-worker.md §5
        # C1): harness.py wires this to _note_merge_all, which fans out to
        # _note_offline_lane (task 1951, β1).  The FALLBACK trigger, used for
        # orchestrator-down landings via scripts/land.sh, is reify's
        # hooks/reference-transaction main-move log, which yields the same
        # (base, head) pair.
        self._on_merge_landed = on_merge_landed
        # Durable journal (task 1772): the MergeQueueStore the intake re-admits
        # each buffered request to; the store removes a request at its final
        # terminal.  None-safe so bare-worker tests (no store) are unaffected.
        self._merge_store = merge_store
        # K = number of verify runners; sizes both caps so speculation depth
        # and merger-ahead bound track runner count as a single knob (PRD D4).
        # Default = _MERGE_AHEAD_BOUND (1) → byte-identical to prior behaviour.
        self._speculation_depth: int = speculation_depth
        # PRD §10 invariant 6(b): born-at-L2 shadow compare escalation queue.
        # None-safe so bare-worker/bare-harness tests stay green without wiring.
        self._escalation_queue: Any = escalation_queue
        self._verifier: VerifyPort = verifier
        self._clock: ClockPort = clock
        self._escalation: EscalationPort = escalation_port(escalation_queue)
        self._warm_base_pin_alarm = WarmBasePinAlarm(escalation_queue)
        self._phantom_heads = PhantomHeadMonitor()
        self._finalize_running: set[str] = set()
        # Alone, cleared, released and in scan, per request (task 11051,
        # plans/merge-pool-batches-prd.md 6.4); rebuilt from the events db in run().
        evidence_settings = MergeEvidenceConfig() if merge_evidence is None else merge_evidence
        self._merge_evidence = evidence_settings
        self._batch_state = BatchState(
            store=event_store, escalations=self._escalation, settings=evidence_settings, now=clock.now,
        )
        # The batch rule's rates, fitted to the events db's rows (task 11053).
        self._rate_window = RateWindow(store=event_store, settings=evidence_settings)
        # The red batches' culprit scans (task 11052); None as scan_runner scans nothing.
        self._scan_queue = ScanQueue(
            batch_state=self._batch_state, runner=scan_runner, settings=evidence_settings,
            rates=lambda: self._rate_window.rates,
            event_store=event_store, escalations=self._escalation, clock=clock,
            wake=lambda: self._resume_signal.set(),
            spawn_probe=self._spawn_scan_probe,
            background_tasks=self._background_tasks,
            known_red_book=lambda: None if self._known_red is None else self._known_red.book,
        )
        self._task_metadata: TaskMetadataPort = task_metadata_port(scheduler)
        # Shared done_evidence_stale sink (task 2677): injected BY REFERENCE
        # from the harness's single ProvenanceConflictSink instance so a
        # coalesce re-drive's rejection folds into the same memo + dedupe
        # fingerprint namespace as the dispatch gate / stranded sweep /
        # landed-outbox reconcile sites. None-safe (mirrors
        # _escalation_queue above) so bare-worker tests without a sink stay
        # green — see _redrive_coalesce_members' None-guard.
        self._provenance_conflict_sink: Any = provenance_conflict_sink
        # Opaque factory for building per-train GroupMergeRequest callbacks.
        # Built by harness.build_train_callback_factory(self.scheduler) and
        # injected here so task γ can construct GroupMergeRequests without the
        # worker importing the scheduler (pure-git-engine layering preserved).
        # The worker itself does NOT call this factory in this task; γ uses it.
        self._train_callback_factory: TrainCallbackFactory | None = train_callback_factory
        # δ/1720 merge-ready confidence gate: injectable predicate for excluding
        # known-risky candidates from coalescing.  None → use the built-in
        # _default_coalesce_exclusion_reason (event-store history + one-strike).
        # The injectable seam keeps the worker a pure git engine while letting
        # the harness thread richer closures (flakiness counters, dry-run
        # proposals) later without re-opening the worker layering.
        self._merge_ready_predicate: MergeReadyPredicate | None = merge_ready_predicate
        # Tracks in-flight shadow compare asyncio.Tasks (single-in-flight guard).
        self._shadow_compare_tasks: set[asyncio.Task] = set()  # type: ignore[type-arg]
        # Persisted cadence state path — under project_root/data/orchestrator/
        # so it survives orchestrator restarts and lives next to other data files.
        # None-safe (mirrors escalation_queue None-safety above) so bare-worker/
        # bare-harness tests stay green without wiring project_root onto the mock.
        # Production GitOps always has project_root, so the Path branch is always
        # taken in production.
        _root = getattr(git_ops, 'project_root', None)
        self._shadow_state_path: Path | None = (
            _root / 'data' / 'orchestrator' / 'warm_verify_shadow.json'
        ) if _root is not None else None
        # The Lever-C drift check (task 11001).  Its owed check and sample
        # persist next to the other data files so they survive the fleet
        # redeploy, and stay in memory on a bare worker with no project_root.
        # The ports re-read the live attributes because tests re-assign them
        # after construction, and the drift legs honour the same halts as
        # every other new work (_new_work_halted).
        self._drift = DriftCheck(
            DriftStateStore(
                _root / 'data' / 'orchestrator' / 'drift_check_state.json' if _root is not None else None,
            ),
            DriftCheckPorts(
                git_ops=lambda: self._git_ops,
                allocator=lambda config: self._ensure_host_allocator(config),
                verifier=lambda: self._verifier,
                event_store=lambda: self._event_store,
                escalation_queue=lambda: self._escalation_queue,
                on_unavailable=lambda name, exc: self.bench_unavailable_runner(name, exc),
                halted=lambda: self._new_work_halted(),
                on_promote_decision=self._warm_base_pin_alarm.observe,
            ),
        )
        # Durable landed-row journal (task 2153 / W1 α): survives until the
        # scheduler's consult-before-dispatch gate (δ, separate task) confirms
        # the task is done and calls consume(). None-safe (mirrors
        # _shadow_state_path above) so bare-worker/bare-harness tests without
        # project_root stay green. record() is not yet called at any
        # CAS-advance site — that wiring is task β. Bound onto MergeProvenance
        # so non-worker callers (e.g. the scheduler gate) can look up landed
        # rows without holding a reference to this worker.
        self._landed_outbox: LandedOutbox | None = (
            LandedOutbox(_root / 'data' / 'orchestrator' / 'landed_outbox.json')
        ) if _root is not None else None
        if self._landed_outbox is not None:
            MergeProvenance.bind(self._landed_outbox)
        # Internal pipeline: Merger → Verifier
        self._verifier_queue: asyncio.Queue[SpeculativeItem | None] = asyncio.Queue()
        self._running = True
        # Set by stop() so _await_host_for_parked_item returns at once.
        self._stop_requested = asyncio.Event()
        # Handed to gates.py's _finalize_advanced_merge / _map_advance_failure,
        # which pop it; nothing writes it since a landing's CAS retries travel
        # on its cas_cursor.py::CasCursor (task 6269).
        self._cas_retries: dict[str, int] = {}
        # The lane's restart-durable state (task 11061, PRD L12): the budget
        # counters below survive a restart, each keeping its clear points; a
        # bare worker keeps them in memory.
        durable = LaneDurableState(None) if durable_state is None else durable_state
        # Retries a single-branch landing has spent (lost CASes and gate
        # rebases, CasCursor.spent), per request id: _LandingCasPorts.retry_spent
        # writes each new total, and a restarted landing resumes from it.
        self._landing_retries_spent: MutableMapping[str, int] = durable.counters(
            BudgetKind.LANDING_RETRY,
        )
        # Per-task consecutive post-merge-verify-timeout counter.  Bumped by
        # the Verifier when a post-merge verify finishes with timed_out=True,
        # cleared on a successful CAS advance.  Keyed by task_id; lives
        # across submissions, and restarts, so an orchestrator re-queue of
        # the same task continues to feed the same counter.
        self._post_merge_verify_timeouts: MutableMapping[str, int] = durable.counters(
            BudgetKind.VERIFY_TIMEOUT,
        )
        # Per-task ENOSPC prune-and-retry counter; every _TrainMergeHost
        # implementer defines a matching MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES
        # class constant (see the Protocol above).  Persists across
        # submissions and restarts, reset on a successful CAS advance.
        self._post_merge_verify_enospc_retries: MutableMapping[str, int] = durable.counters(
            BudgetKind.VERIFY_FULL_DISK,
        )
        # Per-task NARROWED (failed-only) classified-infra-transient retry
        # counter (task 2835) — separate budget from the ENOSPC counter
        # above, decoupled so an earlier unrelated ENOSPC event never
        # starves it; see MAX_POST_MERGE_VERIFY_NARROWED_RETRIES.  Restart-durable.
        self._post_merge_verify_narrowed_retries: MutableMapping[str, int] = durable.counters(
            BudgetKind.VERIFY_NARROWED_RETRY,
        )
        # γ2 per-branch generation auto-chain counter, bounded by the
        # module-level MAX_AUTO_CHAINED_GENERATIONS.  Incremented on each
        # consecutive tip-advance equivalence failure; popped on a clean
        # 'done' landing or bound-exceeded escalation.  Restart-durable.
        self._generation_chain_counts: MutableMapping[str, int] = durable.counters(
            BudgetKind.CHAIN_GENERATION,
        )
        # task 2828 amend (reviewer_comprehensive, robustness): per-task
        # consecutive contended-lease requeue counter.  Incremented each time
        # merge_verify_lease raises MergeVerifyLeaseContended and the item is
        # DEFERRED (limb 2); once it reaches CONTENDED_LEASE_REQUEUE_WARN_STREAK
        # the per-requeue WARNING rises to an ERROR naming the streak, so a
        # long-running / wedged lane holder becomes operator-visible instead of
        # looping silently at the ~300s bounded-wait cadence.  Popped whenever a
        # verify actually runs to a result for that task, so it measures only
        # UNBROKEN contention (unlike the requeue itself, which never counts
        # against the requeue cap and never escalates on its own).
        self._contended_lease_requeues: dict[str, int] = {}
        # task 3003 (review fix 2): per-task time.monotonic() stamp of the FIRST
        # defer in the current unbroken contended-lane streak, set with
        # setdefault on each defer.  Its elapsed span is compared against
        # MAX_CONTENDED_LEASE_DEFER_SECS to convert an unbounded fail-safe
        # requeue loop into a terminal 'blocked'.  monotonic (not time.time())
        # because this is a pure duration reference — never persisted, never
        # compared against a stored wall-clock value — so it must be immune to
        # NTP/manual clock steps, which could otherwise false-'block' a healthy
        # task on a forward step (same rationale recorded for the dead-verify
        # progress budget below).  Popped in lockstep with
        # _contended_lease_requeues at every reset site, so a verify that
        # actually runs clears BOTH — a stale start stamp would otherwise make
        # a much later, unrelated streak cap out on its very first defer.
        self._contended_lease_first_defer_at: dict[str, float] = {}
        # task 3003 amend (reviewer_comprehensive, robustness): per-task
        # time.monotonic() stamp of the MOST RECENT defer, the companion that
        # makes the streak's "continuous" claim CHECKABLE rather than assumed.
        # A gap since this stamp far larger than the defer cadence
        # (CONTENDED_LEASE_STREAK_STALE_*) proves something other than a defer
        # happened in between, so the streak is closed and a fresh one opened.
        # Needed because a deferred request can leave the defer loop WITHOUT
        # ever re-reaching the arm that clears the streak (its requeued dispatch
        # remerges into a conflict, is abandoned, or dies at shutdown), and
        # these dicts live for the whole orchestrator process.  Popped in
        # lockstep with the other two via _clear_contended_lease_streak.
        self._contended_lease_last_defer_at: dict[str, float] = {}
        # task 3003 amend (reviewer_comprehensive, test_quality): per-WORKER
        # count of terminal contended-lane cap-outs, rendered into the 'blocked'
        # reason so two cap-outs are signature-distinct STRUCTURALLY rather than
        # by scheduling jitter.  In production the elapsed-seconds and
        # streak-count components are near-CONSTANT across consecutive cap-outs
        # (each streak starts fresh at the cap, so each caps at the first defer
        # past MAX_CONTENDED_LEASE_DEFER_SECS with the same cadence, rendering
        # ~the same '14400s across 481 attempts'); they differed only in the
        # sub-second jitter surviving ':.0f'.  With max_consecutive_merge_thrash
        # defaulting to 2, an unlucky alignment would reopen the very
        # false-positive ladder walk this task removed.  Deliberately NOT
        # per-task: a plain incrementing worker ordinal cannot collide with
        # itself.  (It restarts at 0 with the process, where the numeric
        # components remain as the secondary difference.)
        self._contended_lease_cap_outs: int = 0
        # Speculation-depth cap: one permit consumed by the Merger when it
        # prefetches a speculative item; released by the Verifier when it drains
        # that speculative item.  Symmetric accounting: acquire=prefetch,
        # release=drain so in-flight speculations are bounded at
        # _speculation_depth (K) at all times.  Plain Semaphore (not Bounded)
        # so stop() may over-release without raising.
        self._speculation_slot = asyncio.Semaphore(self._speculation_depth)
        # MQ-refactor zeta (task 2159): single owner of the semaphore above —
        # mediates every acquire/release through a SpecPermit token so
        # conservation (slot_available + len(live) == depth) holds by
        # construction. As of task eta (2160), the verifier-side releases
        # (_resolve_and_release/_finalize_inflight/cascade/stop-drain) all
        # route through self._speculation_ledger.release(item.permit) too,
        # so conservation is structural pipeline-wide and len(live) is the
        # authoritative outstanding-permit count (speculation_accounting_
        # violations reads it directly).
        self._speculation_ledger = PermitLedger(
            self._speculation_slot, self._speculation_depth,
        )
        # MQ-refactor theta (task 1993): owns the merger-side speculation
        # state machine (spec_base/prefetched/pending_spec_base/
        # pending_predecessor + the permit lifecycle) with EXPLICIT
        # ownership-transfer semantics. Holds a REFERENCE to the shared
        # _speculation_ledger above (never its own). The verifier-side
        # releases (_resolve_and_release/_finalize_inflight/cascade) now
        # release THROUGH that shared ledger via item.permit (task eta,
        # 2160) rather than raw-releasing the semaphore directly. See
        # merge_speculation_controller.py's module docstring for the full
        # lifecycle contract.
        self._speculation_controller = SpeculationController(
            self._speculation_ledger, self._speculation_depth,
        )
        # Merger-ahead cap (Mechanism 1, task 1646): limits non-speculative
        # build-ahead to speculation_depth items in the verifier queue.
        # Plain Semaphore (not BoundedSemaphore) so stop() may over-release
        # without raising.  Released ON-DRAIN (right after verifier_queue.get()
        # for a counted item) so the slot is free while verify runs.
        self._merge_ahead_cap = asyncio.Semaphore(self._speculation_depth)
        # MQ-refactor theta (task 2161): single owner of the cap semaphore
        # above — mediates every acquire/release through a CapPermit token
        # (PermitLedger generalized over token_factory, mirroring zeta's
        # _speculation_ledger) so conservation (slot_available + len(live) ==
        # depth) holds by construction. len(live) is the authoritative
        # in-flight-cap count (speculation_accounting_violations identity
        # (b) and _inflight_cap_count read it directly).
        self._merge_ahead_ledger: PermitLedger[CapPermit] = PermitLedger(
            self._merge_ahead_cap, self._speculation_depth,
            token_factory=CapPermit,
        )
        # Restart-drain admission halt (task 5371): while set, no new merge or
        # verify starts and nothing in flight is aborted. Never an escalation
        # halt — see halt_admission.
        self._admission_halt: AdmissionHalt | None = None
        # When each item last entered a _RESTAMPED_STATES state, restamped as
        # each of a train's inline verifies starts: where the restart drain
        # measures a verify's deadline from.
        self._phase_started: dict[str, float] = {}
        # The host each held item's inline verify runs on (a train's, a docs
        # landing's): written and retired only by _held_verify_on, so it names
        # a host exactly while that verify runs.
        self._held_verify_host: dict[str, str] = {}
        # Cross-workflow auto-heal attempt counter; shared via
        # self.merge_worker on TaskWorkflow instances.
        self.auto_heal_registry: MainHealthAutoHealRegistry = MainHealthAutoHealRegistry()
        # One fix-main task per main-break signature (task 5471); shared with
        # TaskWorkflow via self.merge_worker so its per-signature lock spans both.
        self.main_fix_filer: MainFixTaskFiler | None = (
            MainFixTaskFiler(scheduler) if scheduler is not None else None
        )
        # Internal tasks created by run()
        self._merger_task: asyncio.Task | None = None
        self._verifier_task: asyncio.Task | None = None
        self._heartbeat_task: asyncio.Task | None = None
        self._reprobe_task: asyncio.Task | None = None
        self._lane_loops_drain: asyncio.Task[None] | None = None
        # MQ-reliability kappa (task 2169): single source of truth for every
        # in-flight item's lifecycle state, keyed by request_id (see
        # ItemLifecycle's docstring above). Wired at every put/pop chokepoint
        # by _register_item/_note_transition/_retire_item below. Lockstep
        # `_live_items` holds the actual rich object (MergeRequest |
        # SpeculativeItem | InflightEntry) for each non-terminal request_id —
        # the registry alone only stores request_id -> ItemLifecycleState, but
        # snapshot()/occupancy/verify_in_progress need the rich object, so the
        # two are mutated together at the same chokepoints and can never
        # disagree on membership.
        self._lifecycle = ItemLifecycle()
        self._live_items: dict[str, MergeRequest | SpeculativeItem | InflightEntry] = {}
        # MQ-reliability kappa-b (task 2435): the four transient observability
        # fields formerly declared here — _inflight_req (in-flight request
        # being processed by the merger loop), _remerging_item (dispatch-time
        # remerge window), _finalizing_head (finalize-head window), and
        # _dispatching_item (dispatch-gap census, task 2096) — are deleted.
        # Each was a bespoke single-item side-channel duplicating information
        # the ItemLifecycle registry (_lifecycle/_live_items above) already
        # carries once every put/pop chokepoint transitions through it.
        # snapshot()/stop()/the merger loop's Future-resolution gates/
        # _frozen_inflight_entries now derive the same information via
        # self._lifecycle.current(rid) and the _finalizing_head_entry() /
        # _resolve_merging_requests() helpers below.
        # The lane's remote verify hosts out of the pool (tasks 1795, 3043,
        # 6565), and the sole lane-side writer of the shared quarantine set
        # and the per-host RunnerUnavailable tracker.  An injected
        # *runner_quarantine* is the harness's process-lifetime set (task
        # 6670).  Its resolvers re-read the live attributes because tests
        # re-assign them after construction.
        self._host_quarantine = HostQuarantine(
            clock=self._clock,
            allocator=lambda: self._host_allocator,
            event_store=lambda: self._event_store,
            escalation_queue=lambda: self._escalation_queue,
            deployed_sha=deployed_sha,
            verify_hosts=verify_hosts,
            quarantine=runner_quarantine,
            host_holder_reader=host_holder_reader,
            on_host_readmitted=on_host_readmitted,
        )
        # How often _reprobe_loop runs HostQuarantine.sweep (copy of the
        # config knob set by _ensure_host_allocator; the default keeps
        # bare-worker tests green).
        self._reprobe_interval_s: float = 120.0
        # β worker-lifetime host allocator (one slot per host, config-selected order: verify_host_policy).
        # None until built from a config: by the harness at worker start
        # (ensure_host_allocator, task 6670), or else by the first MergeRequest.
        self._host_allocator: HostAllocator | None = None
        # The docs-lane request whose landing waits for the local verify host, shown as awaiting_host.
        self._docs_awaiting_host: str | None = None
        # Tests supply verify hosts here; production builds them from config.
        self._remote_runners: tuple[VerifyRunner, ...] | None = (
            None if remote_runners is None else tuple(remote_runners)
        )
        # γ in-flight deque: ordered list of InflightEntry objects dispatched to hosts.
        # Finalized strictly in submission order (head-first).  Empty when single-host
        # (finalize drains before the next dispatch) → byte-identical serial behaviour.
        self._inflight: collections.deque[InflightEntry] = collections.deque()
        # INV-3 chain-liveness ledger (PRD merge-verdict-integrity §1/§3.3).  The
        # SET of merge commits that were failed/ejected/superseded/re-merged since
        # creation — orphaned speculative bases that will never land on main.  A
        # speculative item whose base_sha ∈ this set has a BROKEN chain and its
        # verdict is VOID (see _chain_dead_link).  Each entry keeps the killer
        # that first recorded it (task 8523).  Bounded so it cannot grow
        # unboundedly across a long worker lifetime.
        self._dead_base_commits = DeadBaseLedger(cap=_DEAD_BASE_COMMITS_CAP)
        # The lineage rule in shadow (task 13293): a merge_lineage_shadow row
        # per difference from the base rules here; it steers nothing.
        self._lineage_shadow = LineageShadow(
            LineageReads(
                frontier=lambda: self._verify_frontier_entries(),
                built_items=lambda: built_items_of(self._live_items.values()),
                ledger=lambda: self._dead_base_commits,
            ),
            emit=event_store_emit(lambda: self._event_store), now=self._clock.now,
            cap=_LINEAGE_SHADOW_CAP,
        )
        # merge_verify_cancelled state (task 8523): per-host completed-verify
        # durations (the fraction's denominator) and the dispatches already recorded.
        self._verify_durations = VerifyDurationWindow(maxlen=20)
        self._cancelled_dispatches = RecordedDispatches(cap=256)
        # γ cross-iteration state promoted from loop-locals: set by finalize after
        # each head result; read by dispatch to decide chain re-merge.
        # Single-host: byte-identical (deque is always empty at dispatch point).
        self._n_failed: bool = False
        # Can be overridden in tests for fast shutdown (see stop()).
        self._shutdown_timeout: float = 5.0
        # Heartbeat: wall-clock time of last emission; initialised to 0.0 so the
        # first emission fires within one poll period after startup when depth > 0
        # (the very-large now - 0.0 gap always exceeds _heartbeat_interval_s).
        self._last_heartbeat_at: float = 0.0
        # Default interval ~5 min; override in tests for deterministic rate-limit checks.
        # Mirrors the _shutdown_timeout override precedent.
        self._heartbeat_interval_s: float = 300.0
        self._duplicate_render_log = _DuplicateRenderLog()
        # Periodic orphaned-_merge-* reap (task 3018 — closes the
        # observe-but-never-reclaim gap: reap_orphaned_merge_worktrees was
        # previously wired only at worker construction/recovery time, so a
        # leak crossing grace mid-run sat unreaped until the next restart).
        # The seed is construction time, not 0.0: this deliberately DIVERGES
        # from the _last_heartbeat_at idiom (task 3018 amendment).  Since task
        # 8268, Harness._launch_merge_worker_loop starts this worker's loops
        # only after scheduler.finish_startup().  By then startup recovery
        # (Harness._recover_pending_merges, then
        # Harness._reap_orphaned_merge_worktrees) has re-adopted any worktree
        # backing a recovered in-flight merge, so statement order alone
        # prevents the periodic sweep reaping it.  The seed stays as defence
        # in depth: were the loop ever started before recovery settles, the
        # first periodic sweep, which passes no recovered merges, still waits
        # a full _reap_interval_s.
        self._last_reap_at: float = self._clock.now()
        # Default interval ~5 min; override in tests for deterministic rate-limit checks.
        # Mirrors the _heartbeat_interval_s / _shutdown_timeout override precedent.
        self._reap_interval_s: float = 300.0
        # Bounds a single periodic-reap sweep (task 3018 amendment —
        # reviewer_comprehensive robustness finding). reap_orphaned_merge_worktrees
        # runs os.scandir plus one `git worktree remove --force` subprocess per
        # aged orphan via GitOps._run, which has NO internal timeout. A wedged
        # git (repo lock contention, NFS, many orphans in one sweep) would
        # otherwise block this loop indefinitely — starving step 1's
        # owned-worktree touch well past the liveness-margin's touch-miss
        # floor (_HEARTBEAT_POLL_S x TOUCH_MISS_TOLERANCE = 600s). _run's own
        # docstring documents asyncio.wait_for(..., timeout=...) wrapping as
        # cancellation-safe (best-effort kills + reaps the child before
        # re-raising) — the same pattern delivered_checks.py's
        # _run_script_check already relies on. Override in tests for
        # deterministic bounded-hang checks (mirrors the precedents above).
        self._reap_sweep_timeout_s: float = 120.0
        # Resume signal: set by every unhalt method so a blocked merger
        # (waiting with no pickable item) wakes up to re-check lanes.
        # Cleared by the merger before each wait; never cancelled.
        self._resume_signal = asyncio.Event()
        self._halt_state = HaltState(
            MERGE_LANES, on_resume=self._resume_signal.set, now=self._clock.now,
            operator_halt_store=durable.operator_halt,
        )
        self._verify_dispatch = self._compose_verify_dispatch()
        # The lane-buffered requests each deep chain holds for its tip verify
        # (task 7720); a release wakes the merger, since links became pickable.
        self._chain_reservations = ChainReservations(
            monotonic=lambda: self._clock.monotonic(), on_release=self._resume_signal.set,
        )
        # Where the merger waits, before its look-ahead pop, for the chain
        # decision on the speculative item it just queued (task 7720).
        self._lookahead_hold = LookaheadHold()
        self._task_priority = task_priority
        # The lane buffers, the redispatch park and the suffix-conflict state.
        # Every port re-reads the live worker attribute on each call.
        self._intake = MergeIntake(
            queue=queue,
            lanes=MERGE_LANES,
            lifecycle=IntakeLifecycle(
                current=lambda rid: self._lifecycle.current(rid),
                register=lambda item, initial: self._register_item(item, initial),
                advance_if_at=lambda rid, was, now, *, live_obj=None: self._advance_if_at(
                    rid, was, now, live_obj=live_obj,
                ),
                note_transition=lambda rid, was, now, *, live_obj=None: self._note_transition(
                    rid, was, now, live_obj=live_obj,
                ),
                live_request=lambda rid: self._live_request(rid),
            ),
            halt=self._halt_state,
            admission_halted=lambda: self.is_admission_halted,
            merge_store=merge_store,
            event_store=event_store,
            escalation_queue=escalation_queue,
            git_ops=lambda: self._git_ops,
            frozen_requests=lambda: self.frozen_prefix_requests(),
            frozen_prefix_tip=lambda main_sha: self.frozen_prefix_tip(main_sha),
            retire_item=lambda rid: self._retire_item(rid),
            assert_merger_owns=lambda structure: self._assert_single_writer(
                self._merger_task, structure,
            ),
            is_chain_reserved=lambda rid: self._chain_reservations.holds(rid),
            is_in_scan=lambda rid: self._batch_state.in_scan(rid),
            task_priority=task_priority,
            finalized_sink=shadow_coordinator,
            on_outcome=lambda request: self._note_outcome(request),
            unawaited_landing_sink=unawaited_landing_sink,
            merge_pool=merge_pool,
            now=self._clock.now,
            note_pick=note_pick,
            bounce_registry=MergeBounceRegistry(durable.counters(BudgetKind.CONFLICT_BOUNCE)),
        )
        # Persistent queue.get() future — kept alive across iterations to
        # avoid the lost-item hazard of cancelling an in-flight get().
        # The merger always has at most one of these outstanding.
        self._pending_get: asyncio.Task | None = None
        # γ persistent getter on _verifier_queue, mirroring _pending_get for the
        # merger queue.  Kept alive across DISPATCH-FILL iterations so the verifier
        # loop can race the next queue item against running verify tasks
        # (asyncio.wait FIRST_COMPLETED) without the lost-item hazard of cancelling
        # a pending get().  At most one outstanding.  Cancelled in stop().
        self._pending_verifier_get: asyncio.Task | None = None
        # Set True when the shutdown sentinel (None) has been dequeued so
        # _acquire_next_request can drain remaining lane-buffer items before
        # returning None.  Cleared by stop() on full reset.
        self._shutdown_signaled: bool = False
        # γ/1719 debounce signature — frozenset of candidate request_ids from
        # the last _maybe_coalesce_waiting_singles attempt (incl. no-viable-train
        # attempts).  Short-circuits when the waiting set is unchanged.
        self._last_coalesce_signature: frozenset[str] | None = None
        # The candidates the coalescing pass is stacking across its awaits;
        # cancel_request refuses them (_train_cancel_refusal's coalesce arm).
        self._coalescing_ids: frozenset[str] = frozenset()
        # The declared train whose CAS is in progress, from its first CAS until
        # the merger has handed its outcome on; cancel_request refuses it.
        self._train_landing = TrainLandingWindow()
        # The chain link _land_chain_prefix is landing across its awaits; still
        # LANE_BUFFERED to the registry, so cancel_request refuses it by id.
        self._landing_link_ids: frozenset[str] = frozenset()
        # The newest request whose merge commit the merger handed to the
        # verifier.  Read by _await_unadvanced_predecessor, which parks a train
        # behind it until it is finalized (verified + CAS-advanced) — see that
        # method for why parking spares the train a re-verify of its rebased
        # tip — and by _merger_build_awaiting_dispatch, so a fresh dequeue
        # stacks on its build while that build awaits dispatch.  Set at the
        # post-put success site in _merger_loop; never explicitly cleared,
        # because both readers skip a request whose Future is already done.
        self._last_merged_request: MergeRequest | None = None
        # δ/1720 one-strike registry — task_ids of members whose coalesce-formed
        # train derailed (MergeOutcome('blocked') on a train with train_id
        # startswith _COALESCE_TRAIN_ID_PREFIX).  Keyed by task_id so the marker
        # survives re-dispatch as a new MergeRequest with the same task_id —
        # and, since task 5352, a worker restart too: the marker is persisted
        # under project_root/data/orchestrator/guards/ and decays only via
        # MERGE_QUEUE_RESIDENCY_BOUND, which IS the decay policy this comment
        # used to defer to a richer injectable predicate.  Unlike the sibling
        # _..._state_path attributes above there is no Path|None to thread and
        # no is-None branch at the call site: guard_path returns None for an
        # absent project_root and PersistentSet absorbs it as the in-memory mode.
        self._coalesce_derailed_task_ids: MutableSet[str] = PersistentSet(
            guard_path(_root, 'coalesce_derailed_task_ids.json'),
            ttl=MERGE_QUEUE_RESIDENCY_BOUND,
        )
        # α liveness ledger: ephemeral _merge-<uuid> worktrees owned by THIS
        # SpeculativeMergeWorker instance.  Touched every _heartbeat_loop tick
        # so the stale-worktree reaper (coalesce_or_enqueue_merge_request) never
        # reaps a live-owner worktree under Lever C prefer-remote.
        #
        # Scope on current main:
        #   (a) PERSISTENT_MERGE_WORKTREE_NAME ('_merge-verify') is reset-in-place
        #       per verify and already exempt from prune/find_inflight
        #       (git_ops.py:2075) — guard in _register_owned_merge_worktree keeps
        #       it out.
        #   (b) Cold-shadow (_run_cold_shadow_verify :7670) and drift-check
        #       (liveness.py::drift_check_lane) _merge-* creators are short-lived
        #       local executions — out of ledger scope.
        #   (c) reverify_member_solo's _solo-* worktrees (git_ops.materialize_
        #       member_solo) use a different prefix the reaper never scans
        #       (git_ops.py:2069) — out of ledger scope.
        #   (d) Coalesced GroupMergeRequest merge worktrees ARE in scope;
        #       registered automatically at _merger_loop handoff (:5703).
        self._owned_merge_worktrees: set[Path] = set()
        # task 3148: resolved-string memo for the ledger above, maintained by
        # _register/_deregister_owned_merge_worktree so snapshot()'s
        # 'owned_merge_worktrees' key stays a PURE IN-MEMORY read.  The
        # resolve() (lstat/readlink per path component) happens once, at
        # registration, instead of once per entry on every snapshot() — and
        # snapshot() is called on every heartbeat tick before the interval
        # gate, from _check_request_liveness, and from the get_merge_queue MCP
        # tool, i.e. on the event loop.  Paths added to the set directly
        # (tests, legacy call sites) are simply absent here and fall back to
        # str(path); the consumer (_inflight_worktree_is_stale) re-normalises,
        # so an unresolved fallback still matches.
        self._owned_merge_wt_keys: dict[Path, str] = {}
        # One-warning-per-path set: added when a non-ENOENT OSError is logged
        # for a path; cleared on next successful touch or on ENOENT-drop so
        # each new failure episode emits exactly one WARNING.
        self._merge_wt_touch_warned: set[Path] = set()
        # ── supervisor fields (task 1857) ────────────────────────────────
        # Max restarts allowed per loop within the rolling window before the
        # worker halts and emits a terminal born-at-L2 escalation.
        self._max_loop_restarts: int = 3
        # Rolling window in seconds for counting restarts (time.monotonic).
        self._loop_restart_window_s: float = 300.0
        # Injectable clock for restart-window accounting; mirrors the
        # _maybe_log_queue_heartbeat clock-injection convention.
        self._restart_clock: Callable[[], float] = self._clock.monotonic
        # Per-loop restart timestamp rings (pruned to the rolling window).
        self._loop_restart_times: dict[str, collections.deque[float]] = {
            'merger': collections.deque(),
            'verifier': collections.deque(),
        }
        # Set of currently live loop names ('merger', 'verifier').  The
        # supervisor retires entries from here; when empty (or halted)
        # _loops_finished is set so run() can return.
        self._live_loops: set[str] = set()
        # Event that run() awaits instead of asyncio.gather(): set by the
        # supervisor when all loops have retired normally OR a loop has
        # permanently failed (restart cap exceeded).
        self._loops_finished: asyncio.Event = asyncio.Event()
        # Set True when the supervisor has halted the worker after exhausting
        # the restart cap; run() returns immediately when this is set.
        self._supervisor_halted: bool = False
        # Human-readable reason for the halt; set alongside _supervisor_halted.
        self._supervisor_halt_reason: str | None = None
        # ── ι=1894 live operator metrics ─────────────────────────────────────
        # Pure in-memory accumulator: retries-per-landing + drift-at-detection.
        # Consumed in-process by θ (circuit-breaker) and surfaced on the
        # dashboard via snapshot()['metrics'].  No SQLite persistence needed —
        # θ reads the live readout and the dashboard shows the live snapshot.
        self._merge_metrics: MergeMetrics = MergeMetrics()
        # Task 12569: dispatches that started no verify, by ParkedDispatch.reason,
        # surfaced as snapshot()['parked_dispatches'].
        self._parked_dispatches: dict[str, int] = dict.fromkeys(
            (NoHost.reason, AnchorPending.reason), 0,
        )
        # Per-request drift base: request_id → main_position (landing count) at
        # the moment the request entered the merger.  Popped on clean landing
        # or conflict detection.
        self._drift_base: dict[str, int] = {}
        # MQ-invariants eta (task 1992): request-liveness ledger.  Arms an
        # entry per dequeued request and detects a never-resolved Future
        # (silent-hang failure mode) for a loud, dedup'd L1 escalation.
        # None-safe/no external deps, so bare-worker tests are unaffected.
        # See merge_request_ledger.py's module docstring for the full
        # lifecycle contract.
        self._request_ledger = RequestLedger()
        # MQ-invariants iota (task 1994): count of CONSECUTIVE
        # _check_resource_audit heartbeats that found a resource-
        # conservation violation, keyed None. Cleared the moment a heartbeat
        # is clean; once it reaches RESOURCE_AUDIT_ESCALATION_STREAK (read per
        # call, so a per-instance override applies) the dedup'd L1 escalation
        # (_alarm_resource_audit) fires. See _check_resource_audit for the
        # full contract.
        self._resource_audit_violations = StreakCounter()
        # task 3203: exponential coalescer for _check_resource_audit's report
        # line, keyed on _resource_audit_fingerprint(violations). Gates ONLY
        # the logging arm — never detection, the streak above, or the
        # escalation predicate. Its cap is re-synced from
        # RESOURCE_AUDIT_LOG_COALESCE_CAP_POLLS on every observe so a
        # per-instance monkeypatch applied after __init__ takes effect.
        self._resource_audit_log_gate = ExponentialLogCoalescer(
            cap_polls=self.RESOURCE_AUDIT_LOG_COALESCE_CAP_POLLS,
        )
        # task 2359: bounded rolling window of per-verify pass/fail outcomes,
        # and the SECOND-SLOT dispatch round counter select_probe_depth()
        # cycles on (taken only for speculative items, see
        # _probe_verify_placement).  The window is fed by
        # _record_verify_outcome() (called from the verify-finalize path) and
        # read by _recent_verify_fail_rate() to suppress variable-depth
        # speculative probing while the pipeline is already thrashing.  Both
        # are restored at start (task 11061), minus any outcome older than
        # durable_state.py::RECENT_VERIFY_MAX_AGE, so a restart never acts
        # on stale flakiness; an empty window reads None, which
        # select_probe_depth() treats as "do not suppress".
        self._probe_history = durable.probe_history(window=self.RECENT_VERIFY_OUTCOME_WINDOW)

    # ── MQ-reliability kappa (task 2169): ItemLifecycle chokepoint helpers ──
    # register/transition/retire an item's lifecycle state + the lockstep
    # `_live_items` object index in ONE place each, so every put/pop wiring
    # site below calls one of these three rather than touching
    # self._lifecycle/self._live_items directly.

    def _register_item(
        self,
        obj: MergeRequest | SpeculativeItem | InflightEntry,
        initial: ItemLifecycleState = ItemLifecycleState.QUEUED,
    ) -> str:
        """Register *obj* in the lifecycle registry at *initial* and index it
        in ``_live_items`` by request_id.

        Returns the request_id for convenience at call sites that need it
        right after registering. Raises ``ValueError`` if *obj*'s request_id
        is already registered — a genuine duplicate-register programming
        error (see :meth:`ItemLifecycle.register`'s docstring), NOT wrapped
        in the best-effort-loud handling :meth:`_note_transition` uses for
        edge violations: there is no legal way to recover from registering
        the same in-flight attempt twice.
        """
        rid = _request_id_of(obj)
        self._lifecycle.register(rid, initial=initial)
        self._live_items[rid] = obj
        return rid

    def _note_transition(
        self,
        request_id: str,
        from_state: ItemLifecycleState,
        to_state: ItemLifecycleState,
        *,
        live_obj: MergeRequest | SpeculativeItem | InflightEntry | None = None,
    ) -> None:
        """Best-effort-loud wrapper around :meth:`ItemLifecycle.transition`.

        NEVER raises — merge_queue.py is the #1-reliability file, and a
        mis-wired call site must never wedge the merger/verifier hot path
        (PRD design decision 4: invariants escalate loudly, degrade never).
        ``IllegalLifecycleTransition`` (unregistered request_id, an edge
        outside ``_LEGAL_TRANSITIONS``, or a stale *from_state* belief) is
        caught, logged at WARNING, and reported via a dedup'd L1 escalation
        (:func:`_alarm_illegal_lifecycle_transition`) instead of propagating.
        The registry state is left UNCHANGED on rejection (same contract as
        the wrapped ``transition()`` call).

        *live_obj*, when given, replaces ``_live_items[request_id]`` — used
        by call sites where the transition also changes the item's shape
        (e.g. a ``MergeRequest`` becoming a ``SpeculativeItem`` at merge
        time). Only applied on a SUCCESSFUL transition; omitted (``None``,
        the default) when the caller's existing ``_live_items`` entry is
        still the correct object (e.g. an in-place ``InflightEntry`` field
        mutation, such as ``verify_result``) or the object isn't tracked yet.
        """
        try:
            self._lifecycle.transition(request_id, from_state, to_state)
        except IllegalLifecycleTransition as exc:
            logger.warning(
                'ItemLifecycle: rejected transition for request_id=%s (%s -> %s): %s',
                request_id, from_state, to_state, exc,
            )
            _alarm_illegal_lifecycle_transition(
                self._escalation_queue, request_id, from_state, to_state, exc,
                event_store=self._event_store,
            )
            return
        if to_state in _RESTAMPED_STATES:
            self._note_verify_started(request_id)
        elif from_state in _RESTAMPED_STATES:
            self._phase_started.pop(request_id, None)
        if live_obj is not None:
            self._live_items[request_id] = live_obj

    def _live_request(self, request_id: str) -> MergeRequest | None:
        """The request behind *request_id*'s ``_live_items`` object, or None."""
        obj = self._live_items.get(request_id)
        return None if obj is None else _request_of(obj)

    def _retire_item(self, request_id: str) -> None:
        """Best-effort transition *request_id* to TERMINAL then drop it from
        ``_live_items``, ending the per-task lane state it carried.

        Safe to call on an already-TERMINAL or unregistered request_id —
        both are treated as nothing-left-to-retire (no :meth:`_note_transition`
        call) and the ``_live_items`` pop always runs so a stale reference is
        never leaked either way.
        """
        current = self._lifecycle.current(request_id)
        if current is not None and current != ItemLifecycleState.TERMINAL:
            self._note_transition(request_id, current, ItemLifecycleState.TERMINAL)
        retired = self._live_items.pop(request_id, None)
        if retired is None:
            return
        # A request's CAS retries travel on its item and its landing's cursor,
        # never on the worker, so a resubmission starts at zero by construction
        # (task 8525). Its batch state leaves the lane here (task 11051) unless
        # the journal keeps the request for the next start
        # (orchestrator/src/orchestrator/merge_lane/queue_store.py::survives_restart).
        request = _request_of(retired)
        if not survives_restart(request.result):
            self._batch_state.forget(request.request_id)

    def _note_requeue(
        self,
        request_id: str,
        live_obj: MergeRequest | SpeculativeItem | InflightEntry | None = None,
    ) -> None:
        """Best-effort transition *request_id* back to QUEUED at a requeue site
        (operator-halt abort-poll, pre-dispatch operator-halt, cascade
        downstream self-requeue — MQ-reliability kappa / task 2169).

        Reads the CURRENT registry state dynamically rather than a
        hardcoded *from_state*: these three sites sit downstream of the
        VERIFYING/DISPATCHING wiring landed by kappa's later steps, so
        during the additive rollout window the true current state may
        still be an earlier stage (e.g. AWAITING_VERIFY). No-ops silently
        (no :meth:`_note_transition` call, hence no WARNING/escalation)
        when *request_id* is unregistered — unlike the drain/pop
        chokepoints, an unregistered rid here is NOT itself a wiring-bug
        signal: several existing narrow unit tests exercise these requeue
        branches by constructing an item directly (bypassing the normal
        drain chokepoint), e.g.
        test_merge_queue_request_liveness.py::TestOperatorHaltRequeueNoFalseAlarm,
        which asserts zero escalations for exactly this call pattern.
        """
        current = self._lifecycle.current(request_id)
        if current is None:
            return
        self._note_transition(request_id, current, ItemLifecycleState.QUEUED, live_obj=live_obj)

    def _advance_contended_lease_streak(
        self, task_id: str, exc: BaseException,
    ) -> tuple[int, float]:
        """Advance the 3003 contended-lane defer streak for *task_id*.

        Returns ``(streak, elapsed_secs)`` — the number of consecutive defers
        including this one, and how long the unbroken streak has been running.
        The caller decides what to DO with them (the head path escalates the
        log at the crossing and caps out terminally; δ's chain walk only ever
        aborts), but both must move the SAME bookkeeping, or a task that
        defers alternately on the two paths would keep restarting its budget
        and the terminal cap could never be reached.

        Extracted verbatim from :meth:`VerifyDispatcher.run_inflight_verify`'s
        ``MergeVerifyLeaseContended``/``MergeVerifyLeaseHeld`` arm (task 3186,
        PRD δ) — a straight factoring with no flag argument, which is what the
        local extraction bar asks for.

        STALENESS FIRST (task 3003, review fix 2 + its amend).  Nothing
        guarantees a deferred request comes back through a defer arm at all: it
        can remerge into a conflict, be abandoned, or die at shutdown, and
        these dicts live for the whole orchestrator process (~8 h between fleet
        redeploys).  A gap since the last defer far larger than the defer
        cadence can explain therefore CLOSES the streak and starts a fresh one
        — otherwise one defer at T0 plus a single brief transient hours later
        would find the elapsed budget already blown and cap out on the FIRST
        defer of a new streak.
        """
        _defer_now = self._clock.monotonic()
        _waited = float(getattr(exc, 'wait_secs', 0.0) or 0.0)
        _prev_defer_at = self._contended_lease_last_defer_at.get(task_id)
        _streak_stale_after = max(
            self.CONTENDED_LEASE_STREAK_STALE_FLOOR_SECS,
            self.CONTENDED_LEASE_STREAK_STALE_FACTOR
            * max(self._verify_dispatch.CONTENDED_LEASE_DEFER_MIN_PERIOD_SECS, _waited),
        )
        if (
            _prev_defer_at is not None
            and _defer_now - _prev_defer_at > _streak_stale_after
        ):
            logger.info(
                'Task %s: %.0fs since its last contended-lane defer '
                '(> %.0fs) — that gap cannot be explained by the defer '
                'cadence, so the previous streak is closed and this defer '
                'starts a fresh one',
                task_id, _defer_now - _prev_defer_at, _streak_stale_after,
            )
            self._clear_contended_lease_streak(task_id)
        self._contended_lease_last_defer_at[task_id] = _defer_now
        _contended_streak = self._contended_lease_requeues.get(task_id, 0) + 1
        self._contended_lease_requeues[task_id] = _contended_streak
        # task 3003 (review fix 2): bound the streak in ELAPSED time. The
        # stamp marks the START of the unbroken streak (setdefault), so the
        # very first defer measures 0s and always defers.
        _streak_started_at = self._contended_lease_first_defer_at.setdefault(
            task_id, _defer_now,
        )
        return _contended_streak, _defer_now - _streak_started_at

    def _requeue_request(self, req: MergeRequest) -> None:
        """THE requeue recipe: put *req* back on ``_queue`` and re-arm both the
        ledger and the lifecycle registry, atomically (task 3204).

        The sole chokepoint for re-queuing an in-flight request — enforced by
        test_merge_queue_lifecycle_registry.py's
        ``TestRequeueRecipeHasASingleChokepoint``, which fails if any
        ``_queue.put_nowait`` or ``on_requeued`` call site appears outside this
        method. Its eleven requeue sites are the head-failure cascade's downstream
        self-requeue, the operator-halt mid-verify abort, the dead-verify
        no-progress abort, the ``MergeVerifyLeaseContended`` defer, the
        pre-dispatch operator/admission halt in :meth:`VerifyDispatcher.dispatch`, the
        admission-halted declared train in :meth:`_stand_down_train` (task 5371),
        the docs-lane request a halt held in :meth:`_hold_docs_request` or that
        was not docs-only in :meth:`_return_docs_request` (task 10996), those
        three being the MERGING -> QUEUED callers, a gate-rebased head
        whose worktree could not be made in :meth:`_rebased_head_worktree`
        (the one GATE_REVERIFY -> QUEUED caller, task 8525), and — task 3185,
        PRD γ, narrowed by task 3186, PRD δ — the deep-tip verify's two
        NON-ADOPTING exits in :meth:`VerifyDispatcher.run_inflight_verify`: the tip-FAIL exit
        and (review fix 3) the chain-arm ``except Exception`` exit. Those last
        two are the odd ones out in WHY they defer: the others are all
        "something went wrong, come back later", while these defer because the
        verdict is about the WRONG TREE. A tip verdict proves the cumulative
        tree, never any individual member's own subset tree — so a red tip
        names no culprit to blame (the fail arm) and an infra error is not a
        verdict about anyone at all (the error arm).

        Every site but the train, the two docs-lane sites and the rebased head
        requeues a built item, so it arrives through :meth:`_requeue_built_item`,
        which records that item's merge commit dead first (task 8933); those four
        call here directly.

        The tip-PASS exit used to be a third such caller and is NOT one any
        more: δ adopts there, because the cumulative tree that went green is a
        verified SUPERSET of every member of its chain, so the whole
        chain lands through :meth:`_finalize_inflight`'s in-order CAS walk.
        A future edit that re-adds a requeue on that arm would double-land the
        prefix — queued AND landed is exactly what this recipe's three effects
        exist to make impossible.

        Four effects, and all four are load-bearing:

        - **queue** — the request re-enters the pipeline through the normal
          drain. Its Future is deliberately left PENDING: a requeue is a DEFER
          for re-verify, not a resolution, and the waiter receives the outcome
          of the RE-dispatch.
        - **ledger** (MQ-invariants eta, task 1992) — dropping the entry is what
          stops this parked request ageing out into a stuck-request escalation
          while it sits on ``_queue``; the next ``on_dequeue`` re-arms it with a
          fresh clock.
        - **registry** (MQ-reliability kappa, task 2169) — mirror the re-arm
          onto the lifecycle registry. Task 3082 found this line MISSING at the
          dead-verify site, i.e. one requeue site of five moved the LEDGER
          without moving the REGISTRY, and proved two facts about it:

          (i)  ``live_obj=req`` is not decoration. :meth:`_note_transition`
               REPLACES ``_live_items[rid]`` with the MergeRequest, and
               ``_finalizing_head_entry()`` only counts ``InflightEntry``
               values — so it is that OBJECT SWAP, not the state change, that
               prevents a phantom finalize head.
          (ii) A registry left at VERIFYING makes ``MergeIntake.buffer_owned_request``
               treat the re-queued original as a re-entrant twin and hand it to
               the intake's re-entrant coalesce, which DROPS it — so the request
               never re-enters the pipeline at all.
        - **landing budget** (task 11061) — the request's kept landing-retry
          row is dropped, so its next landing starts afresh, as its re-merged
          item's ``cas_retries`` do. Only a process death mid-landing keeps the
          count for the next process.

        ATOMICITY. This method is deliberately a plain ``def`` containing no
        ``await``, so the four effects cannot be interleaved with anything:
        the merger loop's drain can never observe the request on ``_queue``
        while the registry still reads VERIFYING. Keeping it synchronous makes
        that guarantee structural rather than conventional — an ``async``
        helper that also owned the worktree teardown would re-introduce an
        await boundary inside the exact sequence task 3082 closed. The
        ``TestRequeueRequestHelperContract`` unit tests pin the sync-ness and
        the queue, ledger and registry effects.

        Deliberately NOT owned here, and left at each call site:

        - the worktree step. It is non-adjacent at three of the five sites (the
          dead-verify branch releases ~60 lines earlier, shared with the
          busy-loop-capped branch; the lease-contended defer releases, then
          sleeps out its backoff, and only then requeues), and the sites use
          different functions — :meth:`_release_or_cleanup` with a ``spec_warm``
          flag at three, :meth:`_cleanup_owned_merge_worktree` under
          ``contextlib.suppress`` at one, none at the cascade.
        - the ``InflightStatus.REQUEUED`` / ``REQUEUED_PREDISPATCH`` return
          sentinel, which differs per site.
        """
        self._queue.put_nowait(req)
        self._request_ledger.on_requeued(req.request_id)
        self._note_requeue(req.request_id, live_obj=req)
        self._landing_retries_spent.pop(req.request_id, None)

    async def _vacate_inflight_entry(
        self, entry_slot: InflightEntrySlot | None, status: InflightStatus,
    ) -> None:
        """Release the host lease of the entry in *entry_slot* and stamp
        *status* on it (task 4582): a verify that drops or requeues its request
        leaves no corpse on a host, in the frozen prefix or in ``snapshot()``.

        A release that raises leaves the entry un-vacated, lease and all, for
        finalize to release; ``entry_slot is None`` (a direct-call test) leaves
        it to finalize too.
        """
        if entry_slot is None:
            return
        entry = entry_slot.entry
        if entry is None:
            logger.warning(
                'vacate %s: _dispatch_item never filled the entry slot; the '
                'lease is left to finalize', status,
            )
            return
        if entry.lease is not None:
            try:
                await self._cancel_and_release_tracked(entry.lease)
            except Exception:
                logger.warning(
                    'vacate %s for %s: lease release failed; the entry stays '
                    'un-vacated and finalize retries the release',
                    status, entry.item.request.task_id, exc_info=True,
                )
                return
            entry.lease = None
        entry.status = status

    async def _requeue_voided_known_red_pass(self, entry: InflightEntry, vr: InflightVerifyResult) -> None:
        """Give back the worktree of a pass whose known-red cover cleared before its advance,
        and requeue its request unblamed: no outcome, no status write (K6, task 12439)."""
        logger.info(
            'Task %s: a known-red check this pass passed over has cleared; requeuing it unblamed',
            entry.item.request.task_id,
        )
        handed_wt, handed_warm = self._handed_back_worktree(entry, vr)
        await self._release_or_cleanup(handed_wt, spec_warm=handed_warm)
        self._requeue_built_item(entry.item)

    async def _requeue_from_verify(
        self, item: RealMergeItem, entry_slot: InflightEntrySlot | None,
    ) -> None:
        """Vacate the entry as REQUEUED, then :meth:`_requeue_built_item`.

        No await separates the two, so a cancel landing during the release
        skips the requeue and leaves the request to the canceller.
        """
        await self._vacate_inflight_entry(entry_slot, InflightStatus.REQUEUED)
        self._requeue_built_item(item)

    async def _drop_from_verify(
        self, item: RealMergeItem, entry_slot: InflightEntrySlot | None,
    ) -> None:
        """Vacate the entry as DROPPED, record its commit abandoned, then
        retire *item*'s request_id."""
        await self._vacate_inflight_entry(entry_slot, InflightStatus.DROPPED)
        self._record_abandoned_item(item)
        self._retire_item(item.request.request_id)

    async def _bench_from_verify(
        self, entry_slot: InflightEntrySlot | None, exc: RunnerUnavailable,
    ) -> None:
        """Bench the host of the entry in *entry_slot* for *exc* and free its
        slot (task 7266).

        The verify benches its own host as a dropping or requeuing verify
        vacates its own entry (task 4582), and reads the lease from the entry
        just as :meth:`_vacate_inflight_entry` does.  The entry keeps its
        ``_inflight`` place for its in-order finalize; ``lease = None`` is what
        tells finalize, the cascade and ``stop()`` the bench and release are
        done.  Recorded before the slot is freed, so it is never FREE untracked.
        """
        entry = entry_slot.entry if entry_slot is not None else None
        if entry is None or entry.lease is None or self._host_allocator is None:
            return
        self.bench_unavailable_runner(entry.lease.name, exc)
        await self._host_allocator.quarantine_and_release(entry.lease)
        entry.lease = None

    async def _verify_releasing_at_verdict(
        self,
        verify: Callable[[], Awaitable[InflightVerifyResult]],
        entry_slot: InflightEntrySlot,
    ) -> InflightVerifyResult:
        """Run *verify*, then release its host at the verdict (task 8526).

        *verify* is called inside this task, so a task cancelled before its
        first step leaves no never-awaited verify coroutine behind.  A raise
        or a cancellation releases nothing: the canceller owns the lease.
        """
        vr = await verify()
        await self._release_lease_at_verdict(entry_slot, vr)
        return vr

    async def _release_lease_at_verdict(
        self, entry_slot: InflightEntrySlot, vr: InflightVerifyResult,
    ) -> None:
        """Free the host of the entry in *entry_slot* once *vr* is a verdict
        and the entry sits behind the ``_inflight`` head.

        The entry keeps its ``_inflight`` place for its in-order landing, as
        VERIFIED_PENDING_LANDING.  The head keeps its lease to its finalize,
        which follows at once: a head whose CAS meets a moved main holds it
        through its parked gate, which keeps the host for its rebased head.
        A verdict in the persistent merge lane keeps its lease too: that
        singleton is where its landing still runs, and the held local lease
        is what serializes it.  A DROPPED, REQUEUED or RUNNER_UNAVAILABLE
        exit has already vacated or benched it.  The lease is cleared before
        the release, so no finalize, cascade or ``stop()`` releases it again.
        """
        entry = entry_slot.entry
        if (
            vr.status is not None or entry is None or entry.lease is None
            or self._host_allocator is None or not self._behind_inflight_head(entry)
            or (vr.merge_wt is not None and self._git_ops.is_persistent_merge_lane(vr.merge_wt))
        ):
            return
        await self._host_allocator.release(entry.release_lease_at_verdict())

    def _behind_inflight_head(self, entry: InflightEntry) -> bool:
        """Whether *entry* sits behind the ``_inflight`` head.

        A head popped for its finalize is not counted, so the entry then at
        ``_inflight[0]`` keeps its host through its own finalize.
        """
        return any(e is entry for e in itertools.islice(self._inflight, 1, None))

    # ── task 3204 sweep: two neighbouring candidates, deliberately REJECTED ──
    # Recorded here because this is where a future author would be tempted.
    # The bar an extraction had to clear: (a) 3+ genuinely identical
    # occurrences, (b) a silently-violable ordering/pairing/completeness
    # constraint, (c) no new flag argument, (d) provably unchanged under
    # existing coverage.
    #
    # 1. The `InflightVerifyResult(outcome=None, merge_wt=None,
    #    status=InflightStatus.REQUEUED)` triple returned by the operator-halt
    #    abort, the dead-verify abort and the lease-contended defer. Three
    #    occurrences, so it clears (a) — but it FAILS (b): it is a dataclass
    #    construction with no ordering or pairing constraint. A wrong `status`
    #    is a single-field mistake, and it is already caught downstream at the
    #    `_finalize_inflight` chokepoint by task 3082's
    #    TestRequeuedSentinelNeverRecordedAsFinalizing and
    #    TestSentinelExitLeavesNoLiveItemsResidue. Extracting it would buy a
    #    constructor indirection for cosmetic gain.
    #
    # 2. The stop()-drain trio "cleanup merge_wt -> cancel_and_release lease ->
    #    release permit", which appears in both stop() drain paths and in the
    #    head-failure cascade. FAILS (a) outright: the three blocks are
    #    similar-LOOKING, not identical. The cascade releases the lease BEFORE
    #    cleaning the worktree, and additionally clears `_entry.lease` so the
    #    `_finalize_inflight` chokepoint cannot re-issue a non-idempotent
    #    remote `cancel_and_release` (task 2160/eta). Folding them together
    #    would have to encode that ordering difference as a flag, failing (c)
    #    as well.

    def _advance_if_at(
        self,
        request_id: str,
        from_state: ItemLifecycleState,
        to_state: ItemLifecycleState,
        *,
        live_obj: MergeRequest | SpeculativeItem | InflightEntry | None = None,
        tolerate: frozenset[ItemLifecycleState] = frozenset(),
    ) -> bool:
        """Shared re-entry-tolerant forward-hop primitive (task 2852 /
        SHARPER RCA option B): fire ``from_state -> to_state`` for
        *request_id* iff the registry's CURRENT state actually equals
        *from_state*; otherwise tolerate a benign no-op — but ONLY when
        *current* is a caller-named, already-reasoned-about downstream state
        for this hop — instead of routing a stale/hardcoded *from_state*
        into :meth:`_note_transition`'s rejection-and-escalation path.

        Mirrors :meth:`_note_requeue`'s read-``current()``-first discipline
        (the pattern the SHARPER RCA endorses): both offender call sites —
        ``_finalize_inflight`` (VERIFYING -> FINALIZING) and
        ``MergeIntake.buffer_owned_request`` (QUEUED -> LANE_BUFFERED) — previously
        hardcoded *from_state* and let a duplicate/re-entrant driver that
        touches a request_id already deep in the pipeline hit
        ``IllegalLifecycleTransition`` and fire a dedup'd
        ``merge_lifecycle_transition_rejected`` L1 escalation. Once
        recognized here, that divergence is HANDLED and benign, so it is
        logged loudly at WARNING — NOT escalated (escalating would
        re-introduce the exact noise this primitive removes).

        *tolerate* names the ADDITIONAL registry states — besides
        *from_state* itself — that the caller has confirmed are benign
        already-advanced duplicates for THIS hop (e.g. `_finalize_inflight`
        passes the states it documents as a tolerated double-finalize:
        FINALIZING/MERGING/GATE_REVERIFY/TERMINAL). Defaults to empty, so a
        caller that does not opt in keeps the strict pre-existing behavior
        (any mismatch escalates).

        A *current* that is neither *from_state* nor a member of *tolerate*
        is deliberately NOT assumed benign — amendment review (task 2852)
        flagged that treating EVERY mismatch as tolerable would also swallow
        the opposite pathology: a genuinely earlier/off-path *current* (a
        real wiring/ordering bug), which the pre-existing hardcoded-from_state
        call would have surfaced as a loud escalation. A generic "is current
        downstream of from_state" graph check cannot substitute for the
        explicit allowlist here: ``_LEGAL_TRANSITIONS`` has legal backward/
        lateral edges (the VERIFYING/DISPATCHING -> QUEUED requeue bounces,
        the DISPATCHING <-> REDISPATCH_PARKED redispatch loop, the
        VERIFYING <-> GATE_REVERIFY / GATE_REVERIFY <-> FINALIZING loops, the
        MERGING <-> DISPATCHING cascade-remerge edges) that put almost every
        non-TERMINAL state in one strongly-connected component — "reachable
        forward from from_state" would therefore tolerate nearly anything,
        defeating the point. So an untolerated mismatch falls through to
        :meth:`_note_transition` with the ORIGINAL *from_state*/*to_state*
        pair, exactly as before this helper existed: ``ItemLifecycle.
        transition``'s own current-mismatch check raises, and the existing
        best-effort-loud handling fires the escalation.

        Returns True iff the transition fired (delegated to
        :meth:`_note_transition`, so still best-effort-loud against a
        genuine registry/edge violation); False on a no-op — the registry is
        left completely untouched in that case (no :meth:`_note_transition`
        call at all) whether the no-op was tolerated (in *tolerate*) or is
        about to be escalated by the fall-through below.
        """
        current = self._lifecycle.current(request_id)
        if current == from_state:
            self._note_transition(request_id, from_state, to_state, live_obj=live_obj)
            return True
        if current in tolerate:
            logger.warning(
                'ItemLifecycle: skipping re-entrant %s->%s for request_id=%s; '
                'registry already at %s (tolerated benign no-op, NOT escalated)',
                from_state, to_state, request_id, current,
            )
            return False
        # current is neither from_state nor a caller-tolerated downstream
        # state for this hop — do NOT assume this is a harmless duplicate.
        # Fall through with the ORIGINAL from_state so
        # ItemLifecycle.transition's own current-mismatch check raises and
        # _note_transition's best-effort-loud handling escalates, exactly as
        # it did before this helper existed — a genuinely earlier/off-path
        # state is a real wiring/ordering bug, not a tolerated re-entrant
        # duplicate.
        self._note_transition(request_id, from_state, to_state, live_obj=live_obj)
        return False

    def _entry_phase(self, entry: InflightEntry) -> str:
        """Return *entry*'s current phase, derived from the ItemLifecycle
        registry rather than a stored field (merge-queue-reliability PRD
        scope-4 lambda / task 2173 step-4).

        Falls back to ``'verifying'`` when the entry's request is not
        registered in ``self._lifecycle``. ``InflightEntry`` no longer
        carries a ``phase`` field at all (deleted by task lambda / task 2173
        step-6) — this constant fallback simply preserves the pre-deletion
        ``infl.phase or 'verifying'`` default: every production
        ``_inflight`` entry is registered via ``_inflight_append``, so the
        fallback is defensive-only and never the hot path — it only matters
        for narrow unit tests that construct an ``InflightEntry`` without
        registering it.

        The fallback deliberately still returns a *qualifying* phase
        (rather than a fail-safe sentinel outside
        ``{'verifying', 'gate_reverify', 'finalizing'}``) so it keeps
        matching the pre-deletion default for those narrow unit tests
        exactly (task 2173 amendment review, esc-2173-reviewer_comprehensive:
        a non-qualifying sentinel would flip several existing
        registration-skipping ``_finalizing_head`` tests from included to
        excluded). Since this path is defensive-only in production, it logs
        at DEBUG on every hit so a future wiring regression that reaches it
        is at least observable rather than silently masquerading as a
        genuinely-verifying/frozen head.
        """
        state = self._lifecycle.current(entry.item.request.request_id)
        if state is not None:
            return state.value
        logger.debug(
            'Entry for request %s has no ItemLifecycle registry entry; '
            'falling back to phase=%r. Defensive-only in production — every '
            '_inflight entry is registered via _inflight_append, so this '
            'normally only fires from a narrow unit test that constructs an '
            'InflightEntry without registering it. If seen outside tests, '
            'it signals a lifecycle-registration wiring regression.',
            entry.item.request.request_id,
            'verifying',
        )
        return 'verifying'

    def _finalizing_head_entry(
        self, inflight_ids: set[str] | None = None,
    ) -> InflightEntry | None:
        """Return the popped-for-finalize ``InflightEntry`` still tracked in
        ``_live_items``, if any (merge-queue-reliability PRD scope-4 kappa-b
        / task 2435).

        ``_verifier_loop`` pops the head off ``self._inflight`` via
        ``popleft()`` once its verify is done (or, in the shutdown-sentinel
        drain, before awaiting it) and then runs ``_finalize_inflight`` —
        during that window the entry is off the deque
        but still tracked in ``_live_items`` (registry-non-terminal, per the
        deferred VERIFYING -> FINALIZING hop documented at the top of
        ``_finalize_inflight``). The ordering invariant (at most one entry
        mid-finalize at a time) makes this uniquely identifiable: the sole
        ``_live_items`` ``InflightEntry`` whose request_id is absent from the
        ``_inflight`` deque.  A head parked on its gate re-verify (task 6155)
        is back at the front of the deque between its finalize calls, so it
        is found there rather than here while its gate runs.

        task 3082: that window is now bounded on EVERY exit, not just the ones
        that finalize — ``_finalize_inflight``'s DROPPED and REQUEUED sentinel
        exits dispose of the entry explicitly rather than relying on a caller
        to retire it later (see that method's docstring, SENTINEL
        DISPOSITION). Before that fix both exits returned with the
        ``InflightEntry`` still in ``_live_items``, so this method returned a
        PHANTOM finalize head for the rest of the process lifetime —
        mis-reporting ``head_of_line``/``verify_in_progress``, injecting a
        stale lease into ``snapshot()``'s ``occupancy.by_host`` for an
        actually-free host, and (the latent wedge) keeping a DEAD merge commit
        at the :meth:`frozen_prefix_tip`, since
        :meth:`_frozen_inflight_entries` then counted this head as frozen on
        its phase alone.  Task 5302 added the liveness half of that test
        (the vacated filter in :meth:`_frozen_inflight_entries`), so a vacated
        head is not frozen.

        *inflight_ids*, if given, is used verbatim instead of re-deriving
        ``{e.item.request.request_id for e in self._inflight}``. Callers
        that already materialized that set for their own purposes (e.g.
        :meth:`_rendered_inflight`, over the occupying entries it renders) can
        pass it to avoid a second O(inflight) pass over the same deque
        within a single call; callers without one (e.g.
        :meth:`_frozen_inflight_entries`) simply omit it.

        Replaces the deleted ``_finalizing_head`` field — reused by
        :meth:`snapshot`'s section 0 / occupancy / verify_in_progress, and by
        :meth:`_frozen_inflight_entries` (task 2435 step-6), so every reader
        shares one derivation instead of a second bespoke reconstruction.

        The candidates come from :meth:`_finalize_head_candidates`. If it
        finds more than one, a WARNING is logged so the regression is
        observable instead of silently reporting an arbitrary entry as THE
        finalize head. The first candidate (in ``_live_items`` iteration
        order) is still returned, fail-safe.

        Returns ``None`` when nothing is mid-finalize (the common case).
        """
        candidates = self._finalize_head_candidates(inflight_ids)
        if not candidates:
            return None
        found, *extras = candidates
        if extras:
            logger.warning(
                'Invariant violation: %d extra InflightEntry object(s) in '
                '_live_items absent from _inflight beyond the expected '
                'single finalize head (chosen=%s, extra=%s) — the '
                '"at most one mid-finalize" ordering invariant no longer '
                'holds. Returning the first found, fail-safe.',
                len(extras),
                found.item.request.request_id,
                [e.item.request.request_id for e in extras],
            )
        return found

    def _finalize_head_candidates(
        self, inflight_ids: set[str] | None = None,
    ) -> list[InflightEntry]:
        """Every ``InflightEntry`` in ``_live_items`` whose request_id is absent
        from *inflight_ids* (derived from ``_inflight`` when ``None``) and whose
        registry state is not TERMINAL, in ``_live_items`` iteration order.

        The single derivation of a finalize-head candidate (task 3235), shared
        by :meth:`_finalizing_head_entry` and
        :meth:`_check_phantom_finalize_heads`.

        The at-most-one ordering invariant documented on
        :meth:`_finalizing_head_entry` is NOT enforced elsewhere, so this
        scans the full ``_live_items`` mapping rather than short-circuiting on
        the first match: more than one candidate means that invariant has been
        violated (e.g. by a future change to registration ordering).

        A candidate is also skipped if its registry state has already
        advanced to TERMINAL — e.g. a terminal-but-not-yet-retired window a
        future edit could introduce between the terminal transition and
        ``_retire_item``'s ``_live_items`` pop. Today the two are synchronous
        (single asyncio loop) so this never fires, but the guard mirrors the
        explicit TERMINAL exclusion in :meth:`ItemLifecycle.non_terminal_items`
        (the snapshot registry-census loop's source) so both derivations of
        "non-terminal" stay consistent even if that window is ever
        introduced.
        """
        if inflight_ids is None:
            inflight_ids = {e.item.request.request_id for e in self._inflight}
        return [
            obj for rid, obj in self._live_items.items()
            if isinstance(obj, InflightEntry)
            and rid not in inflight_ids
            and self._lifecycle.current(rid) != ItemLifecycleState.TERMINAL
        ]

    def _resolve_merging_requests(self, outcome: MergeOutcome) -> None:
        """Resolve the Future of every ``_live_items`` request still at
        registry MERGING with *outcome* (merge-queue-reliability PRD scope-4
        kappa-b / task 2435).

        :meth:`stop`'s backstop for a merger loop that has not exited within
        its wait. Reads only the registry / ``_live_items``, since :meth:`stop`
        cannot see the merger loop's locals. Resolve-only, never retire: the
        merger may still be mid-iteration on the request, and the verifier's
        dispatch-time re-merge also holds a request at MERGING; a retire here
        would turn their later transition out of MERGING into an
        illegal-transition alarm. The merger's own exits end what they hold
        through :meth:`_end_merging_requests` (task 7494).

        A MergeRequest sits at registry MERGING while the merger loop holds
        it mid-processing — between the dequeue-time LANE_BUFFERED -> MERGING
        transition and the eventual hand-off to AWAITING_VERIFY — or while a
        verifier dispatch re-merges it
        (``orchestrator/src/orchestrator/merge_lane/verify_dispatch.py::VerifyDispatcher._remerge_stale``),
        so ``isinstance(obj, MergeRequest)`` narrowed by the MERGING state
        check identifies those windows; a MergeRequest
        resident in ``_live_items`` at any OTHER non-terminal state (QUEUED,
        LANE_BUFFERED, ...) is deliberately left alone — stop()'s own
        queue/buffer drains resolve those.

        Silently skips any matching request whose Future is already done —
        the same double-resolution guard the field-based check used.
        """
        for rid, obj in list(self._live_items.items()):
            if (
                isinstance(obj, MergeRequest)
                and self._lifecycle.current(rid) == ItemLifecycleState.MERGING
                and not obj.result.done()
            ):
                obj.result.set_result(outcome)

    def _end_merging_requests(
        self, outcome: MergeOutcome, held: Iterable[MergeRequest | None],
    ) -> None:
        """End each request in *held* still at registry MERGING: resolve it
        with *outcome* unless it is already decided, and retire it either way.

        The merger loop's own exits only (task 7494): its two failure arms,
        for the iteration's request, and its outer ``finally``, once the loop
        has exited. The merger loop is what moves a request out of its
        MERGING, so nothing will move these again; left registered, each
        stays listed 'merging' with a live waiter for the life of the
        process, counted in depth and the restart drain and refused by
        ``merge_cancel``. *held* is what that loop itself holds, not a
        registry scan, because a verifier dispatch-time re-merge also holds a
        request at MERGING and moves it on afterwards
        (:meth:`_resolve_merging_requests` says why that must not be retired).
        """
        for req in held:
            if (
                req is not None
                and self._lifecycle.current(req.request_id) == ItemLifecycleState.MERGING
            ):
                self._resolve_or_drop_abandoned(req, outcome)

    # ── β host allocator ──────────────────────────────────────────────────

    def ensure_host_allocator(self, config: OrchestratorConfig) -> HostAllocator:
        """The lane's public build-or-fetch of its worker-lifetime HostAllocator, from *config*.

        The harness calls it before the first merge (task 6670) so a task-path
        bench lands on a managed host, with the unreachability thresholds read
        from *config*, and ``task_held_by`` shows in the snapshot.  That call
        is ``Harness._start_merge_worker``'s, at worker start, and it is made
        only when a deployed sha is set: without one no remote verify runs.
        Idempotent; it forwards to :meth:`_ensure_host_allocator`.
        """
        return self._ensure_host_allocator(config)

    def resume_drift_check(self, config: OrchestratorConfig) -> asyncio.Task[None] | None:
        """Start the legs a persisted drift check still owes, as at startup (task 11001).

        Returns at once with the legs' task, or None when none are owed; the
        legs run in the background and wait for their hosts' slots.  The
        harness calls it once the lane is running.
        """
        return self._drift.resume(config)

    def _ensure_host_allocator(self, config: OrchestratorConfig) -> HostAllocator:
        """Lazily build and cache the worker-lifetime HostAllocator.

        Built on first use.  Normally that is the harness, through
        :meth:`ensure_host_allocator`, whose docstring says when it calls it
        (task 6670).  Failing that, it is built lazily from the first
        MergeRequest's config; config is not an ``__init__`` argument.  The allocator is built once and reused for
        the worker's lifetime so RemoteRunner instances are CACHED — enabling
        the ``_last_pushed_main_sha`` dedup across consecutive calls.

        Stable cwd: objects are shared across worktrees so the merge-sha push
        is valid from ``git_ops.project_root`` regardless of which worktree
        built the merge commit.

        Caching assumption: ``config.enabled_verify_runners`` (and therefore
        the resolved remote set) is assumed stable for the worker's lifetime.
        If a later MergeRequest carries a different runner list the cached
        allocator silently keeps the set it was first built from, which may be
        the harness's config rather than a MergeRequest's — this is acceptable
        because worker lifetime maps to a single scheduler dispatch session,
        within which runner configuration does not change.

        None-safe: when ``git_ops`` has no ``project_root`` the allocator is
        built transiently (no cache) with an empty remote list so that a later
        call, once ``project_root`` is available, produces the fully-populated
        cached allocator rather than re-using an empty one.

        :meth:`HostQuarantine.allocator_over` builds it over the lane's one
        quarantine set, shared by reference, so RunnerUnavailable benches and
        land-time cross-check divergence quarantines share one source of
        truth.  The drift check benches no host, and nothing persists the set
        across a process restart.

        The remotes are the constructor's ``remote_runners`` when it was given
        them, and are built from *config* otherwise.
        """
        if self._host_allocator is not None:
            return self._host_allocator
        project_root = getattr(self._git_ops, 'project_root', None)
        if project_root is not None:
            remotes = list(self._remote_runners) if self._remote_runners is not None else (
                self._host_quarantine.remote_runners_from(config, project_root)
            )
            self._host_allocator = self._host_quarantine.allocator_over(remotes)
            # Copy config knobs so operator config drives production while
            # __init__ defaults keep bare-worker tests green (mirrors
            # _heartbeat_interval_s precedent).
            self._host_quarantine.adopt_config(config)
            self._reprobe_interval_s = config.verify_host_reprobe_interval_s
            return self._host_allocator
        # project_root unavailable: return a transient empty-remote allocator
        # without caching so a subsequent call with project_root set builds the
        # fully-populated instance.
        return self._host_quarantine.allocator_over([])

    @property
    def timing_budgets(self) -> LaneTimingBudgets:
        """The lane timing budgets this worker was started with (INV-16)."""
        return self._timing

    @property
    def verify_dispatch(self) -> VerifyDispatcher:
        """The lane's verify dispatcher: its verifies, their tuning and counts."""
        return self._verify_dispatch

    def _compose_verify_dispatch(self) -> VerifyDispatcher:
        """Build the dispatcher over ports that re-read this worker on every call."""
        return VerifyDispatcher(
            timing=self._timing,
            git_ops=lambda: self._git_ops,
            host_allocator=lambda config: self._ensure_host_allocator(config),
            clock=self._clock,
            verifier=self._verifier,
            halt=self._halt_state,
            lane_context=LaneVerifyContext(
                retry_budgets=lambda: VerifyRetryBudgets(
                    timeouts=self._post_merge_verify_timeouts,
                    enospc_retries=self._post_merge_verify_enospc_retries,
                    narrowed_retries=self._post_merge_verify_narrowed_retries,
                    max_timeouts=self.MAX_POST_MERGE_VERIFY_TIMEOUTS,
                    max_enospc=self.MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES,
                    max_narrowed=self.MAX_POST_MERGE_VERIFY_NARROWED_RETRIES,
                ),
                event_store=lambda: self._event_store,
                escalation_queue=lambda: self._escalation_queue,
                quarantine_divergent=self._host_quarantine.quarantine_divergent,
                halt_hook=lambda reason: self.operator_halt(reason),
                dry_run_handles=lambda: self._dry_run_handles,
                main_health_probe=self._main_health_probe_handles,
                known_red=lambda: self._known_red,
            ),
            custody=DispatchCustody(
                request_abandoned=lambda req: self._request_abandoned(req),
                note_verify_completed=lambda out, slot, lease: self._note_verify_completed(
                    out, slot, lease,
                ),
                teardown_verify_task=lambda *args, **kwargs: self._teardown_verify_task(
                    *args, **kwargs,
                ),
                drop_from_verify=lambda item, slot: self._drop_from_verify(item, slot),
                requeue_from_verify=lambda item, slot: self._requeue_from_verify(item, slot),
                bench_from_verify=lambda slot, exc: self._bench_from_verify(slot, exc),
                bench_unavailable_runner=lambda name, exc: self.bench_unavailable_runner(name, exc),
                adopt_contained_entries=lambda slot, vouch: self._adopt_contained_entries(
                    slot, vouch,
                ),
                admission_halted=lambda: self.is_admission_halted,
                requeue_built_item=lambda item: self._requeue_built_item(item),
                retire_item=lambda rid: self._retire_item(rid),
                record_abandoned_item=lambda item: self._record_abandoned_item(item),
                note_transition=lambda rid, before, after, live: self._note_transition(
                    rid, before, after, live_obj=live,
                ),
                release_at_verdict=lambda verify, slot: self._verify_releasing_at_verdict(
                    verify, slot,
                ),
            ),
            frontier=VerifyFrontier(
                has_inflight_verify=lambda: any(e.in_verify_frontier for e in self._inflight),
                frontier_depth=lambda: self._verify_frontier_depth(),
                frontier_base_commits=lambda: self._frontier_base_commits(),
                verify_base_divergence=lambda item, main: (
                    self._verify_base_divergence_at_dispatch(item, main)
                ),
                live_trees=lambda: self._live_tested_trees(),
            ),
            chain_planning=ChainPlanning(
                probe_placement=lambda item: self._probe_verify_placement(item),
                deep_chain_placement=lambda item, depth, is_local: self._deep_chain_placement(
                    item, frontier_depth=depth, verify_is_local=is_local,
                ),
                build_planned_chain=lambda item, plan: self._build_planned_chain(item, plan),
                decide_successor_base=lambda slot: self._decide_lookahead(slot.entry),
                note_verdict=self._note_verdict,
                send_alone=lambda rid: self._batch_state.verify_alone(
                    [rid], red_set=None, reason=AloneReason.VERIFY_RAISED,
                    scanning=self._scan_queue.scanning,
                ),
                end_chain_reservation=lambda rid: self._end_chain_reservation(
                    rid, all_landed=False,
                ),
            ),
            permits=SpeculationPermits(
                release_cap_permit=lambda permit: self._merge_ahead_ledger.release(permit),
                release_permit=lambda permit: self._speculation_ledger.release(permit),
            ),
            remerge=DispatchRemerge(
                previous_failed=lambda: self._n_failed,
                claim_remerge_base=lambda item, main, permit: self._claim_remerge_base(
                    item, main, permit,
                ),
                emit_stale_discard=lambda task_id, reason, anchor: self._emit_speculative(
                    EventType.speculative_discard, task_id, reason=reason, **anchor.to_wire(),
                ),
                remerge=lambda item, claim: self._remerge_built_item(item, claim=claim),
                dispatch_anchor=lambda item, main: self._dispatch_anchor(item, main),
            ),
            main_tip=MainTip(
                main_sha_or_empty=lambda reader: self._main_sha_or_empty(reader),
                note_main_sha=lambda sha: self._intake.note_main_sha(sha),
            ),
            dead_bases=DeadBases(
                has_dead_bases=lambda: bool(self._dead_base_commits),
                chain_dead_link=lambda item, main: self._chain_dead_link(item, main),
                emit_dead_base_discard=lambda req, item, dead, point, anchor: (
                    self._emit_dead_base_discard(req, item, dead, point=point, anchor=anchor)
                ),
                record_item_commit_dead=lambda item, site, notify: self._record_item_commit_dead(
                    item, site, notify_merger=notify,
                ),
            ),
            merger=MergerAnchor(
                notify_merger_of_dead=lambda shas: self._notify_merger_of_dead(shas),
                reanchor_merger_on=lambda dead, replacement: self._reanchor_merger_on(
                    dead, replacement,
                ),
            ),
            worktrees=DispatchWorktrees(
                cleanup_owned=lambda wt: self._cleanup_owned_merge_worktree(wt),
                release_or_cleanup=lambda wt, spec_warm: self._release_or_cleanup(
                    wt, spec_warm=spec_warm,
                ),
                deregister_owned=lambda wt: self._deregister_owned_merge_worktree(wt),
                owned=lambda: set(self._owned_merge_worktrees),
            ),
            contention=LeaseContention(
                advance_streak=lambda task_id, exc: self._advance_contended_lease_streak(
                    task_id, exc,
                ),
                clear_streak=lambda task_id: self._clear_contended_lease_streak(task_id),
                next_cap_out=lambda: self._next_contended_lease_cap_out(),
            ),
        )

    def bench_unavailable_runner(self, name: str, exc: RunnerUnavailable) -> None:
        """Bench remote *name* for *exc*: the ``on_unavailable`` sink pools, drift and trains hold."""
        self._host_quarantine.bench(name, exc)

    async def clear_host_quarantine(self, name: str) -> dict[str, Any]:
        """The operator clear (escalation tool ``clear_verify_host_quarantine``): :meth:`HostQuarantine.clear`."""
        return await self._host_quarantine.clear(name)

    async def sweep_verify_hosts(self) -> None:
        """One reprobe-loop iteration, run now: :meth:`HostQuarantine.sweep` at the worker clock's now."""
        await self._host_quarantine.sweep(self._clock.now())

    # ── owned-worktree liveness ledger ───────────────────────────────────

    def _register_owned_merge_worktree(self, wt: Path | None) -> None:
        """Add *wt* to the liveness ledger.

        No-ops for None and for the persistent warm worktree
        (PERSISTENT_MERGE_WORKTREE_NAME = '_merge-verify'): the persistent
        worktree is reset-in-place and already exempt from reaper scans
        (git_ops.py:2075), so touching it would be meaningless.
        The guard is also defence-in-depth against accidental registration.

        Also memoises *wt*'s resolved string (task 3148) so
        :meth:`snapshot`'s ``owned_merge_worktrees`` key needs no filesystem
        I/O.  This is the right place to pay for it: registration happens once
        per merge worktree, on a path that has just been created on disk,
        while snapshot() runs on every heartbeat tick.  An unresolvable path
        falls back to its literal string rather than being dropped — the
        ledger must never silently lose an entry it is heartbeating.
        """
        if wt is None or wt.name == PERSISTENT_MERGE_WORKTREE_NAME:
            return
        self._owned_merge_worktrees.add(wt)
        try:
            self._owned_merge_wt_keys[wt] = str(wt.resolve())
        except OSError:
            self._owned_merge_wt_keys[wt] = str(wt)

    def _deregister_owned_merge_worktree(self, wt: Path | None) -> None:
        """Remove *wt* from both ledger sets (idempotent).

        Also drops its memoised resolved key (task 3148) so the memo can never
        outlive the ledger entry it describes.
        """
        if wt is None:
            return
        self._owned_merge_worktrees.discard(wt)
        self._owned_merge_wt_keys.pop(wt, None)
        self._merge_wt_touch_warned.discard(wt)

    async def _cleanup_owned_merge_worktree(self, wt: Path | None) -> None:
        """Deregister *wt* then clean it up from disk.

        Deregister-before-cleanup ensures a failed git cleanup cannot
        immortalise a ledger entry (PRD §3 / design decision).

        WHICH ONE DO I CALL? This is the COLD path. Call it directly only when
        the caller owns a cold/ephemeral worktree and has no ``spec_warm`` value
        in scope; any site that may hold a warm ``_spec-`` lane must call
        :meth:`_release_or_cleanup` instead, which is a strict superset and
        delegates here for the cold case. See that method's docstring for the
        full rule and why the two were deliberately NOT unified (task 3204).
        """
        self._deregister_owned_merge_worktree(wt)
        if wt is not None:
            await self._git_ops.cleanup_merge_worktree(wt)

    async def _release_or_cleanup(
        self, merge_wt: Path | None, *, spec_warm: bool
    ) -> None:
        """Route worktree cleanup: release a warm _spec- lane or run cold cleanup.

        A single shared helper for every cleanup site that may hold a warm
        spec lane, preventing drift.

        When ``spec_warm=True`` and ``merge_wt`` is not None, the lane is a
        member of ``spec_warm_lane_pool`` and must be RELEASED back to FREE
        (retaining target/ for the next assignment) rather than removed from
        disk.  Cold/ephemeral fallback paths (``spec_warm=False``) delegate to
        ``_cleanup_owned_merge_worktree`` which deregisters the ledger entry
        and calls ``git worktree remove``.

        INVARIANT (task 3148): *neither* branch may return with ``merge_wt``
        still in ``_owned_merge_worktrees``.

        WHICH ONE DO I CALL? (task 3204 sweep outcome.) The split between this
        method and :meth:`_cleanup_owned_merge_worktree` is SEMANTIC, not
        incidental, so the selection rule is:

        - ANY site that may hold a warm ``_spec-`` lane — i.e. that has a
          ``spec_warm`` flag in scope — must call ``_release_or_cleanup``.
          Calling the cold path there would ``git worktree remove`` a lane that
          belongs to ``spec_warm_lane_pool`` instead of returning it FREE.
        - Only a site owning a cold/ephemeral worktree, with no ``spec_warm``
          value to pass, may call ``_cleanup_owned_merge_worktree`` directly.

        Unifying the two was CONSIDERED AND REJECTED: this method is already a
        strict superset that delegates to the cold path, so collapsing them
        would force a ``spec_warm`` argument onto every direct
        ``_cleanup_owned_merge_worktree`` call site — the majority of which have
        no such value in scope and would have to invent ``spec_warm=False``.
        Both spellings are correct; which one is correct is decided by the
        rule above, not by taste.
        """
        if spec_warm and merge_wt is not None:
            await self._git_ops.release_spec_lane(merge_wt, warm=True)
            # task 3148: the lane goes back to the pool on disk, but this worker
            # no longer owns it — drop it from the liveness ledger
            # unconditionally so _touch_owned_merge_worktrees can never keep
            # pinning its root mtime.  A retained entry is doubly immortal: the
            # heartbeat refreshes the ROOT-inode mtime that the disk-scan
            # coalesce arm reads for liveness, and
            # keep_worktrees=set(self._owned_merge_worktrees) exempts it from
            # reaping — together wedging the branch out of the merge queue until
            # process restart.  And it is invisible to the I6 audit, which flags
            # only worktrees ABSENT from the ledger.  Idempotent .discard(), so
            # this is a no-op on the common path where the lane is a pool-owned
            # _spec- lane that was never registered; it exists to make the
            # invariant unconditional rather than to fix a demonstrated leak.
            # Ordered AFTER the release_spec_lane await so the ledger mutation
            # follows the pool hand-off, matching _cleanup_owned_merge_worktree's
            # single-owner discipline (release_spec_lane is documented
            # never-raise, so this is not an error-path question).
            self._deregister_owned_merge_worktree(merge_wt)
        else:
            await self._cleanup_owned_merge_worktree(merge_wt)

    def _touch_owned_merge_worktrees(self) -> int:
        """Touch (os.utime) every ledger path to refresh its mtime.

        Called unconditionally every _heartbeat_loop tick so a live owner's
        worktrees never age past ~1 poll period (~30 s; 360× inside the 10800 s
        liveness window).  A dead owner stops calling this; its worktrees age
        and are reaped exactly as before.

        Mirrors the sync, clock-injectable pattern of _maybe_log_queue_heartbeat
        so unit tests can drive it directly without running the async loop.

        Returns:
            Number of worktrees successfully touched this tick.
        """
        touched = 0
        for p in list(self._owned_merge_worktrees):
            try:
                os.utime(p, None)
            except FileNotFoundError:
                self._deregister_owned_merge_worktree(p)
                logger.info(
                    'owned merge worktree %s gone (ENOENT) — dropped from liveness ledger', p
                )
                continue
            except OSError as exc:
                if p not in self._merge_wt_touch_warned:
                    logger.warning(
                        'failed to touch owned merge worktree %s for liveness heartbeat: %s',
                        p, exc,
                    )
                    self._merge_wt_touch_warned.add(p)
                continue
            self._merge_wt_touch_warned.discard(p)
            touched += 1
        if touched:
            logger.debug('touched %d owned merge worktree(s)', touched)
        return touched

    # ── lane-buffer helpers ───────────────────────────────────────────────

    def _assert_single_writer(self, expected_task: asyncio.Task | None, structure: str) -> None:  # type: ignore[type-arg]
        """Raise if *structure* is being mutated from a coroutine other than *expected_task*.

        Debug-only single-writer discipline check (task 1999 / MQ-invariants
        ξ, I7) for the lane buffers (owner: ``self._merger_task``) and
        ``_inflight`` (owner: ``self._verifier_task``) — see each attribute's
        own "Accessed only from the ... coroutine" comment.  A no-op in all
        of these cases (checked in order, cheapest first):

          * :data:`_DEBUG_ASSERTS` is off (production default) — single
            module-bool branch, effectively zero overhead.
          * *expected_task* is ``None`` — no loop has started yet (e.g. the
            hundreds of direct-call unit tests that construct a bare worker
            and call a mutation method without ever running ``_spawn_loop``).
          * ``not self._running`` — :meth:`stop` sets this False BEFORE its
            own shutdown drains of both structures from the stop coroutine
            (a legitimate non-owner mutation), so this gate exempts them.

        Otherwise raises :class:`AssertionError` when
        ``asyncio.current_task()`` is not *expected_task*.
        """
        if not _DEBUG_ASSERTS or expected_task is None or not self._running:
            return
        cur = asyncio.current_task()
        if cur is not expected_task:
            raise AssertionError(
                f'{structure} mutated from non-owner coroutine {cur!r}; '
                f'single-writer discipline requires owner {expected_task!r}'
            )

    def _drain_queue_into_lanes(self) -> None:
        """Drain the queue into the lane buffers, noting a consumed shutdown sentinel."""
        if self._intake.drain_into_lanes():
            self._shutdown_signaled = True

    async def recompute_suffix_conflict_graph(self) -> None:
        await self._intake.recompute_suffix_conflict_graph()

    @property
    def last_known_main_sha(self) -> str | None:
        """The real main SHA the lane last observed; None before any."""
        return self._intake.last_known_main_sha

    def relane(
        self,
        lane: MergeLaneName,
        *,
        request_id: str | None = None,
        task_id: str | None = None,
    ) -> RelaneOutcome:
        """Move a request still waiting for the merger into *lane* (task 5246).

        The operator's lever on an ALREADY-ENQUEUED request.
        ``metadata.merge_lane`` is read once, at enqueue, so editing it later
        moves nothing.  Address the request by *request_id*, or by *task_id*:
        a coalesced member is reachable only by task id, because coalescing
        retired its own request id, and it moves its whole train
        (``via_train``).  Moving to ``'normal'`` demotes.

        Only ``req.lane`` changes here, plus a solo request's journal record
        so a restart keeps it (a train is never journaled; the durable lane is
        the caller's ``metadata.merge_lane`` write, see
        :class:`RelaneOutcome`) — both in
        ``orchestrator/src/orchestrator/merge_lane/intake_buffers.py::MergeIntake.relane_waiting``.
        The lane buffers belong to ``_merger_task``, and the coalescing pass
        holds a view of them across awaits, so the move itself is the
        owner's: the intake re-buckets at the top of
        ``MergeIntake.pop_next_pickable``, and the merger is woken to reach
        it.  A request the merger has already taken is refused, since no lane
        orders it any more and the frozen prefix is never reordered.  A move
        into the queue-assigned docs lane is refused (``'not_docs_only'``) for
        a request the queue did not classify docs-only.  No await: lookup and
        write are one atomic step on the loop.
        """
        if lane not in MERGE_LANES:
            raise ValueError(f'unknown merge lane {lane!r}; expected one of {list(MERGE_LANES)}')
        if (request_id is None) == (task_id is None):
            raise ValueError('relane needs exactly one of request_id or task_id')
        found = self._intake.relane_waiting(lane, request_id, task_id)
        if found is None:
            return self._relane_refusal(lane, request_id, task_id)
        if isinstance(found, RelaneRefused):
            return RelaneOutcome(
                relaned=False, lane=lane, request_id=found.request.request_id,
                from_lane=found.request.lane, refusal=found.refusal,
            )
        target, from_lane = found
        is_train = isinstance(target, GroupMergeRequest)
        via_train = target.train_id if is_train else None
        task_ids = tuple(target.member_task_ids) if is_train else (target.task_id,)
        logger.info(
            'merge_queue: relane: %s (task %s, train %s) %s -> %s',
            target.request_id, target.task_id, via_train, from_lane, lane,
        )
        self._resume_signal.set()
        return RelaneOutcome(
            relaned=True, lane=lane, request_id=target.request_id,
            from_lane=from_lane, via_train=via_train, task_ids=task_ids,
        )

    def _relane_refusal(
        self,
        lane: MergeLaneName,
        request_id: str | None,
        task_id: str | None,
    ) -> RelaneOutcome:
        """Why :meth:`relane` found nothing waiting under that id: picked, or absent."""
        waiting_states = (ItemLifecycleState.QUEUED, ItemLifecycleState.LANE_BUFFERED)
        for rid, state in self._lifecycle.non_terminal_items().items():
            live = self._live_items.get(rid)
            if (
                state not in waiting_states
                and live is not None
                and answers_to(_request_of(live), request_id, task_id)
            ):
                return RelaneOutcome(
                    relaned=False, lane=lane, request_id=rid,
                    refusal='already_picked', state=str(state),
                )
        return RelaneOutcome(relaned=False, lane=lane, refusal='not_found')

    # ── ε=1890 frozen-prefix / verify-frontier partition ─────────────────────
    # Definition and its measured history: plans/two-layer-merge-queue-prd.md §5.3.

    def _occupying_inflight_entries(self) -> list[InflightEntry]:
        """The ``_inflight`` entries not :attr:`~InflightEntry.vacated`, in
        deque order (task 4582) — what rendering and frozen-prefix readers see.
        Dispatch control keeps the raw deque: a vacated entry's head-of-line
        finalize still owns its permit, ``_n_failed`` and cascade.
        """
        return [e for e in self._inflight if not e.vacated]

    def _frozen_inflight_entries(self) -> list[InflightEntry]:
        """Return ordered list of frozen InflightEntry objects (ε=1890).

        Frozen = currently verifying.  The frozen prefix is the immutable
        head of the pipeline; items here must never be reordered or re-based
        while verification is in flight.

        Definition (§5.3):
          frozen = [e for e in self._verify_frontier_entries() if not e.vacated]

        One liveness rule covers the finalize head and the deque alike: a :attr:`~InflightEntry.vacated`
        entry is not frozen.  Its verify requeued or dropped the request and
        released the lease (task 4582), so its merge commit is dead; counting
        it made that commit the :meth:`frozen_prefix_tip` (PRD §5.3 class (a)).
        For the finalize head this guards behind task 3082's disposal, and a
        head stranded without being vacated still passes it (PRD §5.3).

        Passthroughs (verify_task=None: conflict/already_merged/skip) are NOT
        frozen — they carry no merge_commit and are not part of the verify
        frontier.  A head parked on its gate re-verify is.  So is an entry
        adopted on a containing verify's vouch, gated or not, until it lands,
        though its verify_task is None (tasks 6155, 13903).

        Pure/synchronous — mirrors MergeIntake.pop_next_pickable.

        MQ-reliability kappa-b (task 2435): the finalize head is derived via
        :meth:`_finalizing_head_entry` (the deleted ``_finalizing_head``
        field's replacement) rather than read from a field.
        """
        return [e for e in self._verify_frontier_entries() if not e.vacated]

    def _verify_frontier_entries(self) -> list[InflightEntry]:
        """The finalize head and the ``_inflight`` entries in a verify phase,
        vacated ones INCLUDED, oldest first.

        :meth:`_frozen_inflight_entries` drops the vacated ones; a re-anchor
        decision keeps them, so a vacated link below the tip is named
        ``tip_vacated`` rather than skipped (plans/merge-lane-policy-prd.md §7
        row 3).
        """
        head = self._finalizing_head_entry()
        entries = [head] if head is not None and self._entry_phase(head) in _VERIFY_PHASES else []
        entries.extend(e for e in self._inflight if e.in_verify_frontier)
        return entries

    def _verify_frontier_depth(self) -> int:
        """Return the verify-frontier stack height (task 2340, reuses ε=1890).

        depth 0 = a head verify against real main; depth d = d speculated
        items already frozen/verifying ahead of the item joining the
        frontier.  Pure/synchronous (no await) — mirrors frozen_prefix().
        """
        return len(self._frozen_inflight_entries())

    def frozen_prefix(self) -> tuple[str, ...]:
        """Return request_ids of the frozen prefix in submission order (ε=1890).

        The frozen prefix is the immutable head of the pipeline: items that
        are currently in a verify / finalize phase.  Submission order matches
        the finalizing_head (if any) followed by _inflight left-to-right.

        Pure/synchronous (no await).
        """
        return tuple(req.request_id for req in self.frozen_prefix_requests())

    def frozen_prefix_requests(self) -> tuple[MergeRequest, ...]:
        """Return the frozen prefix as request OBJECTS, in submission order.

        The :class:`MergeRequest`-typed twin of :meth:`frozen_prefix`, as
        :meth:`chain_snapshot` is of :meth:`unfrozen_suffix`.

        Pure/synchronous (no await).
        """
        return tuple(e.item.request for e in self._frozen_inflight_entries())

    def unfrozen_suffix(self) -> tuple[str, ...]:
        """Return request_ids of the unfrozen suffix in pool order (ε=1890).

        The unfrozen suffix is the lane-buffer region, listed in
        :meth:`MergeIntake.pool_order` (lanes high, docs, normal; within a lane
        FIFO under ``merge_pool.order`` ``'arrival'``, by task priority under
        ``'priority'``, task 9935).  These may be reordered / inserted freely;
        any reorder triggers a suffix-only recompute
        (recompute_suffix_conflict_graph).

        Pure/synchronous (no await).
        """
        return tuple(entry.request.request_id for entry in self._intake.pool_order())

    def chain_snapshot(self) -> tuple[MergeRequest, ...]:
        """Return the unfrozen suffix as request OBJECTS, in dispatch pick order.

        The :class:`MergeRequest`-typed twin of :meth:`unfrozen_suffix` (which
        returns ``request_id`` strings), and the input to
        :func:`build_chain` (task 3184, PRD β).

        **Pure/synchronous (no await)** — same contract as
        :meth:`frozen_prefix` / :meth:`unfrozen_suffix` /
        :meth:`frozen_prefix_tip` / :meth:`MergeIntake.pop_next_pickable`, so it is
        callable from :meth:`snapshot` and from sync unit tests with no
        running loop.

        **Reads, never pops.**  Iterating a deque does not consume it.  This
        method must never call :meth:`MergeIntake.pop_next_pickable` (which pops the
        deque, asserts single-writer, and fires a ``LANE_BUFFERED→MERGING``
        transition), never :meth:`_note_transition`, and never resolve a
        future — ``build_chain`` is pure w.r.t. queue state.  It must also NOT
        call :meth:`_assert_single_writer`: that guard (task 1999 /
        MQ-invariants ξ I7) is asserted at lane-buffer MUTATION sites
        only, and this is a reader.  Its existence is precisely why the
        read-only contract here is an enforced repo invariant rather than
        merely a PRD wish.

        **Ordering is the pool order** (:meth:`MergeIntake.pool_order`, task
        9935): high lane first, and within a lane FIFO under
        ``merge_pool.order`` ``'arrival'`` or by task priority under
        ``'priority'`` — deliberately the SAME order as
        :meth:`unfrozen_suffix`, so the checkable twin invariant
        ``tuple(r.request_id for r in chain_snapshot()) == unfrozen_suffix()``
        holds item for item.  Under ``'arrival'`` do NOT sort by the aging key:
        that key is used only as a neighbor comparison inside
        :meth:`MergeIntake.pop_next_pickable`'s clique-minimality test, never
        as a buffer sort key, and it diverges from FIFO for a requeued item
        (``_note_requeue`` re-appends at the tail while retaining an old
        ``merge_first_enqueued_at``).

        **Deliberate divergence from** :meth:`MergeIntake.pop_next_pickable`: its
        clique-minimality tie-break over the suffix conflict graph (see
        :meth:`MergeIntake.recompute_suffix_conflict_graph`) is NOT applied here.  That
        tie-break is a conflict-*avoidance* heuristic for the single-item
        path, whereas ``build_chain`` performs real sequential ``git merge``es
        and truncates on actual textual conflict — a strictly stronger and
        more accurate test.  Applying clique-minimality would reorder the
        batch's members away from pool order, the order δ's CAS walk lands
        them in.

        **Lane halts ARE honored**, unlike :meth:`unfrozen_suffix` (which
        reports the whole buffer region regardless): an item in a halted lane
        is not dispatchable, so chaining it would build a tip the pipeline
        cannot land.  This matches :meth:`MergeIntake.pop_next_pickable`'s
        ``is_lane_halted`` skip, and is the one place the twin invariant above
        needs a same-halt-state caveat.

        **Requests owned by another round are excluded** too (task 7720): a
        link another chain reserves, and a candidate of an in-flight coalesce.
        Chaining one would duplicate a link or race a stack. So are a request
        whose outcome is already decided (its result future is done) and one
        whose next dispatch must verify un-chained (task 10617). That is the
        twin invariant's second caveat: it holds item for item only while none
        of these is live. Nor is a train (:class:`GroupMergeRequest`): it
        lands through its own path with its member bookkeeping, never as a
        link, so it is not a batch candidate
        (``plans/merge-pool-batches-prd.md`` 6.5, task 11055), the twin
        invariant's third caveat. A docs-lane request is a candidate like any
        other, verified by the chain's full gate (task 14035).

        Returns the UNFROZEN suffix only (the lane buffers) — never
        frozen/in-flight items.  The frozen prefix is the immutable head that
        supplies ``head_merge_commit`` via :meth:`frozen_prefix_tip`.
        """
        return tuple(
            entry.request for entry in self._intake.pool_order()
            if not self.is_lane_halted(entry.lane) and self._chainable(entry.request)
        )

    def _chainable(self, req: MergeRequest) -> bool:
        """*req* is no train, no other round owns it, its outcome is undecided, and it may verify chained."""
        return (
            not isinstance(req, GroupMergeRequest)
            and not self._intake.is_hidden(req.request_id)
            and req.request_id not in self._coalescing_ids
            and not req.result.done()
            and not self._batch_state.alone(req.request_id)
        )

    def _newest_frozen_commit(self) -> str | None:
        """Return what a successor of the newest frozen entry stacks on, or None (ε=1890).

        The tip has one definition, :func:`~orchestrator.merge_lane.remerge_base.frontier_tip`,
        over :func:`~orchestrator.merge_lane.remerge_base.entry_successor_base`
        (a chained entry's successors stack on its chain tip).
        Pure/synchronous.
        """
        return frontier_tip(self._frozen_inflight_entries())

    def frozen_prefix_tip(self, main_sha: str) -> str:
        """Return the base SHA that η should stack bounce/verify onto (ε=1890).

        Returns what a successor of the newest frozen item stacks on (the tip
        of the frozen speculative stack: its chain tip when it chained, else
        its merge commit) when the frozen prefix is non-empty, or main_sha
        when the frozen prefix is empty (tip == main when no item is verifying).

        Pure/synchronous (takes main_sha as a parameter to stay await-free,
        mirroring MergeIntake.pop_next_pickable's "Pure/synchronous" pattern so callers
        such as snapshot() and unit tests work without an event loop).
        """
        tip = self._newest_frozen_commit()
        return tip if tip is not None else main_sha

    def verify_base_divergences(self) -> tuple[VerifyBaseDivergence, ...]:
        """The §5.3 verify-base divergences stamped on the frozen prefix, in
        frozen order (task 5302).

        Each was computed once, by :meth:`_verify_base_divergence_at_dispatch`
        against its dispatch's fresh main, so a later move of main never adds
        one; a record lives as long as its entry.  Pure/synchronous.
        """
        return tuple(
            d for e in self._frozen_inflight_entries()
            if (d := e.verify_base_divergence) is not None
        )

    def _record_dead_base(
        self, *shas: str, killer: DeadBaseKiller, doomed: Collection[str] = (),
        notify_merger: bool = True,
    ) -> None:
        """Record merge commit(s) as dead bases in the INV-3 chain-liveness ledger.

        A commit passed here was failed/ejected/superseded/re-merged, so any
        speculative item whose ``base_sha`` points at it has a BROKEN chain
        (see :meth:`_chain_dead_link`).  Called at every invalidation site
        (head-failure cascade, dispatch chain-invalidation discard, adoption-time
        void, RUNNER_UNAVAILABLE re-merge, rebased landing, requeue of a built
        item via :meth:`_requeue_built_item`, abandon of one via
        :meth:`_record_abandoned_item`) so a built-awaiting-host
        straggler that the cascade missed is still caught at its next dispatch.
        *killer* names that site; the ledger keeps a commit's first killer.
        Each commit is then handed to the merger's re-anchor hook,
        :meth:`SpeculationController.on_base_invalidated`
        (plans/merge-lane-policy-prd.md D2), which counts *doomed* as dead too.
        A site about to build the commit's replacement passes
        ``notify_merger=False`` and calls :meth:`_reanchor_merger_on` once the
        replacement exists.
        """
        for sha in shas:
            self._dead_base_commits.record(sha, killer)
        self._lineage_shadow.on_ledger_death(shas)
        if notify_merger:
            self._notify_merger_of_dead(shas, doomed)

    def _notify_merger_of_dead(
        self, shas: Collection[str], doomed: Collection[str] = (),
    ) -> None:
        """Hand each dead commit the merger holds to its re-anchor hook (D2);
        the live tip is computed only when the merger holds one."""
        held = [sha for sha in shas if self._speculation_controller.holds_base(sha)]
        if not held:
            return
        live_tip = self._newest_live_tip(Chooser.REANCHOR, doomed)
        for sha in held:
            self._speculation_controller.on_base_invalidated(sha, live_tip)

    def _newest_live_tip(self, chooser: Chooser, doomed: Collection[str] = ()) -> LiveTip | None:
        """The base policy's newest live frontier tip, with its owner, else
        None; *doomed* commits count as dead, and it reads no main
        (plans/merge-lane-policy-prd.md D1 as amended by task 11002)."""
        frontier = self._verify_frontier_entries()
        anchor = choose_remerge_base(
            '', {*self._dead_base_commits, *doomed}, frontier, permit_available=True,
        )
        self._lineage_shadow.on_base_choice(chooser, None, anchor, frontier, set(doomed), '')
        tip = anchor.tip
        if tip is None:
            return None
        return LiveTip(
            tip, next(e.item.request for e in frontier if entry_successor_base(e) == tip),
        )

    def _fresh_dequeue_offer(self, req: MergeRequest) -> LiveTip | None:
        """The base offered to a fresh dequeue of *req*: none for a train, which
        skips the speculative pipeline, else :func:`fresh_dequeue_offer`'s.

        A docs-lane request is offered one too: an inline (idle-lane) landing
        ignores it, and a rider is stacked on it (task 14035)."""
        if isinstance(req, GroupMergeRequest):
            return None
        return fresh_dequeue_offer(
            self._merger_build_awaiting_dispatch(), self._dead_base_commits,
            self._newest_live_tip(Chooser.OFFER),
        )

    def _merger_build_awaiting_dispatch(self) -> LiveTip | None:
        """The merger's newest build and its request, while that build awaits
        dispatch; its commit may be empty or dead."""
        req = self._last_merged_request
        build = (
            self._live_items.get(req.request_id)
            if req is not None and not req.result.done() else None
        )
        if not isinstance(build, RealMergeItem):
            return None
        return LiveTip(build.merge_result.merge_commit or '', build.request)

    def _cascade_doomed_commits(self) -> frozenset[str]:
        """The commits :meth:`_verifier_loop`'s head-failure cascade tears down
        and records dead whenever :meth:`_finalize_inflight` returns False:
        each entry's own commit and, when it chained, its chain tip."""
        return frozenset(sha for e in self._inflight for sha in entry_bases(e))

    def _record_item_commit_dead(
        self, item: SpeculativeItem, site: DeadBaseSite, *, doomed: Collection[str] = (),
        notify_merger: bool = True,
    ) -> None:
        """Record *item*'s own merge commit as a dead base; a DecidedItem built none."""
        if isinstance(item, RealMergeItem):
            self._record_dead_base(
                item.merge_result.merge_commit or '',
                killer=DeadBaseKiller(site, item.request.task_id),
                doomed=doomed,
                notify_merger=notify_merger,
            )

    def _requeue_built_item(self, item: SpeculativeItem) -> None:
        """Requeue *item*'s request to merge afresh; the commit it built will never land.

        Recorded dead first, so a successor stacked on it is re-merged at its
        dispatch (INV-3) and a merger holding it re-anchors (D2).  Synchronous,
        like :meth:`_requeue_request`, so no await separates the two.
        """
        self._record_item_commit_dead(item, DeadBaseSite.REQUEUED)
        self._requeue_request(item.request)

    def _give_back_built_item(self, item: SpeculativeItem) -> None:
        """Requeue *item*'s request, or record its build abandoned if that request already resolved.

        Either way the commit it built is recorded dead: no exit of a built
        item from the lane leaves that commit live.
        """
        if item.request.result.done():
            self._record_abandoned_item(item)
        else:
            self._requeue_built_item(item)

    def _reanchor_merger_on(self, dead: RealMergeItem, replacement: SpeculativeItem) -> None:
        """Point a merger holding *dead*'s commit at *replacement*'s (D2).

        The merger then stacks after the replacement rather than beside it on
        the tip the replacement was built on; a replacement that built no
        commit leaves the merger nothing to stack on, so it lets the base go.
        """
        new_commit = (
            replacement.merge_result.merge_commit
            if isinstance(replacement, RealMergeItem) else None
        )
        self._speculation_controller.on_base_invalidated(
            dead.merge_result.merge_commit or '',
            LiveTip(new_commit, replacement.request) if new_commit else None,
        )

    def _chain_dead_link(self, item: SpeculativeItem, main_sha: str) -> str | None:
        """Return the dead base link iff *item*'s chain is BROKEN, else None (INV-3).

        The single shared chain-intact predicate behind all three enforcement
        points (dispatch re-check, FAIL adoption, PASS adoption) — factored here
        so the checks can never silently drift apart.  It is also what
        :meth:`check_frozen_prefix_invariant` reports, so the INV-3 report and
        its enforcement are one mechanism (task 5302).

        A verdict is adoptable iff, at adoption time, the item's verified tree
        still equals ``current-main ∘ S`` for an ordered sequence S of
        STILL-LIVE pipeline items.  We enforce that by the base link only: the
        chain is DEAD iff ``item.base_sha`` is a known-dead commit (recorded in
        :attr:`_dead_base_commits`) AND is not current main.  Returns that dead
        ``base_sha`` when broken, else None.  A commit superseded by a rebase
        that landed through a docs-class gate is released from the ledger, so
        a chain on it is intact here (task 6661); a red verdict on it is still
        voided at adoption, by :meth:`_adoption_void_link`.

        DEPTH-AGNOSTIC by construction: a LIVE deep base — a still-in-flight
        predecessor's merge_commit — is NOT in the dead set, so a deep
        multi-merge PASS with an intact chain returns None (never voided) and
        the deep-frontier probe campaign stays unimpeded (PRD §6).  A benign
        stale-but-LANDED base is likewise never in the dead set, so the existing
        CAS-rebase path still handles it — only a genuinely orphaned base breaks
        the chain.

        Only a :class:`RealMergeItem` carries a verified tree to adopt; a
        :class:`DecidedItem` / passthrough returns None.  Pure / synchronous.
        """
        if not isinstance(item, RealMergeItem):
            return None
        base = item.base_sha.strip() if item.base_sha else ''
        if not base:
            return None
        if main_sha and base == main_sha.strip():
            return None
        if base in self._dead_base_commits:
            return base
        return None

    def _adoption_void_link(
        self, item: SpeculativeItem, vr: InflightVerifyResult | None, main_sha: str,
    ) -> str | None:
        """The base link whose verdict is voided at adoption, else None (INV-3).

        :meth:`_chain_dead_link` for every verdict.  A red one is voided on a
        base released modulo docs too (task 6661): a PASS there is re-checked
        over that docs-class delta by the successor's own CAS-rebase gate, but
        nothing re-checks a FAIL, which the delta may have cured, so a red is
        re-merged exactly as it was before the release.
        """
        dead = self._chain_dead_link(item, main_sha)
        red = isinstance(item, RealMergeItem) and vr is not None and vr.outcome is not None
        if dead is not None or not red:
            return dead
        base = (item.base_sha or '').strip()
        return base if self._dead_base_commits.landed_modulo_docs(base) else None

    def _frozen_base_chain(self) -> Iterator[tuple[RealMergeItem, str | None]]:
        """Walk the frozen prefix's real merges as (item, predecessor_commit), oldest first.

        *predecessor_commit* is the previous frozen real merge's successor base
        (its merge commit, or its chain tip when it chained), or None for the head: the head's base is judged by INV-3 alone
        (:meth:`_chain_dead_link`), never against current main, which may
        legitimately move under an in-flight verify (PRD §5.3, task 5302).

        Entries with no merge commit (passthrough / conflict) are skipped and
        do NOT advance the chain.  A recovery re-merge that fell to main still
        advances it: each entry's merge commit sets its successor's expected base, so
        dropping one from the WALK would turn a single carved-out break into a
        cascade of false ones behind it.  The carve-out is applied to violation
        emission only, by the consumer.

        Pure/synchronous (no await).
        """
        predecessor: str | None = None
        for entry in self._frozen_inflight_entries():
            item = entry.item
            if not isinstance(item, RealMergeItem) or not item.merge_result.merge_commit:
                continue
            yield item, predecessor
            predecessor = entry_successor_base(entry)

    def _chain_breaks(
        self, item: RealMergeItem, predecessor: str | None, main_sha: str,
    ) -> list[str]:
        """The INV-3 dead link and the successor chain-link break at *item*, if any."""
        rid = item.request.request_id
        breaks: list[str] = []
        dead = self._chain_dead_link(item, main_sha)
        if dead is not None:
            breaks.append(self._dead_link_break(rid, dead))
        base = item.base_sha.strip() if item.base_sha else ''
        if predecessor is not None and base != predecessor:
            anchor = item.remerge_base
            annotation = (
                f' [recovery re-merge fell to main ({anchor.reason.value}): '
                'expected, plans/merge-lane-policy-prd.md D1; not structural damage]'
            ) if fell_to_main(anchor) else ''
            breaks.append(
                f'frozen-prefix base-chain broken at {rid}: '
                f'expected base {predecessor!r} but item has {base!r}{annotation}'
            )
        return breaks

    def _dead_link_break(self, rid: str, dead: str) -> str:
        """The INV-3 report for *rid* built on the dead commit *dead*.

        A commit a gate rebase superseded is released if that rebase lands
        through a docs-class gate (task 6661), and then only a red verdict on
        it is voided, so the report says so rather than predicting a void.
        """
        report = (
            f'INV-3 chain broken at {rid}: base {dead!r} is a recorded dead '
            f'commit, so its verdict will be voided at adoption'
        )
        killer = self._dead_base_commits.killer_of(dead)
        if killer is None or killer.site is not DeadBaseSite.GATE_REBASED:
            return report
        return (
            f'{report} unless task {killer.task_id} lands its rebase through a '
            f'docs-class gate, which releases the base for a passing verdict (task 6661)'
        )

    def check_frozen_prefix_invariant(self, main_sha: str) -> list[str]:
        """Return frozen-prefix violations as human-readable strings (empty = healthy) (ε=1890).

        λ's integration-gate seam: callers assert violations == [] to gate a
        lane advance, a reorder, or a deploy.

        Checks performed:
          1. INV-3 chain-intact (plans/merge-verdict-integrity-prd.md §1): no
             frozen real merge is built on a recorded dead commit.  The test is
             :meth:`_chain_dead_link`, the predicate behind INV-3's three
             enforcement points, so this report and that enforcement are one
             mechanism.  Such an entry's chain was re-based out from under its
             verify, and its verdict will be voided at adoption, so the report
             is transient.  The head is NOT compared with *main_sha*: a head
             on an older LANDED main is intact, since the CAS rebase and the
             gate re-verify own it.
          2. Successor chain links: each frozen real merge after the head must
             be based on its predecessor's merge commit.  A recovery re-merge
             that fell to main really does break its link, so it is reported,
             but ANNOTATED with its anchor reason (plans/merge-lane-policy-prd.md
             D1) so it reads apart from structural damage.
          3. Frozen/suffix disjointness: any rid that appears in BOTH
             frozen_prefix() and unfrozen_suffix() is a structural bug; record
             one violation per duplicate.

        Pure/synchronous — reads stored in-memory state, no await.
        """
        violations: list[str] = []
        for item, predecessor in self._frozen_base_chain():
            violations.extend(self._chain_breaks(item, predecessor, main_sha))

        frozen_set = set(self.frozen_prefix())
        suffix_set = set(self.unfrozen_suffix())
        for rid in sorted(frozen_set & suffix_set):
            violations.append(
                f'frozen-prefix disjointness violated: {rid!r} appears in both '
                f'frozen prefix and unfrozen suffix'
            )

        return violations

    def two_layer_invariants(self, main_sha: str) -> list[str]:
        """Return the two-layer pipeline's invariant violations as strings (λ=1895).

        Empty list → every invariant holds.  Non-empty → each string names
        the offending ``request_id`` (or pair) and the violated invariant.

        Composes :meth:`check_frozen_prefix_invariant` (INV-3 chain-intact
        over the frozen prefix, successor chain links, frozen∩suffix
        disjointness) with two graph-consistency checks:

        (i)  **textual⊆footprint contract**: every edge in
             ``suffix_conflict_graph.textual_edges`` must also be in
             ``footprint_edges`` (β/γ contract: textual conflict ⇒ footprint
             overlap).  A pair in ``textual_edges`` but not in
             ``footprint_edges`` is a graph-consistency violation naming both
             request_ids.

        (ii) **conflicts_with_main ⊆ nodes**: every ``request_id`` in
             ``suffix_conflict_graph.conflicts_with_main`` must be a node in
             ``suffix_conflict_graph.nodes``.  A rid present in
             ``conflicts_with_main`` but absent from nodes is a δ=1889
             graph-consistency violation naming the stale rid.

        The dispatch-time verify-base rule is NOT reported here.  It is a
        detector, judged once at dispatch, whose records are
        ``snapshot()['verify_base_divergences']`` (PRD §5.3, task 5302):
        re-judging it here against a later main made every move of main under
        an in-flight verify read as a violation.

        Pure / synchronous (no await).  Fail-safe: never raises; any
        unexpected exception inside a sub-check is caught and surfaced as a
        violation string so the caller always receives a ``list[str]``.

        Mirrors :meth:`check_frozen_prefix_invariant`'s ``-> list[str]``
        idiom and gives the operator dashboard a single two-layer health
        surface (PRD §1).  Used by λ's integration test and the
        'two_layer_invariants' snapshot key.
        """
        try:
            # ── inherited checks (INV-3 chain + frozen∩suffix disjointness) ───
            # Skip when main_sha is unavailable ('unknown' sentinel from
            # snapshot()): _chain_dead_link's base == main short-circuit needs
            # a real main.  Graph-consistency checks (i)+(ii) below still run
            # — they don't need main_sha.
            if main_sha and main_sha != 'unknown':
                violations: list[str] = self.check_frozen_prefix_invariant(main_sha)
            else:
                violations = []
        except Exception as exc:  # pragma: no cover — defensive
            violations = [f'two_layer_invariants: check_frozen_prefix_invariant raised: {exc}']

        graph = self._intake.suffix_conflict_graph

        # ── (i) textual_edges ⊆ footprint_edges ──────────────────────────────
        try:
            spurious = graph.textual_edges - graph.footprint_edges
            for edge in sorted(sorted(e) for e in spurious):
                rid_a, rid_b = edge[0], edge[1]
                violations.append(
                    f'textual⊈footprint contract violated: textual edge '
                    f'{rid_a!r}↔{rid_b!r} has no footprint-overlap counterpart'
                )
        except Exception as exc:  # pragma: no cover — defensive
            violations.append(f'two_layer_invariants: textual⊆footprint check raised: {exc}')

        # ── (ii) conflicts_with_main ⊆ nodes ─────────────────────────────────
        try:
            nodes_set = frozenset(graph.nodes)
            stale_rids = sorted(graph.conflicts_with_main - nodes_set)
            for rid in stale_rids:
                violations.append(
                    f'conflicts_with_main⊄nodes: {rid!r} is in conflicts_with_main '
                    f'but absent from suffix graph nodes'
                )
        except Exception as exc:  # pragma: no cover — defensive
            violations.append(
                f'two_layer_invariants: conflicts_with_main⊆nodes check raised: {exc}'
            )

        return violations

    # task 2359: variable-depth speculative verify placement -- stateful
    # counterpart to select_probe_depth() (the pure decision core, defined
    # module-level above this class). These methods own the live state
    # select_probe_depth() needs: the rolling per-verify fail-rate window
    # and the deepest already-built speculative stack depth.

    def _record_verify_outcome(self, passed: bool) -> None:
        """Record one post-merge verify outcome into the rolling window.

        Feeds :meth:`_recent_verify_fail_rate`'s flake-rate suppression
        signal. The deque is bounded to RECENT_VERIFY_OUTCOME_WINDOW entries
        (oldest evicted first) so the rate always reflects only the most
        recent verifies, not a lifetime average.

        Synchronous; the window is kept across a restart.
        """
        self._probe_history.record(passed)

    def _recent_verify_fail_rate(self) -> float | None:
        """Return the rolling per-verify FAIL rate, or ``None`` if no
        outcomes have been recorded yet.

        ``None`` is deliberately NOT the same as ``0.0``:
        select_probe_depth()'s suppression guard treats a ``None`` rate as
        "do not suppress" (a freshly-started/restarted worker has no flake
        signal yet), while a genuine ``0.0`` (every recent verify passed)
        is an equally-valid "do not suppress" value reached through actual
        data. No additional minimum-sample floor beyond "non-empty" -- a
        single recorded outcome is enough to produce a rate once the
        window has anything in it.

        Pure/synchronous.
        """
        return self._probe_history.fail_rate()

    @property
    def batch_state(self) -> BatchState:
        """The lane's batch state, read by the batch rule, the scans and tests (task 11051)."""
        return self._batch_state

    def _recovered_request_ids(self) -> set[str]:
        """The requests the journal holds at start, which is what the harness recovered before run()."""
        if self._merge_store is None:
            return set()
        return {record.request_id for record in self._merge_store.load()}

    def _available_built_depth(self) -> int:
        """Return the deepest already-built speculative cumulative stack depth.

        Counts frozen/verifying entries (:meth:`_frozen_inflight_entries`)
        plus :class:`RealMergeItem` entries sitting BUILT-BUT-UNVERIFIED in
        ``_verifier_queue`` (merged by the Merger, not yet dispatched to a
        verify runner). These queued items extend the SAME chain one level
        further each, since every speculative merge is built against its
        predecessor's already-computed merge commit.

        ``0`` when nothing is built (empty frontier, empty queue).

        AMENDMENT (reviewer_comprehensive, task 2359): applies the EXACT
        SAME predicate as :meth:`_built_depth_tip` to both scans --
        ``isinstance(entry_or_item, RealMergeItem)`` AND a truthy
        ``merge_result.merge_commit`` -- so the two methods are provably in
        lockstep. Previously this method counted frozen entries via a bare
        ``len(_frozen_inflight_entries())`` (no type/commit filter at all)
        and queued entries via ``isinstance`` alone (no commit-truthiness
        check), while :meth:`_built_depth_tip` required BOTH on both scans.
        A frozen or queued entry that is a non-:class:`RealMergeItem`
        passthrough, or a :class:`RealMergeItem` with an empty/``None``
        ``merge_commit``, would inflate this method's count past what
        :meth:`_built_depth_tip` can actually resolve -- a depth accepted by
        ``select_probe_depth()``'s availability guard could then walk past
        the commit-less entry and resolve to the WRONG (shallower) commit
        instead of failing closed, silently mislabelling a probe's
        ``merge_verify`` telemetry with an incorrect base commit. Matching
        predicates exactly makes that divergence structurally impossible.

        :class:`DecidedItem` passthroughs (conflict / already_merged /
        etc.) and the ``None`` shutdown sentinel never extend the chain --
        a passthrough carries no merge commit -- and are excluded via the
        ``isinstance(..., RealMergeItem)`` check.

        Read-only: scans ``_verifier_queue._queue`` (the same CPython-
        internal-deque-snapshot idiom used by
        :meth:`speculation_accounting_violations` / :meth:`snapshot`)
        without draining or reordering it.

        Pure/synchronous (no await).
        """
        depth = 0
        for entry in self._frozen_inflight_entries():
            if isinstance(entry.item, RealMergeItem) and entry.item.merge_result.merge_commit:
                depth += 1
        for vq_item in self._verifier_queue._queue:  # type: ignore[attr-defined]
            if isinstance(vq_item, RealMergeItem) and vq_item.merge_result.merge_commit:
                depth += 1
        return depth

    def _built_depth_tip(self, depth: int) -> str | None:
        """Return the merge_commit of the already-built item at cumulative
        *depth* (1-indexed: depth 1 = the shallowest built item), or
        ``None`` if *depth* exceeds :meth:`_available_built_depth`.

        Walks the identical two sources ``_available_built_depth()`` counts,
        in the same order -- frozen/verifying entries
        (:meth:`_frozen_inflight_entries`) first, then built-but-unverified
        :class:`RealMergeItem`\\ s still sitting in ``_verifier_queue``
        (read-only snapshot; never drains or reorders it) -- so any *depth*
        accepted by ``select_probe_depth()``'s availability guard (``d <=
        available_built_depth``) always resolves to a real commit here.

        Pure/synchronous (no await); must not dequeue or reorder
        ``_verifier_queue``.
        """
        remaining = depth
        for entry in self._frozen_inflight_entries():
            if isinstance(entry.item, RealMergeItem) and entry.item.merge_result.merge_commit:
                remaining -= 1
                if remaining == 0:
                    return entry.item.merge_result.merge_commit.strip()
        for vq_item in self._verifier_queue._queue:  # type: ignore[attr-defined]
            if isinstance(vq_item, RealMergeItem) and vq_item.merge_result.merge_commit:
                remaining -= 1
                if remaining == 0:
                    return vq_item.merge_result.merge_commit.strip()
        return None

    def _probe_verify_placement(self, item: SpeculativeItem) -> ProbePlacement | None:
        """Decide whether THIS second-slot dispatch should probe a deeper
        already-built speculative stack instead of the normal adjacent
        depth-1 placement (task 2359).

        Returns ``None`` for a non-speculative item -- the head trust-anchor
        verify (against real main) is never probed -- and for a disabled
        config (``cfg.probe_fraction <= 0.0``, the default) via an early
        short-circuit that skips :meth:`_available_built_depth` and
        :meth:`_recent_verify_fail_rate` entirely, so the byte-identical
        default path never pays for either introspection scan (mirrors
        :func:`select_probe_depth`'s own first guard, just hoisted a layer
        up so the cost disappears too, not only the output). When probing is
        enabled, delegates to the pure :func:`select_probe_depth` policy,
        which may itself still return ``None`` (flake-rate suppression, an
        off-cycle round, or a sampled depth exceeding
        :meth:`_available_built_depth`).

        *item* itself is ALWAYS the one the caller already chose to dispatch
        (the FIFO front of ``_verifier_queue``/the redispatch park) -- this
        method never selects a different item to verify, only whether to
        relabel THIS dispatch's depth/base attribution. See
        :class:`ProbePlacement`'s docstring for the resulting label-vs-
        actually-verified-content caveat (the returned ``base`` is usually a
        DIFFERENT, deeper item's commit than *item*'s own).

        Reads ``item.request.config.speculation_probe`` LIVE on every call
        (never cached at worker-construction time), so a hot-reloaded config
        change takes effect on the very next dispatch.

        Takes a round from ``self._probe_history`` on every call for a
        SPECULATIVE item WHILE PROBING IS ENABLED -- matching the counter's
        role as the second-slot round index ``select_probe_depth()`` cycles
        on. A non-speculative item's dispatch, and a disabled-probe dispatch
        (``probe_fraction<=0.0``), do not consume a probe round.

        Pure/synchronous (no await); does not mutate ``_verifier_queue`` or
        ``_inflight``.
        """
        if not item.speculative:
            return None
        cfg = item.request.config.speculation_probe
        if cfg.probe_fraction <= 0.0:
            # Zero-cost disabled path: under stock config every speculative
            # dispatch takes this branch, so skip the two O(n) introspection
            # scans below rather than compute them only for
            # select_probe_depth() to discard them on its own probe_fraction
            # guard. Restores the "no cost, not just no effect" half of the
            # byte-identical guarantee.
            return None
        round_index = self._probe_history.take_round()
        d = select_probe_depth(
            cfg.probe_fraction,
            cfg.probe_depths,
            round_index,
            self._available_built_depth(),
            self._recent_verify_fail_rate(),
            cfg.suppress_flake_rate,
        )
        if d is None:
            return None
        base = self._built_depth_tip(d)
        if base is None:
            # Defensive fail-open: _available_built_depth() and
            # _built_depth_tip() must stay in lockstep so this should be
            # unreachable, but a bookkeeping mismatch must never crash the
            # dispatch hot path -- fall back to the unprobed placement.
            return None
        return ProbePlacement(depth=d, base=base)

    def _deep_chain_placement(
        self, item: RealMergeItem, *, frontier_depth: int | None = None,
        verify_is_local: bool = True,
    ) -> DeepPlacement:
        """Decide whether THIS dispatch should verify a deep CHAIN tip instead
        of the item's own adjacent merge commit (task 3185, PRD γ; task 8527
        extends it to a head alone in the verify frontier).

        The deep twin of :meth:`_probe_verify_placement`, and deliberately the
        same shape: an eligibility guard, a hoisted zero-cost kill-switch guard,
        then the pure policy.  The one structural difference is what a firing
        placement MEANS.  A :class:`ProbePlacement` only RELABELS the dispatch's
        depth/base attribution — the verify still exercises *item*'s own tree
        (its "KNOWN PHASE-1 LIMITATION").  A :class:`ChainPlan` genuinely
        REDIRECTS it: the dispatch's verify task builds the plan, and the
        :class:`ChainResult` that build returns is what
        :meth:`VerifyDispatcher.run_inflight_verify` verifies, ``chain.tip``
        inside ``chain.lane``, a cumulative tree containing *item* plus every
        chained successor.  That redirect is the capability γ adds.

        A placement with no plan means **"take today's adjacent-verify path,
        unchanged"** — byte-identical to pre-γ dispatch, not merely equivalent
        in effect, because no chain code has run.  A plan whose build returns
        no chain degrades to that same verify, inside the same verify task.
        Its ``depth_reason`` is ``None`` when a guard declined before the
        policy was asked.

        The guards, in order, and why that order:

          1. not :func:`may_chain` -> no chain, no reason
             (``plans/merge-lane-policy-prd.md`` D5).  A speculative item may
             chain.  A non-speculative item (the head, merged onto REAL main)
             may chain only when no other entry is in the verify frontier:
             anything landing ahead of a main-based item would leave its chain
             stale.  *frontier_depth* is the dispatch-time ``depth``
             :meth:`VerifyDispatcher.dispatch` also hands :meth:`VerifyDispatcher.run_inflight_verify`;
             ``None`` (a direct caller) never licenses a head.
          2. ``item.request.config.merge_deep.chain_cap <= 0`` -> the same.
             The kill switch, hoisted ABOVE the queue scan for the
             same reason :meth:`_probe_verify_placement` hoists its
             ``probe_fraction`` guard: under stock config every speculative
             dispatch takes this branch, so the default path must not pay for
             an O(n) walk whose result the policy would only discard.  The cost
             disappears, not just the output.  Read LIVE off the dispatching
             item's config (never cached at construction), so an operator's
             green-tier ``reload_config`` — which mutates the held
             :class:`~orchestrator.config.MergeDeepConfig` in place — takes
             effect on the very next dispatch, in both directions.
          2b. the request is alone in the batch state -> the same.
             Declining sends the dispatch down the ordinary path, where it
             verifies the item's OWN subset tree and gets a verdict that IS
             attributable to it.  What makes a request alone, and until when,
             lives in :mod:`~orchestrator.merge_lane.batch_state`.  It is also the
             LOOP GUARD (tasks 3185, 10617): an unattributable chain verdict
             DEFERS its request rather than blocking it, and a defer that
             re-chained into the same tree would ping-pong forever.  Sits
             AFTER the kill switch so the stock path still pays nothing, and
             BEFORE the queue scan so an alone request pays no O(n) walk either.
          2c. under ``merge_deep.chain_tip_hosts=remote_only`` a local verify
             lease -> the same, logged at INFO (task 7825).  AFTER the kill
             switch, so ``chain_cap=0`` runs and logs nothing new; BEFORE the
             queue scan, so the decline costs no scan, reservation, lane or
             seed.  The policy's one home is
             :meth:`~orchestrator.config.MergeDeepConfig.allows_chain_tip`.
          3. the batch rule (``plans/merge-pool-batches-prd.md`` 6.5,
             :meth:`_rule_plan`) over the chainable pool: ``snapshot`` is
             bound ONCE, and what :meth:`chain_snapshot` excludes is not a
             candidate.  The rule picks the members, front first and then in
             pool order, not necessarily adjacent; a plan with no member after
             the front plans nothing, and a rule that raises plans nothing and
             records no reason (B4: a free host and a dispatchable request
             always dispatch).  The members after the front become the links
             of the :class:`ChainPlan` the verify task builds, reserved here,
             synchronously, and the reservation is what keeps them valid until
             the build (task 7824).

        *verify_is_local* is the dispatch's host-lease locality.  It picks the
        lane the chain is built in (and its tip verified in): a warm ``_spec-``
        lane for a local verify, a plain ephemeral for a remote one, whose host
        never reads the local ``target/``.  :meth:`VerifyDispatcher.dispatch` passes it for
        both chain owners, the speculative slot-2 item and the head alone in
        the frontier; the default keeps a direct caller on the local lane.

        Never mutates the lane buffers: :meth:`chain_snapshot` is a pure reader
        (it must never pop, transition, or resolve). The chain's candidates are
        RESERVED from the snapshot to the round's end instead (task 7720,
        :mod:`~orchestrator.merge_lane.chain_reservation`), so no other consumer
        takes one. This method touches neither ``_verifier_queue`` nor
        ``_inflight``.

        Returns:
            A :class:`DeepPlacement`.  A non-``None`` ``plan`` has its
            links reserved provisionally; the dispatch's verify task
            builds it (:meth:`_build_planned_chain`), which confirms or
            releases the reservation.
        """
        if not may_chain(speculative=item.speculative, frontier_depth=frontier_depth):
            return NO_DEEP_PLACEMENT
        deep = item.request.config.merge_deep
        if deep.chain_cap <= 0:
            return NO_DEEP_PLACEMENT
        if self._batch_state.alone(item.request.request_id):
            # Guard 2b: see the docstring. Termination needs no cap: the
            # un-chained re-dispatch verifies the item's OWN tree and, if THAT
            # raises, resolves terminally through the ordinary
            # generic-exception path.
            return NO_DEEP_PLACEMENT
        if not deep.allows_chain_tip(is_local=verify_is_local):
            logger.info(
                'merge lane: %s takes the adjacent verify, no deep chain: '
                'merge_deep.chain_tip_hosts=%s and its verify lease is local',
                item.request.task_id, deep.chain_tip_hosts,
            )
            return NO_DEEP_PLACEMENT
        snapshot = self.chain_snapshot()
        rule_plan = self._rule_plan(item, snapshot)
        if rule_plan is None:
            return NO_DEEP_PLACEMENT
        reason = ChainDepthReason.cost_rule(
            pass_estimate=1 - rule_plan.rates.defect_rate, queue_depth=1 + len(snapshot),
        )
        links = _rule_links(rule_plan, snapshot)
        if not links:
            return DeepPlacement(plan=None, depth_reason=reason, rule_plan=rule_plan)
        plan = self._reserve_chain(item, links, verify_is_local=verify_is_local)
        return DeepPlacement(plan=plan, depth_reason=reason, rule_plan=rule_plan)

    def _rule_plan(self, item: RealMergeItem, snapshot: tuple[MergeRequest, ...]) -> RulePlan | None:
        """The batch rule's plan for this dispatch over *snapshot* (tasks 11053, 11055).

        A waiting request counts as cleared when the batch state holds a cleared
        tip for it; its branch is not read, because this placement is synchronous
        (task 7824). A raise is logged and gives None, so the dispatch goes alone (B4).
        """
        try:
            self._rate_window.refresh()
            rid = item.request.request_id
            front = Candidate(rid, self._batch_state.kind(rid, item.merged_branch_tip))
            waiting = [
                Candidate(r.request_id, Kind.NEW if self._batch_state.cleared_at(r.request_id) is None else Kind.CLEARED)
                for r in snapshot
            ]
            return plan_members(
                front, waiting, self._rate_window.rates,
                caps=Caps.of(self._merge_evidence), scanning=self._scan_queue.scanning,
            )
        except Exception:
            logger.exception('merge lane: the batch rule\'s plan for %s raised', item.request.task_id)
            return None

    def _reserve_chain(
        self, item: RealMergeItem, links: tuple[MergeRequest, ...],
        *, verify_is_local: bool,
    ) -> ChainPlan | None:
        """Plan a chain of *links* behind *item* and reserve them provisionally;
        ``None`` when *item* has no merge commit."""
        # The links are the rule's members after the front, in pool order; the
        # base is the DISPATCHING ITEM's merge commit, never
        # frozen_prefix_tip(): the chain must run THROUGH this item, and seeding
        # at the frozen tip would skip it -- a hole that breaks the in-order
        # landing δ's CAS walk depends on.
        base = item.merge_result.merge_commit
        if base is None:
            # Unreachable in practice -- a RealMergeItem only exists for a
            # SUCCESSFUL merge -- but the field is Optional, and a chain seeded
            # at a None base would be a chain with no anchor. Decline rather
            # than assert: this is the OPTIONAL deep path, and it must never be
            # the thing that crashes a dispatch.
            return None
        plan = ChainPlan(links=links, base=base, verify_is_local=verify_is_local)
        self._chain_reservations.reserve_candidates(item.request, plan.links)
        return plan

    async def _build_planned_chain(
        self, item: RealMergeItem, plan: ChainPlan,
    ) -> ChainResult | None:
        """Build *plan* inside *item*'s verify task, then confirm its reservation
        onto the built links, or release it on None or any raise (task 7824)."""
        owner = item.request
        try:
            result = await self._build_deep_chain(item, plan)
        except BaseException:
            self._chain_reservations.release(owner.request_id)
            raise
        if result is None:
            self._chain_reservations.release(owner.request_id)
            return None
        chained = {task_id for task_id, _ in result.links}
        self._chain_reservations.confirm(
            owner.request_id,
            link_request_ids={c.request_id for c in plan.links if c.task_id in chained},
            tip=result.tip,
            timeout_secs=owner.config.merge_deep.chain_reservation_timeout_secs,
        )
        return result

    async def _build_deep_chain(
        self, item: RealMergeItem, plan: ChainPlan,
    ) -> ChainResult | None:
        """Build *plan*'s links onto its base, bounded by the build deadline;
        None (the adjacent verify) on overrun, error or zero links.

        Its links are reserved for the whole call (task 7720), so no other
        consumer of the lane buffers can take one mid-build.
        """
        # Bound on the whole build: one lane acquisition (a warm lane's
        # reset/clean and CoW re-seed of target/ for a local verify, a `git
        # worktree add` for a remote one) plus the merges; no cargo. The 1800 s
        # default sits above reify's measured whole-process p99 (seeds, n=401
        # over 2026-10-15..30: p99 899 s, last 7 d 1003 s, week 44 1168 s, max
        # 1272 s; plus <=28 s reset/clean, <=30 s lock wait, ~0.5 s per merge).
        # A cancel during acquisition gives the lane back: see build_chain's
        # Caller-cost note.
        chain_build_timeout_secs = item.request.config.merge_deep.chain_build_timeout_secs
        _build_t0 = self._clock.monotonic()
        try:
            async with self._clock.deadline(chain_build_timeout_secs):
                result = await build_chain(
                    self._git_ops,
                    plan.links,
                    plan.base,
                    verify_is_local=plan.verify_is_local,
                )
        except TimeoutError:
            # FAIL-OPEN. An overrun is not a merge fault, so it must not fail
            # the dispatch -- it degrades to today's adjacent verify. WARNING, not
            # INFO: a build that cannot finish inside chain_build_timeout_secs
            # means a wedged lane or a pathological repo, and a silent degrade is
            # exactly what the no-silent-fail-soft design invariant forbids.
            #
            # DELIBERATELY NARROW -- `asyncio.CancelledError` is NOT caught
            # here, and must not be added. The clock's deadline converts its OWN
            # expiry into TimeoutError (merge_lane/ports.py::ClockPort.deadline),
            # so a CancelledError escaping
            # the context manager above can ONLY be EXTERNAL cancellation: the
            # teardown of the verify task this build runs in (task 7824).
            # Absorbing it would CONSUME the cancel request and launch a whole
            # verify for an entry that was torn down -- breaking the
            # "CancelledError is never absorbed" invariant, and logging
            # the "exceeded %.0fs" WARNING below at an operator hunting a
            # wedged lane that does not exist. CancelledError derives from
            # BaseException, not Exception, so the fail-open arm directly below
            # does not re-catch it either: it propagates, as it must.
            #
            # The task-4306 `current_task().cancelling() > 0` discrimination
            # (see the verify-await site) is deliberately NOT copied here, and
            # adding it "for consistency" would be wrong: that idiom exists to
            # tell a LEGITIMATE self-cancel from an external one, and there is
            # no legitimate self-cancel on this path -- the clock's deadline has
            # already claimed its own expiry as TimeoutError, so nothing but an
            # external cancel can reach this frame as a CancelledError.
            logger.warning(
                'deep chain build exceeded %.0fs for %s (depth=%d) -- '
                'falling back to the adjacent verify',
                chain_build_timeout_secs, item.request.task_id, plan.depth,
            )
            return None
        except Exception:
            # Same fail-open contract as acquire_chain_build_lane's never-raise
            # promise (merge_liveness.py:777-780) and _probe_verify_placement's
            # defensive fall-back: a bug in the OPTIONAL deep path must never
            # crash the dispatch hot path the whole queue depends on.
            logger.exception(
                'deep chain build failed for %s -- falling back to the '
                'adjacent verify', item.request.task_id,
            )
            return None
        if not result.links:
            # A zero-link result NEVER holds a lane -- build_chain already
            # released it on that path (merge_types.py "Lane ownership") -- so
            # do NOT release here: that would return a FREE lane to the pool a
            # second time.
            return None
        # NON-EMPTY: this result HOLDS its lane, and release is now the
        # CALLER's obligation, exactly once, on every exit.
        #
        # BUILD COST: the build's wall clock inside the verify task (task
        # 7824), held on the verify's host lease. Measured here, caller-side,
        # so it covers lane acquisition and the timeout wrapper as well as
        # build_chain's body, and emitted as `chain_build_ms` on the
        # merge_verify event beside `chain_items`, so build time is never read
        # as verify time.
        result.build_ms = _elapsed_ms(_build_t0)
        return result

    # ── MQ-invariants iota (task 1994): resource-conservation audits ────────
    #
    # Two pure, fail-safe audit methods mirroring the two_layer_invariants
    # idiom immediately above: each returns list[str] (empty = healthy),
    # never raises, and is OBSERVATION ONLY (PRD design decision 4) — see
    # _check_resource_audit / _alarm_resource_audit below for the
    # heartbeat-driven WARNING + dedup'd L1 escalation this feeds.

    def _inflight_speculative_count(self) -> int:
        """Return the count of speculative items now owned by the verifier.

        Single source of truth for the ``inflight_speculative`` term shared
        by :meth:`snapshot`'s ``'speculation'`` key and
        :meth:`speculation_accounting_violations`.

        Task 2160 (η): conservation is now structural rather than location-
        audited. Every permit transfer (``SpeculationController.on_transfer``/
        ``on_transfer_terminal``) stamps the detached :class:`SpecPermit`
        token onto the pipeline item/entry's ``.permit`` field, and every
        verifier-side release routes through
        ``self._speculation_ledger.release(permit)``. So
        ``self._speculation_ledger.live`` already contains exactly the set of
        not-yet-released permits — both the one the merger currently holds
        (``held_by_merger``) and the ones transferred to the verifier (this
        method's return value). Subtracting the merger's own held permit from
        ``len(live)`` yields the verifier-owned count directly, independent
        of which of ``self._inflight``/``self._verifier_queue``/
        the redispatch park/the finalize-head window/the dispatch-gap
        window the item currently sits in — the five-location scan those
        transient fields used to require (tasks 2063/2096) is no longer
        needed. Those fields (``_finalizing_head``/``_dispatching_item``) have
        since been deleted entirely (task 2435 kappa-b): the windows they
        used to cover are now derived from the registry (see
        :meth:`_finalizing_head_entry`) rather than tracked by a side-field.
        """
        return (
            len(self._speculation_ledger.live)
            - self._speculation_controller.held_by_merger
        )

    def _inflight_cap_count(self) -> int:
        """Return the count of in-flight merge-ahead-cap permits.

        Task 2161 (θ): conservation is now structural rather than a
        ``_verifier_queue`` scan. Every acquired :class:`CapPermit` is
        registered in ``self._merge_ahead_ledger.live`` and discarded only
        when released ON-DRAIN (or by the caller's redispatch-clear, which
        follows an ON-DRAIN release that already happened — see
        ``VerifyDispatcher.dispatch``), so ``len(live)`` is already exactly the
        in-flight count. Mirrors :meth:`_inflight_speculative_count`'s
        ledger-derived collapse (task 2160/η).
        """
        return len(self._merge_ahead_ledger.live)

    def speculation_accounting_violations(self) -> list[str]:
        """Return I4 permit/cap conservation violations as human-readable strings.

        Empty list → both conservation identities hold. Checks:

          (a) speculation-slot identity: ``slot_available + len(ledger.live)
              == depth`` (task 2160/η, PRD DD6) — the ledger-derived
              collapse of the permit-conservation identity task theta/1993
              built ``SpeculationController`` to make computable. Equivalent
              to the decomposed ``slot_available + held_by_merger +
              inflight_speculative == depth`` form (still exposed via
              :meth:`snapshot`'s ``'speculation'`` key for callers that want
              the merger/verifier split) since ``len(ledger.live) ==
              held_by_merger + inflight_speculative`` once every permit
              release routes through the ledger.
          (b) merge-ahead-cap identity: ``merge_ahead_ledger.slot_available +
              len(merge_ahead_ledger.live) == depth`` (task 2161/θ) — the
              ledger-derived collapse of the Mechanism-1 cap analogue,
              mirroring identity (a)'s structural form. Equivalent to the
              prior ``merge_ahead_cap._value + inflight_cap_count == depth``
              form since ``_inflight_cap_count`` now reads ``len(live)``
              directly.
          (c) merge-ahead-cap handoff cross-check: every :class:`RealMergeItem`
              currently sitting in ``_verifier_queue`` with a non-``None``
              ``cap_permit`` has that exact token present in
              ``merge_ahead_ledger.live``. (b) derives both of its operands
              from the ledger itself (``slot_available`` and ``len(live)``),
              so it is tautological against a handoff/threading regression
              (e.g. a stale or prematurely-released token stamped onto an
              item); this check instead walks the actual queue contents —
              independent of the ledger's own bookkeeping — and would catch
              exactly that class of bug even though (b) stays green.
          (d) spec-lane leak: no ``_spec-`` pool lane stays ASSIGNED without a
              live in-flight entry accounting for it (task 11485); the rule is
              :func:`~orchestrator.merge_lane.spec_lane_audit.spec_lane_leak_violations`.

        Returns ``[]`` immediately when ``not self._running``: ``stop()``
        deliberately over-releases both semaphores by ``depth + 1`` as a
        shutdown safety valve, which would otherwise read as a spurious
        violation (extra permits, not a leak).

        Pure/synchronous (no await, no git calls). Fail-safe: each identity
        check has its own try/except so an unexpected exception in one never
        suppresses the other, and is surfaced as a violation string rather
        than raised — mirrors :meth:`two_layer_invariants`'s idiom. Reads
        ``self._speculation_ledger``/``self._speculation_controller.snapshot()``
        and the cap helper below; deliberately does NOT call ``self.snapshot()``
        (that would recurse via the ``resource_audit`` key).
        """
        if not self._running:
            return []

        violations: list[str] = []

        # ── (a) speculation-slot identity ────────────────────────────────────
        try:
            spec = self._speculation_controller.snapshot()
            depth = spec['depth']
            slot_available = spec['slot_available']
            live_permits = len(self._speculation_ledger.live)
            total = slot_available + live_permits
            if total != depth:
                violations.append(
                    f'speculation-slot conservation violated: slot_available'
                    f'({slot_available}) + live_permits({live_permits}) == '
                    f'{total}, expected depth={depth}'
                )
        except Exception as exc:  # pragma: no cover — defensive
            violations.append(
                f'speculation_accounting_violations: speculation-slot check raised: {exc}'
            )

        # ── (b) merge-ahead-cap identity ─────────────────────────────────────
        try:
            depth = self._speculation_depth
            cap_available = self._merge_ahead_ledger.slot_available
            inflight_cap = self._inflight_cap_count()
            total = cap_available + inflight_cap
            if total != depth:
                violations.append(
                    f'merge-ahead-cap conservation violated: '
                    f'merge_ahead_cap_available({cap_available}) + '
                    f'inflight_cap_count({inflight_cap}) == {total}, '
                    f'expected depth={depth}'
                )
        except Exception as exc:  # pragma: no cover — defensive
            violations.append(
                f'speculation_accounting_violations: merge-ahead-cap check raised: {exc}'
            )

        # ── (c) merge-ahead-cap handoff cross-check ──────────────────────────
        # Independent of (b): (b)'s two operands both come from the ledger
        # itself, so it cannot see a handoff bug where an item's stamped
        # cap_permit has drifted out of sync with the ledger (a stale/foreign
        # token, or a premature release while the item is still queued). This
        # walks the actual verifier-queue contents instead — the same
        # internal-deque access `snapshot()` uses for its 'awaiting_verify'
        # section — and cross-validates each RealMergeItem's cap_permit
        # against merge_ahead_ledger.live by identity.
        #
        # This reintroduces an O(n) _verifier_queue scan that
        # _inflight_cap_count()'s ledger-derived len(live) collapse (above)
        # was written to avoid — deliberately: this method is a diagnostic/
        # audit path (heartbeat-driven, not per-item hot path), and (c) checks
        # a property (c) alone can see, so the O(1) win on the common
        # conservation check (b) still stands. Not gated behind a flag unless
        # this call site becomes hot.
        try:
            for _vq_item in list(self._verifier_queue._queue):  # type: ignore[attr-defined]
                if (
                    isinstance(_vq_item, RealMergeItem)
                    and _vq_item.cap_permit is not None
                    and _vq_item.cap_permit not in self._merge_ahead_ledger.live
                ):
                    violations.append(
                        'merge-ahead-cap handoff violated: RealMergeItem in '
                        '_verifier_queue carries a cap_permit not present in '
                        'merge_ahead_ledger.live (stale or prematurely-released '
                        'token)'
                    )
        except Exception as exc:  # pragma: no cover — defensive
            violations.append(
                f'speculation_accounting_violations: merge-ahead-cap handoff check raised: {exc}'
            )

        # ── (d) spec-lane leak ───────────────────────────────────────────────
        try:
            violations.extend(spec_lane_leak_violations(
                self._git_ops.spec_warm_lane_pool,
                [obj for obj in self._live_items.values() if isinstance(obj, InflightEntry)],
            ))
        except Exception as exc:
            violations.append(
                f'speculation_accounting_violations: spec-lane check raised: {exc}'
            )

        return violations

    def worktree_ledger_violations(
        self, *, now: float | None = None, grace_secs: float | None = None,
    ) -> list[str]:
        """Return I6 worktree-ledger violations as human-readable strings.

        Empty list → every on-disk ``_merge-*`` worktree is accounted for.
        Synchronously scans ``git_ops.worktree_base`` via ``os.scandir`` —
        NOT the async git-based ``GitOps._iter_merge_worktrees`` — because
        :meth:`snapshot` (this audit's primary caller) is strictly
        synchronous (no await, no lock).  A direct filesystem scan is also
        strictly-more-correct for leak detection: it catches worktrees git
        itself no longer tracks.

        Collects direct-child directories of ``worktree_base`` whose name
        starts with ``'_merge-'``, excluding the persistent warm worktree
        (:data:`PERSISTENT_MERGE_WORKTREE_NAME`, ``'_merge-verify'`` — reset
        in place every verify, never a leak).  Any such directory absent from
        :attr:`_owned_merge_worktrees` (this worker's liveness ledger; see
        its declaration for the full scope note) is a candidate leak, but is
        only flagged once its mtime age exceeds
        :attr:`LaneTimingBudgets.worktree_grace_secs`.  The grace window is the
        exemption mechanism for short-lived UNREGISTERED ``_merge-<uuid>``
        worktrees created by cold-shadow verify and drift-check (cleaned up
        in their caller's ``finally``, never registered) and for ordinary
        register/deregister races; a persistent leak eventually trips once
        it outlives the window.

        Each violation string carries its RECLAIM DISPOSITION (task 3622):
        below :attr:`LaneTimingBudgets.periodic_reap_min_age_secs` the tree is annotated as
        scheduled for automatic reclaim by
        :meth:`_maybe_reap_orphaned_merge_worktrees` (and names the age at
        which that comes due); at or above it, as overdue.  Since detection
        fires well before escalation does, this is what lets an operator tell
        a self-healing leak from a stuck one.  The string is the ONLY channel
        for the distinction — it is the single value flowing to all three
        consumers (the report log in :meth:`_check_resource_audit`, the
        ``snapshot()['resource_audit']`` census, and the escalation body), so
        annotating it reaches every consumer without adding a snapshot
        sub-key (``snapshot()`` is under an additive-only freeze and its
        ``resource_audit`` value is pinned by exact dict equality).

        A FOURTH CONSUMER, ADDED BY TASK 3203: this string is also the input
        to :func:`_resource_audit_fingerprint`, the coalescence key for
        :meth:`_check_resource_audit`'s report line.  Its FORMAT is therefore
        load-bearing for log CADENCE, not only for log content.  The
        normaliser elides the volatile AGE figure in ``(age Ns > grace Ms)``
        and keys on everything else — including the ``grace`` figure and the
        disposition suffix — so re-wording that span makes every poll read as
        a change and degrades to the pre-3203 log-every-poll cadence (loud,
        never silent), while making the disposition suffix volatile would
        make a real transition invisible.  ``TestResourceAuditFingerprint``
        in tests/test_merge_queue_resource_audit.py pins this method's real
        output against the normaliser and fails first on either drift.

        The
        disposition is computed against
        :attr:`LaneTimingBudgets.periodic_reap_min_age_secs`, NOT against the resolved
        *grace_secs* floor, so a raised-floor caller cannot misreport an
        in-window tree as overdue.  The leading text is unchanged.

        Returns ``[]`` immediately when ``not self._running``: mirrors
        :meth:`speculation_accounting_violations` — ``stop()`` drains and
        cleans up owned worktrees, so auditing during/after shutdown would
        report spurious violations.

        *now* is injectable for deterministic tests; defaults to
        ``time.time()``.

        *grace_secs* (task 3622) overrides the age floor for this call only;
        ``None`` inherits :attr:`LaneTimingBudgets.worktree_grace_secs`.  Mirrors
        :meth:`reap_orphaned_merge_worktrees`'s ``min_age_secs`` idiom — same
        module, same "None means inherit the lane timing" semantics — so
        detection and remediation expose the identical override shape.
        Raising the floor narrows WHICH leaks are reported and changes
        nothing else: every other exclusion (ownership, ``_merge-`` prefix,
        the persistent verify worktree, the ``_running`` guard) is orthogonal
        to it and still applies.  Its consumer is
        :meth:`_check_resource_audit`'s escalation predicate, which re-asks
        this question at :meth:`_resource_audit_escalation_age_secs` to find
        the leaks that have outlived their scheduled reclaim; the default
        callers (:meth:`snapshot`, and this method's own detection/logging
        path) keep the lower floor so the census stays truthful.

        Pure/synchronous (no await, no git subprocess). Fail-safe: never
        raises; any unexpected exception is caught and surfaced as a
        violation string, mirroring :meth:`two_layer_invariants`'s idiom.
        """
        if not self._running:
            return []

        violations: list[str] = []
        try:
            base = getattr(self._git_ops, 'worktree_base', None)
            if base is None or not base.is_dir():
                return []
            effective_now = now if now is not None else self._clock.now()
            grace = (
                grace_secs
                if grace_secs is not None
                else self._timing.worktree_grace_secs
            )
            owned = {p.resolve() for p in self._owned_merge_worktrees}
            with os.scandir(base) as it:
                candidates = list(it)
            for entry in candidates:
                name = entry.name
                if not name.startswith('_merge-') or name == PERSISTENT_MERGE_WORKTREE_NAME:
                    continue
                try:
                    if not entry.is_dir():
                        continue
                    mtime = entry.stat().st_mtime
                except OSError:
                    continue
                path = Path(entry.path).resolve()
                if path in owned:
                    continue
                age = effective_now - mtime
                if age > grace:
                    # Reclaim disposition (task 3622). Compared against the
                    # DESTRUCTION floor, never against the resolved `grace`
                    # above — `grace` may have been raised by a *grace_secs*
                    # caller, which would misreport an in-window tree as
                    # overdue.
                    reap_age = self._timing.periodic_reap_min_age_secs
                    disposition = (
                        f' — reclaim overdue: already past the periodic '
                        f'reaper\'s {reap_age:.0f}s destruction floor and '
                        f'still on disk'
                        if age >= reap_age
                        else f' — scheduled for automatic reclaim by the '
                             f'periodic reaper once it passes age '
                             f'{reap_age:.0f}s'
                    )
                    violations.append(
                        f'unregistered on-disk merge worktree {path} '
                        f'(age {age:.0f}s > grace {grace:.0f}s) absent from '
                        f'owned ledger — possible leak'
                        + disposition
                    )
        except Exception as exc:  # pragma: no cover — defensive
            violations.append(f'worktree_ledger_violations: check raised: {exc}')

        return violations

    async def reap_orphaned_merge_worktrees(
        self,
        *,
        recovered_branches: Collection[str] = (),
        now: float | None = None,
        min_age_secs: float | None = None,
    ) -> dict[str, list[str]]:
        """Reap aged unregistered on-disk ``_merge-*`` worktrees (I6 leak
        closure, task 2060).

        The remediation counterpart to :meth:`worktree_ledger_violations`:
        that method only DETECTS leaked worktrees; this method REMOVES them.
        Has two callers (task 3018 added the second): the one-shot startup/
        recovery sweep (see ``Harness._reap_orphaned_merge_worktrees``,
        which passes *recovered_branches* so a worktree backing a
        just-recovered in-flight merge is re-adopted rather than reaped),
        and the periodic steady-state sweep from
        :meth:`_maybe_reap_orphaned_merge_worktrees` (invoked every
        ``_reap_interval_s`` from :meth:`_heartbeat_loop`, always with no
        *recovered_branches* since re-adoption is a startup-only concern).
        Together they backstop three orphan sources — a caller's ``finally``
        cleanup skipped by a mid-run SIGTERM, an orchestrator restart that
        wipes :attr:`_owned_merge_worktrees` while the on-disk worktree (and
        its ``.git/worktrees`` admin entry) survives, and a leak that first
        crosses grace mid-run (only ever reclaimed by the periodic sweep,
        since the one-shot startup sweep has already run by then).

        Reuses :meth:`worktree_ledger_violations`'s exact os.scandir discovery
        so remediation stays symmetric with detection: direct children of
        ``git_ops.worktree_base`` whose name starts with ``'_merge-'``,
        excluding the persistent warm worktree
        (:data:`PERSISTENT_MERGE_WORKTREE_NAME`) and any path already present
        in :attr:`_owned_merge_worktrees`.  A candidate is only removed (via
        :meth:`GitOps.cleanup_merge_worktree`) once its mtime age exceeds
        *min_age_secs*, which defaults to
        :attr:`LaneTimingBudgets.worktree_grace_secs` — the same grace window
        :meth:`worktree_ledger_violations` uses — so a worktree from a
        just-started concurrent merge (register-after-create race) is never
        touched.

        DETECT-EARLY / DESTROY-LATE (task 3018).  *min_age_secs* exists so the
        periodic steady-state caller can destroy at a STRICTLY LARGER floor
        (:attr:`LaneTimingBudgets.periodic_reap_min_age_secs`) than the audit detects at.
        Detection is deliberately unchanged: :meth:`worktree_ledger_violations`
        and :meth:`_check_resource_audit` keep flagging at
        :attr:`LaneTimingBudgets.worktree_grace_secs` and stay observation-only
        (PRD design decision 4), so a tree between the two thresholds is still
        reported on every heartbeat — it is simply not destroyed yet.  Only
        this remediation pass destroys.  Leaving *min_age_secs* as ``None``
        keeps the startup/recovery caller (``Harness._reap_orphaned_merge_worktrees``)
        byte-identical to its pre-3018 behaviour.

        Note the age gate is DEFENSE-IN-DEPTH, not the primary protection for
        a live verify: throwaway verify worktrees hold
        ``merge_verify_lease(lane_dir=wt)`` for the duration of their verify
        (``merge_lane/shadow.py::_run_cold_shadow_verify`` /
        ``merge_lane/liveness.py::drift_check_lane``), so
        :meth:`GitOps.remove_merge_worktree_guarded` refuses them with
        ``'skipped_lease_held'`` regardless of age.

        Before the reap scan, *recovered_branches* (the branches of merge
        requests recovered from the durable journal — see
        ``Harness._recover_pending_merges``) are each resolved via
        :meth:`GitOps.find_inflight_merge_worktree`, the documented
        cross-restart branch→on-disk-worktree oracle.  Any match is
        RE-ADOPTED — registered into :attr:`_owned_merge_worktrees` via
        :meth:`_register_owned_merge_worktree` — rather than left to the reap
        scan, since it backs a legitimate in-flight merge regardless of age
        (re-adoption bypasses the grace gate entirely).

        *now* is injectable for deterministic tests; defaults to
        ``time.time()``.  *min_age_secs* overrides the destruction floor;
        defaults to :attr:`LaneTimingBudgets.worktree_grace_secs`.

        Returns ``{'readopted': [...], 'reaped': [...]}`` — string paths of
        every worktree re-adopted / removed this sweep.  Returns
        ``{'readopted': [], 'reaped': []}`` immediately when ``worktree_base``
        is missing or not a directory.
        """
        readopted: list[str] = []
        reaped: list[str] = []

        base = getattr(self._git_ops, 'worktree_base', None)
        if base is None or not base.is_dir():
            return {'readopted': readopted, 'reaped': reaped}

        for branch in recovered_branches:
            try:
                wt = await self._git_ops.find_inflight_merge_worktree(branch)
            except Exception:
                # Fail-open: one branch's oracle miss must never abort the
                # startup sweep (find_inflight_merge_worktree runs git).
                logger.warning(
                    'reap_orphaned_merge_worktrees: find_inflight_merge_worktree '
                    'failed for branch %s — skipping re-adoption',
                    branch, exc_info=True,
                )
                continue
            if wt is not None:
                self._register_owned_merge_worktree(wt)
                readopted.append(str(wt.resolve()))

        effective_now = now if now is not None else self._clock.now()
        grace = (
            min_age_secs
            if min_age_secs is not None
            else self._timing.worktree_grace_secs
        )
        # Computed AFTER re-adoption so the reap scan below skips paths just
        # re-adopted above (re-adoption is exempt from the grace gate).
        owned = {p.resolve() for p in self._owned_merge_worktrees}

        try:
            with os.scandir(base) as it:
                candidates = list(it)
        except OSError:
            # Fail-open: worktree_base vanished / became unreadable in the
            # TOCTOU window after the is_dir() guard above.  Honour the
            # never-raise contract — return the report-so-far (any re-adoptions
            # already applied are preserved) rather than aborting startup.
            # Mirrors worktree_ledger_violations' defensive scan wrap.
            logger.warning(
                'reap_orphaned_merge_worktrees: scandir of %s failed — '
                'skipping reap scan this sweep', base, exc_info=True,
            )
            candidates = []
        for entry in candidates:
            name = entry.name
            if not name.startswith('_merge-') or name == PERSISTENT_MERGE_WORKTREE_NAME:
                continue
            try:
                if not entry.is_dir():
                    continue
                mtime = entry.stat().st_mtime
            except OSError:
                continue
            path = Path(entry.path).resolve()
            if path in owned:
                continue
            age = effective_now - mtime
            if age > grace:
                try:
                    await self._git_ops.cleanup_merge_worktree(path)
                except Exception:
                    # Fail-open: one worktree's removal failure must never
                    # abort the sweep of the remaining orphans.
                    logger.warning(
                        'reap_orphaned_merge_worktrees: cleanup_merge_worktree '
                        'failed for %s — leaving for a later sweep',
                        path, exc_info=True,
                    )
                    continue
                reaped.append(str(path))

        if reaped or readopted:
            logger.info(
                'reap_orphaned_merge_worktrees: reaped=%d readopted=%d',
                len(reaped),
                len(readopted),
            )

        return {'readopted': readopted, 'reaped': reaped}

    async def _maybe_reap_orphaned_merge_worktrees(self, now: float) -> None:
        """Periodic/steady-state counterpart to the startup-only reap sweep
        (task 3018 — closes the observe-but-never-reclaim gap).

        :meth:`reap_orphaned_merge_worktrees` is lease-safe and already
        reaps aged unregistered ``_merge-*`` worktrees while preserving
        owned/lease-held ones, but it was previously invoked only once at
        worker construction/recovery time (see
        ``Harness._reap_orphaned_merge_worktrees``). A leak that first
        crosses :attr:`LaneTimingBudgets.worktree_grace_secs` mid-run therefore
        sat unreaped until the next orchestrator restart — up to the fleet's
        8h redeploy window — even though the observation-only resource audit
        (:meth:`_check_resource_audit` / :meth:`worktree_ledger_violations`)
        reported it on every heartbeat. This helper is invoked from
        :meth:`_heartbeat_loop` so the sweep also runs periodically in
        steady state, bounding a leak's on-disk lifetime instead of leaving
        it until the next restart.

        Deliberately calls :meth:`reap_orphaned_merge_worktrees` with NO
        ``recovered_branches``: re-adoption from the durable journal is a
        startup-only concern (recovery), and in steady state a live merge's
        worktree is already registered in :attr:`_owned_merge_worktrees`
        (and therefore skipped by the reap scan) well before it could ever
        approach the grace window.

        Leaves :meth:`_check_resource_audit` / :meth:`worktree_ledger_violations`
        untouched — they remain observation + escalation only (PRD design
        decision 4); this is a deliberately SEPARATE remediation pass, not a
        change to the audit's mutation-free contract.

        DESTROYS AT A STRICTLY LARGER FLOOR THAN THE AUDIT DETECTS AT.  Passes
        ``min_age_secs=`` :attr:`LaneTimingBudgets.periodic_reap_min_age_secs` rather than
        inheriting :attr:`LaneTimingBudgets.worktree_grace_secs`, so promoting
        this sweep to steady state does not silently re-purpose a *detection*
        threshold as a *destruction* deadline.  The audit keeps flagging a
        tree in the band on every heartbeat; only this pass destroys, and only
        past the larger floor (derived in
        ``orchestrator/verify_budget.py::derive_lane_timing``).  That floor is defense-in-depth behind the primary
        protection: a live throwaway verify worktree holds
        ``merge_verify_lease(lane_dir=wt)`` across its verify
        (``merge_lane/shadow.py::_run_cold_shadow_verify`` /
        ``merge_lane/liveness.py::drift_check_lane``), so this sweep skips it via
        ``'skipped_lease_held'`` regardless of age.

        Rate-limited by :attr:`_reap_interval_s` (default 300s), mirroring
        the :attr:`_last_heartbeat_at` / :attr:`_heartbeat_interval_s`
        clock-injected idiom, with one deliberate divergence (task 3018
        amendment): :attr:`_last_reap_at` is seeded to real construction
        time rather than 0.0, so the FIRST periodic sweep fires one full
        :attr:`_reap_interval_s` after worker construction rather than on
        the first heartbeat poll.  That seed is a backstop:
        ``Harness._launch_merge_worker_loop`` starts this loop only after the
        startup recovery sweep (``Harness._reap_orphaned_merge_worktrees``)
        has re-adopted any worktree backing a recovered in-flight merge, and
        the seed keeps the first sweep a full interval clear of construction
        even so.  Each subsequent call is a no-op until at least
        ``_reap_interval_s`` seconds have elapsed since the last sweep. This
        bounds a leak's on-disk lifetime to roughly
        ``periodic_reap_min_age_secs + _reap_interval_s`` after startup
        settles, instead of up to the next restart.
        """
        if now - self._last_reap_at < self._reap_interval_s:
            return
        self._last_reap_at = now
        await self.reap_orphaned_merge_worktrees(
            now=now, min_age_secs=self._timing.periodic_reap_min_age_secs,
        )

    def _verify_base_divergence_at_dispatch(
        self,
        item: SpeculativeItem,
        main_sha: str,
    ) -> VerifyBaseDivergence | None:
        """Detect, log and escalate a real-verify dispatched off both the
        frozen tip and the newest live tip (PRD §5.3; task 11002).

        A DETECTOR, never a refusal (esc-3206-3): it changes no control flow
        and mutates no lane state.  The soundness property §5.3 reaches for is
        enforced at ADOPTION time by INV-3: :meth:`_void_and_remerge` (called
        from :meth:`_finalize_inflight`) discards a PASS *or* FAIL verdict
        whose ``base_sha`` is a known-dead commit.  Dispatch time cannot know
        whether the item frozen ahead will land or fail; adoption time can.

        Called from VerifyDispatcher.dispatch immediately before launching the real-verify
        task, with that call's freshly fetched main (fail-open: skipped on a
        get_main_sha error).  VerifyDispatcher.dispatch stamps the returned record on the
        entry, so the WARNING, the L1 and :meth:`verify_base_divergences` are
        one computation.  The policy, fell-to-main carve-out included, is
        :func:`detect_verify_base_divergence`.
        """
        live_tip = self._newest_live_tip(Chooser.DETECTOR)
        self._lineage_shadow.on_dispatch(item, main_sha, expected_tip=self.frozen_prefix_tip(main_sha))
        divergence = detect_verify_base_divergence(
            item,
            self.frozen_prefix_tip(main_sha),
            live_tip=None if live_tip is None else live_tip.sha,
            verify_depth=len(self.frozen_prefix()),
            observed_at=self._clock.now(),
        )
        if divergence is None:
            return None
        logger.warning(
            'ε=1890 §5.3 guard (verify-base detector): task %s (rid=%s) dispatched for '
            'real-verify against a base (%r) that is NOT the frozen-prefix tip '
            "(%r) nor the newest live tip; verify_depth=%d.  Recorded in snapshot()['verify_base_divergences'] "
            'and filed as an L1 merge_verify_base_divergence; control flow '
            'unchanged (esc-3206-3, PRD §5.3).',
            divergence.task_id,
            divergence.request_id,
            divergence.base_sha,
            divergence.expected_tip,
            divergence.verify_depth,
        )
        try:
            alarm_verify_base_divergence(
                self._escalation_queue, divergence, event_store=self._event_store,
            )
        except Exception:
            logger.warning(
                'verify-base divergence L1 for rid=%s failed to file; the record '
                'stands on the entry', divergence.request_id, exc_info=True,
            )
        return divergence

    async def _acquire_next_request(self) -> MergeRequest | None:
        """Return the next pickable request, blocking if nothing is available.

        Drains _queue into lane buffers, then picks the highest-priority
        non-halted item.  When nothing is pickable it waits on FIRST_COMPLETED
        of (a) the persistent _pending_get future that will fire when a new
        item arrives, and (b) the _resume_signal that fires when a lane is
        un-halted.  Only the _resume_signal.wait() task is ever cancelled;
        the queue.get() task (_pending_get) persists to avoid the lost-item
        hazard of cancelling a pending get().

        Returns None when all lane-buffer items have been returned and the
        shutdown sentinel has been seen or stop() has been requested.
        """
        while True:
            # Buffer anything the persistent getter or the queue delivered.
            # Sets _shutdown_signaled if the sentinel is encountered.
            self._harvest_pending_get()
            self._drain_queue_into_lanes()

            # δ/1889 — refresh the conflict-graph over the unfrozen suffix.
            # The debounce (signature check) makes repeated calls cheap when
            # neither the suffix composition nor main_sha has changed.
            # Note: the speculative-merge prefetch path may observe a slightly
            # stale graph for items dispatched before the next acquire; that
            # staleness window is bounded by one acquire cycle and is
            # intentional (ε/ζ/η consume the relation, not the merge outcome).
            await self._intake.recompute_suffix_conflict_graph()

            # η/1892 — graph-time bounce: divert suffix items that conflict with
            # the frozen-prefix tip before they can consume a verify slot.
            # Bounced items are either re-queued (clean rebase) or escalated
            # (real conflict / cap exceeded); either way they are NOT returned
            # by pop_next_pickable() this cycle.
            await self._intake.bounce_conflicting_suffix_items()

            await apply_pending_convictions(self._conviction_lane())
            req = self._intake.pop_next_pickable()
            if req is not None:
                return req

            # Lane buffers empty — check shutdown before blocking.
            if self._shutdown_signaled:
                return None
            # Checked with no await before the resume-signal clear below, so a
            # halt_admission arriving during the awaits above is never lost.
            if await self._dissolve_coalesce_trains_if_halted():
                continue
            if self._stop_requested.is_set():
                return None

            # Nothing pickable — wait for EITHER a new arrival OR a lane resume;
            # the loop top harvests the arrival.
            arrival = self._live_pending_get()
            self._resume_signal.clear()
            resume_task = asyncio.ensure_future(self._resume_signal.wait())
            try:
                await asyncio.wait(
                    [arrival, resume_task], return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                if not resume_task.done():
                    resume_task.cancel()

    def _live_pending_get(self) -> asyncio.Task:
        """The persistent queue getter, started when none is live.

        Never replaced while it holds an undelivered item: only
        :meth:`_harvest_pending_get` clears it.  Cancelling a pending
        ``get()`` could lose an item, so it persists across waits.
        """
        if self._pending_get is None:
            self._pending_get = asyncio.ensure_future(self._queue.get())
        return self._pending_get

    def _harvest_pending_get(self) -> None:
        """Buffer the item the persistent getter delivered, noting a shutdown sentinel."""
        if self._pending_get is None or not self._pending_get.done():
            return
        item = self._pending_get.result()
        self._pending_get = None
        if item is None:
            self._shutdown_signaled = True
        else:
            self._intake.buffer_owned_request(item)

    def _end_pending_get_for_shutdown(self, shutdown: MergeOutcome) -> None:
        """End the merger's persistent getter for shutdown (task 8786).

        A pending getter has taken nothing, so it is cancelled.  A done one
        holds a request that no lane buffer or queue drain meets, as a raw
        cancel of run() leaves it (:meth:`_detach_pending_getter`), so that
        request is resolved with *shutdown* and retired.  It is resolved here
        rather than buffered: stop() is not the merger, which alone writes the
        lane buffers.  A getter that was cancelled, or whose ``get()`` raised,
        holds nothing to resolve.
        """
        getter, self._pending_get = self._pending_get, None
        if getter is not None and not getter.done():
            getter.cancel()
            return
        if getter is None or getter.cancelled() or getter.exception() is not None:
            return
        item = getter.result()
        if item is None:
            return
        if not item.result.done():
            item.result.set_result(shutdown)
        self._retire_item(item.request_id)

    # ── ι=1894 metric wiring helpers ─────────────────────────────────────────

    def _note_merge_started(self, request_id: str) -> None:
        """Stash the current main_position for a request entering the merger.

        Called when a MergeRequest is dequeued and about to be merged.
        Records the landing count at merge-start so that if the merge later
        conflicts we can compute drift = main_position_now − stashed_base.
        """
        self._drift_base[request_id] = self._merge_metrics.main_position

    def _note_merge_landing(self, request_id: str) -> None:
        """Record a clean landing and remove the stashed drift base.

        Called inside the ``outcome.status == 'done'`` clean-landing branch.
        Increments the landings counter (advancing main_position by 1) and
        pops any _drift_base entry for this request.
        """
        self._merge_metrics.record_landing()
        self._drift_base.pop(request_id, None)

    def _note_merge_retry(self) -> None:
        """Record a merge retry (CAS failure or gate reverify).

        Called by the single-branch landing's CAS ports
        (:class:`_LandingCasPorts`) for every ``'cas_failed'`` and
        ``'rebased_pending_reverify'`` advance.

        **Retry definition**: ``retries_per_landing`` counts every incremental
        CAS or gate round: both ``cas_failed`` (transient atomic-swap loss) and
        ``rebased_pending_reverify`` (main advanced under the request; needs a
        fresh re-verify against the new tip).  Both represent additional merge
        work driven by contention and map naturally to the operator's question
        "how often does this queue re-attempt merges?"  If you need to
        distinguish rebase-rebounded reverifies from pure CAS races, read the
        ``cas_retry`` and ``gate_retry`` ``merge_attempt`` rows, which number
        one landing's attempts against its single budget
        (``merge_lane/cas_loop.py``).
        """
        self._merge_metrics.record_retry()

    def _note_conflict_detected(self, request_id: str) -> None:
        """Record a drift sample when a merge conflict is detected.

        Computes drift = current main_position − stashed_base (the landing
        count at merge-start), records it as a drift sample, and pops the
        _drift_base entry.  Defensive: a missing entry (request not started
        via _note_merge_started) produces a drift of 0 rather than raising.
        """
        base = self._drift_base.pop(request_id, self._merge_metrics.main_position)
        drift = self._merge_metrics.main_position - base
        self._merge_metrics.record_drift(drift)

    # ── halt: delegated to the composed HaltState ─────────────────────────

    def halt_lane(self, lane: str, reason: str, *, owner_esc_id: str | None = None) -> None:
        self._halt_state.halt_lane(lane, reason, owner_esc_id=owner_esc_id)

    def unhalt_lane(self, lane: str, reason: str | None = None) -> None:
        self._halt_state.unhalt_lane(lane, reason)

    def is_lane_halted(self, lane: str) -> bool:
        return self._halt_state.is_lane_halted(lane)

    def halted_lane_waiter(self, task_id: str) -> MergeRequest | None:
        return self._intake.halted_lane_waiter(task_id)

    def set_lane_halt_owner(self, lane: str, esc_id: str) -> None:
        self._halt_state.set_lane_halt_owner(lane, esc_id)

    def lane_owned_by(self, esc_id: str) -> str | None:
        return self._halt_state.lane_owned_by(esc_id)

    def unhalt_lanes_owned_by(self, esc_id: str, reason: str | None = None) -> list[str]:
        return self._halt_state.unhalt_lanes_owned_by(esc_id, reason)

    def halt_for_wip(self, reason: str) -> None:
        self._halt_state.halt_for_wip(reason)

    def operator_halt(self, reason: str, *, holder: str | None = None) -> None:
        self._halt_state.operator_halt(reason, holder=holder)

    def set_halt_owner(self, esc_id: str) -> None:
        self._halt_state.set_halt_owner(esc_id)

    def is_halt_owner(self, esc_id: str) -> bool:
        return self._halt_state.is_halt_owner(esc_id)

    def unhalt_all_lanes(self, reason: str | None = None) -> None:
        self._halt_state.unhalt_all_lanes(reason)

    def unhalt_wip(self, reason: str | None = None) -> None:
        self._halt_state.unhalt_all_lanes(reason)

    @property
    def is_wip_halted(self) -> bool:
        return self._halt_state.is_wip_halted

    @property
    def halt_owner_esc_id(self) -> str | None:
        return self._halt_state.halt_owner_esc_id

    @property
    def is_operator_halted(self) -> bool:
        return self._halt_state.is_operator_halted

    @property
    def lane_halt_kind(self) -> HaltKind | None:
        return self._halt_state.lane_halt_kind

    @property
    def operator_halt_record(self) -> OperatorHalt | None:
        return self._halt_state.operator_halt_record

    def _abandon_outcome(self, task_id: str, count: int) -> MergeOutcome:
        """Build the terminal MergeOutcome for the loop-breaker.

        Kept as a method so tests can assert against the reason string via a
        single source.  Uses ``ABANDONED_REASON_PREFIX`` so downstream
        classifiers (task steward, dashboard) can recognise the outcome.
        """
        return MergeOutcome(
            'blocked',
            reason=(
                f'{ABANDONED_REASON_PREFIX} {count} times for task '
                f'{task_id} — manual investigation required. '
                'The merge queue has stopped retrying this task to avoid '
                'starving the queue behind a deterministic verify hang.'
            ),
        )

    def _drop_abandoned(self, req: MergeRequest) -> None:
        """Drop *req*, MERGING on the merger, whose waiter or operator cancelled it.

        Its future is already cancelled and nothing resolves it.
        """
        self._speculation_controller.on_abort()
        # ι=1894 amend: drop stashed drift base — request retired without
        # landing or conflict detection, so it would otherwise leak forever.
        self._drift_base.pop(req.request_id, None)
        # MQ-reliability kappa (task 2169): this request never proceeds past
        # MERGING — retire it here or it leaks in the registry forever.
        self._retire_item(req.request_id)

    def _request_abandoned(self, req: MergeRequest) -> bool:
        """True iff the requester cancelled the result future — drop the request."""
        if req.result.cancelled():
            logger.info(
                'Task %s: merge request abandoned by waiter '
                '(future cancelled) — dropping request without halting queue',
                req.task_id,
            )
            return True
        return False

    @property
    def is_admission_halted(self) -> bool:
        """True while :meth:`halt_admission` holds new merges and verifies back."""
        return self._admission_halt is not None

    @property
    def admission_halt(self) -> AdmissionHalt | None:
        """The admission halt in force -- why, who holds it, since when -- or None."""
        return self._admission_halt

    @property
    def holds_new_merges(self) -> bool:
        """Whether a halt holds new merges: a lane halt or the admission halt (task 6451).

        The lane's one answer to "is the merge queue halted" for operator
        tooling (``Harness.get_merge_halt_status``); a new halt kind that
        stops merges joins here, not at a caller.
        """
        return self.is_wip_halted or self.is_admission_halted

    def halt_admission(self, reason: str, *, holder: str | None = None) -> None:
        """Start no new merge or verify; let everything in flight finish (task 5371).

        The restart drain's stage A. The merger picks nothing and a merged
        item reaching dispatch is requeued as under :meth:`operator_halt`,
        but unlike that halt no in-flight verify is aborted, no lane reads
        WIP-halted and no escalation owns it: :meth:`resume_admission` alone
        reverses it. No coalesce train forms, and one that has not started is
        dissolved rather than left for a restart to drop; the merger is woken
        to do that. Idempotent.

        The halt is recorded as an :class:`AdmissionHalt` (task 6451).
        *holder* is display text naming whoever halts, None meaning
        unattributed. ``since_ts`` is stamped when admission stops; a re-halt
        while halted takes the new reason and holder but keeps it, so a
        re-asserted halt still shows how long admission has been stopped.
        """
        current = self._admission_halt
        if current is not None:
            self._admission_halt = dataclasses.replace(current, reason=reason, holder=holder)
            return
        self._admission_halt = AdmissionHalt(reason, holder, since_ts=self._clock.now())
        logger.warning('Merge admission halted: %s (holder: %s)', reason, holder)
        self._resume_signal.set()

    def resume_admission(self) -> None:
        """Reverse :meth:`halt_admission` and wake the merger. Idempotent."""
        if self._admission_halt is None:
            return
        logger.info('Merge admission resumed (was halted: %s)', self._admission_halt.reason)
        self._admission_halt = None
        self._resume_signal.set()

    def _note_verify_started(self, request_id: str) -> None:
        """Stamp now as the start of *request_id*'s current verify (task 5371).

        Called on every entry into a ``_RESTAMPED_STATES`` state, and by
        :meth:`_held_verify_on` before each verify the merger runs inline, so a
        deadline is always measured from the verify actually running.
        """
        self._phase_started[request_id] = self._clock.now()

    @contextlib.contextmanager
    def _held_verify_on(self, request_id: str, host: str) -> Iterator[None]:
        """Restart *request_id*'s drain deadline clock and report its inline
        verify on *host* while it runs, and only then (tasks 5371, 5245)."""
        self._note_verify_started(request_id)
        self._held_verify_host[request_id] = host
        try:
            yield
        finally:
            self._held_verify_host.pop(request_id, None)

    def _verifies_in_flight(self, now: float) -> list[VerifyInFlight]:
        """Every merge verify a restart would kill now, on any host (task 5371).

        The frozen entries (dispatched verifies and the finalize head), then
        every other item the lane holds mid-merge or mid-dispatch — a train
        verifying inline in the merger among them, which no entry represents
        (task 5245), and a dispatch that passed the admission gate just
        before a halt and has yet to start its verify.
        """
        found = [
            VerifyInFlight.for_request(
                entry.item.request,
                host=entry.verify_host,
                kind=VerifyInFlightKind.for_phase(self._entry_phase(entry)),
                started_ts=self._phase_started.get(
                    entry.item.request.request_id,
                    entry.started_at if entry.started_at is not None else now,
                ),
            )
            for entry in self._frozen_inflight_entries()
        ]
        return found + [record for _, record in self._held_verifies(now)]

    def _held_verifies(self, now: float) -> list[tuple[MergeRequest, VerifyInFlight]]:
        """Each item held mid-merge or mid-dispatch that no frozen entry
        represents, with its record.

        A record names a host only while the item's inline verify runs on it.
        The request rides beside its record, which carries no request_id.
        """
        frozen_ids = self.frozen_prefix()
        found: list[tuple[MergeRequest, VerifyInFlight]] = []
        for rid, state in self._lifecycle.non_terminal_items().items():
            if state not in _HELD_STATES or rid in frozen_ids:
                continue
            request = _request_of(self._live_items[rid])
            found.append((request, VerifyInFlight.for_request(
                request,
                host=self._held_verify_host.get(rid),
                kind=VerifyInFlightKind.held(
                    state.value, is_train=isinstance(request, GroupMergeRequest),
                ),
                started_ts=self._phase_started.get(rid, now),
            )))
        return found

    def _held_verifies_on_hosts(self, now: float) -> list[tuple[MergeRequest, VerifyInFlight]]:
        """The held verifies :meth:`snapshot` reports beside the in-flight entries (task 5245)."""
        return [
            (request, record) for request, record in self._held_verifies(now)
            if record.host is not None
        ]

    def cancel_request(self, request_id: str) -> MergeCancelVerdict:
        """Cancel the live request *request_id* for an operator, whoever awaits it.

        Cancels the request's result future with an :class:`OperatorMergeCancel`
        message; every phase's ``_request_abandoned`` checkpoint then drops the
        request and reaps what it holds, including a running verify.  A declared
        train is checked by ``_do_train_merge``'s abandonment checkpoints, and
        the lane reaps its merge worktree itself.  Refuses a request in its
        finalize window, a declared train from its CAS on, and a coalesce train
        or a single being stacked into one (:func:`_train_cancel_refusal`).
        Synchronous, so the merger and verifier cannot move the request between
        the lookup and the cancel.
        """
        found = self._undecided_request(request_id)
        if found is None:
            return MergeCancelVerdict(request_id, MergeCancelRefusal.NOT_LIVE)
        req, state = found
        refusal = _train_cancel_refusal(
            req, state, self._coalescing_ids, self._train_landing,
        )
        if refusal is None and (
            state in _FINALIZE_WINDOW_STATES or request_id in self._landing_link_ids
        ):
            refusal = MergeCancelRefusal.FINALIZE_WINDOW
        if refusal is None:
            req.result.cancel(OperatorMergeCancel(request_id))
        return MergeCancelVerdict(
            request_id, refusal, task_id=req.task_id, branch=req.branch.bare_id,
            state=_REGISTRY_STATE_TO_WIRE[state],
            awaited_by_workflow=req.awaited_by_workflow,
            lane_disposes_worktree=(
                isinstance(req, GroupMergeRequest)
                or state is ItemLifecycleState.GATE_REVERIFY
            ),
        )

    def _undecided_request(
        self, request_id: str,
    ) -> tuple[MergeRequest, ItemLifecycleState] | None:
        """The undecided request this lane holds under *request_id*, and its state."""
        live = self._live_items.get(request_id)
        state = self._lifecycle.current(request_id)
        if live is not None and state is not None:
            req = _request_of(live)
        else:
            req = next(
                (r for r in self._intake.queued_arrivals() if r.request_id == request_id), None,
            )
            state = ItemLifecycleState.QUEUED
        if req is None or req.result.done():
            return None
        return req, state

    def _decided_predispatch_ids(self, arrivals: Sequence[MergeRequest]) -> frozenset[str]:
        """Ids of the requests waiting for the merger whose outcome is already decided.

        A waiter's cancel, or a resolution on another path, can decide a request
        long before the merger dequeues and drops it; :meth:`snapshot` never
        lists such a request. Registry QUEUED/LANE_BUFFERED ids are resolved
        through :func:`_request_of`, because a requeued item's live object need
        not be a bare MergeRequest. *arrivals* are the requests still in the
        external queue, which the registry has not seen yet.
        """
        registered = {
            rid for rid, state in self._lifecycle.non_terminal_items().items()
            if state in _REQUEUED_STATES and _request_of(self._live_items[rid]).result.done()
        }
        buffered = [req for lane in MERGE_LANES for req in self._intake.buffered(lane)]
        return frozenset(registered | {
            req.request_id for req in (*buffered, *arrivals) if req.result.done()
        })

    def _rendered_inflight(self) -> tuple[InflightEntry | None, list[InflightEntry]]:
        """The finalize head and the occupying ``_inflight`` entries, as :meth:`snapshot` renders them."""
        occupying = self._occupying_inflight_entries()
        return self._finalizing_head_entry({e.item.request.request_id for e in occupying}), occupying

    def _lease_rows(
        self,
        fh_entry: InflightEntry | None,
        occupying: Sequence[InflightEntry],
        held: Sequence[tuple[MergeRequest, VerifyInFlight]],
    ) -> list[LeaseRow]:
        """One :class:`LeaseRow` per entry with a host -- the finalize head, then
        *occupying* -- then one per *held* inline verify, then one per slot a
        drift-check leg holds (task 11001), which holds a lease but is not live."""
        entry_rows = [
            row for entry in (fh_entry, *occupying)
            if entry is not None and (row := self._entry_row(entry)) is not None
        ]
        return [
            *entry_rows,
            *(self._held_row(request, record) for request, record in held),
            *self._drift.lease_rows(self._host_quarantine.is_quarantined),
        ]

    def _entry_row(self, entry: InflightEntry) -> LeaseRow | None:
        """*entry*'s held lease, or the host it released at its verdict (task 8526)."""
        host = entry.verify_host
        if host is None:
            return None
        activity = (
            lease_activity(entry.lease, entry.pending_task) if entry.lease is not None
            else LeaseActivity.VERIFIED_PENDING_LANDING
        )
        return self._host_row(entry, host, activity)

    def _host_row(self, entry: InflightEntry, host: str, activity: LeaseActivity) -> LeaseRow:
        return LeaseRow(
            host=host,
            task_id=entry.item.request.task_id,
            request_id=entry.item.request.request_id,
            activity=activity,
            host_quarantined=self._host_quarantine.is_quarantined(host),
        )

    def _held_row(self, request: MergeRequest, record: VerifyInFlight) -> LeaseRow:
        """The row of a verify the merger runs inline on *record*'s host."""
        assert record.host is not None, record
        return LeaseRow(
            host=record.host,
            task_id=record.task_id,
            request_id=request.request_id,
            activity=LeaseActivity.VERIFYING,
            host_quarantined=self._host_quarantine.is_quarantined(record.host),
        )

    def _hosts_total(self) -> int:
        """Hosts the allocator manages; 1 before one is built."""
        return len(self._host_allocator.host_names) if self._host_allocator is not None else 1

    def _occupancy_block(self, rows: Sequence[LeaseRow]) -> dict:
        """:meth:`snapshot`'s ``occupancy``, from :meth:`_lease_rows`: the
        in-flight entries' hosts and the held items' inline verifies.

        by_host / inflight_by_host / hosts_busy are LEASE occupancy, so a row
        released at its verdict is left out; inflight_total counts every row,
        and ``leases`` and ``verifying_by_host`` say what each is doing
        (tasks 5290, 8526).
        """
        inflight_by_host = _leased_by_host(rows)
        return {
            'hosts_total': self._hosts_total(),
            'hosts_busy': len(inflight_by_host),
            # LOSSY on purpose (historical shape): the last occupant per host.
            'by_host': {host: task_ids[-1] for host, task_ids in inflight_by_host.items()},
            'inflight_by_host': inflight_by_host,
            'inflight_total': len(rows),
            'leases': [row.to_wire() for row in rows],
            'verifying_by_host': _verifying_by_host(rows),
        }

    def _verify_in_progress(
        self,
        now: float,
        fh_entry: InflightEntry | None,
        occupying: Sequence[InflightEntry],
        held: Sequence[tuple[MergeRequest, VerifyInFlight]],
    ) -> dict | None:
        """:meth:`snapshot`'s ``verify_in_progress``: the head entry while it is
        verifying or in a post-verify gate phase, else the first *held* inline
        verify (task 5245), else None."""
        # Passthrough entries (immediate-outcome delivery, no real verify task)
        # produce None here — no verify task is running.
        # Includes 'phase' so consumers can distinguish verifying vs. gate_reverify
        # vs. finalizing without misreading the presence of this field.
        # Prefer the finalize-head entry when set — it is the true
        # submission-order head (popped from _inflight); self._inflight[0]
        # is the SECOND entry during the finalize window and would
        # misreport the verifying head.
        # Prefer the finalize-head entry only when its phase qualifies — a
        # passthrough finalize entry would otherwise mask a
        # genuinely-verifying _inflight[0].
        head = (
            fh_entry if fh_entry is not None and self._entry_phase(fh_entry) in _VERIFY_PHASES
            else (occupying[0] if occupying else None)
        )
        if head is not None and self._entry_phase(head) in _VERIFY_PHASES:
            return {
                'task_id': head.item.request.task_id,
                'phase': self._entry_phase(head),
                # age_secs: total time since enqueued (queue wait + verify time).
                'age_secs': max(0.0, now - head.item.request.enqueued_at),
                # verify_age_secs: time since dispatch (includes host acquisition).
                # This is NOT pure verify time — see started_at on InflightEntry.
                'verify_age_secs': (
                    max(0.0, now - head.started_at) if head.started_at is not None else None
                ),
            }
        if not held:
            return None
        request, record = held[0]
        return {
            'task_id': record.task_id,
            'phase': ItemLifecycleState.VERIFYING.value,
            'age_secs': max(0.0, now - request.enqueued_at),
            'verify_age_secs': max(0.0, now - record.started_ts),
        }

    def pipeline_depth(self) -> int:
        """The merge pipeline's depth: the count ``snapshot()['depth']`` and ``merge_heartbeat.depth`` report."""
        return len(self._pipeline_entries(self._clock.now(), *self._rendered_inflight()))

    def _census_entry(
        self,
        now: float,
        req: MergeRequest,
        state: str,
        worktree_path=None,
        position: int = 0,
    ) -> dict:
        """One :meth:`snapshot` entry dict for *req* in wire *state*, aged against *now*."""
        return {
            'task_id': req.task_id,
            'branch': req.branch.bare_id,
            'state': state,
            'enqueued_at': req.enqueued_at,
            'age_secs': max(0.0, now - req.enqueued_at),
            'position': position,
            'waiter_alive': not req.result.cancelled(),
            'worktree': str(worktree_path) if worktree_path is not None else None,
            'pre_rebased': req.pre_rebased,
            'request_id': req.request_id,
            'lane': req.lane,
            # Uniform schema: present on all entries; non-None only on _inflight entries.
            'host': None,
            'verify_started_at': None,
            'verify_age_secs': None,
            'verify_base': None,
            'tree': None,
            'cleared_at': self._batch_state.cleared_at(req.request_id),
            'alone': self._batch_state.alone(req.request_id),
            'in_scan': self._batch_state.in_scan(req.request_id),
            'bounces': self._intake.bounce_registry.count(req.branch.bare_id),
        }

    def _infl_census_entry(self, now: float, infl: InflightEntry, position: int) -> dict:
        """Build an entry dict for an in-flight (or finalizing) entry.

        Fills host/verify_started_at/verify_age_secs — fields shared by
        section 0 (_finalizing_head) and section 1 (_inflight loop).
        """
        e = self._census_entry(
            now, infl.item.request,
            self._entry_phase(infl),
            worktree_path=infl.merge_wt,
            position=position,
        )
        e['host'] = infl.verify_host
        e['verify_started_at'] = infl.started_at
        e['verify_age_secs'] = (
            max(0.0, now - infl.started_at)
            if infl.started_at is not None else None
        )
        e['verify_base'] = (
            dataclasses.asdict(infl.verify_base)
            if infl.verify_base is not None else None
        )
        e['tree'] = infl.tree.to_wire() if infl.tree is not None else None
        return e

    def _container_request_ids(
        self, arrivals: Sequence[MergeRequest], occupying: Sequence[InflightEntry],
    ) -> set[str]:
        """Ids a container section of :meth:`_pipeline_entries` lists: the
        occupying in-flight entries, the redispatch park, the verifier queue,
        the lane buffers and the not-yet-drained *arrivals*."""
        # Pre-scan container membership (task 2435 kappa-b) — computed BEFORE
        # any entries are built so :meth:`_append_registry_entries` can skip
        # request_ids a container section of :meth:`_pipeline_entries` lists
        # after it (double-count avoidance), while the registry section still
        # runs right after the in-flight entries. Independent of emission
        # order because it reads the containers directly rather than the
        # `entries` list built so far. The finalize head and the occupying
        # entries come from _rendered_inflight(), which the heartbeat's
        # occupancy segment shares.
        _inflight_ids: set[str] = {e.item.request.request_id for e in occupying}
        _container_ids: set[str] = set(_inflight_ids)
        _container_ids |= {_rd.request.request_id for _rd in self._intake.pending_redispatch()}
        _container_ids |= {
            _vq_item.request.request_id
            for _vq_item in self._verifier_queue._queue  # type: ignore[attr-defined]
            if _vq_item is not None
        }
        _container_ids |= {
            _lb_req.request_id
            for _lane in MERGE_LANES
            for _lb_req in self._intake.buffered(_lane)
        }
        _container_ids |= {_q_req.request_id for _q_req in arrivals}
        return _container_ids

    def _append_registry_entries(
        self, entries: list[dict], now: float, excluded_ids: set[str],
    ) -> None:
        """Append :meth:`_pipeline_entries`' registry-sourced section to *entries*."""
        # 1b/3 replacement (task 2435 kappa-b): every remaining non-terminal
        # _live_items entry not already surfaced by a container section (1,
        # 1c, 2, 4) or the finalize-head (0) of _pipeline_entries. Covers the two
        # historical transient-field windows — _inflight_req's initial
        # dequeue-time merge and _remerging_item's dispatch-time
        # chain-invalidation remerge, both registry MERGING, DD6-collapsed to
        # the SAME 'merging' wire string — plus the net-new DISPATCHING
        # window (closes the task-2068 census gap: an item off every
        # container mid VerifyDispatcher.dispatch, formerly tracked only by the
        # census-only, snapshot-blind _dispatching_item field).
        # MergeRequest / SpeculativeItem shapes map their registry state to a
        # wire string via _REGISTRY_STATE_TO_WIRE; InflightEntry shapes are
        # structurally unreachable here — the only _live_items InflightEntry
        # ever absent from _inflight is the finalize head, already excluded
        # above (ordering invariant: at most one at a time).
        #
        # Sourced from ItemLifecycle.non_terminal_items() (task 2435 amend)
        # rather than a bespoke `_live_items.items()` + `_lifecycle.current()`
        # reconstruction, so this is the one production call site the
        # accessor's own docstring cites, not a second derivation of the same
        # census. `_live_items[_rid]` (not `.get`) trusts the invariant that
        # `_register_item`/`_note_transition`/`_retire_item` are the only
        # `_lifecycle` mutators and always keep `_live_items` in lockstep with
        # the registry's non-terminal set — proven by construction, so a
        # missing key here would mean that invariant broke and a loud
        # KeyError is preferable to a silently incomplete census.
        for _rid, _state in self._lifecycle.non_terminal_items().items():
            if _rid in excluded_ids:
                continue
            _obj = self._live_items[_rid]
            if isinstance(_obj, MergeRequest):
                entries.append(self._census_entry(
                    now, _obj, self._request_wire_state(_rid, _state),
                    worktree_path=None, position=len(entries),
                ))
            elif isinstance(_obj, InflightEntry):
                continue
            else:
                entries.append(self._census_entry(
                    now, _obj.request, _REGISTRY_STATE_TO_WIRE[_state],
                    worktree_path=item_merge_wt(_obj), position=len(entries),
                ))

    def _pipeline_entries(
        self, now: float, fh_entry: InflightEntry | None, occupying: Sequence[InflightEntry],
    ) -> list[dict]:
        """The pipeline census :meth:`snapshot` lists and :meth:`pipeline_depth`
        counts: every live request, head-of-line first, one entry per
        request_id. *fh_entry* and *occupying* are :meth:`_rendered_inflight`'s."""
        entries: list[dict] = []
        arrivals = self._intake.queued_arrivals()
        _container_ids = self._container_request_ids(arrivals, occupying)
        _decided = self._decided_predispatch_ids(arrivals)

        # 0. Finalize-head window: derived from _live_items — the single
        # InflightEntry whose request_id is absent from the _inflight deque
        # (popped by _finalize_inflight but still tracked pre-/mid-await).
        # Prepended at position 0 so it remains head-of-line — it is the
        # submission-order head. Replaces the deleted _finalizing_head field
        # (merge-queue-reliability PRD scope-4 kappa-b / task 2435).
        _excluded_ids: set[str] = _container_ids | _decided
        if fh_entry is not None:
            entries.append(self._infl_census_entry(now, fh_entry, 0))
            _excluded_ids.add(fh_entry.item.request.request_id)

        # 1. In-flight verify entries: iterate the occupying (non-vacated,
        # task 4582) _inflight entries head-first; they are the sole source of
        # truth for concurrent-verify state.
        # The vestigial single-host _verify_item/_verify_phase fields (set but
        # never cleared after γ, causing a stale phantom entry) were deleted by
        # task λ (2173) — that phantom-entry class is now structurally
        # impossible.
        # Each entry carries host (from lease.name), started_at (dispatch time ≈
        # verify start), and phase (per-entry authoritative source under multi-host).
        for _infl in occupying:
            entries.append(self._infl_census_entry(now, _infl, len(entries)))

        self._append_registry_entries(entries, now, _excluded_ids)

        # 1c. Redispatch window: an item popped from the verifier queue —
        # either a speculative item bounced back because no host was free
        # (free_host_count() == 0, verify hosts < speculation_depth) or a
        # cascade-remerged item awaiting re-dispatch — parked on
        # the redispatch park, not yet re-appended to self._inflight.  Without
        # this section the item is invisible to dashboard/heartbeat entries
        # and depth for the whole multi-heartbeat window it spends parked
        # (task 2068, follow-up from esc-2063-2 / task 2063's I4
        # speculation-permit conservation characterization — 2063 fixes only
        # the conservation COUNT via _inflight_speculative_count() and
        # deliberately does not touch entries; this closes the matching
        # observability gap). This restores entries/depth visibility ONLY —
        # a redispatch-parked item holds no host lease while it waits, so it
        # must NOT be counted toward occupancy. Occupancy derives from the
        # in-flight entries and from section 1b's held items whose inline
        # verify is running on a host (_held_verifies_on_hosts, task 5245).
        # the redispatch park is front-priority (drained by
        # the verifier loop's DISPATCH-FILL ahead of _verifier_queue), so its
        # entries are listed here, ahead of the awaiting_verify section below.
        for _rd_item in self._intake.pending_redispatch():
            entries.append(self._census_entry(
                now, _rd_item.request, 'awaiting_host',
                worktree_path=item_merge_wt(_rd_item),
                position=len(entries),
            ))

        # 2. Awaiting-verify items from the verifier queue (skip None sentinel)
        # Accessing asyncio.Queue._queue (the internal deque) directly — a CPython
        # implementation detail.  Safe here: snapshot() is synchronous, runs under
        # the single asyncio event loop, and never mutates the deque; the only
        # alternative would be maintaining a separate side-list at every put/get
        # call site.  A # type: ignore[attr-defined] suppresses the attr check.
        for item in list(self._verifier_queue._queue):  # type: ignore[attr-defined]
            if item is None:
                continue
            entries.append(self._census_entry(
                now, item.request, 'awaiting_verify',
                worktree_path=item_merge_wt(item),
                position=len(entries),
            ))

        # 4. Queued (waiting for the merger; the incident blind spot)
        # Items may be in the external _queue OR already drained into the lane buffers.
        # Enumerate the lane buffers first in pool order (items here are already
        # waiting; task 9935), then _queue for any not-yet-drained arrivals, and
        # list them by each request's OWN lane, high first, which a relane (task
        # 5246) changes before the merger re-buckets it; the sort is stable.
        _waiting = sorted(
            (
                req
                for req in (
                    *(_pooled.request for _pooled in self._intake.pool_order()),
                    *arrivals,
                )
                if req.request_id not in _decided
            ),
            key=lambda req: MERGE_LANES.index(normalize_lane(req.lane)),
        )
        for req in _waiting:
            entries.append(self._census_entry(
                now, req, 'queued', worktree_path=None, position=len(entries),
            ))

        entries, _duplicate_rids = _first_copy_per_request(entries)
        self._duplicate_render_log.report(_duplicate_rids)
        return entries

    def known_red_status(self, now: datetime) -> dict[str, Any] | None:
        """The known_red block: ``known_red_arm.py::known_red_status`` over this worker's book and controls."""
        return known_red_block(self._known_red, now)

    def snapshot(self) -> dict:
        """Return a synchronous read-only snapshot of the merge worker pipeline state.

        Safe to call from any context (no await, no lock) because asyncio's
        single-loop model ensures in-memory reads are non-interleaved.

        Returns a dict with:
          entries: list of entry dicts, head-of-line first.
          depth: number of distinct request_ids (entries deduplicated
            head-of-line-first); :meth:`pipeline_depth` returns the same count.
          head_of_line: task_id of the first entry, or None.
          verify_in_progress: {task_id, phase, age_secs, verify_age_secs} when the
            deque head is actively verifying (phase in verifying/gate_reverify/finalizing);
            otherwise the first verify the merger runs inline on a host (a
            coalesce train, a docs landing; task 5245), phase 'verifying';
            else None.  Passthrough entries (no verify task) produce None, and
            so does an inline verify's landing: its advance and post-advance
            gates have no 'finalizing' phase.
            verify_age_secs measures time since dispatch, which includes host-acquisition
            latency — it is NOT pure verify time.  For an inline verify it is
            measured from the start of the current run, so it restarts on
            each CAS-retry re-verify and on a fallback to local.
          occupancy: per-host in-flight breakdown —
            hosts_total: number of hosts the allocator manages (1 when no
              allocator has been built yet).
            hosts_busy: count of DISTINCT hosts holding at least one leased
              occupant.  This is NOT the number of verifies in flight —
              two entries sharing a host count once.  Consumers wanting the
              in-flight count must read inflight_total (task 3275).
            by_host: {host: task_id}, retained at its historical shape for
              backward compatibility.  LOSSY: when two entries share a host it
              keeps only the last.  inflight_by_host is the authoritative view.
            inflight_by_host: {host: [task_id, ...]} — lossless, every leased
              occupant present.  Ordered finalize head first, then _inflight
              order, then each verify the merger runs inline on that host
              (task 5245), then a drift-check leg holding that host's slot,
              under the sampled task's id (task 11001).
            inflight_total: leased occupants plus entries released at their
              verdict and awaiting landing (task 8526).
            hosts_busy / by_host / inflight_by_host are LEASE occupancy: a
            lease is not evidence that its host is reachable or verifying
            (task 5290).  The activity view:
            leases: one {host, task_id, request_id, activity,
              host_quarantined} row per such occupant, in inflight_by_host
              order; activity is a :class:`LeaseActivity` value, and a released
              entry's host is the one its verdict came from.  An inline verify
              is a 'verifying' row exactly while it runs; its landing
              afterwards is no row, though a lease it still holds reads its
              slot busy.  A train left unleased on local is a row on local
              beside the slot's holder.  A drift-check leg is a 'drift_check'
              row while it holds its host's slot; it is not live.
            verifying_by_host: {host: [task_id, ...]} for the leases whose
              activity is live and whose host is not quarantined.
          hosts: list of per-host state dicts (task 3275), one per host the
            allocator manages, in allocator order (local first), each
            {name, is_local, slot_state, quarantined, quarantine_class,
            unavailable_since, unavailable_secs, streak, reason, kind, sticky,
            identity} — uniform schema, None where N/A.  unavailable_since is an absolute epoch
            (log correlation); unavailable_secs is the derived downtime
            relative to this snapshot's `now`, matching every other age field
            here.  [] when no allocator has been built yet (no verify
            dispatched).  Any RU-tracked host with no allocator slot (an
            orphan — e.g. a remote removed from the pool while its streak was
            live) is appended after the managed hosts with slot_state=None, so
            len(hosts) == occupancy.hosts_total + <orphan count> (equal in the
            steady state).  This is what makes an under-full `verifying N/M
            hosts` line diagnosable; the six causes and their discriminators:
              - RU-quarantined         : quarantine_class == 'ru' (auto-recovers
                                         via HostQuarantine.sweep)
              - skew-quarantined       : quarantine_class == 'skew' (re-probed by
                                         ensure-gate unless sticky; identity
                                         carries both gate identities)
              - power-quarantined      : quarantine_class == 'power' (battery
                                         discharging below the floor; readmitted
                                         once recharged, task 9050)
              - divergence-quarantined : quarantine_class == 'divergence'
                                         (operator-cleared only)
              - leaked slot            : slot_state busy|parked with no matching
                                         occupancy.inflight_by_host occupant.
                                         Not a leak while a 'merging' entry
                                         lands outside its inline verify: a
                                         docs landing holds local from its
                                         merge through its settle, post-advance
                                         gates included, and a train holds its
                                         slot through its CAS advance.
              - free, never asked for  : slot_state == 'free', quarantined False
          is_wip_halted: bool.
          halt_owner_esc_id: str or None.
          lane_halt_kind: 'escalation' | 'operator' | 'unowned', or None when
            no lane is halted (task 4838; see :class:`HaltKind`).
          operator_halt: {reason, holder, since_ts} of the operator halt in
            force (:class:`OperatorHalt`), or None; it survives a restart.
          speculation: the speculation controller's counters, plus
            inflight_speculative and recent_verify — {outcomes, fail_rate,
            probe_round}, the recent-verify window as restored across a
            restart (task 11061; durable_state.py::ProbeHistory).
          restart_drain: {admission_halted, admission_halt_reason,
            verifies_in_flight} (task 5371) — the admission halt and every merge
            verify a restart would kill, from :meth:`_verifies_in_flight`.
          parked_dispatches: {no_host, anchor_pending} (task 12569) — how many
            dispatches since the worker started produced no verify and parked
            their item on the redispatch park, by :class:`ParkedDispatch` reason.
          owned_merge_worktrees: sorted resolved absolute path strings for this
            worker's merge-worktree liveness ledger (the paths
            _touch_owned_merge_worktrees heartbeats).  Read by
            _inflight_worktree_is_stale so the disk-scan coalesce arm can tell
            a heartbeat-pinned corpse from a foreign merger's worktree.

        Each entry dict contains:
          task_id, branch, state, enqueued_at, age_secs, position,
          waiter_alive, worktree, pre_rebased, request_id, lane.
          host, verify_started_at, verify_age_secs — non-None only on _inflight entries.
          verify_base — the dispatch-time base facts ({main_sha, merge_base_sha},
            VerifyBaseFacts) the entry's verify classifies against; None until
            its verify resolves them.
          tree — the in-flight entry's TestedTree wire form ({base_commit,
            root_commit, members: [{request_id, task_id, merge_commit, tip,
            own}]}); None elsewhere and until published
            (plans/merge-pool-batches-prd.md §6.1).
          cleared_at, alone, in_scan — the request's batch state (§6.4):
            cleared_at is the branch tip it was cleared at, or None; a request
            whose tip has moved since is new again, so compare tips.
          bounces — the conflict bounces its branch has spent against
            merge_pool.bounce_cap, kept across a restart (task 11061).
        State values: queued, merging, awaiting_host, awaiting_verify,
          dispatching, verifying, passthrough, gate_reverify, finalizing.
          awaiting_host also marks a docs-lane request whose landing waits
          for the local verify host (task 10996).
          A request still waiting for the merger whose outcome is already
          decided (its future resolved or cancelled) is never listed.
          (task 2435 kappa-b: 'remerging' collapsed into 'merging' now that
          both the initial dequeue-time merge and the dispatch-time
          chain-invalidation remerge are registry-sourced MERGING entries;
          'dispatching' is net-new, closing the task-2068 census gap.)
        """
        now = self._clock.now()
        _fh_entry, _occupying = self._rendered_inflight()
        entries = self._pipeline_entries(now, _fh_entry, _occupying)

        _held = self._held_verifies_on_hosts(now)
        occupancy = self._occupancy_block(self._lease_rows(_fh_entry, _occupying, _held))

        return {
            'entries': entries,
            'depth': len(entries),
            'head_of_line': entries[0]['task_id'] if entries else None,
            'verify_in_progress': self._verify_in_progress(now, _fh_entry, _occupying, _held),
            'is_wip_halted': self.is_wip_halted,
            'halt_owner_esc_id': self.halt_owner_esc_id,
            'lane_halt_kind': None if (kind := self.lane_halt_kind) is None else kind.value,
            'operator_halt': (
                None if (record := self.operator_halt_record) is None else record.to_wire()
            ),
            'occupancy': occupancy,
            'known_red': self.known_red_status(datetime.now(UTC)),
            'evidence': {
                'rebuilt_ok': self._batch_state.rebuilt_ok,
                'scanning': self._scan_queue.scanning,
                'scan_queue': self._scan_queue.snapshot(),
            },
            # task 11053 additive key: the batch rule's fitted rates and their counts.
            'rates': self._rate_window.rates.to_wire(),
            # task 9140 additive key: the lane timing budgets the worker started with.
            'timing_budgets': dataclasses.asdict(self._timing),
            # task 5371 additive key: the restart drain's view — admission
            # halt state and every merge verify a restart would kill.
            'restart_drain': {
                'admission_halted': self.is_admission_halted,
                'admission_halt_reason': (
                    None if self._admission_halt is None else self._admission_halt.reason
                ),
                'verifies_in_flight': [v.to_wire() for v in self._verifies_in_flight(now)],
            },
            # 3275 additive key: per-host slot state + quarantine class.
            # Backward-compatible (no collision with the existing key set);
            # pure synchronous read via HostAllocator.host_states() — no await,
            # no I/O.  [] when the allocator has not been built yet.
            'hosts': self._host_quarantine.host_states(now),
            # δ/1889 additive key: per-suffix conflict relation (backward-compatible).
            # Populated by recompute_suffix_conflict_graph() after each drain.
            # Read here synchronously — no await; the expensive async build is
            # decoupled from the read (snapshot() stays non-blocking).
            'suffix_conflict_graph': self._intake.suffix_conflict_graph.to_snapshot_dict(),
            # ι=1894 additive key: live operator metrics.
            # Populated by the _note_merge_* helpers (wired at existing landing/
            # retry/conflict code points).  Pure synchronous read — no await,
            # no git calls.  No collision with existing keys (entries/depth/
            # head_of_line/verify_in_progress/occupancy/is_wip_halted/
            # halt_owner_esc_id/suffix_conflict_graph).
            'metrics': self._merge_metrics.as_snapshot(),
            # ε=1890 additive key: frozen-prefix / verify-frontier partition.
            # Populated by the pure frozen_prefix() / _newest_frozen_commit()
            # accessors — pure synchronous read, no await, no git calls.
            # No collision with existing keys (entries/depth/head_of_line/
            # verify_in_progress/occupancy/is_wip_halted/halt_owner_esc_id/
            # suffix_conflict_graph/metrics).
            'frozen_prefix': {
                'request_ids': list(self.frozen_prefix()),
                'tip_merge_commit': self._newest_frozen_commit(),
                'verify_depth': len(self.frozen_prefix()),
            },
            # λ=1895 additive key: consolidated §5.3 health surface.
            # Populated by two_layer_invariants() — pure synchronous read, no
            # await.  Empty list = healthy; non-empty = violation strings.
            # main_sha is best-effort: use the REAL main SHA cached at the last
            # recompute_suffix_conflict_graph() or finalize call; fall back to
            # 'unknown' when genuinely unavailable so the method is always
            # callable without an event loop.  Do NOT use _newest_frozen_commit()
            # here — that returns the frozen-stack tip (M1), not the real main
            # (M0), causing a spurious base-chain violation during normal
            # in-flight verify (λ=1895 fix).
            # No collision with existing keys.
            'two_layer_invariants': self.two_layer_invariants(
                self.last_known_main_sha or 'unknown'
            ),
            # task 5302 additive key: the §5.3 verify-base DETECTOR's records,
            # stamped at dispatch and never re-derived against the cached main.
            'verify_base_divergences': list(
                map(VerifyBaseDivergence.to_wire, self.verify_base_divergences()),
            ),
            # task 7720: the lane-buffered links each deep chain holds.
            'chain_reservations': self._chain_reservations.snapshot(),
            'parked_dispatches': dict(self._parked_dispatches),
            # θ=1993 additive key: merger-side speculation state (from
            # self._speculation_controller.snapshot()) plus
            # inflight_speculative — the count of speculative items now owned
            # by the verifier. Task 2160 (η): derived structurally as
            # len(self._speculation_ledger.live) - held_by_merger rather than
            # scanning self._inflight/self._verifier_queue/the redispatch park/
            # self._finalizing_head/self._dispatching_item (tasks 2063/2096's
            # historical location-scanning fixes — see
            # _inflight_speculative_count's docstring). Together these make
            # the permit-conservation identity slot_available + held_by_merger
            # + inflight_speculative == depth fully computable from
            # snapshot() (task iota's conservation audit). Pure synchronous
            # read — no await, no git calls. No collision with existing keys.
            'speculation': {
                **self._speculation_controller.snapshot(),
                'inflight_speculative': self._inflight_speculative_count(),
                'recent_verify': self._probe_history.to_wire(),
            },
            # ι=1994 additive key: resource-conservation audits (I4 permits/
            # caps + I6 worktree ledger). Each sub-key is the direct list[str]
            # result of the correspondingly-named audit method — empty list =
            # healthy. Pure synchronous read — no await, no git calls (see
            # speculation_accounting_violations / worktree_ledger_violations
            # docstrings for what each identity checks). No collision with
            # existing keys.
            #
            # UNTOUCHED BY TASK 3203: that task coalesces only
            # _check_resource_audit's LOG cadence. This census is recomputed
            # on every read and stays exactly as truthful and immediate as
            # before — a leak whose log line was suppressed by the backoff is
            # still fully reported here. The key's value remains under its
            # additive-only freeze (pinned by exact dict equality in
            # tests/test_merge_queue_invariant_integration_gate.py).
            'resource_audit': {
                'speculation_accounting': self.speculation_accounting_violations(),
                'worktree_ledger': self.worktree_ledger_violations(),
            },
            # task 3148 additive key: this worker's merge-worktree liveness
            # ledger.  Consumed by _inflight_worktree_is_stale so the disk-scan
            # coalesce arm (coalesce_or_enqueue_merge_request §2) can tell a
            # heartbeat-pinned corpse (owned here, but no live entry for its
            # branch) from a foreign / pre-restart merger's worktree (not owned
            # here), which must still coalesce for crash-safety.  PURE
            # IN-MEMORY read — no await, no git, and no filesystem I/O: the
            # .resolve() is paid once at _register_owned_merge_worktree time
            # and memoised in _owned_merge_wt_keys, so this key never puts a
            # blocking lstat/readlink chain on the event loop (snapshot() runs
            # on every heartbeat tick before the interval gate, from
            # _check_request_liveness, and from the get_merge_queue MCP tool).
            # A path added to the set directly, bypassing the registrar, has no
            # memo entry and falls back to str(p) — still I/O-free, and the
            # consumer re-normalises, so it still matches.  Resolved absolute
            # strings so the value survives the JSON hop through
            # get_merge_queue; `sorted` makes snapshot-diffing deterministic.
            # Same .resolve() normalisation as worktree_ledger_violations, so
            # the two ownership tests can never disagree.  No collision with
            # existing keys (entries/depth/head_of_line/verify_in_progress/
            # occupancy/is_wip_halted/halt_owner_esc_id/suffix_conflict_graph/
            # metrics/frozen_prefix/two_layer_invariants/speculation/
            # resource_audit).
            'owned_merge_worktrees': sorted(
                self._owned_merge_wt_keys.get(p) or str(p)
                for p in self._owned_merge_worktrees
            ),
        }

    def _check_request_liveness(self, now: float, *, threshold_s: float | None = None) -> None:
        """Sweep the request-liveness ledger and raise any due stuck-request alarm.

        Synchronous and clock-injectable (``now``/``threshold_s``) — mirrors
        :meth:`_maybe_log_queue_heartbeat`'s clock-injection convention so
        tests can drive the stuck boundary deterministically without real
        time.

        MQ-invariants eta (task 1992): OBSERVATION + ESCALATION ONLY (PRD
        design decision 4) — never resolves a Future, never mutates
        ``_queue``/``_inflight``, never halts the pipeline. The per-dequeue-
        episode alarm contract lives in
        ``orchestrator/src/orchestrator/merge_lane/request_ledger.py::report_stuck_requests``.

        ``threshold_s`` defaults to ``None``, resolved in-body to 1.5 ×
        :data:`INFLIGHT_MERGE_WORKTREE_LIVENESS_SECS` (~4.5h — comfortably
        past the cold-verify ceiling, so anything still unresolved past it is
        definitively stuck).  Read from the module global at call time, so a
        test's string-path monkeypatch of
        ``orchestrator.merge_lane.worker.INFLIGHT_MERGE_WORKTREE_LIVENESS_SECS``
        stays effective.
        """
        if threshold_s is None:
            threshold_s = 1.5 * INFLIGHT_MERGE_WORKTREE_LIVENESS_SECS

        report_stuck_requests(
            self._request_ledger,
            now=now,
            threshold_s=threshold_s,
            pipeline_phases=lambda: {
                entry['request_id']: entry['state'] for entry in self.snapshot()['entries']
            },
            escalation_queue=self._escalation_queue,
            event_store=self._event_store,
        )

    def _resource_audit_escalation_age_secs(self) -> float:
        """Age past which a leaked worktree is genuinely escalation-worthy (task 3622).

        The DETECTION floor (:attr:`LaneTimingBudgets.worktree_grace_secs`,
        9000 s by default) answers "old enough to be worth REPORTING"; the
        DESTRUCTION floor (:attr:`LaneTimingBudgets.periodic_reap_min_age_secs`,
        18000 s by default) answers "old
        enough that destroying it cannot interrupt live work".  Neither
        answers "old enough that nobody is going to clean this up" — which is
        the only question an L1 page to a human should turn on.  This method
        answers that third question.

        Returns ``periodic_reap_min_age_secs +
        RESOURCE_AUDIT_REAP_GRACE_SWEEPS * self._reap_interval_s`` (defaults:
        18000 + 2 x 300 = 18600 s).  Below it, the periodic sweep
        (:meth:`_maybe_reap_orphaned_merge_worktrees`) is still SCHEDULED to
        destroy the tree, so the condition is self-healing and not yet a
        human's problem.  At or above it the reaper has demonstrably had at
        least :attr:`RESOURCE_AUDIT_REAP_GRACE_SWEEPS` SCHEDULED opportunities
        and the tree survived them all — the scheduled remediation has failed.
        Scheduled, not necessarily attempted: a sweep that times out under
        ``_reap_sweep_timeout_s`` still consumes its rate-limit slot.  See that
        constant's declaration for the full derivation and both assumptions.

        A METHOD, not a class constant, because ``_reap_interval_s`` is an
        INSTANCE attribute set in ``__init__``: a class-level constant could
        see neither a per-instance reap interval nor the instance's
        :class:`LaneTimingBudgets`.  Recomputed on every call for the same reason — it
        never caches a stale interval.

        Consumed only by :meth:`_check_resource_audit`'s escalation
        predicate.  Detection, the WARNING log, and
        ``snapshot()['resource_audit']`` all keep using the lower detection
        floor, so the leak census stays truthful throughout the band.
        """
        return (
            self._timing.periodic_reap_min_age_secs
            + self.RESOURCE_AUDIT_REAP_GRACE_SWEEPS * self._reap_interval_s
        )

    def _check_resource_audit(self, now: float) -> None:
        """Run both resource-conservation audits and alarm on a persisting violation.

        Synchronous and clock-injectable (``now``) — mirrors
        :meth:`_check_request_liveness`'s clock-injection convention so tests
        can drive the escalation-streak boundary deterministically without
        real time.

        MQ-invariants iota (task 1994): OBSERVATION + ESCALATION ONLY (PRD
        design decision 4) — never mutates queue/inflight/worktree state and
        never halts the pipeline. Combines
        :meth:`speculation_accounting_violations` (I4 permits/caps) and
        :meth:`worktree_ledger_violations` (I6 worktree ledger, given *now*).

        A clean call (no violations) resets the log gate, emits the single
        INFO clear line if a violating run was in progress, resets
        :attr:`_resource_audit_violations`, and returns. A
        violating call increments the streak and reports.

        THE REPORT LINE IS COALESCED (task 3203). Re-logging an UNCHANGING
        violation set on every 30s poll destroys the greppability the
        logging exists to buy — a leak held for two hours emitted 246
        identical WARNINGs. The line is instead gated by
        :attr:`_resource_audit_log_gate`
        (:class:`~orchestrator.log_coalesce.ExponentialLogCoalescer`), keyed
        on :func:`_resource_audit_fingerprint` of the violation set (the
        volatile age figure elided; the reclaim disposition and the permit
        arm's counts kept). The cadence:

          * WARNING, full detail, on the FIRST violating poll of an episode
            and on EVERY change to the violation set — a change is never
            withheld, so a leak appearing, growing, shrinking, or crossing
            the reaper's destruction floor still logs loudly and at once.
          * INFO on each scheduled repeat, on a doubling interval (polls 1,
            2, 4, 8, ...) pinned at
            :attr:`RESOURCE_AUDIT_LOG_COALESCE_CAP_POLLS`.
          * DEBUG on the polls in between — suppressed, never DROPPED, so a
            debug-level operator still sees every poll (mirrors
            :meth:`HostQuarantine.sweep`'s precedent).
          * one INFO ``... audit clear ...`` line on the violating → clean
            transition, so the END of a condition is greppable rather than
            inferred from an absence of lines.

        THE STREAK AND THE ESCALATION ARE UNCHANGED BY THAT GATE: the
        violations are recomputed, :attr:`_resource_audit_violations`
        is bumped, the escalation-floor rescan runs, and
        :func:`_alarm_resource_audit` fires on EVERY violating poll exactly
        as before — including on polls whose log line was coalesced away.
        The gate sits strictly inside the logging arm.

        Once the streak reaches :attr:`RESOURCE_AUDIT_ESCALATION_STREAK`
        consecutive violating calls, :func:`_alarm_resource_audit` is
        invoked on every further violating call; its own ``has_open_l1``
        dedup (see that function) ensures at most one open L1 regardless of
        how many times this method calls it.

        DETECTION AND ESCALATION USE DIFFERENT AGE FLOORS (task 3622).
        Detection, the report log, the streak, and
        ``snapshot()['resource_audit']`` all fire at
        :attr:`LaneTimingBudgets.worktree_grace_secs`, so the leak census stays
        truthful and immediate.  The ESCALATION, however, re-asks the
        worktree question at the higher
        :meth:`_resource_audit_escalation_age_secs` floor: a leaked worktree
        younger than that is still inside the window in which
        :meth:`_maybe_reap_orphaned_merge_worktrees` is SCHEDULED to destroy
        it, so paging a human would report work that is about to happen
        anyway (this is what produced esc-``__merge_resource_leak__``-46/-47).
        The escalation waits until that scheduled remediation has
        demonstrably failed.

        Speculation-accounting violations are NEVER age-suppressed: nothing
        reclaims a leaked permit or cap slot, so that arm is a genuine
        "nobody is going to clean this up" from its first heartbeat and
        passes through unfiltered.

        The escalation-floor rescan is skipped outright when the detection
        pass returned no worktree violations at all — a higher floor can only
        drop entries, so the rescan's result is a strict subset and would be
        provably empty.  That keeps a persisting permit leak from re-scanning
        the worktree base on every poll for as long as it lasts.

        The streak deliberately keeps counting through the suppressed band —
        its documented meaning is "consecutive violating heartbeats", which
        stays literally true, and it is the transient/racy-blip filter rather
        than the escalate-now decision.  Preserving it means a tree that
        crosses the escalation floor mid-streak alarms on the very next poll
        instead of restarting a 3-heartbeat countdown.
        """
        spec_violations = self.speculation_accounting_violations()
        wt_violations = self.worktree_ledger_violations(now=now)
        violations = spec_violations + wt_violations

        if not violations:
            # task 3203: report the END of an episode explicitly. With the
            # report line coalesced onto an exponential schedule, an absence
            # of lines no longer means "fixed" — once the interval has backed
            # off to an hour it is indistinguishable from "still broken, next
            # report in 50 minutes". The "exactly one line" property comes
            # from the gate (clear() returns None on an already-cleared gate),
            # NOT from a streak > 0 guard here, so it holds identically for
            # every call site that adopts the coalescer.
            cleared = self._resource_audit_log_gate.clear(now)
            if cleared is not None:
                # BOTH numbers come from the gate's EPISODE counters, so they
                # share one measurement basis and the line cannot contradict
                # itself (reviewer_comprehensive amendment). Reading the poll
                # count off _resource_audit_violations while taking the
                # duration off the gate mixed a whole-episode count with a
                # final-fingerprint-only span: an episode of 50 polls whose
                # set changed at poll 41 read "50 polls / 300s", when 50 polls
                # at the 30s heartbeat is 1500s. The two agree exactly when
                # the set never changed, which is why the mismatch survived.
                logger.info(
                    'merge queue resource-conservation audit clear after %d polls '
                    '/ %.0fs — the violation set is now empty',
                    cleared.polls, cleared.duration_secs,
                )
            self._resource_audit_violations.clear(None)
            return

        # ── LOGGING ARM (task 3203) ──────────────────────────────────────
        # Everything below this block — the streak bump and the whole
        # escalation predicate — runs on EVERY violating poll, exactly as
        # before. The gate coalesces the LOG LINE ONLY. Do not hoist it.
        #
        # ROUTING CONTRACT (pinned by TestResourceAuditLogLevels):
        #   WARNING  first violating poll of an episode, and EVERY change to
        #            the violation set (a leak appearing, growing, shrinking,
        #            or crossing the reaper's destruction floor). Never
        #            suppressed, so `journalctl -p warning` shows each real
        #            event exactly once instead of once per 30s poll.
        #   INFO     a scheduled steady-state repeat (polls 1, 2, 4, 8, ...
        #            capped at RESOURCE_AUDIT_LOG_COALESCE_CAP_POLLS).
        #   DEBUG    a suppressed poll — demoted, NEVER dropped, carrying the
        #            same coalescing context, so a debug-level operator still
        #            sees every poll.
        #   INFO     the clear line, on the violating -> clean transition.
        #
        # The INFO/DEBUG split is one logger.log(level_expr, fmt, ...) call
        # with a single format string — the idiom HostQuarantine's reprobe
        # sweep (task 3043 amend) already uses for the same problem.
        self._resource_audit_log_gate.cap_polls = self.RESOURCE_AUDIT_LOG_COALESCE_CAP_POLLS
        decision = self._resource_audit_log_gate.observe(
            _resource_audit_fingerprint(violations), now,
        )
        if decision.changed:
            # First violating poll of an episode, or any change to the
            # violation set: full detail, pre-3203 format byte-for-byte.
            logger.warning(
                'merge queue resource-conservation audit: %d violation(s) found '
                '(consecutive streak=%d): %s',
                len(violations), self._resource_audit_violations.value(None) + 1,
                '; '.join(violations),
            )
        else:
            # An unchanged repeat. Due repeats report; the polls between them
            # are NOT dropped, only demoted to DEBUG (mirrors the
            # HostQuarantine._reprobe_last_info precedent). The violation strings are
            # deliberately omitted so this branch formats nothing eagerly.
            logger.log(
                logging.INFO if decision.should_log else logging.DEBUG,
                'merge queue resource-conservation audit: %d violation(s) found '
                '(consecutive streak=%d) (unchanged for %d polls / %.0fs; '
                'next report in %d polls)',
                len(violations), self._resource_audit_violations.value(None) + 1,
                decision.unchanged_polls, decision.unchanged_secs,
                decision.next_report_in_polls,
            )

        count = self._resource_audit_violations.bump(None)

        if count >= self.RESOURCE_AUDIT_ESCALATION_STREAK:
            # Re-ask the worktree arm at the ESCALATION floor. Anything it
            # still returns has outlived its scheduled reclaim; anything it
            # drops is self-healing and stays logged-only. The permit arm is
            # reused as-is — it has no scheduled remediation to wait for.
            #
            # Skipped entirely when the detection pass found no worktree
            # violations. Raising the floor can only ever DROP entries, so the
            # escalation-floor result is a strict subset of the detection-floor
            # one and an empty detection pass guarantees an empty rescan —
            # making the second os.scandir(worktree_base) + per-entry resolve()
            # pure waste. That is the common case: a persisting PERMIT leak
            # (which every pre-existing escalation test exercises) would
            # otherwise re-scan the worktree base on every _HEARTBEAT_POLL_S
            # tick indefinitely, including while has_open_l1 is already
            # dropping the resulting alarm on the floor.
            escalatable = spec_violations + (
                self.worktree_ledger_violations(
                    now=now, grace_secs=self._resource_audit_escalation_age_secs(),
                )
                if wt_violations
                else []
            )
            if escalatable:
                _alarm_resource_audit(
                    self._escalation_queue, escalatable,
                    event_store=self._event_store,
                )

    def _check_phantom_finalize_heads(self, now: float) -> None:
        """Alarm once per episode on a confirmed phantom finalize head."""
        git_dir = self._git_ops.project_root / '.git'
        phantoms: dict[str, PhantomHeadEvidence] = {}
        unassessed: set[str] = set()
        for entry in self._finalize_head_candidates():
            request_id = entry.item.request.request_id
            try:
                evidence = assess_finalize_head(
                    entry,
                    now=now,
                    budget_secs=self._timing.no_progress_budget_secs,
                    git_dir=git_dir,
                    phase=self._entry_phase(entry),
                    finalize_running=request_id in self._finalize_running,
                )
            except Exception:
                logger.exception(
                    'merge queue: phantom-finalize-head assessment failed '
                    'request_id=%s', request_id,
                )
                unassessed.add(request_id)
                continue
            if evidence is not None:
                phantoms[evidence.request_id] = evidence
        sweep = self._phantom_heads.observe(
            phantoms, now,
            confirm_secs=self.PHANTOM_FINALIZE_HEAD_CONFIRM_SECS, unknown=unassessed,
        )
        for evidence in sweep.confirmed:
            alarm_phantom_finalize_head(
                evidence, escalation=self._escalation, event_store=self._event_store,
            )
        for request_id in sweep.cleared:
            logger.info(
                'merge queue: phantom finalize head episode ended request_id=%s',
                request_id,
            )

    def _maybe_log_queue_heartbeat(self, now: float) -> bool:
        """Emit a queue-depth heartbeat log line and event if conditions are met.

        Synchronous and clock-injectable (``now`` parameter) so tests can drive
        firing/rate-limiting deterministically without relying on real sleep.

        Returns True when a heartbeat was emitted, False otherwise.

        No-ops when:
          - ``snapshot()['depth'] == 0`` (idle pipeline — no journal spam)
          - ``now - self._last_heartbeat_at < self._heartbeat_interval_s``
            (rate-limit — respects the overridable interval)

        MQ-invariants eta (task 1992): before either of the above checks,
        UNCONDITIONALLY runs the clock-injectable
        :meth:`_check_request_liveness` sweep — a request that has fallen out
        of every pipeline structure is invisible to ``snapshot()`` (depth==0
        would otherwise short-circuit this method before ever looking at it),
        so the liveness side-check must run first, on every poll, regardless
        of queue depth or heartbeat rate-limiting. Wrapped in try/except so a
        liveness-check bug can never suppress the depth heartbeat below
        (mirrors ``_heartbeat_loop``'s swallow-and-log convention). This
        side-check never affects this method's own return value, which still
        means exactly "a depth heartbeat was emitted".

        Degradation segment (task 3275): when any host is quarantined the line
        gains ``| DEGRADED <n>/<m> hosts quarantined: <name>=<class>``, and the
        emitted ``merge_heartbeat`` event's ``data`` gains a ``hosts`` key
        carrying the same facts structurally (repo structured-facts-at-failure
        invariant — the log line must not be the only carrier).  It is built
        from ``snapshot()['hosts']`` rather than from ``occupancy`` **on
        purpose**: the occupancy suffix is gated on a held lease, so
        a pool that is quarantined but idle would report no degradation at all
        — one of the three 2026-07 incidents where a stuck merge queue was
        diagnosed only by hand-correlating a ``verifying N/M hosts`` line
        against allocator internals.  ``<class>`` is ``ru`` or ``skew``
        (re-probed by :meth:`HostQuarantine.sweep`) or ``divergence``
        (operator-cleared only).

        The ``depth == 0`` no-op gate above is UNCHANGED: a fully idle pipeline
        still logs nothing even when degraded, so an idle journal is not
        spammed.  A degraded idle pool stays reachable via ``get_merge_queue``.

        MQ-invariants iota (task 1994): immediately after, UNCONDITIONALLY
        and for the same reason, runs the clock-injectable
        :meth:`_check_resource_audit` sweep — a leaked speculation permit/
        merge-ahead-cap slot or an abandoned on-disk merge worktree can exist
        while the pipeline is otherwise idle (depth==0), which would
        otherwise short-circuit this method before the audit ever ran. Also
        wrapped in its own try/except so a resource-audit bug can never
        suppress the depth heartbeat below, and likewise never affects this
        method's own return value.

        Task 3235: a third independent sweep,
        :meth:`_check_phantom_finalize_heads`, also runs before the depth gate;
        a phantom keeps depth above zero anyway, but its confirmation window
        must not depend on the heartbeat rate limit.
        """
        try:
            self._check_request_liveness(now)
        except Exception:
            logger.exception('merge queue heartbeat: request-liveness check failed')

        try:
            self._check_resource_audit(now)
        except Exception:
            logger.exception('merge queue heartbeat: resource-audit check failed')

        try:
            self._check_phantom_finalize_heads(now)
        except Exception:
            logger.exception('merge queue heartbeat: phantom-finalize-head check failed')

        snap = self.snapshot()
        if snap['depth'] == 0:
            return False
        if now - self._last_heartbeat_at < self._heartbeat_interval_s:
            return False

        entries = snap['entries']
        oldest_age = max(e['age_secs'] for e in entries)
        head = entries[0]
        head_of_line = {
            'task_id': head['task_id'],
            'state': head['state'],
            'age_secs': head['age_secs'],
            'lane': head['lane'],
        }

        occ = snap['occupancy']
        _occ_suffix = _occupancy_suffix(
            self._lease_rows(*self._rendered_inflight(), self._held_verifies_on_hosts(now)),
            hosts_total=occ['hosts_total'],
        )

        # 3275: degradation segment, built from snap['hosts'] and deliberately
        # INDEPENDENT of the occupancy suffix's lease gate — a quarantined
        # pool with nothing in flight holds no lease and would otherwise
        # report no degradation at all.
        _deg = [h for h in snap['hosts'] if h['quarantined']]
        _deg_suffix = ''
        if _deg:
            # No `or <fallback>` on quarantine_class: HostQuarantine.host_states sets it
            # to exactly 'ru', 'skew', 'power' or 'divergence' whenever quarantined is True (and
            # _deg filters on that), so a fallback would be unreachable dead code
            # that quietly papered over an invariant break. If the invariant ever
            # does break, the anomalous None renders as-is — visible, not cosmetic
            # (repo no-silent-fail-soft norm).
            _deg_parts = ' '.join(
                f'{h["name"]}={h["quarantine_class"]}' for h in _deg
            )
            _deg_suffix = (
                f' | DEGRADED {len(_deg)}/{len(snap["hosts"])} hosts quarantined: '
                f'{_deg_parts}'
            )

        logger.info(
            'merge queue heartbeat: %d in pipeline, oldest age=%.0fs, '
            'head=task %s (state=%s, age=%.0fs)%s%s',
            snap['depth'], oldest_age,
            head['task_id'], head['state'], head['age_secs'],
            _occ_suffix,
            _deg_suffix,
        )

        if self._event_store is not None:
            self._event_store.emit(
                EventType.merge_heartbeat,
                task_id=None,
                phase='merge',
                data={
                    'depth': snap['depth'],
                    'oldest_age_secs': oldest_age,
                    'head_of_line': head_of_line,
                    'verify_in_progress': snap['verify_in_progress'],
                    'occupancy': occ,
                    # 3275: same facts as the DEGRADED log segment, structured —
                    # a consumer must not have to scrape the line.
                    'hosts': snap['hosts'],
                },
            )

        self._last_heartbeat_at = now
        return True

    async def _heartbeat_loop(self) -> None:
        """Periodically emit merge-queue depth heartbeats and touch owned worktrees.

        Runs independently of the merger and verifier loops so it continues to
        fire even when those are blocked on ``queue.get()`` or semaphores (the
        exact silence window that caused the 2026-06-04 dead-slot misdiagnosis).

        Wakes every ``_HEARTBEAT_POLL_S`` seconds and:
          1. Touches every owned ephemeral _merge-* worktree in the liveness
             ledger (α mechanism) so the stale-worktree reaper never reaps a
             live-owner worktree.  Touch runs FIRST, unconditionally, and
             swallows per-path errors internally (ENOENT/OSError) so it can
             never starve the heartbeat log.
          2. Delegates the fire/rate-limit/format/emit decision to the
             synchronous, clock-injectable :meth:`_maybe_log_queue_heartbeat`.
          3. Hands back the links of every deep chain reservation past its
             deadline (:meth:`_expire_chain_reservations`, task 7720), the
             only bound on a reservation nothing else released.
          4. Delegates to the rate-limited, clock-injectable
             :meth:`_maybe_reap_orphaned_merge_worktrees` (task 3018), the
             steady-state counterpart to the startup-only orphan reap — this
             is what bounds an audit-flagged leak's on-disk lifetime instead
             of leaving it until the next restart.  Bounded by
             :attr:`_reap_sweep_timeout_s` via ``asyncio.wait_for`` (task
             3018 amendment) so a hung git subprocess can never block this
             loop — and therefore step 1's owned-worktree touch — indefinitely;
             a timed-out sweep is logged and simply retried on a later poll,
             subject to its own rate limit.

        Steps 1-2, step 3 and step 4 are each wrapped in their OWN, SEPARATE
        try/except (mirroring the swallow-and-log convention used here and in
        :meth:`_reprobe_loop`) so a fault in one can never suppress — or be
        suppressed by — another, and every kind of bug is logged and
        swallowed instead of crashing the worker.
        """
        while self._running:
            await self._clock.sleep(_HEARTBEAT_POLL_S)
            try:
                self._touch_owned_merge_worktrees()
                self._maybe_log_queue_heartbeat(self._clock.now())
            except Exception:
                logger.exception('merge queue heartbeat: unexpected error')
            try:
                self._expire_chain_reservations()
            except Exception:
                logger.exception('merge queue heartbeat: chain-reservation expiry failed')
            try:
                await asyncio.wait_for(
                    self._maybe_reap_orphaned_merge_worktrees(self._clock.now()),
                    timeout=self._reap_sweep_timeout_s,
                )
            except Exception:
                logger.exception('merge queue heartbeat: periodic reap failed')

    async def _reprobe_loop(self) -> None:
        """Periodically probe quarantined remote hosts and clear on recovery.

        Runs independently of the merger/verifier loops so it fires even when
        those are idle.  Wakes every ``_reprobe_interval_s`` seconds and runs
        one :meth:`sweep_verify_hosts`, whose :meth:`HostQuarantine.sweep`
        fault-isolates each of its steps, so a probe bug can neither crash the
        worker nor disable the other steps.
        """
        while self._running:
            await self._clock.sleep(self._reprobe_interval_s)
            await self.sweep_verify_hosts()

    # ── supervisor (task 1857) ───────────────────────────────────────────

    def _spawn_loop(self, name: str) -> asyncio.Task:  # type: ignore[type-arg]
        """Create (or re-create) the named loop task and register the supervisor callback.

        Stores the new task in ``self._merger_task`` or ``self._verifier_task`` so the
        current task reference is always up-to-date.  The done callback calls
        ``_on_loop_task_done`` on every completion so the supervisor can detect
        unexpected deaths and either restart or halt.

        **Verifier restart — in-flight state survival (task 1857 design decision)**

        On a verifier restart, this method does NOT clear ``self._inflight``,
        the redispatch park, ``self._n_failed``, the dispatcher's chain invalidation, or
        ``self._pending_verifier_get``.  These are *instance* attributes that outlive
        the dead loop task.  The restarted ``_verifier_loop`` naturally resumes
        draining them:

        * **DISPATCH-FILL** drains the redispatch park first (front-priority re-dispatch
          queue), then ``_verifier_queue``, so surviving re-dispatch entries are
          re-verified in submission order ahead of any new arrivals.
        * **FINALIZE-HEAD** pops ``_inflight`` and calls ``_finalize_inflight``, whose
          ``if not req.result.done()`` guard makes re-finalization idempotent — an
          entry that was mid-finalize when the loop died cannot be double-resolved.

        Therefore surviving in-flight entries are neither lost nor double-finalized.
        The supervisor restart path **must not** clear those deques.  Finalize-or-requeue
        is owned by the resumed loop, not the supervisor.

        Args:
            name: ``'merger'`` or ``'verifier'``.

        Returns:
            The newly-created ``asyncio.Task``.
        """
        if name == 'merger':
            task: asyncio.Task[None] = asyncio.create_task(self._run_merger_loop())
            self._merger_task = task
        elif name == 'verifier':
            task = asyncio.create_task(self._run_verifier_loop())  # type: ignore[type-arg]
            self._verifier_task = task
        else:
            raise ValueError(f'Unknown loop name: {name!r}')
        task.add_done_callback(lambda t: self._on_loop_task_done(name, t))
        return task

    def _retire_loop(self, name: str) -> None:
        """Mark a loop as no longer live; set ``_loops_finished`` when all have retired.

        Called by the supervisor on any completion path (normal shutdown, cancellation,
        or terminal cap-exceeded halt).  Sets ``_loops_finished`` as soon as all loops
        have retired OR the worker has been supervisor-halted so ``run()`` can return.
        """
        self._live_loops.discard(name)
        if not self._live_loops or self._supervisor_halted:
            self._loops_finished.set()

    def _on_loop_task_done(self, name: str, task: asyncio.Task) -> None:  # type: ignore[type-arg]
        """Done callback for supervised loop tasks (merger and verifier).

        Classifies the completion and takes the appropriate action:

        * **Cancelled** → teardown; ``_retire_loop`` without escalating.
        * **Any completion while ``_running`` is False** → shutdown race or normal
          shutdown; ``_retire_loop`` without escalating.  stop() sets ``_running=False``
          BEFORE draining, so both the clean-sentinel exit and any late exception on the
          shutdown path hit this branch.
        * **Clean return while ``_running`` is True** → synthetic unexpected death; a
          supervised loop must not exit before stop() sets ``_running=False``.  Possible
          cause: stray shutdown sentinel (step-10 guards the known source).  Escalate
          and restart as if a real exception was thrown.
        * **Exception + ``_running`` is True** → unexpected death; emit a loud L1
          escalation then ``_spawn_loop(name)`` to restart (bounded by the cap).

        Calling ``task.exception()`` is also the **fix for the silent-death
        suppression**: without retrieval, asyncio would log "Task exception was never
        retrieved" at GC time — but because the run() task holds a strong reference to
        the gather result, GC never fires and the exception is silently lost.  This
        callback retrieves it unconditionally.
        """
        if task.cancelled():
            # Teardown cancellation — not an unexpected death.
            self._retire_loop(name)
            return
        # Retrieve the exception (kills the "never retrieved" suppression).
        exc = task.exception()
        # Shutdown guard FIRST: any completion (clean or late exception) while the
        # worker is shutting down is retired without escalation.  stop() sets
        # self._running=False BEFORE draining queues and itself pushes sentinels, so
        # the normal shutdown path (merger/verifier exit via the None sentinel) always
        # satisfies `not self._running` — step-5 part A/C assertions hold.
        if not self._running:
            self._retire_loop(name)
            return
        # Synthetic-death: a loop that returns cleanly (exc is None) while
        # self._running is True is anomalous — no supervised loop should exit before
        # stop() sets _running=False.  Possible cause: a stray shutdown sentinel (the
        # step-10 fix in _merger_loop's finally guards the known source; this is
        # belt-and-suspenders for any future regression).  Treat it as an unexpected
        # death: restart and escalate, honoring the "never fail silent" mandate.
        if exc is None:
            exc = RuntimeError(
                f'{name} loop returned cleanly while worker still running'
                ' — possible stray shutdown sentinel or unexpected clean exit'
            )
        # Unexpected death while worker is running: check restart cap then escalate.
        now = self._restart_clock()
        times = self._loop_restart_times[name]
        window = self._loop_restart_window_s
        # Prune restart timestamps outside the rolling window.
        while times and now - times[0] > window:
            times.popleft()
        if len(times) >= self._max_loop_restarts:
            # Bookkeeping first: guarantee run() can return even if escalation
            # delivery raises (asyncio would log it and the done-callback would exit
            # before the state mutations below, leaving _loops_finished un-set and
            # run() hanging forever).
            self._supervisor_halted = True
            self._supervisor_halt_reason = (
                f'{name} loop exceeded {self._max_loop_restarts} restarts '
                f'within {window}s'
            )
            self._retire_loop(name)  # sets _loops_finished → run() returns
            # Emit after bookkeeping: a submit() failure is logged by asyncio but
            # can no longer silently prevent the worker from halting.
            self._emit_loop_terminal_escalation(name, exc, len(times))
        else:
            # Within cap: record timestamp and respawn first so the worker is live
            # again even if escalation delivery fails.
            times.append(now)
            self._spawn_loop(name)
            self._emit_loop_death_escalation(name, exc)

    def _submit_loop_escalation(
        self,
        name: str,
        exc: BaseException,
        *,
        level: int,
        severity: str,
        summary: str,
        detail_prefix: str,
        tb_label: str = 'Full traceback',
        suggested_action: str,
        id_key: str,
    ) -> None:
        """Build a loop-supervisor escalation and file it through the escalation port.

        Centralises the traceback rendering and the ``EscalationRecord`` filed
        through the worker's escalation port, previously duplicated verbatim across
        ``_emit_loop_death_escalation`` and ``_emit_loop_terminal_escalation``.

        Args:
            name: Loop name (``'merger'`` or ``'verifier'``), embedded in the detail.
            exc: The exception from the dead loop task (used for traceback rendering).
            level: Escalation level (1 for restart, 2 for terminal born-at-L2).
            severity: ``'blocking'`` (L1) or ``'critical'`` (L2).
            summary: One-line summary string.
            detail_prefix: Multi-line block placed before the traceback section.
            tb_label: Label for the traceback section; defaults to ``'Full traceback'``.
            suggested_action: Operator instructions.
            id_key: Unique key used for both ``make_id`` and ``task_id``.
        """
        tb_str = ''.join(traceback.format_exception(type(exc), exc, exc.__traceback__))
        detail = f'{detail_prefix}\n\n{tb_label}:\n{tb_str}'
        self._escalation.file(EscalationRecord(
            task_id=id_key,
            agent_role='orchestrator-merge-worker-supervisor',
            severity=severity,
            level=level,
            category='infra_issue',
            summary=summary,
            detail=detail,
            suggested_action=suggested_action,
        ))

    def _emit_loop_terminal_escalation(
        self, name: str, exc: BaseException, restart_count: int
    ) -> None:
        """Emit a born-at-L2 terminal escalation when the restart cap is exceeded.

        ``severity='critical'`` + ``level=2`` routes straight to a human (born-at-L2).
        The ``orchestrator-`` agent_role prefix marks it as a harness sentinel so the
        escalation server never downgrades the severity.

        Filed through the escalation port; a worker built without a queue files nothing.
        """
        self._submit_loop_escalation(
            name, exc,
            level=2,
            severity='critical',
            summary=(
                f'merge_worker_loop_died: {name} loop exceeded restart cap '
                f'({self._max_loop_restarts} restarts/{self._loop_restart_window_s}s) '
                f'— merge worker HALTED'
            ),
            detail_prefix=(
                f'Loop: {name}\n'
                f'Restart attempts in window: {restart_count}\n'
                f'Max restarts allowed: {self._max_loop_restarts}\n'
                f'Window: {self._loop_restart_window_s}s\n'
                f'Last exception type: {type(exc).__name__}\n'
                f'Last exception: {exc}'
            ),
            tb_label='Full traceback (last death)',
            suggested_action=(
                'Restart the orchestrator; the merge worker is halted and no longer '
                'draining merges.'
            ),
            id_key=f'{_MERGE_WORKER_LOOP_DIED_SENTINEL}:{name}:terminal',
        )

    def _emit_loop_death_escalation(self, name: str, exc: BaseException) -> None:
        """Emit a loud L1 ``'merge_worker_loop_died'`` escalation.

        Filed through the escalation port; a worker built without a queue files nothing.

        The ``agent_role='orchestrator-merge-worker-supervisor'`` prefix marks these as
        harness sentinels so the escalation server never downgrades their severity.

        No ``has_open_l1`` dedup: the restart cap bounds volume (≤3 per window), and
        the project directive is "prefer loud escalation over silent degradation".
        """
        self._submit_loop_escalation(
            name, exc,
            level=1,
            severity='blocking',
            summary=f'merge_worker_loop_died: {name} loop died unexpectedly — restarting',
            detail_prefix=(
                f'Loop: {name}\n'
                f'Exception type: {type(exc).__name__}\n'
                f'Exception: {exc}'
            ),
            suggested_action='Worker auto-restarted the loop; investigate the traceback.',
            id_key=f'{_MERGE_WORKER_LOOP_DIED_SENTINEL}:{name}',
        )

    # ── run / stop ──────────────────────────────────────────────────────

    async def run(self) -> None:
        """Start merger, verifier, heartbeat, and reprobe coroutines; wait for merge tasks.

        Uses ``await self._loops_finished.wait()`` instead of
        ``asyncio.gather(merger, verifier)`` so the supervisor can replace dead loop
        tasks in-place (gather binds to fixed task objects and propagates the first
        exception — incompatible with in-process restart).

        The outer-cancellation path (``except BaseException``) cancels the loop
        tasks.  The ``finally`` also cancels any still-live loop task on the
        terminal-halt path (so the healthy sibling of a cap-exceeded loop does
        not leak).  On either exit it then ends the verifies the loops left in
        flight (:meth:`_end_inflight_verifies`), since no loop is left to own
        them (task 12348), before draining the heartbeat and reprobe tasks
        through the drain it shares with stop() (:meth:`_drain_lane_loops`).
        The scan queue is stopped last, after the loops and in-flight verifies
        are ended: a scan's cancellation can wait on its worktree removal, so
        it holds nothing else up (task 13663).

        Both arms' raw ``cancel()`` + ``gather()`` shutdown is safe against a
        ``_verifier_loop`` parked on its reused persistent getter as of task 4306:
        that branch's recovery clause now re-raises a cancellation aimed at the
        loop task instead of absorbing it and re-parking on a fresh get().
        """
        # Reset supervisor state for this invocation.
        self._live_loops = {'merger', 'verifier'}
        self._loops_finished.clear()
        self._batch_state.rebuild(self._recovered_request_ids())
        self._rate_window.refresh()
        self._scan_queue.start()
        # Spawn merger and verifier via _spawn_loop so the supervisor callbacks
        # are registered from the very first iteration.
        self._spawn_loop('merger')
        self._spawn_loop('verifier')
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop(), name='merge-lane-heartbeat')
        self._host_quarantine.clear_bench_alarms_of_an_earlier_process()
        self._reprobe_task = asyncio.create_task(self._reprobe_loop(), name='merge-lane-reprobe')
        self._lane_loops_drain = None
        try:
            await self._loops_finished.wait()
        except BaseException:
            for t in (self._merger_task, self._verifier_task):
                if t and not t.done():
                    t.cancel()
            await asyncio.gather(
                *[t for t in (self._merger_task, self._verifier_task) if t is not None],
                return_exceptions=True,
            )
            raise
        finally:
            # Cancel any still-live loop tasks (terminal-halt path has healthy sibling).
            # On the exception path the except block already cleaned them up.
            try:
                for t in (self._merger_task, self._verifier_task):
                    if t and not t.done():
                        t.cancel()
                        await asyncio.gather(t, return_exceptions=True)
                await self._end_inflight_verifies()
                await asyncio.shield(self._drain_lane_loops())
            finally:
                await self._scan_queue.stop()

    async def _end_inflight_verifies(self) -> None:
        """End every in-flight entry's still-running verify, the way stop()'s
        ``_inflight`` drain does (task 12348).

        The verifier loop only polls these verifies, so cancelling the loop
        leaves them running.  A restarted loop resumes them, which is why the
        loop's own exit never ends them; once run() exits (cancel or terminal
        halt) no loop is left.  The entries stay on ``_inflight`` with their
        leases and permits: a later stop() still resolves, retires and
        releases them, and skips their already-ended verifies.
        """
        for entry in list(self._inflight):
            if entry.verify_task is not None and not entry.verify_task.done():
                await self._teardown_verify_task(
                    entry.lease, entry.verify_task, entry.item.request.task_id,
                    cancel=VerifyCancel.of(VerifyCancelCause.SHUTDOWN, entry),
                    shutdown_defensive=True,
                )

    async def _end_entry_for_shutdown(
        self, entry: InflightEntry, shutdown: MergeOutcome,
    ) -> None:
        """End an in-flight *entry* for shutdown: resolve its Future, retire it,
        tear down its verify, clean its owned merge worktrees, and release its
        host lease and speculation permit.

        Callers: stop()'s ``_inflight`` drain, and :meth:`_admit_to_inflight`
        once stop() is requested. The Future is resolved and the item retired
        before the first await, so no window leaves a cancelled verify behind a
        pending Future, and a cancellation absorbed by the shutdown-defensive
        teardown or the suppressed release cannot leave the caller unanswered.
        The permit goes back THROUGH the ledger (idempotent; discards the token
        from ``ledger.live``), guarded by the threaded token.
        """
        request = entry.item.request
        if not request.result.done():
            request.result.set_result(shutdown)
        self._retire_item(request.request_id)
        if entry.verify_task is not None and not entry.verify_task.done():
            await self._teardown_verify_task(
                entry.lease, entry.verify_task, request.task_id,
                cancel=VerifyCancel.of(VerifyCancelCause.SHUTDOWN, entry),
                shutdown_defensive=True,
            )
        await self._release_drained_worktrees(entry)
        if entry.lease is not None and self._host_allocator is not None:
            with contextlib.suppress(BaseException):
                await self._cancel_and_release_tracked(entry.lease)
        if entry.permit is not None:
            self._speculation_ledger.release(entry.permit)

    async def _admit_to_inflight(self, entry: InflightEntry) -> None:
        """Append a freshly dispatched *entry* to ``_inflight``, unless stop()
        is requested.

        stop() owns ``_inflight`` once it is requested and may already have
        drained it, so a dispatch that was under way when it began is ended
        here rather than appended after the drain, where nothing would resolve
        it or release its lease (task 7664).
        """
        if self._stop_requested.is_set():
            await self._end_entry_for_shutdown(entry, _shutdown_outcome())
            return
        self._inflight_append(entry)

    async def stop(self) -> None:
        """Graceful shutdown: drain queues and resolve all pending Futures."""
        self._running = False
        self._stop_requested.set()
        shutdown = _shutdown_outcome()
        # Release speculation-depth permits, all lane halts, and merge-ahead cap
        # so the merger doesn't hang waiting at any synchronisation point.
        # θ (task 2161): routed through each ledger's release_for_shutdown(),
        # which over-releases the wrapped semaphore directly without touching
        # `live` -- the same over-release-is-safe shutdown valve as before,
        # now the sole acquire/release surface for both semaphores (P-2).
        self._speculation_ledger.release_for_shutdown(self._speculation_depth + 1)
        self._chain_reservations.clear()
        self._lookahead_hold.release_all()
        self._halt_state.release_lanes_for_shutdown()
        self._merge_ahead_ledger.release_for_shutdown(self._speculation_depth + 1)

        # task 2788: resolve the submission-order head's VERIFYING request
        # BEFORE this coroutine's first `await` below. That head is either
        # popped for finalize (invisible to the _inflight drain a few lines
        # down and to _resolve_merging_requests) or still at _inflight[0]
        # while _verifier_loop waits on its verify -- where the drain would
        # reach it only after the awaits above it, and the loop can finalize
        # it during any of them. If the in-progress
        # verify then resolves to any non-shutdown terminal during one of
        # this coroutine's later await windows, the REMOVE arm of
        # MergeQueueStore.admit's terminal callback deletes the durable journal
        # record out from under it. Setting the SHUTDOWN_REASON terminal
        # synchronously -- before any await -- lets single-threaded asyncio
        # pre-empt that race: that callback's KEEP guard (survives_restart:
        # blocked + MERGE_WORKER_SHUTDOWN_REASON) fires
        # deterministically, so recover_pending_merges can re-enqueue the
        # request on the next boot.
        #
        # Gated strictly to that VERIFYING sub-case (verify_task not yet
        # done): _finalizing_head_entry() also matches the FINALIZING
        # sub-case -- verify already passed and _finalize_inflight is inside
        # its CAS advance_main loop (_journal_landed_then_advance /
        # _finalize_advanced_merge, well past the verify_task await). Only
        # a genuinely in-flight verify_task means the entry is still
        # VERIFYING; when it is already done() the entry is mid-advance (or,
        # for the verify_task=None compat/passthrough shim, already past the
        # point a verify could even be pending). Pre-empting a FINALIZING
        # entry here would (a) mislabel a merge that may actually land as
        # 'blocked'/SHUTDOWN, and (b) race _cleanup_owned_merge_worktree
        # below against _finalize_inflight's own git subprocesses in that
        # same worktree. Leaving it alone lets _finalize_inflight (running
        # inside self._verifier_task) finish naturally and resolve its TRUE
        # outcome within the `asyncio.wait(tasks_to_wait, timeout)` shutdown
        # window a few lines down.
        #
        # A head parked at _inflight[0] on its gate re-verify (task 6155) is
        # neither sub-case: its gate can run for an hour, past that window.
        # It is detached and resolved first, still before any await, so the
        # block below pre-empts the NEXT head if that one is VERIFYING; the
        # parked gate is torn down right after the block.
        _parked_head = self._detach_parked_gate_head()
        _fh_entry = self._finalizing_head_entry()
        if _fh_entry is None and self._inflight:
            _fh_entry = self._inflight[0]
        if (
            _fh_entry is not None
            and _fh_entry.verify_task is not None
            and not _fh_entry.verify_task.done()
        ):
            _fh_req = _fh_entry.item.request
            if not _fh_req.result.done():
                _fh_req.result.set_result(shutdown)
            # MQ-reliability kappa (task 2169): retire -- this entry never
            # reaches its own FINALIZING/TERMINAL transition once stop()
            # short-circuits it here.
            self._retire_item(_fh_req.request_id)
            # Tear down exactly like the _inflight drain below so nothing
            # leaks (verify subprocess / merge worktree / host lease /
            # speculation permit). These releases are idempotent -- an
            # existing stop() invariant -- so a concurrent in-flight
            # _finalize_inflight unwind (from cancelling verify_task here)
            # racing its own finally-block releases is safe.
            await self._teardown_verify_task(
                _fh_entry.lease, _fh_entry.verify_task, _fh_req.task_id,
                cancel=VerifyCancel.of(VerifyCancelCause.SHUTDOWN, _fh_entry),
                shutdown_defensive=True,
            )
            if _fh_entry.merge_wt is not None:
                with contextlib.suppress(BaseException):
                    await self._cleanup_owned_merge_worktree(_fh_entry.merge_wt)
            if _fh_entry.lease is not None and self._host_allocator is not None:
                with contextlib.suppress(BaseException):
                    await self._cancel_and_release_tracked(_fh_entry.lease)
                    # A deque head meets the drain below again; a second
                    # remote cancel could PARK a healthy slot.
                    _fh_entry.lease = None
            if _fh_entry.permit is not None:
                self._speculation_ledger.release(_fh_entry.permit)
        if _parked_head is not None:
            await self._release_parked_gate_head(_parked_head)

        # Drain per-lane buffers (items already removed from _queue by the merger)
        # — a legitimate non-owner drain from the stop coroutine, covered by
        # _assert_single_writer's not-self._running gate (task 1999 I7), not a
        # wiring omission.
        for req in self._intake.drain_lanes_for_shutdown():
            if not req.result.done():
                req.result.set_result(shutdown)
            # MQ-reliability kappa (task 2169): stop() is a genuine last-
            # container exit for this request_id — retire unconditionally
            # (even if the Future was already done) or it leaks forever.
            self._retire_item(req.request_id)

        # Drain main queue (items not yet drained into lane buffers)
        while not self._queue.empty():
            try:
                req = self._queue.get_nowait()
                # MQ-reliability kappa (task 2169): req may be the shutdown
                # sentinel itself (None) — guard before touching request_id.
                # A raw-queue item may also be genuinely pre-registry (never
                # drained); _retire_item is a documented no-op for an
                # unregistered request_id either way.
                if req is not None:
                    if not req.result.done():
                        req.result.set_result(shutdown)
                    self._retire_item(req.request_id)
            except asyncio.QueueEmpty:
                break

        self._end_pending_get_for_shutdown(shutdown)

        # γ: resolve/cancel the persistent verifier getter.  If it already
        # harvested an item it is invisible to the queue-drain below, so resolve
        # that item's Future (and clean its worktree) here to avoid a hung
        # merge() caller; otherwise cancel the still-pending get().
        if self._pending_verifier_get is not None:
            _pvg = self._pending_verifier_get
            self._pending_verifier_get = None
            if _pvg.done() and not _pvg.cancelled():
                try:
                    _harvested = _pvg.result()
                except BaseException:
                    _harvested = None
                if _harvested is not None:
                    _harvested_wt = item_merge_wt(_harvested)
                    if _harvested_wt is not None:
                        with contextlib.suppress(BaseException):
                            await self._cleanup_owned_merge_worktree(
                                _harvested_wt
                            )
                    if not _harvested.request.result.done():
                        _harvested.request.result.set_result(shutdown)
                    # MQ-reliability kappa (task 2169): last sighting of this
                    # request_id — retire it.
                    self._retire_item(_harvested.request.request_id)
            elif not _pvg.done():
                _pvg.cancel()

        # Drain verifier queue — also clean up orphaned merge worktrees.
        # cleanup_merge_worktree is wrapped in suppress(BaseException) so that
        # CancelledError mid-drain (cancellation is propagating from SIGTERM)
        # does not abort the drain loop and leave remaining Futures unresolved
        # (callers would hang forever) and leaked merge worktrees on disk.
        while not self._verifier_queue.empty():
            try:
                item = self._verifier_queue.get_nowait()
                if item is not None:
                    _item_wt = item_merge_wt(item)
                    if _item_wt is not None:
                        with contextlib.suppress(BaseException):
                            await self._cleanup_owned_merge_worktree(_item_wt)
                    if not item.request.result.done():
                        item.request.result.set_result(shutdown)
                    # MQ-reliability kappa (task 2169): retire — this item
                    # never proceeds past AWAITING_VERIFY once drained here.
                    self._retire_item(item.request.request_id)
            except asyncio.QueueEmpty:
                break

        # Drain _inflight BEFORE sending sentinels so _verifier_loop sees an
        # empty deque when the None sentinel arrives — no CancelledError
        # mid-finalize.
        for _ie in list(self._inflight):
            await self._end_entry_for_shutdown(_ie, shutdown)
        # Intentionally mutates _inflight directly (not via _inflight_clear())
        # from the stop coroutine — a legitimate non-owner drain covered by
        # _assert_single_writer's not-self._running gate (task 1999 I7), not
        # a wiring omission.
        self._inflight.clear()

        await self._drain_redispatch_park_for_shutdown(shutdown)

        # Send sentinels to unblock both loops
        await self._queue.put(None)  # type: ignore[arg-type]
        await self._verifier_queue.put(None)  # type: ignore[arg-type]

        # Allow worker tasks to exit gracefully via sentinels before the
        # harness cancels them, preventing unresolved mid-flight Futures.
        # _shutdown_timeout can be overridden in tests for fast shutdown.
        tasks_to_wait = [
            t for t in (self._merger_task, self._verifier_task)
            if t is not None and not t.done()
        ]
        if tasks_to_wait:
            timeout = self._shutdown_timeout
            await asyncio.wait(tasks_to_wait, timeout=timeout)

        # Re-drain the verifier queue: the merger may have pushed SpeculativeItems
        # after the initial drain above (e.g., after completing its in-flight merge
        # while asyncio.wait() was running). Use the same suppress(BaseException)
        # pattern so cleanup failures (including CancelledError mid-cleanup) don't
        # prevent Future resolution.
        while not self._verifier_queue.empty():
            try:
                item = self._verifier_queue.get_nowait()
                if item is not None:
                    _item_wt = item_merge_wt(item)
                    if _item_wt is not None:
                        with contextlib.suppress(BaseException):
                            await self._cleanup_owned_merge_worktree(_item_wt)
                    if not item.request.result.done():
                        item.request.result.set_result(shutdown)
                    # MQ-reliability kappa (task 2169): retire.
                    self._retire_item(item.request.request_id)
            except asyncio.QueueEmpty:
                break

        # Re-drain the redispatch park: a head the verifier loop was
        # dispatching as its rebased commit during the awaits above parks
        # itself and its successors after the first drain (task 8525).
        await self._drain_redispatch_park_for_shutdown(shutdown)

        # Re-drain main queue: under operator halt, VerifyDispatcher.dispatch returns
        # REQUEUED_PREDISPATCH and calls _queue.put_nowait(req) without resolving
        # the future.  If the verifier processed a SpeculativeItem during the
        # asyncio.wait() above (step G), the req landed back on _queue after the
        # initial drain (step A) was already done.  A second drain catches those.
        while not self._queue.empty():
            try:
                req_post = self._queue.get_nowait()
                # MQ-reliability kappa (task 2169): guard against the None
                # shutdown sentinel (already put on _queue above) before
                # touching request_id — mirrors the first-pass drain's guard.
                if req_post is not None:
                    if not req_post.result.done():
                        req_post.result.set_result(shutdown)
                    self._retire_item(req_post.request_id)
            except asyncio.QueueEmpty:
                break

        # Resolve any request the merger loop still holds mid-processing: if
        # it was still blocked inside merge_to_main when asyncio.wait() timed
        # out, the registry still shows it at MERGING.  Resolve the Future
        # now so the caller doesn't hang forever.  (task 2435 kappa-b:
        # replaces the deleted self._inflight_req field-based check —
        # _resolve_merging_requests reads the registry, which stop() — a
        # different coroutine than the merger loop — cannot substitute with
        # a local variable.)
        self._resolve_merging_requests(shutdown)

        # Loops, probes and investigations with no sentinel path end by cancel.
        await self._drain_detached_tasks()

    async def _drain_detached_tasks(self) -> None:
        """Cancel the background, drift-check, heartbeat and reprobe tasks within DETACHED_TASK_DRAIN_SECS, logging any wedge.

        Every task is cancelled before any is awaited: a cancelled deferred
        main-health probe hands its turn on as it unwinds
        (main_probe_turns.py::MainProbeTurns), so a one-at-a-time drain would
        start the next queued probe before reaching it (task 5139). The drift
        check's drain runs alongside, on the same budget: a cancelled leg
        removes its throwaway tree and releases its slot while unwinding, and
        stays owed. So does the heartbeat and reprobe drain run()'s exit
        shares (:meth:`_drain_lane_loops`).
        """
        budget = self.DETACHED_TASK_DRAIN_SECS
        # The unpack snapshots the set, which a done-callback mutates.
        drift_rounds, background_rounds, _ = await asyncio.gather(
            self._drift.stop(timeout_secs=budget),
            cancel_all_within_rounds([*self._background_tasks], timeout_secs=budget),
            asyncio.shield(self._drain_lane_loops()),
        )
        self._log_unended_detached_tasks(drift_rounds | background_rounds)

    def _drain_lane_loops(self) -> asyncio.Task[None]:
        """The one bounded drain of the heartbeat and reprobe tasks, shared by run()'s exit and stop().

        The first to reach them starts it and the other awaits the same drain,
        so each task's cancels are counted once: two drains sending one cancel
        each would end a task between them with neither seeing it absorb the
        first, and the wedge would go unlogged. Await it under
        ``asyncio.shield``, so a caller cancelled mid-drain does not cut it
        short for the other. run() resets it when it starts new loops.
        """
        if self._lane_loops_drain is None:
            loops = [t for t in (self._heartbeat_task, self._reprobe_task) if t is not None]
            self._lane_loops_drain = asyncio.create_task(
                self._cancel_and_log(loops), name='merge-lane-loops-drain',
            )
        return self._lane_loops_drain

    async def _cancel_and_log(self, tasks: list[asyncio.Task]) -> None:
        self._log_unended_detached_tasks(
            await cancel_all_within_rounds(tasks, timeout_secs=self.DETACHED_TASK_DRAIN_SECS),
        )

    def _log_unended_detached_tasks(self, rounds: CancelRounds) -> None:
        """Name the detached tasks that outlived the first shutdown cancel, and those that outlived both."""
        recancelled = sorted(t.get_name() for t in rounds.recancelled)
        still_running = sorted(t.get_name() for t in rounds.still_running)
        if recancelled:
            logger.warning(
                'merge lane shutdown: %d detached task(s) outlived their first cancel '
                'and were cancelled again: %s',
                len(recancelled), recancelled,
            )
        if still_running:
            logger.error(
                'merge lane shutdown: %d detached task(s) outlived both cancels within '
                'DETACHED_TASK_DRAIN_SECS=%ss; shutdown goes on without them: %s',
                len(still_running), self.DETACHED_TASK_DRAIN_SECS, still_running,
            )

    # ------------------------------------------------------------------
    # Event helpers
    # ------------------------------------------------------------------

    def _emit_speculative(
        self, event_type: EventType, task_id: str, **data: object,
    ) -> None:
        # Stays a method (not _emit_merge_attempt) because it emits
        # speculative-specific event types — not generic merge_attempt rows.
        if self._event_store:
            self._event_store.emit(
                event_type, task_id=task_id, phase='merge',
                data={k: None if v is None else str(v) for k, v in data.items()},
            )

    def _note_verify_completed(
        self, out: object, entry_slot: InflightEntrySlot | None, lease: HostLease | None,
    ) -> None:
        """Add a verify that ran to a verdict to its host's duration window.

        *out* is whatever the verify task returned; only a low-disk
        ``verify_skipped`` outcome is left out, because it ran no verify.
        """
        entry = entry_slot.entry if entry_slot is not None else None
        if lease is None or entry is None or entry.started_at is None:
            return
        if isinstance(out, MergeOutcome) and out.verify_skipped:
            return
        self._verify_durations.record(
            lease.name, (self._clock.now() - entry.started_at) * 1000,
        )

    def _emit_verify_cancelled(self, task_id: str, cancel: VerifyCancel) -> None:
        """Write one ``merge_verify_cancelled`` row, unless this dispatch already has one."""
        if not self._event_store or not self._cancelled_dispatches.claim(task_id, cancel):
            return
        self._event_store.emit(
            EventType.merge_verify_cancelled, task_id=task_id, phase='merge',
            data=merge_verify_cancelled_data(
                cancel, now=self._clock.now(), window=self._verify_durations,
            ),
        )

    def _emit_dead_base_discard(
        self,
        req: MergeRequest,
        item: SpeculativeItem,
        dead_link: str,
        *,
        point: VoidPoint,
        anchor: RemergeBase,
    ) -> None:
        """Record why a dead-based item is re-merged onto *anchor*, at either INV-3 void point.

        A base a gate killed, with a re-merge that anchored on a live tip, is
        a planned re-anchor (rebased_head.py::is_gate_reanchor,
        plans/merge-lane-policy-prd.md D3): ``speculative_discard`` with
        reason ``gate_reanchor`` and the *point* it happened at, since at
        adoption a completed verdict is still thrown away.  Anything else is
        a voided verdict.  Called, as :meth:`_emit_verdict_voided` is, before
        the site records the item's own commit dead.
        """
        killer = self._dead_base_commits.killer_of(dead_link)
        if not is_gate_reanchor(killer, anchor):
            self._emit_verdict_voided(req, item, dead_link, point=point, anchor=anchor)
            return
        assert killer is not None
        if self._event_store:
            self._event_store.emit(
                EventType.speculative_discard, task_id=req.task_id, phase='merge',
                data={
                    'reason': 'gate_reanchor',
                    'point': point.value,
                    'dead_link': dead_link,
                    'item_commit': _item_commit(item),
                    'killer': killer.to_wire(),
                    **anchor.to_wire(),
                },
            )

    def _emit_verdict_voided(
        self,
        req: MergeRequest,
        item: SpeculativeItem,
        dead_link: str,
        *,
        point: VoidPoint,
        anchor: RemergeBase,
    ) -> None:
        """Emit ``verdict_voided`` with the voided item's commit, its base's
        killer, and the *anchor* its replacement is re-merged onto.

        Not through :meth:`_emit_speculative`, which str()-ifies every value:
        ``killer`` is a nested ``{site, task_id}`` object.  Call it before the
        site records the item's own commit dead, so a full ledger cannot evict
        *dead_link* before its killer is looked up.
        """
        if not self._event_store:
            return
        killer = self._dead_base_commits.killer_of(dead_link)
        self._event_store.emit(
            EventType.verdict_voided, task_id=req.task_id, phase='merge',
            data={
                'dead_link': dead_link,
                'reason': 'chain_dead',
                'point': point.value,
                'item_commit': _item_commit(item),
                'killer': killer.to_wire() if killer is not None else None,
                **anchor.to_wire(),
            },
        )

    # ------------------------------------------------------------------
    # Out-of-band delivery helper
    # ------------------------------------------------------------------

    def _oob_deliver(
        self,
        req: MergeRequest,
        outcome: MergeOutcome,
        *,
        speculative: bool,
    ) -> bool:
        """Resolve req.result out-of-band at detection time when safe.

        PREDICATE: not GroupMergeRequest AND not speculative AND
        outcome.status not in {'done','already_merged'}.

        Speculative items can be discarded and re-merged by the verifier
        (which may flip 'conflict' → 'done'), so they must never be
        early-delivered.  Trains are excluded by the isinstance guard.
        'done'/'already_merged' are excluded because they are either never
        produced here or are already handled at the door.

        Returns True when the OOB precondition holds (the verifier must skip
        set_result), regardless of whether set_result was actually invoked
        here — the result may already be resolved by a peer/door.  The caller
        passes the return value as already_delivered on the SpeculativeItem
        ordering token so the verifier skips set_result but still runs
        n_failed/slot bookkeeping.
        """
        if (
            isinstance(req, GroupMergeRequest)
            or speculative
            or outcome.status in ('done', 'already_merged')
        ):
            return False
        if not req.result.done():
            req.result.set_result(outcome)
        return True

    # ------------------------------------------------------------------
    # Retroactive coalescing pass (γ/1719)
    # ------------------------------------------------------------------

    def _mark_coalesce_derailed(self, member_task_ids: list[str]) -> None:
        """Record the members of a derailed coalesce-formed train as one-strike.

        Called by _merger_loop after _do_train_merge returns a blocked outcome
        for a train whose train_id startswith _COALESCE_TRAIN_ID_PREFIX.  Adds
        each task_id to self._coalesce_derailed_task_ids so the next coalescing
        pass (default predicate) excludes them from train formation.

        The marks are durable (task 5352): before that, they lived only in this
        worker's memory, so the ~8-15h fleet redeploy cleared them and the
        identical poison train re-formed on that cadence.  The whole batch is
        recorded with one ``|=``, which the registry persists as a single
        write.
        """
        if not member_task_ids:
            return
        self._coalesce_derailed_task_ids |= set(member_task_ids)
        logger.info(
            'Coalesce one-strike: marked %d task(s) after coalesce-train derail: %s',
            len(member_task_ids), member_task_ids,
        )

    async def _unwind_coalesce_train(self, train: GroupMergeRequest, main_sha: str) -> None:
        """Hand back every member of a coalesce train that did not land (task 4953).

        Each stacked member first goes back on its pre-stack tip
        (``orchestrator/src/orchestrator/merge_lane/coalesce_unwind.py::restore_pre_stack_tips``);
        then the 1867 re-drive sends each still-deferred member to a solo
        merge.  In that order because the re-drive flips members to pending
        and the scheduler may re-dispatch them at once.  The one policy for
        every exit of a coalesce train that does not land: derail, incomplete
        train and admission-halt dissolution.  Never raises.
        """
        await restore_pre_stack_tips(self._git_ops, train)
        try:
            await self._redrive_coalesce_members(train, main_sha)
        except Exception:
            logger.exception(
                'Coalesce train %s: _redrive_coalesce_members raised unexpectedly '
                '— members may remain stranded', train.train_id,
            )

    async def _redrive_coalesce_members(
        self, req: GroupMergeRequest, main_sha: str,
    ) -> None:
        """Re-drive absorbed members still merge-deferred after a coalesce train
        does not land; see ``orchestrator/src/orchestrator/merge_lane/member_redrive.py::MemberRedriver.redrive``.

        A member :meth:`_unwind_coalesce_train` already put back on its
        pre-stack tip has no stack record left, so the un-stack leaves it
        there.  req.redrive_member=None is a back-compat no-op.
        """
        if req.redrive_member is None:
            logger.warning(
                'Coalesce train %s: _redrive_coalesce_members called but '
                'req.redrive_member is None — cannot re-drive stranded members',
                req.train_id,
            )
            return
        await self._member_redriver().redrive(
            req.train_id, req.member_task_ids,
            status_check=req.status_check,
            redrive_member=req.redrive_member,
            strip_unlanded_base=True,
        )

    def _member_redriver(self) -> MemberRedriver:
        """Built per call, so it always sees the worker's current collaborators."""
        return MemberRedriver(
            git_ops=self._git_ops,
            provenance_conflict_sink=self._provenance_conflict_sink,
            escalation_queue=self._escalation_queue,
            agent_role='orchestrator-merge-worker',
        )

    def train_member_ids_in_custody(self) -> frozenset[str]:
        """Every member of a train this lane still holds.  A held train decides
        each member's fate on its own exit, so none of them is abandoned."""
        return frozenset(
            mid
            for obj in self._live_items.values()
            if isinstance(request := _request_of(obj), GroupMergeRequest)
            for mid in request.member_task_ids
        )

    async def redrive_abandoned_members(
        self, label: str, member_ids: Sequence[str], *, strip_unlanded_base: bool,
    ) -> dict[str, MemberRedriveOutcome]:
        """Re-drive parked members no train holds, through this worker's own
        train callbacks (task 4737).  A member a live train holds is refused."""
        factory = self._train_callback_factory
        if factory is None:
            raise RuntimeError(
                'redrive_abandoned_members needs a train_callback_factory: without one '
                'the lane has no scheduler to hand a parked member back to'
            )
        callbacks = factory(label)
        if callbacks.redrive_member is None:
            raise RuntimeError(
                f'train_callback_factory built no redrive_member for {label}: '
                'a parked member can only be handed back through it'
            )
        custody = self.train_member_ids_in_custody()
        held = [mid for mid in member_ids if mid in custody]
        if held:
            logger.warning(
                'Train %s: members %s are held by a live train — not re-driving them',
                label, held,
            )
        outcomes = await self._member_redriver().redrive(
            label, [mid for mid in member_ids if mid not in custody],
            status_check=callbacks.status_check,
            redrive_member=callbacks.redrive_member,
            strip_unlanded_base=strip_unlanded_base,
        )
        return dict.fromkeys(held, MemberRedriveOutcome.HELD_BY_LIVE_TRAIN) | outcomes

    def _coalesce_exclusion_reason(self, candidate: MergeRequest) -> str | None:
        """Why the coalescing pass must leave *candidate* solo, or None.

        The capability precondition comes first and outside the injectable
        merge-ready predicate, so no injected predicate can readmit a single
        that no workflow would park merge-deferred.
        """
        if not candidate.awaited_by_workflow:
            return COALESCE_EXCLUDED_NO_AWAITING_WORKFLOW
        predicate = self._merge_ready_predicate or self._default_coalesce_exclusion_reason
        try:
            return predicate(candidate)
        except Exception:
            # An injected predicate raised — degrade gracefully: log the
            # error and treat the candidate as eligible so a buggy closure
            # does not kill the merger loop.  The default predicate is
            # fire-safe (latest_merge_finalized swallows its own errors).
            logger.exception(
                'Coalesce predicate raised for request_id=%s task_id=%s '
                'branch=%s; treating as eligible (safe-degrade)',
                candidate.request_id, candidate.task_id, candidate.branch.bare_id,
            )
            return None

    def _default_coalesce_exclusion_reason(self, req: MergeRequest) -> str | None:
        """Built-in merge-ready predicate (δ/1720 confidence gate): the RISK signals.

        Returns an exclusion REASON string (truthy → exclude from coalescing) or
        None (eligible).  The capability precondition — a workflow awaits the
        request — is checked before this, outside the injectable seam
        (:meth:`_coalesce_exclusion_reason`).  Signals implemented here use only
        worker-reachable substrate (no scheduler import):

          1. One-strike registry (cheapest — check first):
             If req.task_id is in self._coalesce_derailed_task_ids (a prior
             coalesce-formed train that included this task derailed), exclude.
             Still the cheaper signal — a lookup against a warm in-process
             cache, versus signal 2's sqlite query — but no longer purely
             in-memory: the registry is restart-durable (task 5352).

          2. Event-store blocked history:
             If the branch's most-recent terminal merge outcome was 'blocked' or
             'error', exclude.
        """
        # Signal 1: one-strike registry (cheapest — check first).
        if req.task_id in self._coalesce_derailed_task_ids:
            return 'coalesce_derailed_one_strike'
        # Signal 2: event-store blocked history.
        if self._event_store is not None:
            rec = self._event_store.latest_merge_finalized(branch=req.branch.bare_id)
            if rec is not None and rec.get('state') in _COALESCE_RISKY_TERMINAL_STATES:
                return f'recent_terminal_{rec["state"]}'
        return None

    def _docs_route(self, req: MergeRequest) -> DocsRoute | None:
        """Where picked *req* goes, by :func:`docs_route` over the lane's live facts; None off the docs lane."""
        if req.lane != 'docs':
            return None
        # A request that arrived during the pick's awaits is still on the queue,
        # neither buffered nor registered: drain it, as the next pick would.
        self._harvest_pending_get()
        self._drain_queue_into_lanes()
        return docs_route(
            picked_id=req.request_id,
            in_flight_ids=[
                rid for rid, state in self._lifecycle.non_terminal_items().items()
                if state not in _REQUEUED_STATES
            ],
            waiting_by_lane={lane: len(self._intake.buffered(lane)) for lane in MERGE_LANES},
            lane_halted=self.is_lane_halted,
        )

    async def _land_docs_lane_request(self, req: MergeRequest, actual_main: str, started: float) -> None:
        """Land docs-lane *req* through :func:`land_docs_request`, outside the speculative pipeline.

        Under a halt it is requeued in the docs lane, before any git work or
        when the landing is held. Once settled (landed, decided at the merge,
        red or blocked), its outcome rides the verifier queue as a train's
        does; a merge that is not docs-only sends it back to the normal lane.
        """
        self._speculation_controller.on_abort()
        if self._new_work_halted():
            self._hold_docs_request(req)
            return
        result = await land_docs_request(
            _WorkerDocsLandingPorts(self, req, started), req, max_cas_retries=self.MAX_CAS_RETRIES,
            retries_already_spent=self._landing_retries_spent.get(req.request_id, 0),
        )
        if isinstance(result, DocsReturned):
            self._return_docs_request(req, result.miss)
        elif isinstance(result, DocsHeld):
            self._hold_docs_request(req)
        elif isinstance(result, DocsAbandoned):
            self._drift_base.pop(req.request_id, None)
            self._retire_item(req.request_id)
        else:
            decided = DecidedItem(
                request=req, base_sha=actual_main, speculative=False,
                immediate_outcome=result.outcome,
                failure_diagnostic=result.outcome.failure_diagnostic,
                started_monotonic=started,
            )
            await self._verifier_queue.put(decided)
            self._note_transition(
                req.request_id, ItemLifecycleState.MERGING,
                ItemLifecycleState.AWAITING_VERIFY, live_obj=decided,
            )

    def _request_wire_state(self, request_id: str, state: ItemLifecycleState) -> str:
        """The snapshot state of a request not yet merged: 'awaiting_host' while its docs landing waits for a host."""
        if request_id == self._docs_awaiting_host:
            return 'awaiting_host'
        return _REGISTRY_STATE_TO_WIRE[state]

    def _new_work_halted(self) -> bool:
        """Whether a halt holds new work (a docs landing, a drift leg): the operator halt or the restart drain's admission halt."""
        return self.is_operator_halted or self.is_admission_halted

    def _hold_docs_request(self, req: MergeRequest) -> None:
        """Requeue docs-lane *req*, whose landing a halt held before main advanced, in the docs lane."""
        logger.warning('Task %s: a halt held its docs-lane landing; requeued in the docs lane', req.task_id)
        self._drift_base.pop(req.request_id, None)
        self._requeue_request(req)

    def _return_docs_request(self, req: MergeRequest, miss: GateMiss) -> None:
        """Requeue docs-lane *req*, whose merge *miss* shows was not docs-only, in the normal lane at its age."""
        assignment = req.lane_assignment or LaneAssignment(submitted='normal', docs_only=True)
        req.lane = 'normal'
        req.lane_assignment = dataclasses.replace(assignment, returned_from_docs=miss.reason)
        logger.info(
            'Task %s: docs-lane merge is not docs-only (%s, %s); returned to the normal lane',
            req.task_id, miss.reason, miss.path,
        )
        if self._event_store is not None:
            self._event_store.emit(
                EventType.merge_docs_lane_returned, task_id=req.task_id, phase='merge', data={
                    'request_id': req.request_id, 'branch': req.branch.bare_id,
                    'reason': str(miss.reason), 'path': miss.path,
                },
            )
        self._drift_base.pop(req.request_id, None)
        self._requeue_request(req)

    async def _hold_back_unstarted_train(self, req: GroupMergeRequest, main_sha: str) -> bool:
        """Whether a dequeued train must not start its merge; True means skip it.

        Stopping: nothing is done here, because :meth:`_merger_loop`'s outer
        finally resolves the train, still MERGING, as shutdown-blocked and
        retires it via :meth:`_end_merging_requests` (tasks 12944, 7494).
        Admission halted: the
        train is stood down (:meth:`_stand_down_train`).
        """
        if not self._running:
            return True
        if self.is_admission_halted:
            await self._stand_down_train(req, main_sha)
            return True
        return False

    async def _stand_down_train(self, req: GroupMergeRequest, main_sha: str) -> None:
        """Keep a dequeued train from starting its verify under an admission halt (task 5371).

        A train verifies inline, past the pick-time gate, so this is its own
        gate. A coalesce train is dissolved (:meth:`_dissolve_coalesce_train`);
        a declared train is requeued like any queued one. Its tip workflow awaits it within one process
        (``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._maybe_enqueue_group_merge``);
        across a restart that workflow dies and recovery is the tip task's
        re-dispatch after boot, pre-existing behaviour this does not add.
        """
        self._speculation_controller.on_abort()
        self._drift_base.pop(req.request_id, None)
        if req.train_id.startswith(_COALESCE_TRAIN_ID_PREFIX):
            await self._dissolve_coalesce_train(req, main_sha)
            return
        logger.warning(
            'Train %s: admission halted before its verify started; requeued', req.train_id,
        )
        self._requeue_request(req)

    async def _dissolve_coalesce_trains_if_halted(self) -> bool:
        """Under an admission halt, dissolve every coalesce train waiting in a
        lane buffer (task 5371).

        Returns whether there was one; returns False without suspending.
        """
        if not self.is_admission_halted:
            return False
        trains = [
            req for lane in MERGE_LANES for req in self._intake.buffered(lane)
            if isinstance(req, GroupMergeRequest)
            and req.train_id.startswith(_COALESCE_TRAIN_ID_PREFIX)
        ]
        if not trains:
            return False
        self._intake.remove_buffered({train.request_id for train in trains})
        main_sha = await self._git_ops.get_main_sha()
        for train in trains:
            await self._dissolve_coalesce_train(train, main_sha)
        return True

    async def _dissolve_coalesce_train(self, train: GroupMergeRequest, main_sha: str) -> None:
        """Re-drive an unstarted coalesce train's members solo, then retire it (task 5371).

        Nothing journals a train and its absorbed singles have already left
        the journal, so a restart that drops an unstarted coalesce train
        strands every member merge-deferred (recovered in general by
        ``orchestrator/src/orchestrator/merge_deferred_recovery.py::AbandonedMemberSweep``).
        Under an admission halt such a train can never start before the
        restart, so it is dissolved first through
        :meth:`_unwind_coalesce_train`: each member goes back on its
        pre-stack tip, then each still-deferred member goes done when already
        on main and back to pending otherwise. Not a derail: no one-strike
        mark and no derail event.
        """
        logger.warning(
            'Coalesce train %s: admission halted before its verify started; '
            'dissolving it and re-driving members %s to solo merges',
            train.train_id, train.member_task_ids,
        )
        await self._unwind_coalesce_train(train, main_sha)
        if not train.result.done():
            train.result.set_result(MergeOutcome('superseded', reason=_COALESCE_DISSOLVED_REASON))
        self._retire_item(train.request_id)

    async def _merge_and_hand_on_train(
        self, req: GroupMergeRequest, actual_main: str, t0: float,
    ) -> None:
        """Run the dequeued train *req*'s merge and hand its outcome to the verifier.

        A train whose result future was cancelled (:class:`TrainAbandoned`) is dropped
        instead.  The caller leaves the train's landing window once this returns
        or raises, so the train is never cancellable between a landed CAS and
        its outcome's handover.
        """
        outcome = await _do_train_merge(self, req)
        if isinstance(outcome, TrainAbandoned):
            # An operator cancelled it (task 7309): nothing landed and nothing
            # awaits an outcome.
            self._drop_abandoned(req)
            return
        # 1867: coalesce-train derail recovery.
        # Both hooks below are gated on the coalesce prefix so
        # declared trains (kept alive by the tip workflow's re-fire)
        # are never touched.
        if req.train_id.startswith(_COALESCE_TRAIN_ID_PREFIX):
            # δ/1720: one-strike exclusion on risky outcomes so
            # derailed members are not immediately re-coalesced.
            # Kept on the narrower _COALESCE_RISKY_TERMINAL_STATES
            # set ('blocked','error') — conflicts and wip_halted are
            # excluded intentionally (conflict may resolve, wip_halted
            # is policy-driven).
            if outcome.status in _COALESCE_RISKY_TERMINAL_STATES:
                self._mark_coalesce_derailed(req.member_task_ids)
            # 1867: durable re-drive — re-drive any absorbed members
            # that are still merge-deferred to solo merge, after
            # handing each back on its pre-stack tip (task 4953,
            # _unwind_coalesce_train).  Gated on
            # outcome != 'done' (success path owns all member flips).
            # Broader than _COALESCE_RISKY_TERMINAL_STATES: the
            # per-member is_ancestor guard makes all non-done outcomes
            # safe (already-landed members flip done, genuinely-
            # unlanded members flip pending for solo re-dispatch).
            #
            # Note — wip_halted IS included here (unlike one-strike
            # exclusion).  A coalesce GroupMergeRequest with
            # wip_halted has no awaiter to re-fire it, so absorbed
            # members would be permanently stranded in merge-deferred
            # if we skipped re-drive.  Re-pending sends them back to
            # the scheduler as solo candidates; each fresh workflow
            # will hit the WIP-halt barrier independently and wait
            # correctly.  The one-strike exclusion rationale (wip_halted
            # is "policy-driven") governs whether to EXCLUDE members
            # from the NEXT coalescing pass, which is a separate gate.
            #
            # Known gap (out of scope): if _do_train_merge returns
            # 'done' but mark_member_done suffers a transient
            # get_statuses error, one or more members may be left
            # un-flipped in merge-deferred.  The re-drive below is
            # intentionally excluded for the 'done' path because the
            # success flow already logs "manual cleanup required" for
            # TRAIN_PARTIAL_FLIP.  Covering the done-path gap is a
            # follow-up task.
            if outcome.status != 'done':
                await self._unwind_coalesce_train(req, actual_main)
        _train_decided_item = DecidedItem(
            request=req,
            base_sha=actual_main, speculative=False,
            immediate_outcome=outcome,
            started_monotonic=t0,
        )
        await self._verifier_queue.put(_train_decided_item)
        # Train is put with speculative=False so the verifier
        # will NOT release the slot on drain.  Release explicitly
        # if the train was prefetched as a speculative item.
        self._speculation_controller.on_abort()
        self._note_transition(
            req.request_id, ItemLifecycleState.MERGING,
            ItemLifecycleState.AWAITING_VERIFY, live_obj=_train_decided_item,
        )

    async def _await_unadvanced_predecessor(
        self, train_id: str, *, abandoned: asyncio.Future[Any] | None = None,
    ) -> bool:
        """Park a dequeued train until the previous merge has finalized.

        Returns True when it actually waited (the caller must then re-read main).

        What the wait buys.  ``_do_train_merge`` reads main after its own
        rebase and then holds it across the entire train verify, while an
        unadvanced predecessor's verify runs concurrently on the verifier
        coroutine.  If the predecessor lands first, main has moved under the
        train: ``_advance_train`` rebases the train's tip onto it and puts it
        through ``_reverify_rebased_tree``, which re-runs the full train verify
        unless the predecessor's delta is trustably disjoint from the train's
        footprint.  The train still lands, but often only after a second full
        verify; parked, it starts on the predecessor's main and verifies once.

        Waiting costs no pipelining.  ``_do_train_merge`` is awaited INLINE on
        the merger coroutine, so no further merge can start until the train
        finishes either way — the only thing this defers is the train's own
        start.  Fail-safe: on timeout it logs and proceeds, degrading to that
        re-verify rather than stalling the merger forever.  A train whose
        *abandoned* future (its result) was cancelled stops waiting at
        once (task 7309), for ``_do_train_merge``'s entry checkpoint to drop it.
        """
        pred = self._last_merged_request
        if pred is None or not self._still_unadvanced(pred):
            return False
        timeout = float(
            getattr(pred.config, 'verify_command_timeout_secs', None)
            or _TRAIN_PREDECESSOR_SETTLE_FALLBACK_SECS
        ) + _TRAIN_PREDECESSOR_SETTLE_SLACK_SECS
        logger.info(
            'Train %s: parking behind unadvanced predecessor %s to spare a '
            're-verify of its rebased tip (timeout=%.0fs)',
            train_id, pred.task_id, timeout,
        )
        t_wait = self._clock.monotonic()
        deadline = t_wait + timeout
        while (
            self._running
            and self._still_unadvanced(pred)
            and not self.is_admission_halted
            and not (abandoned is not None and abandoned.cancelled())
            and self._clock.monotonic() < deadline
        ):
            await self._clock.sleep(_TRAIN_PREDECESSOR_SETTLE_POLL_SECS)
        self._log_park_end(
            train_id, pred, self._clock.monotonic() - t_wait,
            cancelled=abandoned is not None and abandoned.cancelled(),
        )
        return True

    def _still_unadvanced(self, pred: MergeRequest) -> bool:
        """Whether a train should still wait for *pred*: pending and in flight.

        A predecessor requeued by a halt is pending but back in the queue,
        behind the very train that would wait for it, so waiting would only
        stall the merger for the full park timeout (task 5371).
        """
        return (
            not pred.result.done()
            and self._lifecycle.current(pred.request_id) not in _REQUEUED_STATES
        )

    def _log_park_end(
        self, train_id: str, pred: MergeRequest, waited_secs: float, *, cancelled: bool = False,
    ) -> None:
        if cancelled:
            logger.info('Train %s: cancelled while parked behind %s', train_id, pred.task_id)
        elif not self._running:
            logger.info('Train %s: lane stopping while parked behind %s', train_id, pred.task_id)
        elif self.is_admission_halted:
            logger.info('Train %s: admission halted while parked behind %s', train_id, pred.task_id)
        elif pred.result.done():
            logger.info(
                'Train %s: predecessor %s finalized after %.1fs — proceeding',
                train_id, pred.task_id, waited_secs,
            )
        elif not self._still_unadvanced(pred):
            logger.info(
                'Train %s: predecessor %s went back to the queue after %.1fs — proceeding',
                train_id, pred.task_id, waited_secs,
            )
        else:
            logger.warning(
                'Train %s: predecessor %s still unfinalized after %.1fs — '
                'proceeding anyway; the train may have to re-verify its rebased tip',
                train_id, pred.task_id, waited_secs,
            )

    async def _maybe_coalesce_waiting_singles(self) -> bool:
        """Attempt to coalesce waiting single MergeRequests into one GroupMergeRequest.

        Called once per _merger_loop iteration, immediately after
        ``SpeculationController.take_prefetched()`` has consumed any look-ahead
        item, gated on ``SpeculationController.can_coalesce()`` — no look-ahead
        item still in hand and no ARMED late-arrival attach.  It is
        deliberately NOT gated on total speculation idleness
        (``SpeculationController.is_idle()``, the pre-2026-08-28 gate): a
        leftover ``spec_base`` is the normal steady state of a healthy
        pipeline, so that gate made trains form only when merges were FAILING.
        See ``merge_speculation_controller.py::SpeculationController.
        can_coalesce`` for the full rationale.

        Whichever request this iteration goes on to merge is already out of the
        lane buffers when this runs (``MergeIntake.pop_next_pickable`` popped it, either
        just now via ``_acquire_next_request`` or on a prior iteration via the
        look-ahead), so it is structurally excluded from the candidate scan.

        Returns True when a GroupMergeRequest was formed and appended to
        the normal lane buffer; False in all no-op / guard-exit cases.

        Config is read from the first candidate MergeRequest's .config field
        (OrchestratorConfig), mirroring the pattern in _do_train_merge (req.config).
        """
        # Guard: factory required to build callbacks; no train forms while
        # admission is halted (task 5371), since none could start.
        if self._train_callback_factory is None or self.is_admission_halted:
            return False

        # Drain any newly arrived items so the candidate list is current.
        self._drain_queue_into_lanes()

        # Build candidate list: single MergeRequests in the normal lane whose
        # futures are still live (not done and not cancelled).
        #
        # STRUCTURAL EXCLUSIONS (no new MergeRequest field needed):
        #  · GroupMergeRequest: a pre-existing or re-formed train — excluded by
        #    isinstance check; it stays in the buffer untouched and its future is
        #    never resolved here (idempotency guarantee).
        #  · req.result.done() / req.result.cancelled(): an absorbed request has
        #    its future resolved ('superseded') — excluded; a detached/cancelled
        #    waiter has its future cancelled — excluded AND never receives
        #    set_result (so it stays cancelled, not overwritten with 'superseded').
        #  · In-flight / verifying request: registered at MERGING in the
        #    registry (formerly "lives in self._inflight_req", task 2435
        #    kappa-b — that field is deleted) or carried by an InflightEntry
        #    in self._inflight — structurally absent from the lane buffers,
        #    so it is excluded without any explicit filter.  No buffer scan
        #    of the registry/self._inflight is required or performed.
        candidates = [
            req for req in self._intake.buffered('normal')
            if not isinstance(req, GroupMergeRequest)
            and req.lane == 'normal'
            and not req.result.done()
            and not req.result.cancelled()
            and not self._intake.is_hidden(req.request_id)
            and not self._batch_state.alone(req.request_id)
        ]

        # Guard: need at least 2 candidates to form a train.
        if len(candidates) < 2:
            return False

        # Read OrchestratorConfig from the first candidate (all requests in the
        # queue share the same config since the worker is per-project).
        orch_config = candidates[0].config

        # Guard: feature knob (OFF by default — fold-the-decision norm).
        if not orch_config.merge_train_coalesce_enabled:
            return False
        # Guard: max_members ≥ 2 (the ge=2 Pydantic constraint should catch this,
        # but guard defensively so the invariant is local to this method).
        if orch_config.merge_train_max_members < 2:
            return False

        # ── Step-12: debounce ──────────────────────────────────────────────────
        # Compute the candidate-set signature.  Short-circuit on an unchanged set
        # so a steady stream of waiting singles does not re-run get_changed_line_ranges
        # + stack_train_branches every merger tick.  Setting the signature BEFORE the
        # selection/stack work means both the no-viable-train AND the successful-coalesce
        # paths record the attempt — a composition change re-arms (new request_id in set
        # → different frozenset → inequality → re-runs).
        sig: frozenset[str] = frozenset(c.request_id for c in candidates)
        if sig == self._last_coalesce_signature:
            return False
        self._last_coalesce_signature = sig

        # ── δ/1720: merge-ready exclusion filter ──────────────────────────────
        # Split structural candidates into eligible + exclusions.  Each REASON
        # string (truthy → exclude) or None (eligible) comes from
        # _coalesce_exclusion_reason.  Run AFTER recording the debounce
        # signature (keyed on the structural waiting set) so risk signals —
        # which are monotonic within a process — only re-evaluate when the
        # structural set changes, avoiding per-tick event-store reads.
        exclusions: list[dict[str, str]] = []
        candidates = _split_coalesce_exclusions(candidates, self._coalesce_exclusion_reason, exclusions)
        if len(candidates) < 2:
            return _coalesce_suppressed(candidates, exclusions)

        # The narrow-gate signal reads git, so it runs while _coalescing_ids
        # guards the eligible set, and drops its items before any anchor is chosen.
        self._coalescing_ids = frozenset(c.request_id for c in candidates)
        try:
            narrow = await train_exclusions(
                orch_config.narrow_merge_gate, self._git_ops.project_root, self._git_ops.config.main_branch,
                {c.task_id: c.branch.full_name for c in candidates},
            )
            narrow_reasons = dict.fromkeys(narrow, COALESCE_EXCLUDED_NARROW_MERGE_GATE)
            candidates = _split_coalesce_exclusions(
                candidates, lambda c: narrow_reasons.get(c.task_id), exclusions,
            )
            if len(candidates) < 2:
                return _coalesce_suppressed(candidates, exclusions)
            self._coalescing_ids = frozenset(c.request_id for c in candidates)
            return await self._stack_coalesce_train(candidates, exclusions, orch_config)
        finally:
            self._coalescing_ids = frozenset()

    async def _stack_coalesce_train(
        self,
        candidates: list[MergeRequest],
        exclusions: list[dict[str, str]],
        orch_config: OrchestratorConfig,
    ) -> bool:
        """The await-bearing half of :meth:`_maybe_coalesce_waiting_singles`.

        Stacks the eligible *candidates* into one GroupMergeRequest; runs while
        ``_coalescing_ids`` names them, so no operator cancel lands mid-stack.
        """
        # ── Step-6: core pass body ─────────────────────────────────────────────
        # SELECTION: fan out line-range fetches concurrently (one git subprocess
        # per candidate), then delegate to the greedy mutually-stackable selector.

        anchor = candidates[0]
        other_ids = [c.task_id for c in candidates[1:]]
        all_ids = [c.task_id for c in candidates]

        range_results = await asyncio.gather(*[
            self._git_ops.get_changed_line_ranges(task_id) for task_id in all_ids
        ])
        ranges_by_id: dict[str, dict] = {
            tid: r for tid, r in zip(all_ids, range_results, strict=True)
        }
        selected = select_train_members(
            anchor.task_id, other_ids, ranges_by_id,
            orch_config.merge_train_max_members,
        )
        if len(selected) < 2:
            # Signature already recorded above; no further work needed.
            return False

        # STACK: rebase successors onto the previous survivor's branch.  Rebase
        # conflicts or missing worktrees produce ejected members that stay solo.
        stack_result = await self._git_ops.stack_train_branches(selected)
        survivors: list[str] = stack_result.survivors
        ejected: list[str] = stack_result.ejected

        if len(survivors) < 2:
            # Abort cleanly: sig already recorded; no buffer mutation, no future
            # resolution, no event emitted.  Non-selected and ejected members
            # remain in the lane buffers with unresolved futures (they may yet join a
            # future train when a new stackable partner arrives and re-arms the sig).
            return False

        # BUILD GroupMergeRequest from the tip (last survivor) request.
        req_by_task_id: dict[str, MergeRequest] = {c.task_id: c for c in candidates}
        tip_id = survivors[-1]
        tip_req = req_by_task_id[tip_id]
        survivor_reqs = [req_by_task_id[sid] for sid in survivors]

        # Union scope: if workspace-wide verify, use tip's scope (no per-module
        # constraint); otherwise union task_files + module_configs across survivors.
        if orch_config.merge_verify_workspace:
            union_task_files = tip_req.task_files
            union_module_configs = tip_req.module_configs
        else:
            # task_files=None means "all files"; any None in the set wins.
            if any(r.task_files is None for r in survivor_reqs):
                union_task_files = None
            else:
                _seen_files: set[str] = set()
                union_task_files = []
                for sr in survivor_reqs:
                    for f in (sr.task_files or []):
                        if f not in _seen_files:
                            _seen_files.add(f)
                            union_task_files.append(f)
            # module_configs: deduplicate by mc.prefix (semantic identity),
            # matching workflow._union_train_scope.  Using id(mc) would retain
            # duplicate configs for equal-but-distinct objects and produce
            # redundant verify-scope entries.
            union_module_configs = []
            _seen_mc: set[str] = set()
            for sr in survivor_reqs:
                for mc in sr.module_configs:
                    if mc.prefix not in _seen_mc:
                        _seen_mc.add(mc.prefix)
                        union_module_configs.append(mc)

        train_id = f'{_COALESCE_TRAIN_ID_PREFIX}{tip_id}-{uuid.uuid4().hex[:8]}'
        callbacks = self._train_callback_factory(train_id)  # type: ignore[misc]
        future: asyncio.Future[MergeOutcome] = asyncio.get_running_loop().create_future()

        group_req = GroupMergeRequest(
            task_id=tip_req.task_id,
            branch=tip_req.branch,
            worktree=tip_req.worktree,
            pre_rebased=False,
            task_files=union_task_files,
            module_configs=union_module_configs,
            config=tip_req.config,
            result=future,
            train_id=train_id,
            member_task_ids=list(survivors),
            tip_branch=tip_req.branch,
            tip_task_id=tip_id,
            status_check=callbacks.status_check,
            mark_member_done=callbacks.mark_member_done,
            redrive_member=callbacks.redrive_member,
            member_pre_stack_tips=stack_result.pre_stack_tips,
            lane='high' if any(r.lane == 'high' for r in survivor_reqs) else 'normal',
        )
        # MQ-reliability kappa (task 2169): group_req is a brand-new
        # request_id (GroupMergeRequest.request_id auto-generated at
        # construction, merge_types.py) that never passed through the
        # `_queue` drain, so it has no QUEUED registry entry to transition
        # from — register it directly at LANE_BUFFERED, matching the QUEUE
        # SURGERY below that places it straight into a lane buffer.
        self._register_item(group_req, initial=ItemLifecycleState.LANE_BUFFERED)

        # QUEUE SURGERY: rebuild the normal lane preserving FIFO order for
        # non-survivor + ejected solos, then append the new train at the tail.
        survivor_set = set(survivors)
        new_buffer: list[MergeRequest] = []
        for buf_req in self._intake.buffered('normal'):
            # Keep GroupMergeRequests and non-survivor singles intact.
            if isinstance(buf_req, GroupMergeRequest) or buf_req.task_id not in survivor_set:
                new_buffer.append(buf_req)
        new_buffer.append(group_req)
        self._intake.replace_lane('normal', new_buffer)

        # RESOLVE absorbed futures: every absorbed single is workflow-awaited by
        # construction (_coalesce_exclusion_reason), so its workflow's
        # _handle_superseded consumer (α/1717) parks the task merge-deferred;
        # mark_member_done flips it done after the train lands.
        # Detached/cancelled requests were filtered from candidates in step 1, so
        # no set_result is ever called on a cancelled future here.
        for s_req in survivor_reqs:
            if not s_req.result.done():
                s_req.result.set_result(
                    MergeOutcome('superseded', superseded_by=train_id)
                )
            # MQ-reliability kappa (task 2169): each absorbed single's OWN
            # request_id is a genuine terminal exit here — it never proceeds
            # past coalescing under its own id (the new GroupMergeRequest is
            # a separate, already-registered request_id) — so retire it
            # unconditionally, mirroring _resolve_or_drop_abandoned's
            # always-retire semantics.
            self._retire_item(s_req.request_id)

        # EMIT train_coalesced lifecycle event.
        _emit_train_event(
            self._event_store,
            EventType.train_coalesced,
            task_id=tip_id,
            train_id=train_id,
            member_task_ids=list(survivors),
            data={
                'absorbed_request_ids': [r.request_id for r in survivor_reqs],
                'tip_task_id': tip_id,
                'ejected': ejected,
                'size': len(survivors),
                'exclusions': exclusions,
            },
        )

        return True

    # ------------------------------------------------------------------
    # Merger coroutine
    # ------------------------------------------------------------------

    async def _merger_loop(self) -> None:
        """Dequeue requests, create merge commits, feed Verifier.

        Tracks a speculative base SHA: after a successful merge of N, the
        Merger grabs N+1 non-blocking and merges it against N's merge commit
        (rather than current main).  Both N and N+1 are pushed to the
        Verifier queue in order.
        """
        # MQ-refactor theta (task 1993): all speculation state — spec_base,
        # prefetched, the held-permit flag, and the late-arrival
        # pending_spec_base/pending_predecessor pair — is now owned by
        # self._speculation_controller (constructed alongside
        # _speculation_slot in __init__).  See
        # merge_speculation_controller.py's module docstring for the full
        # ownership-transfer lifecycle.  Only exited_for_shutdown remains a
        # loop-local: it governs finally-block sentinel forwarding, which is
        # orthogonal to permit/speculation state.
        #
        # Set True when the loop exits cleanly via a shutdown return from
        # _acquire_next_request().  Used in the finally to decide whether to forward
        # the sentinel to the verifier: on the crash path (exception while _running is
        # True) this is False, so the stray put(None) that would silently kill the
        # surviving verifier is suppressed.
        exited_for_shutdown: bool = False
        # The request this iteration holds at registry MERGING, until it hands
        # it on (task 7494).  Only the merger's own exits end it: after the
        # hand-off the verifier owns the request, and its dispatch-time
        # re-merge can put it back at MERGING while this iteration still
        # awaits, so the registry state alone does not say who holds it.
        merging: MergeRequest | None = None

        try:
            while self._running:
                # Get next request: use pre-fetched (speculative) item if available,
                # otherwise acquire from the lane-priority pick system.
                req = self._speculation_controller.take_prefetched()
                merging = req
                if req is not None:
                    # MQ-invariants eta (task 1992): arm the request-liveness
                    # ledger NOW rather than only at the shared hook below.  A
                    # prefetched item is already out of the lane buffers, and
                    # the coalescing pass immediately below awaits git work, so
                    # without this the item would sit un-armed across that
                    # await.  RequestLedger.on_dequeue is idempotent (it keeps
                    # the earliest dequeued_at), so the shared hook below still
                    # covers both branches and re-arming there is a no-op.
                    self._request_ledger.on_dequeue(req, now=self._clock.now())

                # γ/1719 retroactive coalescing pass — design decisions summary:
                # • DD1: gated on controller.can_coalesce() — no prefetched item
                #   still in hand and no ARMED late-arrival attach
                #   (pending_spec_base whose predecessor is still in flight).
                #   Runs HERE, straight after take_prefetched() rather than
                #   before it as the pre-2026-08-28 gate did.  The move is half
                #   the fix: at the old point `prefetched` (queue non-empty) or
                #   `pending_spec_base` (queue dry) was set on EVERY iteration
                #   that followed a successful merge, because _merger_loop ends
                #   every successful merge with an unconditional look-ahead —
                #   so the pass was unreachable in a healthy pipeline.  Consuming
                #   the look-ahead item first is what opens it; dropping
                #   `spec_base` from the predicate is the other half (see
                #   SpeculationController.can_coalesce).  Whatever `req` is, it
                #   is out of the lane buffers by now, so the candidate scan
                #   cannot absorb the item this iteration is about to merge.
                #   The old gate's stated invariant ("a train is never enqueued
                #   behind an unverified speculative merge commit") is NOT
                #   preserved, by decision: a coalesced train is appended to the
                #   TAIL of the lane buffer, so the speculation state at
                #   formation time says nothing about the state when the train
                #   is eventually dequeued.  That dequeue-time case is the one
                #   that actually matters, and it is enforced where it is
                #   knowable — the GroupMergeRequest branch below parks the
                #   train behind any unadvanced predecessor
                #   (_await_unadvanced_predecessor).
                # • DD2: idempotency via candidate filter (excludes GroupMergeRequests,
                #   done/cancelled futures); no new MergeRequest field required.
                # • DD3: debounce via _last_coalesce_signature prevents re-stacking an
                #   unchanged waiting set on every tick.  NOTE: the signature is set
                #   before the stack attempt, so a transient stack/worktree error
                #   (survivors<2 due to env issue, not a deterministic rebase conflict)
                #   permanently skips the set until the candidate composition changes.
                #   Tracked for δ/ζ follow-up.
                # • DD6 (timing): absorbed members park merge-deferred asynchronously;
                #   _do_train_merge's status pre-check may return TRAIN_INCOMPLETE on a
                #   prematurely-dequeued train — same retryable 'blocked' the β/δ path
                #   uses; full retry is left to δ/ζ.
                # When merge_train_coalesce_enabled=False (default) the call has
                # near-zero overhead: it drains the queue, builds the candidate
                # list, reads the knob, and returns False.
                if self._speculation_controller.can_coalesce():
                    await self._maybe_coalesce_waiting_singles()

                if req is None:
                    req = await self._acquire_next_request()
                    if req is None:
                        exited_for_shutdown = True
                        break  # shutdown return
                    merging = req
                    # ATTACH to the pending base or the offered base, else
                    # FALLBACK to main: see SpeculationController.on_dequeue.
                    attached = self._speculation_controller.on_dequeue(
                        req, live_tip=self._fresh_dequeue_offer(req),
                    )
                    if attached is not None:
                        logger.debug(
                            'Task %s: late arrival attaches to in-flight '
                            'predecessor %s (spec_base=%s)',
                            req.task_id,
                            attached.owner.task_id,
                            attached.sha[:8],
                        )

                # MQ-invariants eta (task 1992): arm the request-liveness ledger
                # for this freshly-dequeued request.  Single hook site — covers
                # BOTH the prefetched-consumption branch (req = prefetched) and
                # the _acquire_next_request() branch above (whose `if req is
                # None` shutdown sentinel already `break`s the loop, so req is
                # guaranteed bound and non-None here).  Idempotent: a request
                # that is somehow already armed (should not happen at a single
                # hook site, but RequestLedger.on_dequeue is idempotent by
                # design) keeps its earliest dequeued_at rather than resetting
                # the age clock.  Observation-only — never resolves/mutates/halts;
                # see merge_request_ledger.py's module docstring.
                #
                # Known narrow blind spot: a speculative look-ahead item
                # harvested by MergeIntake.pop_next_pickable() into the `prefetched` local
                # (below, near the speculation-permit acquire) has already been
                # removed from the lane buffers/`_queue` but is NOT armed until
                # it is consumed as `req` on the NEXT loop iteration — it is
                # invisible to both snapshot() and the liveness ledger while
                # merely sitting in `prefetched`. This is intentionally left
                # uncovered: the window is a single loop iteration, never spans
                # an await, and prefetching only happens when the current `req`
                # is itself already armed and being actively processed — so a
                # hang cannot silently vanish, it will simply attribute to the
                # request that owns the in-flight iteration until `prefetched`
                # is consumed.  Consumption itself is covered: the top of the
                # loop arms a just-taken prefetched item BEFORE the coalescing
                # pass's awaits, so the window never spans those either.
                self._request_ledger.on_dequeue(req, now=self._clock.now())

                # MQ-reliability kappa-b (task 2435): no self._inflight_req
                # assignment needed here (field deleted) — `req` always came
                # from a `MergeIntake.pop_next_pickable()` pop (either just now via
                # `_acquire_next_request()`, or on a prior iteration via the
                # speculative look-ahead), which already transitioned it to
                # MERGING and indexed it in `_live_items`. The registry
                # (self._lifecycle.current(req.request_id) == MERGING) is
                # what the except clauses below and stop()/
                # _resolve_merging_requests now read to find this request.
                # ι=1894: stash main_position for this request so
                # _note_conflict_detected can compute drift later.
                self._note_merge_started(req.request_id)
                # Drop-on-detection: workflow soft-cancelled before worker
                # dequeued.  Skipping merge work avoids the orphan-halt
                # window where no escalation owner is registered.
                if self._request_abandoned(req):
                    self._drop_abandoned(req)
                    merging = None
                    continue
                route = self._docs_route(req)
                if self._event_store is not None:
                    self._event_store.emit(
                        EventType.merge_dequeued,
                        task_id=req.task_id,
                        phase='merge',
                        data={
                            **self._intake.take_pick_record(req.request_id),
                            'branch': req.branch.bare_id,
                            'docs_route': route,
                            **pipeline_depth_field(
                                self.pipeline_depth, request_id=req.request_id,
                            ),
                        },
                    )
                t0 = self._clock.monotonic()
                merge_result_local: MergeResult | None = None
                try:
                    spec = self._speculation_controller.spec_base
                    speculative = spec is not None
                    actual_main = await self._git_ops.get_main_sha()
                    base_for_merge = self._speculation_controller.base_for(actual_main)

                    # ── Train dispatch: GroupMergeRequest bypasses speculative pipeline ──
                    # A train changes main topology atomically; the next item must not be
                    # pre-merged against an unverified train commit, so NO speculative
                    # look-ahead is performed.  _do_train_merge owns its own rebase /
                    # merge / verify / advance / cleanup pipeline; the outcome rides the
                    # verifier queue via immediate_outcome so the standard future-resolution
                    # path handles it.
                    #
                    # Dequeue-time speculation overlap.  A coalesced train is
                    # appended to the TAIL of the lane buffer and dequeued many
                    # iterations later, so no enqueue-time gate can control the
                    # speculation state it is dequeued into — the pre-2026-08-28
                    # coalesce gate tried, and only succeeded in confining trains
                    # to unhealthy pipelines (see
                    # SpeculationController.can_coalesce).  Enforce it HERE, at
                    # the dequeue, where the condition is actually knowable:
                    # park the train until the previous merge commit has been
                    # CAS-advanced, so that main does not move under the train
                    # verify and cost it a re-verify of its rebased tip.  See
                    # _await_unadvanced_predecessor.
                    if isinstance(req, GroupMergeRequest):
                        if await self._await_unadvanced_predecessor(
                            req.train_id, abandoned=req.result,
                        ):
                            # main moved (or the predecessor failed) while we
                            # waited — actual_main above is stale, and it feeds
                            # the train's DecidedItem base_sha and the
                            # _redrive_coalesce_members is-ancestor checks.
                            actual_main = await self._git_ops.get_main_sha()
                        if await self._hold_back_unstarted_train(req, actual_main):
                            # Stopping leaves the train MERGING in `merging`,
                            # for the outer finally to end.  A stand-down has
                            # requeued or retired it, and it never reached the
                            # verifier, so the finally's MERGING gate passes
                            # over it.
                            continue
                        try:
                            await self._merge_and_hand_on_train(req, actual_main, t0)
                        finally:
                            # The train is out of MERGING, or dropped: its
                            # outcome is decided (task 7309).
                            self._train_landing.leave(req.request_id)
                        merging = None
                        continue

                    # ── Docs lane, idle: lands alone on the main tip (task 10996),
                    # so no look-ahead ever stacks on its merge commit.  Only when
                    # the lane is idle (docs_route); a docs-lane request picked
                    # while the pipeline is busy falls through to the ordinary
                    # speculative path below (task 14035).
                    if route is DocsRoute.INLINE:
                        await self._land_docs_lane_request(req, actual_main, t0)
                        # Returned: handed to the verifier, requeued or retired.
                        merging = None
                        continue

                    # ── Step 0: loop-breaker short-circuit ────────────────────
                    # If this task has already timed out in post-merge verify
                    # MAX_POST_MERGE_VERIFY_TIMEOUTS times in a row, abandon
                    # without doing any git work.  The outcome rides through
                    # the verifier queue as an ``immediate_outcome`` so the
                    # usual resolution path (including speculation bookkeeping
                    # via ``n_failed``) stays consistent.
                    prior_timeouts = self._post_merge_verify_timeouts.get(req.task_id, 0)
                    if prior_timeouts >= self.MAX_POST_MERGE_VERIFY_TIMEOUTS:
                        logger.warning(
                            'Task %s: abandoning merge — %d consecutive '
                            'post-merge verify timeouts (threshold=%d)',
                            req.task_id, prior_timeouts,
                            self.MAX_POST_MERGE_VERIFY_TIMEOUTS,
                        )
                        _emit_merge_attempt(
                            self._event_store, req.task_id,
                            OutcomeKind.abandoned_verify_timeouts,
                            attempt=prior_timeouts, duration_ms=_elapsed_ms(t0),
                        )
                        _abandon = self._abandon_outcome(req.task_id, prior_timeouts)
                        _already = self._oob_deliver(req, _abandon, speculative=speculative)
                        _decided_item = DecidedItem(
                            request=req,
                            base_sha=actual_main, speculative=speculative,
                            immediate_outcome=_abandon,
                            already_delivered=_already,
                            started_monotonic=t0,
                        )
                        await self._verifier_queue.put(_decided_item)
                        # η: stamp the detached token onto the enqueued item so
                        # the verifier can release this SAME token on drain.
                        # INVARIANT — no `await` between put() and this line:
                        # unbounded asyncio.Queue.put() never suspends, so the
                        # verifier cannot drain _decided_item while .permit is
                        # still None. An intervening await (or a future
                        # bounded queue that can suspend here) would let the
                        # verifier see permit=None and silently skip the
                        # release, leaking the token in ledger.live forever.
                        _decided_item.permit = self._speculation_controller.on_transfer_terminal()
                        self._note_transition(
                            req.request_id, ItemLifecycleState.MERGING,
                            ItemLifecycleState.AWAITING_VERIFY, live_obj=_decided_item,
                        )
                        merging = None
                        continue

                    # ── Guard + merge + drop-guard pipeline (MQ-refactor kappa) ──
                    # classify_and_merge (module-level) covers branch-presence →
                    # already-merged → merge → conflict / non-conflict-failure →
                    # drop-guard.  It emits all merge_attempt/speculative_merge
                    # events internally, so the event stream is identical to the
                    # pre-extraction inline copy.  See its docstring for the full
                    # equivalence-matrix contract shared with _do_merge/_remerge.
                    result = await _screen_merged_item(self, req, await classify_and_merge(
                        self, req, base_for_merge, speculative=speculative,
                        started_monotonic=t0,
                    ), started_monotonic=t0)
                    if isinstance(result, Decided):
                        # Uniform _oob_deliver call: its own predicate already
                        # excludes status in {'done','already_merged'}, so this
                        # is a no-op for the already-merged arm — identical to
                        # the old bare-put that skipped the call entirely.
                        _already = self._oob_deliver(req, result.outcome, speculative=speculative)
                        # base_sha=base_for_merge is used uniformly for EVERY
                        # Decided arm here (branch-presence / rev-parse-failure
                        # / already-merged included) — pre-kappa, those three
                        # arms used actual_main while only conflict/failure/drop
                        # used base_for_merge.  Confirmed inert for this
                        # immediate_outcome (terminal) item: _finalize_inflight's
                        # PASSTHROUGH branch resolves purely from
                        # entry.passthrough_outcome and never reads
                        # item.base_sha (:8381), VerifyDispatcher.dispatch's Mechanism-2
                        # staleness check explicitly excludes
                        # item.immediate_outcome is not None (:8901), and
                        # detect_verify_base_divergence returns None for
                        # any DecidedItem.
                        # So this divergence has no observable effect.
                        _decided_item = DecidedItem(
                            request=req,
                            base_sha=base_for_merge, speculative=speculative,
                            immediate_outcome=result.outcome,
                            already_delivered=_already,
                            failure_diagnostic=result.outcome.failure_diagnostic,
                            started_monotonic=t0,
                        )
                        await self._verifier_queue.put(_decided_item)
                        # η: stamp the detached token onto the enqueued item so
                        # the verifier can release this SAME token on drain.
                        # INVARIANT — no `await` between put() and this line:
                        # unbounded asyncio.Queue.put() never suspends, so the
                        # verifier cannot drain _decided_item while .permit is
                        # still None. An intervening await (or a future
                        # bounded queue that can suspend here) would let the
                        # verifier see permit=None and silently skip the
                        # release, leaking the token in ledger.live forever.
                        _decided_item.permit = self._speculation_controller.on_transfer_terminal()
                        self._note_transition(
                            req.request_id, ItemLifecycleState.MERGING,
                            ItemLifecycleState.AWAITING_VERIFY, live_obj=_decided_item,
                        )
                        merging = None
                        continue

                    # ── Merge succeeded ────────────────────────────────────────
                    merge_result = result.merge_result
                    merge_result_local = merge_result  # track for cleanup on post-merge exception
                    branch_head = result.branch_tip
                    assert merge_result.merge_commit is not None
                    merge_commit = merge_result.merge_commit.strip()
                    # A successful merge always has a worktree; RealMergeItem.merge_wt
                    # is required non-None (task ο), so narrow explicitly.
                    assert merge_result.merge_worktree is not None

                    # Mechanism 1: cap non-speculative build-ahead.
                    # Trains (continue before this) and immediate-outcome guards
                    # (all return above) never reach this site, so `not speculative`
                    # is the exact predicate for blocking-path items.
                    counts_against_cap = not speculative
                    cap_permit: CapPermit | None = None
                    if counts_against_cap:
                        cap_permit = await self._merge_ahead_ledger.acquire()
                    _real_item: RealMergeItem | None = None
                    try:
                        self._register_owned_merge_worktree(merge_result.merge_worktree)
                        _real_item = RealMergeItem(
                            request=req, merge_result=merge_result,
                            merge_wt=merge_result.merge_worktree,
                            base_sha=base_for_merge, speculative=speculative,
                            started_monotonic=t0,
                            merged_branch_tip=branch_head,  # γ2: branch tip at merge time
                            cap_permit=cap_permit,
                        )
                        await self._verifier_queue.put(_real_item)
                    except BaseException:
                        # put() failed — the verifier will never drain this item
                        # and release the cap permit.  Release it here to prevent
                        # the merger from deadlocking at the next acquire.
                        #
                        # Double-release edge case: if CancelledError is raised
                        # at the `await` boundary AFTER put() already enqueued
                        # the item (a narrow asyncio race), this release fires
                        # AND the verifier releases again on drain — two release
                        # calls for the SAME token.  Unlike the speculation-slot
                        # permit (stamped onto the item AFTER put() succeeds —
                        # see below), cap_permit is necessarily stamped into the
                        # RealMergeItem constructor above, BEFORE put(); there is
                        # no deferred-stamping trick available here, so this
                        # genuinely is a double-release ATTEMPT on the same
                        # CapPermit token.  It is safe because
                        # PermitLedger.release() is idempotent (checks
                        # `.released` FIRST): the second call is a silent no-op,
                        # never an over-release or an assertion failure.
                        #
                        # The _speculation_slot / permit picture avoids the
                        # double-release attempt altogether via a DIFFERENT
                        # mechanism: execution never reaches the on_transfer()
                        # stamp below (it lives after this except block, past
                        # the `raise`), so `_real_item.permit` stays None.  The
                        # verifier later drains this item and, per its `if
                        # entry.permit is not None` release guard, skips
                        # releasing the ledger for it.  Meanwhile on_transfer()
                        # was never called, so the controller's held_by_merger
                        # stays True and the outer finally's on_shutdown() (or
                        # an enclosing except's on_abort()) performs the single
                        # authoritative ledger release of the still-held merger
                        # permit.  Net: released exactly once — via deferred
                        # stamping rather than the cap permit's idempotent
                        # double-release tolerance above.
                        if cap_permit is not None:
                            self._merge_ahead_ledger.release(cap_permit)
                            # Same race, a second symptom: if put() already
                            # enqueued _real_item onto _verifier_queue before
                            # the CancelledError propagated (the race above),
                            # that item is still sitting in the queue holding
                            # this now-released token —
                            # speculation_accounting_violations' identity (c)
                            # cross-checks every _verifier_queue item's
                            # cap_permit against merge_ahead_ledger.live and
                            # would report a transient false-positive "stale
                            # or prematurely-released token" violation until
                            # the verifier drains it. Clear it here so the
                            # item's visible state matches "no live token",
                            # exactly as an ordinary on-drain release is
                            # immediately followed by
                            # dataclasses.replace(item, cap_permit=None).
                            # Harmless when _real_item was never enqueued (or
                            # never constructed — the None-guard covers a
                            # failure before its assignment above): it is
                            # about to be discarded by the `raise` below.
                            if _real_item is not None:
                                _real_item.cap_permit = None
                        raise
                    # The put succeeded — verifier now owns the speculation
                    # permit for this item (released on drain if speculative).
                    # Plain on_transfer() (not on_transfer_terminal()): unlike
                    # the seven early-continue sites above, this is NOT a
                    # `continue` — the look-ahead immediately below re-derives
                    # spec_base for the NEXT request (on_lookahead_found) or
                    # clears all state (on_shutdown); the retain branch
                    # (on_lookahead_pending) leaves spec_base as-is (a
                    # pre-existing, harmless staleness window — never read
                    # again before the next on_dequeue overwrites it).
                    # η: stamp the detached token onto the enqueued item so
                    # the verifier can release this SAME token on drain.
                    # INVARIANT — no `await` between put() (above, in the
                    # try block) and this line: everything in between is
                    # synchronous comments plus an `except BaseException`
                    # handler that always re-raises before reaching here, so
                    # this line only runs when put() returned without
                    # suspending.  An intervening await would let the
                    # verifier drain _real_item while .permit is still None,
                    # silently skipping the release and leaking the token in
                    # ledger.live forever — same hazard as the
                    # on_transfer_terminal() sites above.
                    _real_item.permit = self._speculation_controller.on_transfer()
                    # The look-ahead hold is registered in this same no-await
                    # window, so it exists before the verifier can dispatch
                    # _real_item (task 7720).
                    held = self._holds_lookahead(_real_item)
                    if held:
                        self._lookahead_hold.hold(req.request_id)
                    # This request's merge commit is now on the verifier queue
                    # and main has NOT advanced to it yet.  A train dequeued
                    # before this Future resolves would CAS against a main that
                    # is about to move — record it so the train can park behind
                    # it (_await_unadvanced_predecessor).
                    self._last_merged_request = req
                    self._note_transition(
                        req.request_id, ItemLifecycleState.MERGING,
                        ItemLifecycleState.AWAITING_VERIFY, live_obj=_real_item,
                    )
                    # Item is now owned by the verifier: the except clauses
                    # below and the outer finally must leave it alone, even if
                    # a dispatch-time re-merge puts it back at MERGING while
                    # this iteration awaits (task 7494).  Every hand-off above
                    # clears `merging` the same way, since a `continue` once
                    # `_running` is False leaves the loop without passing its
                    # top; only a train held back for stopping keeps it, still
                    # MERGING, for the outer finally to end.
                    merging = None

                    decided_base = await self._await_dispatch_decision(req) if held else None
                    look_ahead = await self._look_ahead(req, decided_base or merge_commit)
                    if look_ahead is _LookAhead.SHUTDOWN:
                        break
                except WorktreeMissing as exc:
                    # The task worktree was removed out-of-band (typical
                    # cause: a human marked the task done and cleaned up
                    # while we were processing it).  Surface as ``blocked``
                    # with a recognisable reason; ``TaskWorkflow`` re-checks
                    # task status and short-circuits to DONE if terminal.
                    logger.info(
                        f'Task {req.task_id}: merger detected missing '
                        f'worktree {exc.path} — surfacing as blocked'
                    )
                    if (
                        merge_result_local is not None
                        and merge_result_local.merge_worktree
                    ):
                        with contextlib.suppress(Exception):
                            await self._git_ops.cleanup_merge_worktree(
                                merge_result_local.merge_worktree
                            )
                    merge_result_local = None
                    # End the request this iteration still holds, if any: the
                    # post-handoff look-ahead shares this try, and once handed
                    # off the request is the verifier's (`merging` is None).
                    # Left registered, it would be listed 'merging' for the
                    # life of the process (task 7494; specimen mr-58422f18).
                    self._end_merging_requests(MergeOutcome(
                        'blocked', reason=f'{WORKTREE_MISSING_REASON_PREFIX}: {exc.path}',
                    ), (merging,))
                    # Release any speculation permit held for a prefetched item
                    # that failed before being put on the verifier queue.
                    self._speculation_controller.on_abort()
                except Exception as exc:
                    logger.exception(
                        f'Task {req.task_id}: unexpected merger error: {exc}'
                    )
                    # Clean up any merge worktree created by merge_to_main
                    # before the exception was raised (e.g. AssertionError on
                    # merge_commit or queue.put failure).  Use suppress so a
                    # cleanup failure never masks the original exception or
                    # prevents Future resolution.
                    if (
                        merge_result_local is not None
                        and merge_result_local.merge_worktree
                    ):
                        logger.debug(
                            f'Task {req.task_id}: cleaning up merge worktree after post-merge error'
                        )
                        with contextlib.suppress(Exception):
                            await self._git_ops.cleanup_merge_worktree(
                                merge_result_local.merge_worktree
                            )
                    merge_result_local = None
                    # Same exit as the WorktreeMissing clause above.
                    self._end_merging_requests(
                        MergeOutcome('blocked', reason=f'Merger error: {exc}'), (merging,),
                    )
                    # Release any speculation permit held for a prefetched item
                    # that failed before being put on the verifier queue.
                    self._speculation_controller.on_abort()
        finally:
            # What this loop holds at MERGING: its iteration's request before
            # the hand-off, and a look-ahead it popped but has not consumed.
            # Read before on_shutdown() clears the prefetched slot.
            held = (merging, self._speculation_controller.prefetched)
            # Release any speculation permit still held (and clear all
            # speculation state) — covers BaseException paths (e.g.
            # CancelledError) that bypass the inner except clauses, as well
            # as the ordinary shutdown-sentinel break above (task 1993).
            self._speculation_controller.on_shutdown()
            # End every request this loop still holds mid-processing, on the
            # crash and cancel paths and on a clean exit alike: the loop that
            # owns them has exited, so nothing will move them again (task
            # 7494).  A restarted merger never sees them.
            self._end_merging_requests(_shutdown_outcome(), held)
            # Send shutdown sentinel ONLY when the merger is genuinely shutting down:
            # either (a) stop() set _running=False, or (b) the loop broke cleanly via
            # a shutdown return from _acquire_next_request (exited_for_shutdown).
            #
            # On the crash path (unhandled exception with _running still True and
            # exited_for_shutdown still False) the merger must NOT push a sentinel.  If
            # it did, the still-healthy verifier would consume it, drain _inflight, and
            # return cleanly — _on_loop_task_done would retire the verifier without
            # restarting it, silently killing the verifier on exactly the crash scenario
            # the supervisor exists to prevent: a restarted merger + a permanently-dead
            # verifier, with all newly merged items piling on _verifier_queue and result
            # Futures hanging forever.
            #
            # Guard semantics:
            #   • `not self._running` — covers the "stop() was called" case; stop() sets
            #     _running=False BEFORE draining and itself pushes the verifier
            #     sentinel (see `stop()`), so the re-drain loop there catches any late items.
            #   • `exited_for_shutdown` — covers a shutdown return from _acquire_next_request,
            #     which includes direct _merger_loop() test calls that put a None
            #     in the queue without going through stop().  In the real lifecycle both
            #     are True simultaneously (stop() sets _running=False first, THEN puts
            #     the None); here only one may be True, but either is sufficient.
            if not self._running or exited_for_shutdown:
                await self._verifier_queue.put(None)

    def _holds_lookahead(self, item: RealMergeItem) -> bool:
        """Whether the merger waits for *item*'s dispatch before its look-ahead
        pop (task 7720): any item may chain at its own dispatch (a
        non-speculative one when it is then alone in the verify frontier,
        which the merger cannot know yet; PRD D5), so the look-ahead waits for
        every dispatch's decision while ``merge_deep.chain_cap`` (read live)
        is on and a live verifier loop can decide. A dispatch that reserved a
        chain decides only once its verify task has built it (task 7824; see
        :meth:`_dispatch_deciding`)."""
        verifier = self._verifier_task
        return (
            item.request.config.merge_deep.chain_cap > 0
            and verifier is not None
            and not verifier.done()
        )

    async def _await_dispatch_decision(self, req: MergeRequest) -> str | None:
        """What *req*'s successors stack on, as its dispatch (or, for a
        dispatch that reserved a chain, its build) left it, or None when no
        dispatch decided (see :meth:`_dispatch_deciding`).

        Races the verifier loop, so a verifier that dies undecided can never
        wedge the merger; ``stop()`` releases every hold.  Requests arriving
        meanwhile go into the lane buffers, where *req*'s dispatch can chain
        them: *req* may wait hours for a host.
        """
        verifier = self._verifier_task
        assert verifier is not None, 'a look-ahead hold needs a live verifier loop'
        ended = None
        while ended is None:
            self._harvest_pending_get()
            self._drain_queue_into_lanes()
            arrival = (
                None if self._shutdown_signaled or self._stop_requested.is_set()
                else self._live_pending_get()
            )
            ended = await self._lookahead_hold.wait(
                req.request_id, alive=verifier, wake=arrival,
            )
        return ended.successor_base

    async def _look_ahead(self, req: MergeRequest, base: str) -> _LookAhead:
        """Pre-pick the request to merge after *req*, onto *base*.

        *base* is what *req*'s successors stack on: its chain tip when its
        dispatch built a chain, else its own merge commit, re-merged when its
        dispatch re-merged it
        (:func:`~orchestrator.merge_lane.remerge_base.entry_successor_base`).
        """
        # ── Speculative look-ahead (depth-K cap) ──────────────────
        # Acquire one speculation permit before the look-ahead peek.
        # If an item is found and prefetched, the permit stays held;
        # the Verifier releases it when draining this speculative item.
        # If nothing is pickable (or shutdown), the permit is released
        # immediately — symmetric accounting keeps in-flight speculations
        # bounded at self._speculation_depth (K).
        await self._speculation_controller.acquire_for_lookahead()  # depth-K cap
        # Harvest any item already delivered to the persistent
        # getter so the look-ahead can see it via MergeIntake.pop_next_pickable.
        self._harvest_pending_get()
        self._drain_queue_into_lanes()
        await apply_pending_convictions(self._conviction_lane())
        next_req = self._intake.pop_next_pickable()
        if next_req is not None:
            # Permit stays held — verifier will release on drain.
            self._speculation_controller.on_lookahead_found(next_req, base)
            logger.debug(
                f'Task {req.task_id}: speculative look-ahead for '
                f'{next_req.task_id} (base={base[:8]})'
            )
            return _LookAhead.PICKED
        if self._shutdown_signaled:
            self._speculation_controller.on_shutdown()  # return unused permit
            return _LookAhead.SHUTDOWN
        # Nothing pickable right now AND predecessor is in-flight.
        # RETAIN the held speculation permit so a late-arriving
        # successor can attach to *base* (task 1862: close the
        # disjoint-skip semantic-conflict hole).
        #
        # • DON'T release: the permit transfers to the late arrival
        #   on ATTACH (or is released on FALLBACK at next dequeue).
        # • DON'T set spec_base: the late arrival hasn't been dequeued
        #   yet; spec_base is set at the ATTACH/FALLBACK decision.
        # • Record predecessor's commit so the next dequeue can attach.
        self._speculation_controller.on_lookahead_pending(base, req)
        # held_by_merger stays 1 — permit retained for late arrival
        return _LookAhead.PENDING

    # ------------------------------------------------------------------
    # Verifier coroutine
    # ------------------------------------------------------------------

    def _inflight_append(self, entry: InflightEntry) -> None:
        """Append *entry* to ``self._inflight`` (verifier-owned single-writer choke point).

        Thin wrapper (task 1999 / MQ-invariants ξ, I7) asserting ownership
        via ``self._verifier_task`` before mutating — the single choke point
        every ``_verifier_loop`` append site routes through, mirroring
        ``MergeIntake.buffer_owned_request`` on the merger side.

        MQ-reliability kappa (task 2169): its one caller,
        :meth:`_admit_to_inflight`, serves both the DISPATCH-FILL and
        blocking-get sites and only reaches here for a REAL dispatch
        (``entry.verify_task`` is not None — passthrough entries finalize
        inline instead, never appending). Both sites already transitioned the
        item to DISPATCHING right before calling ``VerifyDispatcher.dispatch``,
        so this is always a DISPATCHING -> VERIFYING move, mirroring
        ``MergeIntake.buffer_owned_request``'s single-chokepoint precedent.
        """
        self._assert_single_writer(self._verifier_task, '_inflight')
        self._note_transition(
            entry.item.request.request_id, ItemLifecycleState.DISPATCHING,
            ItemLifecycleState.VERIFYING, live_obj=entry,
        )
        self._inflight.append(entry)
        self._lineage_shadow.watch_decisions(entry)

        # ── PRD C4 / task 2930 η: serial-lane tripwire (DETECTION ONLY) ──
        # Runs AFTER the append (never before) so no existing transition or
        # append semantics shift and the just-appended entry IS counted.
        #
        # `_frozen_inflight_entries()`, not a raw `self._inflight` scan:
        # `_finalize_inflight` pops the head via `_inflight_popleft` BEFORE
        # awaiting the long verify, so an entry can still be verifying while
        # absent from `_inflight`.  Counting `_inflight` alone would MISS
        # exactly the overlap C4 exists to catch.  Reusing the helper also
        # avoids restating the frozen-window definition (INV-5).
        #
        # `self._host_allocator.host_names` is a PROPERTY ACCESS, NOT A CALL.
        # `HostAllocator.host_names` is decorated `@property`; writing
        # `host_names()` raises `TypeError: 'list' object is not callable`,
        # which the fail-open arm below would SWALLOW SILENTLY — the tripwire
        # would be permanently dead in production while unit tests that leave
        # `_host_allocator = None` still passed.  This expression is lifted
        # VERBATIM from this file's own `snapshot()` occupancy block, `is not
        # None` guard included.  test_merge_serial_lane_tripwire.py's
        # `test_real_host_allocator_does_not_break_the_hook` is the regression
        # guard that keeps it honest.
        #
        # `except Exception` fail-open: merge_queue.py is the #1-reliability
        # file and a tripwire bug must never wedge dispatch.  Two corollaries
        # worth stating out loud: (i) enforcement can NEVER be added here by
        # making the alarm raise — this arm would swallow it silently; and
        # (ii) any future edit inside the `try` must be covered by a test that
        # exercises it with a real allocator, or it can rot invisibly.
        #
        # No hard block: the append already happened above; this block has no
        # `return`, no `raise`, and no veto.
        #
        # The bound is the host count, not speculation depth: leased verifies
        # are bounded by one allocator slot per host, while K = hosts + 1.
        try:
            _local = sum(
                1 for _e in self._frozen_inflight_entries()
                if getattr(_e.lease, 'is_local', False)
            )
            _hosts = (
                len(self._host_allocator.host_names)
                if self._host_allocator is not None else 1
            )
            alarm_serial_lane_breach(
                check_serial_lane_tripwire(
                    _local,
                    merge_ahead_bound=_hosts,
                    num_hosts=_hosts,
                ),
                event_store=self._event_store,
                task_id=entry.item.request.task_id,
                branch=entry.item.request.branch.bare_id,
                request_id=entry.item.request.request_id,
                host=getattr(entry.lease, 'name', None),
            )
        except Exception:
            logger.warning('serial-lane tripwire check failed', exc_info=True)

    def _inflight_popleft(self) -> InflightEntry:
        """Pop and return the head of ``self._inflight`` (verifier-owned single-writer choke point).

        See :meth:`_inflight_append`.
        """
        self._assert_single_writer(self._verifier_task, '_inflight')
        return self._inflight.popleft()

    def _inflight_appendleft(self, entry: InflightEntry) -> None:
        """Put a popped head parked on its gate back at the front of ``self._inflight``
        (verifier-owned single-writer choke point, task 6155).

        See :meth:`_inflight_append`.  No lifecycle transition: the entry stays
        at GATE_REVERIFY.
        """
        self._assert_single_writer(self._verifier_task, '_inflight')
        self._inflight.appendleft(entry)

    def _inflight_clear(self) -> None:
        """Clear ``self._inflight`` (verifier-owned single-writer choke point).

        See :meth:`_inflight_append`.  NOT used by :meth:`stop`'s shutdown
        drain, which intentionally mutates ``self._inflight`` directly from
        the stop coroutine (a non-owner task) — see the comment at that call
        site.
        """
        self._assert_single_writer(self._verifier_task, '_inflight')
        self._inflight.clear()

    async def _run_verifier_loop(self) -> None:
        """The verifier loop task: run :meth:`_verifier_loop`, and on any
        exception exit (CancelledError included) cancel and reap a
        still-PENDING persistent getter so it cannot outlive the loop and
        harvest a queue item nobody resolves.  Cancelling it loses nothing:
        ``asyncio.Queue.get()`` takes its item only after its await returns.
        A DONE getter is left in place for stop() to harvest -- it holds an
        item whose merge() Future stop() must resolve.

        A cancelled loop also pre-empts a head parked on its gate re-verify
        (task 6155), as stop() does, since no loop is left to resume it.  Any
        other exit leaves the gate running on the deque, for a restarted loop
        to resume.

        A loop that ends after stop() was requested resolves whatever it left
        in the redispatch park, which stop()'s own drains may already have
        passed.
        """
        try:
            await self._verifier_loop()
        except BaseException as exc:
            self._pending_verifier_get, stale = self._detach_pending_getter(
                self._pending_verifier_get,
            )
            await self._cancel_and_reap(stale)
            if isinstance(exc, asyncio.CancelledError):
                await self._preempt_parked_gate_head()
            raise
        if self._stop_requested.is_set():
            await self._drain_redispatch_park_for_shutdown(_shutdown_outcome())

    async def _run_merger_loop(self) -> None:
        """The merger loop task: run :meth:`_merger_loop`, and on any exception
        exit (CancelledError included) cancel and reap a still-PENDING
        persistent getter on the request queue, as :meth:`_run_verifier_loop`
        does for its own, so it cannot outlive the loop (task 12348)."""
        try:
            await self._merger_loop()
        except BaseException:
            self._pending_get, stale = self._detach_pending_getter(self._pending_get)
            await self._cancel_and_reap(stale)
            raise

    @staticmethod
    def _detach_pending_getter(
        getter: asyncio.Task[Any] | None,
    ) -> tuple[asyncio.Task[Any] | None, asyncio.Task[Any] | None]:
        """Split an exiting loop's persistent getter into the one the worker
        keeps and the one to reap.

        A still-PENDING getter has taken no item, so cancelling it loses
        nothing: it is handed back for reaping and the worker keeps None.  The
        caller stores that None before it awaits the reap, so no other
        coroutine meets a getter that is being cancelled.  A DONE getter
        holds an item, so the worker keeps it for a restarted loop to harvest;
        stop() resolves the item either one holds.
        """
        if getter is None or getter.done():
            return getter, None
        return None, getter

    @staticmethod
    async def _cancel_and_reap(task: asyncio.Task[Any] | None) -> None:
        """Cancel *task* and wait for it to end, consuming its outcome; a
        no-op for None."""
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _preempt_parked_gate_head(self) -> None:
        """End a head parked on its gate re-verify with the shutdown outcome
        (task 6155): :meth:`_detach_parked_gate_head`, then
        :meth:`_release_parked_gate_head`."""
        head = self._detach_parked_gate_head()
        if head is not None:
            await self._release_parked_gate_head(head)

    def _detach_parked_gate_head(self) -> InflightEntry | None:
        """Pop the head parked on its gate re-verify and resolve it with the
        shutdown outcome, without awaiting (task 6155).

        Resolved before any await, the merge can no longer land: the journal
        keeps the record and the merge is re-enqueued on the next boot.  Popped,
        nothing else meets the head again to release its warm lane or lease
        twice.  None when the head is not parked on a gate.
        """
        if not self._inflight or self._inflight[0].gate is None:
            return None
        head = self._inflight_popleft()
        req = head.item.request
        if not req.result.done():
            req.result.set_result(_shutdown_outcome())
        self._retire_item(req.request_id)
        return head

    async def _drain_redispatch_park_for_shutdown(self, shutdown: MergeOutcome) -> None:
        """Resolve every item parked for re-dispatch with *shutdown* and retire it.

        stop() owns the park once requested, so no dispatch takes from it
        concurrently; each item's owned merge worktree is cleaned.
        """
        while self._intake.has_pending_redispatch:
            parked = self._intake.next_redispatch()
            if not parked.request.result.done():
                parked.request.result.set_result(shutdown)
            # MQ-reliability kappa (task 2169): retire — parked awaiting
            # re-dispatch, never reaches DISPATCHING again once dropped here.
            self._retire_item(parked.request.request_id)
            parked_wt = item_merge_wt(parked)
            if parked_wt is not None:
                with contextlib.suppress(BaseException):
                    await self._cleanup_owned_merge_worktree(parked_wt)

    async def _release_parked_gate_head(self, head: InflightEntry) -> None:
        """Tear down a detached head's gate, then release its lease, speculation
        permit and drift base."""
        await self._teardown_parked_gate(head, VerifyCancelCause.SHUTDOWN)
        with contextlib.suppress(BaseException):
            await self._cancel_and_release_tracked(head.lease)
        head.lease = None
        if head.permit is not None:
            self._speculation_ledger.release(head.permit)
        self._drift_base.pop(head.item.request.request_id, None)

    async def _teardown_parked_gate(
        self, entry: InflightEntry, cause: VerifyCancelCause,
    ) -> Path | None:
        """Cancel and reap *entry*'s parked gate re-verify and return its worktree.

        Returns that worktree, already released (warm or cold, as the
        candidate says), so no caller disposes of it a second time; None when
        *entry* has no parked gate.

        No lease is passed to the teardown: a remote gate is aborted on its
        host by its own reap in :func:`_run_verify_reaped` while it is live.
        ``entry.gate`` stays set, so a later finalize of the entry re-raises
        the cancellation rather than taking a fresh CAS during shutdown.
        """
        gate = entry.gate
        if gate is None:
            return None
        await self._teardown_verify_task(
            None, gate.task, entry.item.request.task_id,
            cancel=VerifyCancel(
                cause, gate.started_at, entry.lease.name if entry.lease else None,
            ),
            shutdown_defensive=True,
        )
        with contextlib.suppress(BaseException):
            await self._release_or_cleanup(
                gate.candidate.merge_wt, spec_warm=gate.candidate.spec_warm,
            )
        return gate.candidate.merge_wt

    async def _release_drained_worktrees(self, entry: InflightEntry) -> None:
        """Return the worktrees of an entry ended for shutdown.

        The entry is one stop() drains from ``_inflight``, where a head the loop
        finalized during stop()'s awaits can be parked on its own gate re-verify
        (task 6155), or a dispatch ended after stop() is requested (task 7664).
        A parked gate's worktree goes first.  Then the worktree the entry's verify still holds, as every
        teardown gives it back (task 11485): a gated head's handle names its
        gate's worktree, which is taken but not released twice.  The entry's
        own merge worktree is cold-removed last, only when it is neither path,
        so a warm lane is never released and then removed.
        """
        disposed = {await self._teardown_parked_gate(entry, VerifyCancelCause.SHUTDOWN)}
        held = entry.verify_wt.take() if entry.verify_wt is not None else None
        if held is not None and held.merge_wt not in disposed:
            disposed.add(held.merge_wt)
            with contextlib.suppress(BaseException):
                await self._release_or_cleanup(held.merge_wt, spec_warm=held.spec_warm)
        if entry.merge_wt is not None and entry.merge_wt not in disposed:
            with contextlib.suppress(BaseException):
                await self._cleanup_owned_merge_worktree(entry.merge_wt)

    async def _finalize_passthrough(self, entry: InflightEntry) -> None:
        """``_finalize_inflight`` an entry with no verify to wait on, off the
        head of line.

        Such an entry returns before the CAS, so it never parks on a gate
        re-verify (task 6155).  Nothing here would resume one that did, so the
        gate is torn down and the park raised as a finalize error, for the
        caller's handler to resolve and release the entry.
        """
        await self._finalize_inflight(entry)
        if entry.gate is not None:
            await self._teardown_parked_gate(entry, VerifyCancelCause.FINALIZE_ERROR)
            raise RuntimeError(
                f'task {entry.item.request.task_id}: a passthrough finalize '
                'parked on a gate re-verify',
            )

    async def _verifier_loop(self) -> None:
        """Verify and CAS-advance for each SpeculativeItem from the Merger.

        γ restructuring: dispatch-fill + finalize-head, backed by self._inflight.

        Each outer iteration:
          (a) DISPATCH-FILL: drain the redispatch park then _verifier_queue.get_nowait()
              while a host slot is free (or item is a passthrough).  Each item is
              dispatched via VerifyDispatcher.dispatch; _admit_to_inflight appends its
              InflightEntry to self._inflight, or ends it once stop() is requested.
          (b) FINALIZE-HEAD: wait on the head's verify in VERIFY_ABANDON_POLL_SECS
              slices with the head still on the deque, going back to (a) whenever
              a host is free for ready work; once the verify is done, popleft()
              and _finalize_inflight, advancing main in submission order.  A head
              whose CAS rebased comes back with its gate parked on it: it goes
              back on the front of the deque and is waited on the same way, then
              finalized again to resume its CAS (task 6155), or to dispatch its
              rebased commit when the gate decided a full re-verify (task 8525).  If
              _inflight is empty, poll for a host while the redispatch park holds a
              parked item and the queue is empty, else return once stop() is
              requested, else block on _verifier_queue.get().

        NONE SENTINEL: when the queue yields None, drain the remaining _inflight
        entries (all background verify tasks complete) and return.

        SINGLE-HOST degeneracy: with one slot, dispatch acquires the local slot →
        free_host_count() drops to 0 → the fill loop stops after one entry →
        finalize(head) releases the slot → next iteration dispatches the next item.
        This is byte-identical to the old serial loop.

        Exception handling: unexpected exceptions from VerifyDispatcher.dispatch (e.g. a
        _remerge failure) are caught, logged, the request resolved with 'blocked',
        and the loop continues so a single bad item does not crash the queue.

        A cancel aimed at this loop is absorbed only by the post-stop shutdown end
        of a dispatched entry (_admit_to_inflight -> _end_entry_for_shutdown), and
        the loop then returns at its stop check; otherwise it always terminates
        when its own task is cancelled.  The loop's sole `except asyncio.CancelledError`
        — the FINALIZE-HEAD getter-reuse recovery clause, which re-fetches via a
        fresh get() so no queue item is lost when only `_pending_verifier_get`
        was cancelled — re-raises when `asyncio.current_task().cancelling() > 0`,
        i.e. whenever the cancellation is aimed at THIS task rather than at the
        getter alone (task 4306).  So both stop()'s protocol (cancel the getter,
        then push a None sentinel) AND a bare `task.cancel()` from any other
        caller — run()'s shutdown arms, a TaskGroup teardown, an enclosing
        wait_for timeout — terminate the loop.  Fenced by
        orchestrator/tests/test_merge_queue_verifier_raw_cancel.py.
        """
        while True:
            # ── (a) DISPATCH-FILL ──────────────────────────────────────────────
            # Fill self._inflight as long as host slots are available.  Once
            # stop() is requested it owns the redispatch park, the verifier queue and
            # _inflight, so no new dispatch starts.
            fill_done = False
            while not fill_done and not self._stop_requested.is_set():
                # Get next item: the front-priority redispatch park first, then queue nowait
                item: SpeculativeItem | None = None
                if self._intake.has_pending_redispatch:
                    item = self._intake.next_redispatch()
                    is_from_verifier_queue = False
                elif (
                    self._pending_verifier_get is not None
                    and self._pending_verifier_get.done()
                ):
                    # A persistent getter launched by a prior race already harvested
                    # the next queue item — consume it before anything else so it is
                    # not lost (None is handled by the shutdown check below).
                    item = self._pending_verifier_get.result()
                    self._pending_verifier_get = None
                    is_from_verifier_queue = True
                else:
                    try:
                        if self._pending_verifier_get is not None:
                            # A getter is still pending → the queue is empty from our
                            # view (a pending getter consumes arrivals before
                            # get_nowait would see them).
                            raise asyncio.QueueEmpty
                        item = self._verifier_queue.get_nowait()
                        is_from_verifier_queue = True
                    except asyncio.QueueEmpty:
                        # Multi-host fill-ahead: when real verify tasks are
                        # STILL RUNNING (not done) AND a host slot is free, race the
                        # next queue item against the running verifies so dispatch-
                        # fill launches N+1 to the free slot while N verifies — but a
                        # verify *completing*, or a parked head's gate re-verify
                        # completing (task 6155), must ALSO wake us so FINALIZE-HEAD
                        # runs.
                        # Otherwise the last item of a merge burst would hang: its
                        # verify finishes in the background but FINALIZE-HEAD is never
                        # reached, so _finalize_inflight() never runs and the merge()
                        # caller's result Future is never resolved.
                        # Single-host: free_host_count()==0 when the local slot is
                        # held → else branch, break immediately → byte-identical to
                        # prior serial behaviour.
                        # Guard: only block while in-flight tasks are running; once
                        # they are done the head needs to be finalized, not more
                        # items fetched.
                        _has_running_inflight = any(
                            e.pending_task is not None and not e.pending_task.done()
                            for e in self._inflight
                        )
                        if (
                            _has_running_inflight
                            and self._host_allocator is not None
                            and self._host_allocator.free_host_count() > 0
                        ):
                            # Persistent getter (never cancelled mid-race → no lost
                            # item) raced against the running verify tasks.
                            if self._pending_verifier_get is None:
                                self._pending_verifier_get = asyncio.ensure_future(
                                    self._verifier_queue.get()
                                )
                            _running = {
                                e.pending_task for e in self._inflight
                                if e.pending_task is not None
                                and not e.pending_task.done()
                            }
                            await asyncio.wait(
                                {self._pending_verifier_get, *_running},
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            if (
                                not self._stop_requested.is_set()
                                and self._pending_verifier_get.done()
                            ):
                                # A new item arrived first → dispatch it.
                                # Guard against cancelled getter (stop() race):
                                # treat cancelled as nothing-arrived → fall
                                # through to FINALIZE-HEAD instead.
                                if self._pending_verifier_get.cancelled():
                                    self._pending_verifier_get = None
                                    fill_done = True
                                    break
                                item = self._pending_verifier_get.result()
                                self._pending_verifier_get = None
                                is_from_verifier_queue = True
                                # Fall through with item (None handled below).
                            else:
                                # A verify or a parked gate finished first, or stop() was requested
                                # (it harvests a done getter) → stop filling and
                                # proceed to FINALIZE-HEAD.  The getter persists to
                                # the next DISPATCH-FILL iteration so no queue item
                                # is lost.
                                fill_done = True
                                break
                        else:
                            fill_done = True
                            break

                if item is None:
                    # Shutdown sentinel: drain remaining in-flight entries, then exit.
                    while self._inflight:
                        head = self._inflight_popleft()
                        await self._finalize_inflight(head)
                        if head.gate is not None:
                            self._inflight_appendleft(head)
                    return

                # Dispatch the item (applies Mechanism 1, abandon/halt/passthrough/
                # chain-remerge logic, host acquire, verify task launch).
                #
                # Dispatch-gap census (task 2096): the registry covers the whole
                # dispatch-gap window (the item is off the queue but not yet in
                # self._inflight) via the transition below.
                #
                # MQ-reliability kappa (task 2169): the registry mirrors this same
                # window — AWAITING_VERIFY -> DISPATCHING when `item` came from
                # `_verifier_queue` (is_from_verifier_queue), REDISPATCH_PARKED ->
                # DISPATCHING when it came from the redispatch park — covering BOTH
                # `VerifyDispatcher.dispatch` call sites (this one and the blocking-get one
                # below).  MQ-reliability kappa-b (task 2435): the census-only
                # self._dispatching_item field (formerly set immediately before
                # the await and cleared in a nested finally, covering only this
                # call site) is deleted — a raise inside `VerifyDispatcher.dispatch` cannot
                # leave the registry stale either, since no further transition
                # happens until `VerifyDispatcher.dispatch` returns.
                try:
                    self._note_transition(
                        item.request.request_id,
                        ItemLifecycleState.AWAITING_VERIFY if is_from_verifier_queue
                        else ItemLifecycleState.REDISPATCH_PARKED,
                        ItemLifecycleState.DISPATCHING, live_obj=item,
                    )
                    dispatched = await self._dispatch_deciding(item)
                except (asyncio.CancelledError, KeyboardInterrupt):
                    raise
                except BaseException as exc:
                    # Unexpected dispatch error (e.g. _remerge raised; _git_ops
                    # unavailable).  Resolve the request and continue the loop.
                    logger.exception(
                        'Task %s: unexpected dispatch error', item.request.task_id
                    )
                    await self._resolve_and_release(
                        item, MergeOutcome('blocked', reason=f'Verifier error: {exc}'),
                        chain_failed=True,
                    )
                    continue

                if isinstance(dispatched, ParkedDispatch):
                    # No host available, or the live anchor's chain build is
                    # undecided (task 12569): park what the dispatch produced
                    # on the redispatch park's front (it came off the front,
                    # or the park was empty).
                    self._park_undispatched(dispatched, front=True)
                    fill_done = True
                    break
                entry = dispatched

                # Passthrough entries (verify_task=None, lease=None) are already
                # decided: finalize them inline so _n_failed is updated before the
                # next dispatch.  This preserves the old serial loop's ordering where
                # n_failed was visible to the very next pickup.
                #
                # Ordering note: passthroughs finalized inline here can resolve
                # their result-Future BEFORE an earlier real-verify entry in
                # _inflight resolves its Future.  The InflightEntry submission-order
                # invariant covers main-ADVANCEMENT ordering (CAS is sequential),
                # not cross-item Future-resolution ordering.  Passthroughs never
                # advance main (they are conflict/already_merged/skip_verify), so
                # inline finalization does not violate the advancement order contract.
                # No consumer depends on strict cross-item Future-delivery ordering.
                if entry.verify_task is None:
                    try:
                        await self._finalize_passthrough(entry)
                    except (asyncio.CancelledError, KeyboardInterrupt):
                        raise
                    except BaseException as exc:
                        logger.exception(
                            'Task %s: unexpected passthrough finalize error',
                            entry.item.request.task_id,
                        )
                        await self._resolve_and_release(
                            entry, MergeOutcome('blocked', reason=f'Verifier error: {exc}'),
                            chain_failed=True,
                        )
                    continue  # don't append to _inflight; fetch next item

                await self._admit_to_inflight(entry)

                # Continue filling only if another slot is free (real verify entries
                # consume a host slot, so check free_host_count).
                #
                # task 3276: this used to also stop filling whenever a
                # redispatch-sourced dispatch drained the redispatch park, on the
                # theory that continuing would risk blocking on
                # _verifier_queue.get() and deadlocking once the queue is empty
                # after a cascade. That theory conflated two different
                # conditions -- an empty redispatch park is not the same as an
                # empty _verifier_queue -- and cost a free host and real,
                # ready work every time it fired while the queue was
                # non-empty.
                #
                # The clause is gone outright: tracing every path shows it was
                # redundant, not merely mis-predicated. With the redispatch park
                # empty, the top of this loop's NEXT iteration can only take
                # one of three paths, none of which can block indefinitely:
                #   1. the persistent-getter harvest (above, near the top of
                #      this inner loop) consumes an already-arrived item
                #      immediately;
                #   2. get_nowait() dispatches immediately when
                #      _verifier_queue is non-empty;
                #   3. the QueueEmpty branch, which only blocks when
                #      _has_running_inflight and a host is free -- and then
                #      races a persistent getter against the running verify
                #      and parked-gate tasks via asyncio.wait(...,
                #      FIRST_COMPLETED), so a verify or gate completing
                #      first always ends the wait and falls
                #      through to FINALIZE-HEAD (the esc-1735-5 anti-block
                #      property); otherwise (no running inflight, or no free
                #      host) the else there breaks straight to FINALIZE-HEAD.
                # So the "would deadlock when the queue is empty after a
                # cascade" hazard the original comment named cannot occur --
                # that property was always provided by path 3 above, not by
                # this clause. Deleting it also removes the very
                # redispatch-sourced-vs-queue-sourced divergence that
                # produced the bug: both kinds of dispatch now continue
                # filling under the exact same rule. See
                # test_merge_queue_dispatch_fill_redispatch.py for the pinned
                # invariants this argument backs (primary repro, late
                # arrival, and the anti-deadlock fence).
                #
                # Do NOT add a free_host_count() == 0 special case here for
                # single-host: that clause already covers it -- with one
                # slot, dispatch acquires it, free_host_count() drops to 0,
                # and the fill loop stops after one entry, preserving the
                # SINGLE-HOST serial degeneracy documented in this method's
                # docstring.
                allocator = self._ensure_host_allocator(entry.item.request.config)
                if allocator.free_host_count() == 0:
                    fill_done = True
                    break

            # ── (b) FINALIZE-HEAD ──────────────────────────────────────────────
            if self._inflight:
                if await self._await_head_verify_or_refill():
                    continue
                head = self._inflight_popleft()
                _head_advanced = False
                try:
                    _head_advanced = await self._finalize_inflight(head)
                except (asyncio.CancelledError, KeyboardInterrupt):
                    raise
                except BaseException as exc:
                    logger.exception(
                        'Task %s: unexpected finalize error', head.item.request.task_id
                    )
                    # The verify released its lease at the verdict, or
                    # _finalize_inflight's finally released the lease still
                    # held and the speculation permit; the chokepoint's own release is
                    # a no-op here (idempotent lease FREE-check + permit
                    # .released guard) — it just resolves the future and
                    # marks the chain as failed.
                    await self._resolve_and_release(
                        head, MergeOutcome('blocked', reason=f'Verifier error: {exc}'),
                        chain_failed=True,
                    )
                if head.gate is not None:
                    # Its gate re-verify is running: keep it the head, as a
                    # head verify is kept, and go back to DISPATCH-FILL.
                    self._inflight_appendleft(head)
                    continue

                # HEAD-FAILURE CASCADE (γ step-20): when the head fails, abort
                # all downstream in-flight verifies and park each item on the
                # redispatch park for strictly-ordered re-dispatch.  A follower
                # stacked on the failed head keeps its permit and re-anchors at
                # its own dispatch (plans/merge-lane-policy-prd.md D1 as amended
                # by task 11002); any other is re-merged onto its claimed base.
                #
                # This preserves chain-invalidation under overlap: a speculative
                # N+1 that launched against N's (not-yet-landed) merge commit is
                # now stale.  We cancel it (remote cancel_verify) and park it;
                # its own dispatch re-merges it onto the live tip, else main,
                # and re-verifies it so the correct commit lands.  Main still
                # advances in submission order (N never landed → N+1 is
                # re-merged at its dispatch and advances as the new head).
                if not _head_advanced and self._inflight:
                    _allocator = self._host_allocator
                    _downstream = list(self._inflight)
                    self._lineage_shadow.on_cascade(head, _downstream)
                    self._inflight_clear()

                    # INV-3 dangling-successor-edge fix (task 2885 step-10,
                    # enforcement point (c) — PRD §3.3 prompt-invalidation): the
                    # FAILED head's merge commit is now orphaned (it will never be
                    # on main).  Record it dead so a straggler that was BUILT-
                    # AWAITING-HOST — parked on the redispatch park, NOT in self._inflight,
                    # so INVISIBLE to this _inflight-only cascade (the exact 5260
                    # gap) — is caught by the dispatch-time dead-base re-check
                    # (enforcement (a)) instead of verifying against it.  Each
                    # downstream entry's OLD commit is recorded dead below, as
                    # that entry is parked or re-merged.
                    self._record_item_commit_dead(head.item, DeadBaseSite.HEAD_FAILED)

                    # Detect whether the head failure was due to operator halt
                    # (REQUEUED sentinel).  In that case downstream tasks will
                    # also detect halt via their abort-polls and self-requeue;
                    # we must NOT re-park them.  If we cancel a downstream task
                    # before its abort-poll fires, we manually requeue its req.
                    _head_was_requeued = False
                    if head.verify_task is not None and head.verify_task.done():
                        try:
                            _hvt = head.verify_task.result()
                            _head_was_requeued = (
                                getattr(_hvt, 'status', None) == InflightStatus.REQUEUED
                            )
                        except BaseException:
                            pass

                    # Error containment (task-1856): each downstream entry is
                    # wrapped in try/except, mirroring the four sibling
                    # _verifier_loop branches (dispatch branch, passthrough-finalize
                    # branch, finalize-head branch, blocking-get branch).
                    # CancelledError/KeyboardInterrupt still re-raise to honour
                    # sentinel-based shutdown: stop() terminates the loop via a
                    # None sentinel rather than direct task cancellation, so the
                    # cascade runs to completion on normal shutdown; external
                    # task cancellation remains an accepted edge case.
                    # Any other BaseException is caught per entry: req.result
                    # resolves as MergeOutcome('blocked', reason='Verifier
                    # cascade error: ...') and the loop continues to the next
                    # downstream entry.
                    # Release discipline: the lease is released in-body at
                    # cancel_and_release BEFORE the entry is parked or
                    # re-merged; the permit moves to the parked item or to the
                    # replacement's claim, or is freed on a skip path, so the
                    # except handler below never sees it a second time. The LEASE
                    # release is NOT idempotent for a REMOTE lease —
                    # HostAllocator.cancel_and_release unconditionally
                    # re-issues cancel_verify() before any FREE-check
                    # (verify_runner.py:2306), and a redundant cancel can
                    # return rc != 0 and PARK a healthy slot
                    # (verify_runner.py:2312). So _entry.lease is set to
                    # None immediately after a successful in-body
                    # cancel_and_release, below, which makes the chokepoint's
                    # own `lease is not None` guard skip the redundant cancel
                    # (task 2160/η).
                    for _entry in _downstream:
                        try:
                            # Default (non-shutdown-defensive) teardown; the
                            # status peek finds a request its own verify already
                            # settled: back on _queue (halt or release), or
                            # dropped and retired (sole-waiter abandon).
                            # Neither may be re-parked.
                            _entry_status = await self._tear_down_inflight_entry(
                                _entry, VerifyCancelCause.CASCADE,
                            )
                            # LATE-ARRIVAL ATTACH SYMMETRY (task 1862 step-6): a
                            # downstream entry's permit, attached or prefetched,
                            # is freed on a skip path below, or stays with the
                            # parked item, or moves to its replacement's claim
                            # (plans/merge-lane-policy-prd.md D1).
                            if _settled_by_own_verify(_entry, _entry_status):
                                await self._discard_entry_merge_wt(_entry)
                                self._free_entry_permit(_entry)
                                continue
                            # Head was REQUEUED (operator halt) and we cancelled
                            # this downstream task before its abort-poll could
                            # requeue it: manually put the req on _queue so
                            # stop() can resolve it.
                            if (
                                _head_was_requeued
                                and _entry.verify_task is not None
                                and _entry.verify_task.cancelled()
                            ):
                                await self._discard_entry_merge_wt(_entry)
                                self._free_entry_permit(_entry)
                                self._give_back_built_item(_entry.item)
                                continue
                            # MQ-reliability kappa follow-up (task 2441): the
                            # registry follows the item to REDISPATCH_PARKED,
                            # read dynamically because a downstream entry may
                            # be VERIFYING or GATE_REVERIFY; it is never
                            # FINALIZING (the cascade contract in
                            # _LEGAL_TRANSITIONS).  A follower stacked on the
                            # failed head is parked in order and re-anchors at
                            # its own dispatch; the dead-chain test reads no
                            # main, since the ledger holds every dead link.
                            self._intake.request_redispatch(
                                await self._repark_torn_down_successor(
                                    _entry, DeadBaseSite.CASCADE_REMERGE, 'cascade re-merge',
                                    main_sha='',
                                ),
                            )
                        except (asyncio.CancelledError, KeyboardInterrupt):
                            raise
                        except BaseException as _cascade_exc:
                            await self._resolve_torn_down_on_error(_entry, _cascade_exc)
                    # Not-yet-dispatched followers need re-merge too.
                    self._verify_dispatch.note_chain_invalidated()
            elif (
                self._intake.has_pending_redispatch
                and self._verifier_queue.empty()
                and not self._stop_requested.is_set()
            ):
                await self._await_host_for_parked_item()
            elif self._stop_requested.is_set():
                # stop() owns the queue now; its re-drain may have taken the sentinel.
                return
            else:
                # Nothing dispatched (no items in queue or no host yet free after
                # putting item back).  Block on the next item from the queue.
                # Reuse the persistent getter if a prior race left one outstanding,
                # so there is never a second concurrent getter on _verifier_queue
                # (two getters would race for one item → the loser blocks forever).
                if self._pending_verifier_get is not None:
                    _pvg = self._pending_verifier_get
                    self._pending_verifier_get = None
                    try:
                        item = await _pvg
                    except asyncio.CancelledError:
                        # Getter was cancelled; re-fetch via a fresh get so no
                        # queue item is lost — but ONLY if the cancellation was
                        # aimed at `_pvg` alone.  Discriminate WHOSE cancellation
                        # this is (task 4306).  `Task.cancelling()` counts cancel
                        # REQUESTS against the OUTER task and is NOT decremented
                        # by catching, so it reads:
                        #   0  -> only `_pvg` was cancelled (stop()'s getter-only
                        #         protocol) -> recover with a fresh get(), the
                        #         original intent of this clause;
                        #   >0 -> `_verifier_loop`'s OWN task was cancelled and
                        #         the CancelledError merely arrived through the
                        #         transitively-cancelled getter.  Swallowing it
                        #         here would consume the single cancel request
                        #         and re-park the loop on a fresh, uncancelled
                        #         get(), so run()'s `cancel()` + `gather()`
                        #         shutdown would never return.
                        # Nothing is lost by re-raising: asyncio.Queue.get()
                        # calls get_nowait() only AFTER its await returns, so a
                        # cancelled `_pvg` never consumed an item — it stays in
                        # the queue for stop()'s drain or a restarted loop.
                        _ct = asyncio.current_task()
                        if _ct is not None and _ct.cancelling() > 0:
                            raise
                        item = await self._verifier_queue.get()
                else:
                    item = await self._verifier_queue.get()
                if item is None:
                    # Shutdown sentinel with an already-empty queue.
                    return

                # MQ-reliability kappa (task 2169): this branch's `item` is
                # ALWAYS sourced from `_verifier_queue` (the persistent-getter
                # harvest above or the direct get() here) — never from
                # the redispatch park (checked first, and only reached, in
                # DISPATCH-FILL above) — so the registry's from_state is
                # unconditionally AWAITING_VERIFY, unlike the DISPATCH-FILL
                # call site. MQ-reliability kappa-b (task 2435): this call site
                # previously had no `_dispatching_item` (census-only field)
                # coverage at all; the registry transition below covers it
                # (mirroring DISPATCH-FILL) so the registry/`_live_items` agree
                # on EVERY dispatch, not just the DISPATCH-FILL one — a single
                # fresh item on an otherwise idle worker is dispatched from
                # exactly this call site (the verifier loop is already blocked
                # on the queue get before the merger's item arrives), so this
                # is the common case, not an edge case.
                try:
                    self._note_transition(
                        item.request.request_id, ItemLifecycleState.AWAITING_VERIFY,
                        ItemLifecycleState.DISPATCHING, live_obj=item,
                    )
                    dispatched = await self._dispatch_deciding(item)
                except (asyncio.CancelledError, KeyboardInterrupt):
                    raise
                except BaseException as exc:
                    logger.exception(
                        'Task %s: unexpected dispatch error (blocking get)',
                        item.request.task_id,
                    )
                    await self._resolve_and_release(
                        item, MergeOutcome('blocked', reason=f'Verifier error: {exc}'),
                        chain_failed=True,
                    )
                    continue

                if isinstance(dispatched, ParkedDispatch):
                    # No host, or an undecided anchor build (task 12569): park
                    # what the dispatch produced BEHIND the park.  This arm
                    # may be reached with the park non-empty (a rebased head
                    # waiting for a host, task 8525), and a queue item is
                    # newer than every parked one.
                    self._park_undispatched(dispatched, front=False)
                    continue
                entry = dispatched

                # Passthrough: finalize inline (no host slot held, never blocks
                # on a verify task) then restart the outer loop.
                if entry.verify_task is None:
                    try:
                        await self._finalize_passthrough(entry)
                    except (asyncio.CancelledError, KeyboardInterrupt):
                        raise
                    except BaseException as exc:
                        logger.exception(
                            'Task %s: unexpected passthrough finalize error '
                            '(blocking-get path)', entry.item.request.task_id,
                        )
                        await self._resolve_and_release(
                            entry, MergeOutcome('blocked', reason=f'Verifier error: {exc}'),
                            chain_failed=True,
                        )
                    continue  # restart outer loop → fill loop picks up next item

                # Real verify entry: append to _inflight and loop back to fill.
                # The fill loop will block for the next item if a host slot is
                # free (multi-host overlap) OR break immediately (single-host,
                # free_host_count()==0) → FINALIZE-HEAD processes the head.
                await self._admit_to_inflight(entry)
                continue  # restart outer loop

    async def _await_head_verify_or_refill(self) -> bool:
        """Wait on the deque head's running verify, or the gate re-verify parked
        on it (task 6155), in VERIFY_ABANDON_POLL_SECS slices.

        True sends the loop back to DISPATCH-FILL with the head still on the
        deque: the deque changed under the wait (stop() drains it), or
        :meth:`_dispatch_opportunity_exists`.  Keeping the head on the deque is
        what keeps ``VerifyDispatcher.dispatch``'s in-flight-verify gate true, so a
        dispatch here is the same one the QueueEmpty fill-ahead race makes.
        False means the head's verify (or gate) is done and it is ready to
        finalize.  A raw cancel of the loop leaves the head's verify running,
        owned by the deque; a parked gate is pre-empted by
        :meth:`_run_verifier_loop`.

        An in-flight chain build deciding its successor base also ends the
        wait, so an item parked behind it (``AnchorPending``, task 12569) is
        re-dispatched at once; the poll slice stays as the backstop, costing
        one re-dispatch attempt per slice while a decision is undone.
        """
        head = self._inflight[0]
        while (task := head.pending_task) is not None and not task.done():
            await asyncio.wait(
                {task, *self._undecided_builds()},
                timeout=self._verify_dispatch.VERIFY_ABANDON_POLL_SECS,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if next(iter(self._inflight), None) is not head:
                return True
            if not task.done() and self._dispatch_opportunity_exists():
                return True
        return False

    def _undecided_builds(self) -> set[asyncio.Future[None]]:
        """The in-flight entries' chain builds still deciding their successor base."""
        return {
            pending for entry in self._inflight
            if (pending := undecided_build(entry)) is not None
        }

    async def _await_host_for_parked_item(self) -> None:
        """Poll until a host is free for the item parked in the redispatch park, the
        park is empty, the queue holds something (a None sentinel must still
        reach the blocking get), or stop() has been called -- the loop then
        exits.

        Nothing is in flight, so no verify completion will wake the loop.  The
        queue getter is deliberately left alone, and once the queue is
        non-empty the blocking-get arm parks a hostless newer item behind the
        parked one, never ahead of it (task 8525).
        """
        while True:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._stop_requested.wait(), self._verify_dispatch.VERIFY_ABANDON_POLL_SECS,
                )
            if (
                self._stop_requested.is_set()
                or not self._intake.has_pending_redispatch
                or not self._verifier_queue.empty()
                or self._dispatch_opportunity_exists()
            ):
                return

    def _dispatch_opportunity_exists(self) -> bool:
        """True when DISPATCH-FILL could start a verify now: stop() has not been
        requested, an acquirable host is free and an item is ready for it (a
        None sentinel counts; the fill's sentinel path handles it)."""
        allocator = self._host_allocator
        getter = self._pending_verifier_get
        item_ready = (
            getter.done() if getter is not None else not self._verifier_queue.empty()
        )
        host_free = allocator is None or allocator.free_host_count() > 0
        return (
            not self._stop_requested.is_set()
            and host_free
            and (self._intake.has_pending_redispatch or item_ready)
        )

    async def _build_merge_failure_diagnostic(
        self,
        req: MergeRequest,
        base_sha: str,
        base_label: str,
        git_stderr: str,
    ) -> dict[str, str]:
        """Build the four-key failure diagnostic dict for a non-conflict merge failure.

        ``branch_ref_in_worktree`` is resolved via ``resolve_branch_sha`` which runs
        ``git rev-parse`` against ``project_root`` (the primary repo), not the temporary
        merge worktree.  The value is equivalent: git ref namespaces (``refs/heads/*``)
        are shared across all worktrees of a repository, so project_root and the merge
        worktree always agree on the branch HEAD SHA.  The key name uses the worktree
        framing because that is the conceptually meaningful question ("what SHA would the
        merge worktree have seen for this branch?").
        """
        full_branch = (
            await self._git_ops.resolve_queued_branch_ref(req.branch.full_name)
            or req.branch.full_name
        )
        resolved = await self._git_ops.resolve_branch_sha(full_branch)
        return {
            'base_sha': base_sha,
            'base_label': base_label,
            'branch_ref_in_worktree': resolved or '<unresolved>',
            'git_stderr': git_stderr,
        }

    @staticmethod
    def _render_failure_diagnostic(diag: dict[str, str]) -> str:
        """Render the diagnostic dict as a labelled key=value line for inclusion in reason.

        ``git_stderr`` is intentionally omitted from the rendered line: the full git
        output is already prepended to ``reason`` via ``merge_result.details``, so
        repeating even a truncated first line would be redundant noise in the human-
        facing field.  The structured ``git_stderr`` value remains accessible via the
        ``failure_diagnostic`` dict.
        """
        return (
            f"[merge-failure] "
            f"base_sha={diag['base_sha']} "
            f"base_label={diag['base_label']} "
            f"branch_ref_in_worktree={diag['branch_ref_in_worktree']}"
        )

    def _claim_remerge_base(
        self,
        item: SpeculativeItem,
        main_sha: str,
        held_permit: SpecPermit | None,
        *,
        doomed: Collection[str] = (),
    ) -> RemergeClaim:
        """Where *item*'s recovery re-merge goes, decided before its site emits
        the triggering row (plans/merge-lane-policy-prd.md D1).

        The anchor is the newest live entry of the frontier
        :meth:`_remerge_inputs` builds.  Synchronous, so the frontier and the
        dead-base ledger are read with no await between them.
        """
        frontier, dead = self._remerge_inputs(item, doomed)
        claim = claim_remerge_base(
            main_sha=main_sha,
            dead_bases=dead,
            frontier=frontier,
            held_permit=held_permit,
            ledger=self._speculation_ledger,
        )
        self._lineage_shadow.on_base_choice(
            Chooser.CLAIM, item.request.request_id, claim.anchor, frontier, dead, main_sha,
        )
        return claim

    def _dispatch_anchor(self, item: RealMergeItem, main_sha: str) -> DispatchAnchor:
        """The base policy's anchor for *item* at dispatch, and whether its
        tree lacks it.  Never awaits, acquires or releases: the re-merge's
        own :meth:`_claim_remerge_base` takes the permit (D1)."""
        frontier, dead = self._remerge_inputs(item, ())
        anchor = dispatch_anchor(
            item, main_sha=main_sha, dead_bases=dead, frontier=frontier,
            ledger=self._speculation_ledger,
        )
        self._lineage_shadow.on_base_choice(
            Chooser.DISPATCH, item.request.request_id, anchor.anchor, frontier, dead, main_sha,
        )
        return anchor

    def _remerge_inputs(
        self, item: SpeculativeItem, doomed: Collection[str],
    ) -> tuple[list[InflightEntry], set[str]]:
        """The verify frontier without *item*'s own request, and the dead
        bases with *item*'s own commit and the *doomed* commits added."""
        own = item.merge_result.merge_commit if isinstance(item, RealMergeItem) else None
        frontier = [
            e for e in self._verify_frontier_entries()
            if e.item.request.request_id != item.request.request_id
        ]
        return frontier, {*self._dead_base_commits, (own or '').strip(), *doomed} - {''}

    def _claim_with_entry_permit(
        self,
        entry: InflightEntry,
        main_sha: str,
        *,
        doomed: Collection[str] = (),
    ) -> RemergeClaim:
        """Claim *entry*'s re-merge base with its permit, which then leaves
        the entry: the replacement owns it or the claim freed it, so neither
        finalize's ``finally`` nor the cascade's error chokepoint releases it
        again."""
        claim = self._claim_remerge_base(entry.item, main_sha, entry.permit, doomed=doomed)
        entry.permit = None
        return claim

    def _free_entry_permit(self, entry: InflightEntry) -> None:
        """Release *entry*'s speculation permit through the ledger, if it holds one."""
        if entry.permit is not None:
            self._speculation_ledger.release(entry.permit)

    async def _main_sha_or_empty(self, reader: str) -> str:
        """Current main, or '' when it cannot be read: *reader* fails open,
        and the failed read is logged against it."""
        try:
            return await self._git_ops.get_main_sha()
        except Exception:
            logger.warning('%s: main read failed; deciding without main', reader, exc_info=True)
            return ''

    async def _remerge(
        self,
        req: MergeRequest,
        started_monotonic: float | None,
        *,
        claim: RemergeClaim,
    ) -> SpeculativeItem:
        """Re-merge *req* onto its claim's anchor after speculation invalidation.

        A speculative claim stacks the replacement on the live frontier tip
        with the claim's permit; any other claim merges onto main with none
        (plans/merge-lane-policy-prd.md D1).  The site decides the claim
        before it emits its triggering row.  SINGLE EXIT: whatever
        :meth:`_remerge_inner` returns leaves stamped with the claim, and a
        raising re-merge releases the claim's permit.
        """
        try:
            item = await self._remerge_inner(req, started_monotonic, claim.anchor)
        except BaseException:
            if claim.permit is not None:
                self._speculation_ledger.release(claim.permit)
            raise
        return dataclasses.replace(item, remerge_base=claim.anchor, permit=claim.permit)

    async def _remerge_built_item(
        self, item: SpeculativeItem, *, claim: RemergeClaim,
    ) -> SpeculativeItem:
        """Re-merge *item*'s request onto *claim*; the replacement keeps the CAS retries the request spent."""
        return carry_cas_retries(
            await self._remerge(item.request, item.started_monotonic, claim=claim), prior=item,
        )

    async def _remerge_inner(
        self,
        req: MergeRequest,
        started_monotonic: float | None,
        anchor: RemergeBase,
    ) -> SpeculativeItem:
        """Body of :meth:`_remerge` — call that, never this: items returned
        here carry neither the anchor nor the permit."""
        if anchor.tip is not None:
            return await self._remerge_on_tip(req, started_monotonic, anchor.tip)
        return await self._remerge_on_main(req, started_monotonic)

    async def _remerge_on_tip(
        self,
        req: MergeRequest,
        started_monotonic: float | None,
        tip: str,
    ) -> SpeculativeItem:
        """One guarded merge of *req* stacked on the live frontier *tip*.

        No speculation-race retry: its gate, main moving between two reads,
        means nothing for a stacked base.
        """
        result = await classify_and_merge(
            self, req, tip, speculative=True, started_monotonic=started_monotonic,
        )
        return self._remerged_item(req, result, tip, speculative=True, started_monotonic=started_monotonic)

    def _remerged_item(
        self,
        req: MergeRequest,
        result: MergedOk | Decided,
        base_sha: str,
        *,
        speculative: bool,
        started_monotonic: float | None,
    ) -> SpeculativeItem:
        """Wrap one ``classify_and_merge`` *result* on *base_sha* as a re-merge's item.

        A successful merge always has a worktree; RealMergeItem.merge_wt is
        required non-None (task ο), so narrow explicitly.  A Decided result
        is wrapped as-is: classify_and_merge already emitted its event(s).
        """
        if isinstance(result, MergedOk):
            assert result.merge_wt is not None
            self._register_owned_merge_worktree(result.merge_wt)
            return RealMergeItem(
                request=req, merge_result=result.merge_result,
                merge_wt=result.merge_wt,
                base_sha=base_sha, speculative=speculative,
                merged_branch_tip=result.branch_tip,  # γ2: parity with merger loop
                started_monotonic=started_monotonic,
            )
        return DecidedItem(
            request=req,
            base_sha=base_sha, speculative=speculative,
            immediate_outcome=result.outcome,
            failure_diagnostic=result.outcome.failure_diagnostic,
            started_monotonic=started_monotonic,
        )

    async def _remerge_on_main(
        self,
        req: MergeRequest,
        started_monotonic: float | None,
    ) -> SpeculativeItem:
        """Re-merge *req* onto actual main, with the speculation-race retry.

        task-1724: skip_verify is unconditionally False on every success path —
        the merge gate always runs before advance_main regardless of pre_rebased
        or tree-SHA equality.  The force_verify/prev_skip_verify/prev_merge_tree
        parameters and tree-equality cascade are removed.

        MQ-refactor kappa (task 1995): routed through the shared
        ``classify_and_merge`` guard pipeline — branch-presence, already-merged,
        drop-guard, and conflict/non-conflict-failure handling are now IDENTICAL
        to ``_do_merge``/``_merger_loop``.  This is an intentional behaviour
        GAIN documented in classify_and_merge's docstring and task 1995's design
        decisions: _remerge previously ran none of those guards.  The
        speculation-race retry below — this path's one truly unique behaviour
        — stays here, re-driving classify_and_merge a second time against a
        freshly-read main SHA (which also means the retry now gets its own
        full guard pass, including drop-guard).
        """
        actual_main = await self._git_ops.get_main_sha()
        result = await classify_and_merge(
            self, req, actual_main, speculative=False,
            started_monotonic=started_monotonic,
        )

        if isinstance(result, MergedOk):
            return self._remerged_item(
                req, result, actual_main, speculative=False, started_monotonic=started_monotonic,
            )

        # ── Speculation-race retry ─────────────────────────────────────────────
        # When the first attempt fails with the load-bearing git porcelain phrase
        # ``not something we can merge`` (detected by _is_speculation_race) AND
        # the merge ran against a stale base (pre_merge_sha != actual_main), main
        # advanced between our get_main_sha() read and merge_to_main's own read,
        # so the worktree was built against a commit no longer on main.  Retry
        # exactly once against a freshly-read main HEAD to clear the stale-base
        # environment, by re-invoking classify_and_merge — which re-runs the
        # FULL guard pipeline against the new base.
        #
        # Design note: git emits this phrase when the merge argument (the branch
        # ref) cannot be resolved to a commit — e.g. a stale ref cache after
        # rapid concurrent pushes.  The pre_merge_sha != actual_main gate pins
        # the retry to cases where the base genuinely drifted; if the branch ref
        # was deleted or force-pushed between the two calls, the retry will fail
        # identically.  The full stderr is attached to the warning log below for
        # post-hoc diagnosis.
        mr = result.merge_result
        if (
            mr is not None
            and not mr.success
            and not mr.conflicts
            and _is_speculation_race(mr.details)
            and mr.pre_merge_sha is not None
            and mr.pre_merge_sha != actual_main
        ):
            retry_main = await self._git_ops.get_main_sha()
            logger.warning(
                'Task %s: speculation-race detected (first_base=%s, stderr=%r) '
                '— retrying against main %s',
                req.task_id, mr.pre_merge_sha[:8],
                mr.details[:120], retry_main[:8],
            )
            retry = await classify_and_merge(
                self, req, retry_main, speculative=False,
                started_monotonic=started_monotonic,
            )
            if isinstance(retry, MergedOk):
                logger.info(
                    'Task %s: merge_retry_after_speculation_race succeeded '
                    '(retry_base=%s)',
                    req.task_id, retry_main[:8],
                )
                # Verification always runs on the race-retry path (task-1724;
                # the skip_verify field itself was retired by task ο).
                #
                # This branch is reached ONLY after the gate confirmed main
                # advanced (merge_result.pre_merge_sha != actual_main): the branch
                # was pre-rebased onto the OLD main while the retry merges it
                # against the newer retry_main, integrating main commits the
                # branch never incorporated.  Skipping verification here would let
                # semantically-unverified main commits land on the protected
                # branch, so this always returns a RealMergeItem (verified by the
                # caller), never a passthrough.
                #
                # A successful merge always has a worktree; RealMergeItem.merge_wt
                # is required non-None (task ο), so narrow explicitly.
                assert retry.merge_wt is not None
                self._register_owned_merge_worktree(retry.merge_wt)
                return RealMergeItem(
                    request=req, merge_result=retry.merge_result,
                    merge_wt=retry.merge_wt,
                    base_sha=retry_main, speculative=False,
                    merged_branch_tip=retry.branch_tip,  # γ2: parity with merger loop
                    started_monotonic=started_monotonic,
                )

            # Retry Decided.  classify_and_merge already emitted whichever
            # merge_attempt event(s) apply (conflict / dropped_plan_targets /
            # already_merged / unknown_branch) and ran _note_conflict_detected
            # on a real conflict — nothing left to do for those but wrap the
            # outcome as-is.  Only a genuine non-conflict merge failure on
            # BOTH attempts gets the combined μ diagnostic treatment below
            # (failure_diagnostic is populated only on that path).
            first_diag = result.outcome.failure_diagnostic
            retry_diag = retry.outcome.failure_diagnostic
            if first_diag is None or retry_diag is None:
                return DecidedItem(
                    request=req,
                    base_sha=retry_main, speculative=False,
                    immediate_outcome=retry.outcome,
                    failure_diagnostic=retry_diag,
                    started_monotonic=started_monotonic,
                )

            # Retry non-conflict failure — combine μ diagnostics for BOTH attempts
            # and surface them together in reason and failure_diagnostic.
            combined_diag: dict[str, str] = {
                **retry_diag,
                'first_attempt_base_sha': first_diag['base_sha'],
                'first_attempt_git_stderr': first_diag['git_stderr'],
            }
            combined_reason = (
                f'Attempt 1: {result.outcome.reason}\n'
                f'Attempt 2 (retry against main {retry_main[:8]}): '
                f'{retry.outcome.reason}'
            )
            return DecidedItem(
                request=req,
                base_sha=retry_main, speculative=False,
                immediate_outcome=MergeOutcome(
                    'blocked',
                    reason=combined_reason,
                    failure_diagnostic=combined_diag,
                ),
                failure_diagnostic=combined_diag,
                started_monotonic=started_monotonic,
            )
        # ── END speculation-race retry ─────────────────────────────────────────

        # Non-retry Decided: branch-presence / already-merged / conflict /
        # non-conflict-failure / drop-guard.
        return self._remerged_item(
            req, result, actual_main, speculative=False, started_monotonic=started_monotonic,
        )

    def _release_red_set_on_block(
        self, req: MergeRequest, entry: InflightEntry, outcome: MergeOutcome,
    ) -> None:
        """The release rule (plans/merge-pool-batches-prd.md 6.4): a request about
        to be blocked on its own red verify makes the rest of its red set new
        requests again. A block with no red, or one nobody will receive, releases nobody."""
        facts = entry.verdict_facts
        if facts is None or facts.evidence is not Evidence.RED or outcome.status != 'blocked':
            return
        if self._request_abandoned(req) or req.result.done():
            return
        self._batch_state.note_blocked(req.request_id)

    def _conviction_lane(self) -> ConvictionLane:
        """What applying a culprit scan's convictions needs from the merger (task 11052)."""
        return ConvictionLane(
            batch_state=self._batch_state,
            waiting_request=self._waiting_request,
            branch_tip=lambda req: self._git_ops.resolve_branch_sha(req.branch.full_name),
            resolve=self._resolve_convicted,
            spawn_dry_run=lambda req, outcome, evidence: spawn_merge_verify_dry_run(
                self._dry_run_handles, req, outcome.reason, evidence.report,
                event_store=self._event_store, verifier=self._verifier,
            ),
        )

    def _waiting_request(self, request_id: str) -> MergeRequest | None:
        """The request buffered under *request_id* and unreserved, or None; its result may be done."""
        req = self._intake.buffered_request(request_id)
        if req is None or self._chain_reservations.holds(request_id):
            return None
        return req

    def _resolve_convicted(self, req: MergeRequest, outcome: MergeOutcome) -> None:
        self._intake.remove_buffered([req.request_id])
        self._resolve_or_drop_abandoned(req, outcome)

    def _note_verdict(self, verdict: EntryVerdict) -> bool:
        """Route *verdict* through the scan queue at rates fitted to the rows written so far."""
        self._rate_window.refresh()
        self._lineage_shadow.on_verdict(verdict)
        return self._scan_queue.note_verdict(verdict)

    def _main_health_probe_handles(self) -> MainHealthProbeHandles:
        """What a deferred main-health probe needs from the worker, read as it stands now."""
        return MainHealthProbeHandles(
            background_tasks=self._background_tasks,
            auto_heal=self._auto_heal_main_health_deferred,
            probe_turns=self._main_probe_turns,
        )

    def _spawn_scan_probe(self, probe: ScanProbe) -> None:
        """The deferred main-health probe for a scanned batch's owner whose root failed."""
        spawn_main_health_probe(
            self._main_health_probe_handles(),
            self._git_ops, probe.owner, probe.result,
            escalation_queue=self._escalation_queue, event_store=self._event_store,
            origin_is_local=probe.origin_is_local,
        )

    def _resolve_or_drop_abandoned(
        self, req: MergeRequest, outcome: MergeOutcome,
    ) -> None:
        """Resolve *req.result* with *outcome*, or drop silently if abandoned.

        Used at the three task-1681 resolution sites (disk-skip 5053,
        verify-fail 5061, advance-success 5111) to emit the canonical
        'abandoned by waiter' INFO log when detach() has already cancelled
        req.result, instead of performing a silent no-op.

        Synchronous — no ``await`` between the abandonment check and
        ``set_result``, preserving the detach resolution-race guard invariant
        documented at merge_queue.py:2105-2119.

        MQ-reliability kappa (task 2169): this is one of the two unified
        terminal chokepoints (the other, :meth:`_resolve_and_release`, itself
        calls this one) — every call site here is delivering a FINAL outcome
        or recognizing the request was already abandoned, so *req*'s
        request_id is retired (best-effort TERMINAL + drop from
        ``_live_items``) unconditionally, covering both branches below.
        """
        if self._request_abandoned(req):
            self._retire_item(req.request_id)
            return
        if not req.result.done():
            req.result.set_result(outcome)
        self._retire_item(req.request_id)

    async def _resolve_and_release(
        self,
        entry_or_item: InflightEntry | SpeculativeItem,
        outcome: MergeOutcome,
        *,
        chain_failed: bool,
        cancel_lease: bool = False,
    ) -> None:
        """Single resolve-and-release chokepoint for the _verifier_loop
        BaseException handlers (task 1991 / MQ-refactor zeta).

        Unifies the six near-identical except-handler bodies that used to
        inline: resolve the caller's Future, release the host lease (release
        vs cancel_and_release), clean up an owned merge worktree, release the
        speculation permit, and flag the chain as failed.  Each call site
        keeps its own ``logger.exception`` message and its own
        ``except (CancelledError, KeyboardInterrupt): raise`` clause; only the
        resolve-and-release tail is centralised here.

        *entry_or_item* is normalised to (req, lease, merge_wt, permit): an
        ``InflightEntry`` carries ``lease``/``merge_wt``/``permit``
        (post-dispatch state); a bare ``SpeculativeItem`` has no lease yet
        (pre-dispatch state) and uses ``merge_wt``/``permit`` directly.

        *cancel_lease* selects ``cancel_and_release`` over plain ``release``
        (mirrors ``_finalize_inflight``'s own ``_cancel_release`` switch) —
        used by the cascade handler, which aborts a still-verifying entry.

        *chain_failed* is guarded (``if chain_failed: self._n_failed = True``)
        rather than assigned unconditionally, so a caller can never reset
        ``_n_failed`` back to False.  All six current call sites pass True.

        Ordering (resolve-before-release): step 1 always resolves the
        caller's Future before step 2 releases resources.  This matches the
        pre-refactor cascade except-handler exactly, but reorders the
        PRE-finalize dispatch handlers, which used to clean the merge
        worktree BEFORE resolving the Future.  That reorder is intentional
        and safe: the merge worktree is a worker-internal implementation
        detail (tracked only in ``_owned_merge_worktrees``) that is never
        exposed to the ``req.result`` waiter, so a waiter woken by the
        just-resolved Future cannot observe the not-yet-cleaned worktree or
        not-yet-released lease/permit.  No consumer or test depends on
        intra-handler await ordering between resolve and release.

        Abandoned-drop semantics: step 1 resolves via
        ``_resolve_or_drop_abandoned`` — i.e. ``_request_abandoned``, which
        is ``True`` iff ``req.result.cancelled()`` — rather than each site's
        prior inline ``if not req.result.done(): req.result.set_result(...)``.
        The two are behaviourally IDENTICAL in every reachable state, not
        merely a compatible superset: ``cancelled()`` implies ``done()``, so
        when the Future is already cancelled both the old inline check and
        the new abandoned-check skip ``set_result``; when it is not
        cancelled, ``_resolve_or_drop_abandoned`` falls through to that same
        ``if not done(): set_result(...)``.  The sole producer of the
        cancelled state is ``PendingMergeRegistry.detach()``
        (merge_types.py), which implements "the waiter abandoned this
        request" as cancelling ``req.result`` directly — there is no
        separate detached-but-not-cancelled flag anywhere in this codebase,
        so that intermediate state is not reachable.  The only observable
        difference is a new INFO log line on the abandoned path.  This
        equivalence is intentional and holds uniformly across all six call
        sites now unified behind this chokepoint.

        Releases are unconditional and idempotent for every resource except a
        ``cancel_lease=True`` release of a REMOTE lease (task 2160/η).
        ``_cleanup_owned_merge_worktree`` pops from ``_owned_merge_worktrees``
        and ``PermitLedger.release`` checks ``permit.released`` first, so
        both silently no-op on a repeat call; plain ``HostAllocator.release``
        also FREE-checks the lease slot before doing anything, so it too is
        idempotent. ``HostAllocator.cancel_and_release`` is NOT: for a remote
        lease it unconditionally re-issues ``cancel_verify()`` BEFORE any
        FREE-check (verify_runner.py:2306), and a redundant cancel on an
        already-cancelled remote verify can return a non-zero rc, which
        PARKs the slot rather than raising (verify_runner.py:2312) — a state
        mutation the surrounding ``contextlib.suppress`` does not undo. So a
        caller whose own code path already released these resources
        (``_finalize_inflight``'s ``finally``, which always uses plain
        ``release``; or the cascade handler's in-body release, which uses
        ``cancel_and_release`` and therefore also clears ``entry.lease`` to
        ``None`` immediately after a successful release) can invoke this
        chokepoint unconditionally, with no ``release_resources`` flag
        needed — removed along with the cascade loop's now-redundant
        ``_entry_released`` guard. The ordinary ``if lease is not None``
        guard below does double duty: it skips the lease step for a
        lease-less ``SpeculativeItem``/already-released ``InflightEntry``
        input, AND it is what the cascade's lease-clearing relies on to skip
        a redundant cancel.

        This is also the intended hook surface for task eta's liveness-ledger
        'resolved' transition: every _verifier_loop error-resolution path now
        funnels through this one coroutine.

        MQ-reliability kappa (task 2169): retirement (best-effort TERMINAL +
        drop from ``_live_items``) is NOT duplicated here — it is inherited
        from the internal :meth:`_resolve_or_drop_abandoned` call below,
        which every call site of THIS coroutine routes through.
        """
        if isinstance(entry_or_item, InflightEntry):
            item = entry_or_item.item
            lease: Any | None = entry_or_item.lease
            merge_wt = entry_or_item.merge_wt
            permit = entry_or_item.permit
        else:
            item = entry_or_item
            lease = None
            merge_wt = item_merge_wt(entry_or_item)
            permit = entry_or_item.permit
        req = item.request

        self._resolve_or_drop_abandoned(req, outcome)

        if lease is not None and self._host_allocator is not None:
            with contextlib.suppress(BaseException):
                if cancel_lease:
                    await self._cancel_and_release_tracked(lease)
                else:
                    await self._host_allocator.release(lease)
        if merge_wt is not None:
            with contextlib.suppress(BaseException):
                await self._cleanup_owned_merge_worktree(merge_wt)
        if permit is not None:
            self._speculation_ledger.release(permit)

        if chain_failed:
            self._n_failed = True

    async def _cancel_and_release_tracked(self, lease: Any | None) -> bool:
        """THE cancel-release chokepoint: release the lease, RECORD a strand.

        Sole caller of ``HostAllocator.cancel_and_release`` — enforced by
        :class:`TestCancelAndReleaseChokepoint`'s AST ratchet.  Its eight call
        sites are ``stop()``'s finalizing-head drain,
        :meth:`_end_entry_for_shutdown` (``stop()``'s ``_inflight`` drain, and a
        dispatch ended after ``stop()`` is requested), the head-failure cascade's in-body release,
        :meth:`_resolve_and_release` with ``cancel_lease=True``,
        :meth:`_finalize_inflight`'s ``_cancel_release`` path,
        :meth:`_vacate_inflight_entry` (task 4582), an aborted train's
        lease (``_TrainVerifyHost.release``, task 6160), and a pre-empted
        parked gate's head (:meth:`_release_parked_gate_head`, task 6155).

        MECHANISM (task 3043, reify 2026-07-25).  Against an unreachable host
        ``cancel_verify()`` returns rc != 0 and all ``max_attempts``
        ``probe_clean()`` polls fail, so
        :meth:`~orchestrator.verify_runner.HostAllocator.cancel_and_release`
        leaves the slot **PARKED** and non-acquirable.  That is the correct
        fail-closed state — the cancel RPC failed,
        so a stale verify process may still be running there — but it writes
        **only** ``_slots``: the host is NOT added to ``_quarantine``, so
        ``quarantined_remote_runners()`` never yields it and
        :meth:`HostQuarantine.sweep` has no tracker entry to re-adopt.
        The host is then silently non-acquirable forever.  That is how the
        laptop went to "verifying 1/2 hosts" with ZERO dispatch attempts for
        3+ h and stayed there until an orchestrator restart rebuilt the
        allocator.

        So: detect the PARK and route it through
        :meth:`HostQuarantine.quarantine_unreachable`, which upholds INV-A (quarantine
        implies tracked) and thereby hands recovery to the reprobe sweep.
        ``cancel_and_release``'s own PARK-on-exhaustion semantics are
        deliberately UNTOUCHED — pinned by
        ``test_cancel_fail_bounded_max_attempts_stays_parked`` — so strand
        detection lives here, at the call sites, rather than in the allocator.

        PARKED, not ``not ok``, is the discriminator: the cancel-fail path
        returns False *regardless* of the probe outcome, so a host whose probe
        came back clean (slot FREE, perfectly healthy) would otherwise be
        quarantined on a false positive.  Detection runs in a ``finally``, so a
        CancelledError during the multi-second probe loop, where the slot is
        already PARKED, still records the strand and then propagates unchanged.

        The PARKED read is gated on ``isinstance(..., HostAllocator)`` — the
        house pattern task 3275 established at :meth:`HostQuarantine.host_states`,
        because ``_host_allocator`` carries a ``MagicMock`` at ~79 assignment
        sites across 15 test files and a duck-typed ``is_parked`` would let
        every one of those doubles fabricate a quarantine.  Local leases are
        never recorded (the trust anchor is never quarantined), and the
        recording is suppressed-and-logged so a strand-detection bug can never
        break a release path.

        Returns the underlying ``cancel_and_release`` boolean unchanged; a
        ``None`` lease or a missing allocator is a no-op returning True.
        """
        if lease is None or self._host_allocator is None:
            return True

        ok = False
        try:
            ok = await self._host_allocator.cancel_and_release(lease)
        finally:
            if not ok:
                self._record_parked_strand(lease)
        return ok

    def _record_parked_strand(self, lease: Any) -> None:
        """Quarantine and track *lease*'s remote host if its slot was left PARKED.

        Synchronous on purpose: it runs in :meth:`_cancel_and_release_tracked`'s
        ``finally``, possibly while a CancelledError is unwinding.
        """
        if getattr(lease, 'is_local', False):
            return
        try:
            _parked = (
                isinstance(self._host_allocator, HostAllocator)
                and self._host_allocator.is_parked(lease.name)
            )
            if _parked:
                self._host_quarantine.quarantine_unreachable(
                    lease.name,
                    f'verify cancel/probe failed against {lease.name!r} — '
                    'host slot PARKED (presumed unreachable)',
                    self._clock.now(),
                )
        except Exception:
            logger.warning(
                f'strand check after cancel_and_release({lease.name!r}) '
                'failed; host may be PARKED without a tracker entry',
                exc_info=True,
            )

    async def _teardown_verify_task(
        self,
        lease: Any | None,
        verify_task: asyncio.Task | None,
        task_id: str,
        *,
        cancel: VerifyCancel | None,
        shutdown_defensive: bool = False,
    ) -> None:
        """THE verify-abort teardown: signal the REMOTE verify, then cancel and
        reap the LOCAL verify task (task 3204).

        *cancel* (required keyword) is the deliberate canceller's record: when
        it is given and *verify_task* is still running, one
        ``merge_verify_cancelled`` row is written before the abort, unless
        this dispatch already has one (``RecordedDispatches``).  Reaps
        reacting to an outer cancel pass ``None``, because the canceller of
        the outer task already recorded it.

        The sole caller of BOTH steps — :meth:`_abort_remote_verify` and
        ``verify_task.cancel()`` — enforced by
        test_merge_queue_concurrent_verify.py's
        ``TestVerifyTeardownChokepoint``. Its TEN callers are ``stop()``'s
        finalizing-head drain, :meth:`_end_entry_for_shutdown` (``stop()``'s
        ``_inflight`` drain, and a dispatch ended after ``stop()`` is requested),
        ``run()``'s exit through :meth:`_end_inflight_verifies` (task
        12348),
        :meth:`_tear_down_inflight_entry` (the head-failure cascade, and the
        successors of a gate re-verify dispatch), the three ``VerifyDispatcher.run_inflight_verify`` abort triggers
        (sole-waiter abandon, operator halt, dead-verify no-progress),
        ``VerifyDispatcher.run_inflight_verify``'s ``finally`` orphan guard (task 3043), which
        reaps the inner verify task on any exit route the three abort triggers
        do not cover (in practice: external cancellation), and the reap of a
        verify interrupted mid-run in :func:`_run_verify_reaped`, serving a
        train's verify (``_TrainVerifyHost.run_verify``, task 6160), and
        :meth:`_teardown_parked_gate` (task 6155), which passes no lease
        because a parked gate runs nothing remote (task 8525).

        ORDER IS LOAD-BEARING, and sole-callership is what now guarantees it.
        The remote cancel must fire while ``_inflight_request_id`` is still
        live: the verify coroutine's finally clause clears it when the
        coroutine is cancelled, which makes a subsequent ``cancel_verify()`` a
        silent no-op and leaks an orphaned remote verify-merge process (see
        :meth:`_abort_remote_verify`, and ``VerifyRunner.cancel_verify``'s
        no-op branch). Previously this was a prose contract re-typed at six
        sites; because this helper always cancels AFTER aborting, a caller that
        cannot abort on its own can no longer get the order wrong.

        Both steps no-op independently when their argument is ``None``, so no
        caller has to branch: ``lease is None`` skips only the remote abort,
        ``verify_task is None`` skips only the cancel-and-reap. The
        ``await verify_task`` is unconditionally suppressed — a verify that
        died with an exception must not derail the teardown.

        *shutdown_defensive* (keyword-only) covers the one genuine per-site
        difference. On the ``stop()`` drain paths a SIGTERM-driven
        ``CancelledError`` out of the remote abort must NOT abort the drain
        loop, so the abort is wrapped in ``contextlib.suppress(BaseException)``.
        The default deliberately lets it PROPAGATE: at the head-failure cascade
        a ``CancelledError`` stopping the verifier loop is correct behaviour,
        and flattening the flag either way would be a silent behaviour change
        on one path or the other.

        CAVEAT — a PROPAGATING abort SKIPS the local reap. On the default path
        the cancel-and-reap below never runs, so *verify_task* is left live;
        the two steps only no-op independently for their ``None`` cases, not
        for this one. That is deliberately the pre-extraction behaviour of
        the original six sites (none wrapped the abort in ``try/finally``
        either), and it is narrow in practice: :meth:`_abort_remote_verify`
        swallows ``Exception`` itself, so only a ``BaseException`` — in
        practice a ``CancelledError`` delivered because THIS coroutine is
        already being torn down — can escape. Who reaps then: at the cascade
        the entry is still on ``_inflight``, so ``stop()``'s ``_inflight``
        drain tears it down (shutdown-defensive, so it cannot itself be
        derailed the same way); at the
        three ``VerifyDispatcher.run_inflight_verify`` triggers the escaping error is this
        coroutine's own cancellation, so the nested ``run_post_merge_verify``
        future it owns unwinds with the teardown that delivered it.

        Task 3204 considered making the reap unconditional HERE and did not,
        because it would add an ``await`` to a ``finally`` on a
        cancellation-unwind path — a behaviour change on exactly the paths
        that refactor promised to leave alone. **Task 3043 deliberately
        reversed that call — but at the CALLER, not here.** Reify 2026-07-25
        proved the gap was not theoretical: external cancellation left the
        inner ``run_post_merge_verify`` running against a down host and its
        ``RunnerUnavailable`` unretrieved (``Task-350``), stranding the host
        out of the verify pool. The unconditional reap therefore lives in
        :meth:`VerifyDispatcher.run_inflight_verify`'s own ``finally``, which owns that inner
        task, rather than in this shared helper — so the five sites 3204
        promised not to disturb still get exactly the pre-extraction
        behaviour, and only the one coroutine that can actually orphan a task
        pays for the guarantee. It is safe there because the guard is
        additive (the three abort branches already reaped, so it no-ops for
        them), never returns or raises (a ``return`` would swallow an
        in-flight ``CancelledError``), and BOUNDS its await with
        ``ORPHAN_REAP_TIMEOUT_SECS`` so a slow inner unwind cannot wedge the
        canceller.

        Deliberately NOT owned here: each site's ``not verify_task.done()``
        guard. Sites 1 and 2 have one and the cascade deliberately does not, so
        a helper-internal ``done()`` check would silently stop the cascade
        firing its remote abort for an already-completed verify task — and at
        the ``stop()`` finalizing-head site that condition gates the whole
        block (future resolution, retirement, worktree, lease, permit), not
        just the teardown. The worktree / lease / permit releases that follow
        the teardown at several sites are likewise left in place: they differ
        in both order and content between sites.
        """
        if cancel is not None and verify_task is not None and not verify_task.done():
            self._emit_verify_cancelled(task_id, cancel)
        if lease is not None:
            if shutdown_defensive:
                with contextlib.suppress(BaseException):
                    await self._abort_remote_verify(lease, task_id)
            else:
                await self._abort_remote_verify(lease, task_id)
        if verify_task is not None:
            verify_task.cancel()
            with contextlib.suppress(BaseException):
                await verify_task

    async def _abort_remote_verify(self, lease: Any, task_id: str) -> None:
        """Fire remote cancel-verify while *_inflight_request_id* is still live.

        Call only through :meth:`_teardown_verify_task`, which owns the
        must-abort-BEFORE-``verify_task.cancel()`` ordering and the rationale
        for it. The verify coroutine's finally clause (verify_runner.py:799)
        clears ``_inflight_request_id`` when the coroutine is cancelled, which
        makes a subsequent ``cancel_verify()`` a no-op (verify_runner.py:814).

        Guards:
        - No-op for local leases (LocalRunner has no ``cancel_verify`` method).
        - Logs a warning on non-zero return code or unexpected exception so
          orphaned remote verify-merge processes are visible in logs for
          diagnosis, while never blocking the load-bearing abort return.
        """
        if not lease.is_local:
            try:
                rc = await lease.runner.cancel_verify()
                if rc:
                    logger.warning(
                        'Task %s: remote cancel_verify returned rc=%d '
                        '(remote verify-merge process may be orphaned)',
                        task_id, rc,
                    )
            except Exception as exc:
                logger.warning(
                    'Task %s: remote cancel_verify raised (remote verify-merge '
                    'process may be orphaned): %s',
                    task_id, exc,
                )

    async def _post_submit_tasks(self, arguments_list: list[dict]) -> None:
        """Fire-and-forget: POST all submit_task calls to the fused-memory MCP.

        Worker-side mirror of ``orchestrator/workflow.py::TaskWorkflow._post_submit_tasks``
        (task 2564) — a single shared client from ``shared.mcp_post.open_mcp_client``
        for the whole batch so only one TCP connection pool is opened regardless
        of how many tasks are being submitted.  Per-POST exceptions are caught
        and logged as warnings so a failure on one submission does not abort
        the rest.

        None-safe: no-ops when ``self._mcp`` is ``None`` (every bare-worker
        test constructor and any harness that hasn't wired an MCP client).
        """
        if self._mcp is None:
            return
        try:
            async with open_mcp_client() as client:
                for arguments in arguments_list:
                    try:
                        await post_mcp_tool_call(
                            client,
                            self._mcp.url,
                            'submit_task',
                            arguments,
                            context='main-health fix task submit',
                        )
                    except Exception as exc:
                        logger.warning(
                            'Failed to submit main-health fix task '
                            '(fire-and-forget): %s',
                            exc,
                        )
        except Exception as exc:
            logger.warning(
                'Failed to open HTTP client for main-health fix task '
                'submits: %s',
                exc,
            )

    async def _spawn_main_health_fix_task(
        self, req: MergeRequest, brk: MainBreak, esc_id: str,
    ) -> str | None:
        """Give *brk* its HIGH-lane auto-heal fix task; its id, or None on the fire-and-forget fallback.

        Worker-side mirror of ``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._spawn_main_health_fix_task``.
        With a task store wired, the shared filer adopts an open owner of the
        signature or files one under its lock (task 5471).  Without one, the
        task is POSTed fire-and-forget in ``self._background_tasks``, drained
        on shutdown.
        """
        if self.main_fix_filer is not None:
            owner = await self.main_fix_filer.ensure(
                brk, project_root=str(req.config.project_root),
                spawn_context=FixSpawnContext.AUTO_HEAL, escalation_id=esc_id,
            )
            return owner.task_id
        arguments = build_main_fix_task_arguments(
            brk,
            project_root=str(req.config.project_root),
            spawn_context=FixSpawnContext.AUTO_HEAL,
            escalation_id=esc_id,
        )
        try:
            task = asyncio.create_task(
                self._post_submit_tasks([arguments]),
                name=f'spawn_fix_main_{req.task_id}',
            )
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)
        except Exception as exc:
            logger.warning(
                'Task %s: failed to spawn main-health fix task: %s',
                req.task_id, exc,
            )
        return None

    async def _escalate_owned_main_break(
        self,
        req: MergeRequest,
        outcome: MergeOutcome,
        brk: MainBreak,
        *,
        otherwise: MainHealthNextAction,
    ) -> str | None:
        """Ensure *brk*'s fix-main task, file the escalation naming it, and return its id.

        *otherwise* is the next action when no task could be ensured.
        """
        owner = await ensure_main_fix_owner(
            self.main_fix_filer, brk, project_root=str(req.config.project_root),
        )
        file_main_health_escalation(
            self._escalation_queue, req, outcome,
            suggested_action=owner.next_action(otherwise),
            detail=owner.escalation_detail(outcome.reason),
        )
        return owner.task_id

    async def _auto_heal_main_health_deferred(
        self, outcome: MergeOutcome, req: MergeRequest,
    ) -> str | None:
        """Worker-side auto-heal for a confirmed deferred main-health break (task 2564).

        Returns the id of the fix task it ensured on every branch, None when none could be
        ensured; the known-red book's PROBE arm records it as the break's owner (task 12439).

        Mirrors ``TaskWorkflow._auto_heal_main_health`` in full: branch (d)
        non-mechanical / no escalation_queue and branch (e) attempt-cap each
        ensure a fix-main task (task 5471) and file an escalation naming it;
        branch (idempotency) lane-already-halted adopts this signature's
        owner (its in-flight heal, folding into the halt owner) or files one;
        the (a) happy path records the attempt, halts the 'normal'
        lane, submits/folds the dedup'd halt-owner escalation, registers
        lane-halt ownership, and spawns a HIGH-lane fix task.  Called from the
        deferred main-health probe (:func:`_run_deferred_main_health_probe`,
        via the ``auto_heal`` callback on :class:`MainHealthProbeHandles`)
        once it confirms a still-fresh pre-existing break — this is the ONLY
        production path that can reach a main-health-red outcome, since the
        provisional outcome returned to the caller is always task-fault (see
        :func:`run_post_merge_verify`'s DEFERRED-mode docstring), so
        ``TaskWorkflow._auto_heal_main_health`` (which keys off
        ``MAIN_HEALTH_RED_REASON_PREFIX``) never fires for it.

        Unlike ``TaskWorkflow._auto_heal_main_health`` there is no
        ``merge_worker is None`` guard — ``self`` (the
        :class:`SpeculativeMergeWorker`) already owns every auto-heal
        primitive directly (``auto_heal_registry``, ``halt_lane``, etc.), so
        that branch collapses into the non-mechanical / no-queue check.
        """
        brk = MainBreak.of_outcome(outcome)

        # Branch (d): non-mechanical, or no escalation_queue (cannot register
        # a halt-owner → unhalt_lanes_owned_by can never match → the 'normal'
        # lane would stay halted permanently → livelock).  No halt/spawn.
        if not is_auto_heal_eligible(brk.category, brk.cause_hint) or self._escalation_queue is None:
            return await self._escalate_owned_main_break(
                req, outcome, brk, otherwise=MainHealthNextAction.NO_FIX_OWNER,
            )

        sig = brk.signature

        # Branch (e): attempt cap reached — genuine re-break after a prior
        # heal.  Only fires when the lane is NOT currently halted; an
        # in-flight auto-heal (lane already halted) is the idempotency
        # branch below, not a re-break loop.
        if (
            self.auto_heal_registry.attempts(sig) >= MAIN_HEALTH_AUTO_HEAL_MAX_ATTEMPTS
            and not self.is_lane_halted('normal')
        ):
            return await self._escalate_owned_main_break(
                req, outcome, brk, otherwise=MainHealthNextAction.AUTO_HEAL_EXHAUSTED,
            )

        # Branch (idempotency): the lane is already halted.  No second
        # attempt/halt/spawn; the break is owned by whatever task owns its
        # signature — this signature's in-flight heal, whose halt-owner
        # escalation this folds into, or a fix-main task filed for it now.
        if self.is_lane_halted('normal'):
            owner = await ensure_main_fix_owner(
                self.main_fix_filer, brk, project_root=str(req.config.project_root),
            )
            file_main_health_escalation(
                self._escalation_queue, req, outcome,
                suggested_action=owner.behind_halt_action(
                    heal_attempted=self.auto_heal_registry.attempts(sig) > 0,
                ),
                detail=owner.escalation_detail(outcome.reason),
            )
            return owner.task_id

        esc_id = file_main_health_escalation(
            self._escalation_queue, req, outcome,
            suggested_action=MainHealthNextAction.AUTO_HEAL_IN_FLIGHT,
        )

        # Branch (a): happy path — record attempt, halt lane, register
        # owner, spawn fix.
        self.auto_heal_registry.record_attempt(sig)
        self.halt_lane(
            'normal',
            f'main-health auto-heal in flight (task {req.task_id})',
        )
        if esc_id:
            self.set_lane_halt_owner('normal', esc_id)

        return await self._spawn_main_health_fix_task(req, brk, esc_id or '')

    def _next_contended_lease_cap_out(self) -> int:
        """Count one more terminal contended-lane cap-out and return its ordinal."""
        self._contended_lease_cap_outs += 1
        return self._contended_lease_cap_outs

    def _clear_contended_lease_streak(self, task_id: str) -> None:
        """Close out a task's contended-lane defer streak (task 3003 amend).

        Pops all THREE per-task streak dicts in lockstep.  They are only
        meaningful together: a surviving ``_contended_lease_first_defer_at``
        without its counter would make a much later, unrelated streak cap out
        terminally on its very first defer, and a surviving
        ``_contended_lease_last_defer_at`` would mis-date the next streak's
        staleness check.  Routing every reset through one method is what
        guarantees that — the three call sites that previously popped two dicts
        by hand were one edit away from drifting apart.

        Called from every exit that proves the streak is over: a verify that
        actually ran (pass, fail, or generic error), the terminal cap, and every
        NON-defer exit from :meth:`VerifyDispatcher.run_inflight_verify` — a dropped request, an
        operator-halt requeue, a dead-verify abort or its busy-loop cap, and a
        remote-runner-unavailable re-dispatch.  None of those is lane
        contention, so none of them may leave a streak open behind it.
        Idempotent: popping an absent task_id is a no-op.
        """
        self._contended_lease_requeues.pop(task_id, None)
        self._contended_lease_first_defer_at.pop(task_id, None)
        self._contended_lease_last_defer_at.pop(task_id, None)

    async def _void_and_remerge(
        self,
        entry: InflightEntry,
        item: SpeculativeItem,
        dead_link: str,
        vr: InflightVerifyResult | None,
        main_sha: str,
    ) -> bool:
        """VOID a dead-based verdict at adoption time and re-merge it (INV-3).

        Shared by the FAIL and PASS adoption paths in :meth:`_finalize_inflight`
        (PRD plans/merge-verdict-integrity-prd.md leaf γ, §1 INV-3).  A verdict —
        pass or fail — whose base is a DEAD commit (named by *dead_link*, the
        non-None result of :meth:`_chain_dead_link`) describes a tree that will
        never be on main, so it is neither adopted as a task block NOR advanced
        onto main.  Clean the verified worktree, emit ``verdict_voided`` naming
        *dead_link*, record the voided verdict's own merge commit dead (so a
        follower stacked on it is caught at its next dispatch even when no
        head-failure cascade runs; parity with the dispatch-time void, task
        2885), re-merge the item onto its claimed base with the entry's permit
        (plans/merge-lane-policy-prd.md D1), and re-park it on
        the redispatch park for a fresh verify.  The request is left UNRESOLVED — a
        dead-base FAIL never blocks the task, and (because the re-merge re-anchors
        base_sha on main or a live tip, neither in the dead set) a subsequent GENUINE
        failure IS adopted normally, so voiding is one-shot and
        cannot livelock.

        Mirrors the RUNNER_UNAVAILABLE remerge→REDISPATCH_PARKED template (the
        registry FINALIZING→MERGING→REDISPATCH_PARKED hops keep the lifecycle
        registry reconciled).  Always returns ``False`` (main not advanced); the
        caller sets ``_n_failed_val = False`` (a voided item is NOT a failure).
        The head-failure cascade still fires on that False, so the downstream
        ``_inflight`` entries die in it and are never a re-anchor tip.
        """
        req = item.request
        # Clean the verified worktree — vr.merge_wt for a real verify; the
        # verify_task=None compat shim carries the worktree on the entry.
        _wt = vr.merge_wt if vr is not None else entry.merge_wt
        _spec_warm = vr.spec_warm if vr is not None else False
        if _wt is not None:
            await self._release_or_cleanup(_wt, spec_warm=_spec_warm)
        doomed = self._cascade_doomed_commits()
        claim = self._claim_with_entry_permit(entry, main_sha, doomed=doomed)
        self._emit_dead_base_discard(
            req, item, dead_link, point=VoidPoint.ADOPTION, anchor=claim.anchor,
        )
        self._note_transition(
            req.request_id, ItemLifecycleState.FINALIZING,
            ItemLifecycleState.MERGING, live_obj=entry,
        )
        self._record_item_commit_dead(item, DeadBaseSite.ADOPTION_VOID, doomed=doomed)
        # Re-anchor on the live frontier tip, else main: plans/merge-lane-policy-prd.md D1.
        _remerged = await self._remerge_built_item(item, claim=claim)
        self._note_transition(
            req.request_id, ItemLifecycleState.MERGING,
            ItemLifecycleState.REDISPATCH_PARKED, live_obj=_remerged,
        )
        self._intake.request_redispatch(_remerged, front=True)
        return False

    def _entries_ahead_of(self, entry: InflightEntry) -> tuple[InflightEntry, ...]:
        """The entries that land before *entry*, oldest first: the head popped
        for finalize, then the deque up to *entry*; () when *entry* is not on
        the deque."""
        position = next((at for at, e in enumerate(self._inflight) if e is entry), None)
        if position is None:
            return ()
        head = self._finalizing_head_entry()
        popped = () if head is None or head is entry else (head,)
        return (*popped, *itertools.islice(self._inflight, position))

    async def _adopt_contained_entries(
        self, slot: InflightEntrySlot | None, vouch: Vouch,
    ) -> tuple[InflightEntry, ...]:
        """Land every in-flight entry ahead that *slot*'s tested tree contains on
        *vouch*, cancelling their verifies (PRD decision #3, task 10995).

        Only while the contained run rests on main, so no member of the tree
        below it left the lane unlanded (task 12922); all or nothing over the
        run (merge_lane/contained_entries.py).  Returns the adopted entries,
        oldest first.
        """
        entry = slot.entry if slot is not None else None
        tree = entry.tree if entry is not None else None
        if entry is None or tree is None or tree.members[0].own:
            return ()
        main_sha = await self._main_sha_or_empty('contained-entry adoption')
        run = contained_entries(tree, self._entries_ahead_of(entry))
        if not run_rests_on_main(tree, run, main_sha):
            return ()
        adopted = entries_to_adopt(run)
        claimed = [
            verify for ahead in adopted
            if (verify := self._claim_for_vouch(ahead, vouch)) is not None
        ]
        if claimed:
            await complete_despite_cancellation(self._cancel_adopted_verifies(claimed, vouch))
        return adopted

    def _claim_for_vouch(self, entry: InflightEntry, vouch: Vouch) -> _ClaimedVerify | None:
        """Mark *entry* to land on *vouch*; the verify it still runs, now this adoption's to end.

        Every claim precedes every teardown, with no await between: a finalize
        parked on a cancelled verify reads the cancellation as adoption only
        through ``vouch``.  The lease leaves the entry, so finalize, the
        head-failure cascade and stop() never release it beside the adoption;
        the task stays, so finalize waits until the verify is reaped.  The
        worktree moves onto the entry and into a fresh handle, so the
        cancelled verify cannot release what the entry lands from and a
        head-failure cascade still can.
        """
        entry.vouch = vouch
        task = entry.verify_task
        if task is None or task.done():
            return None
        held = entry.verify_wt.take() if entry.verify_wt is not None else None
        if held is not None:
            entry.merge_wt = held.merge_wt
            entry.spec_warm = held.spec_warm
            entry.verify_wt = VerifyWorktreeHandle(merge_wt=held.merge_wt, spec_warm=held.spec_warm)
        lease, entry.lease = entry.lease, None
        return _ClaimedVerify(entry, task, lease)

    async def _cancel_adopted_verifies(
        self, claimed: Sequence[_ClaimedVerify], vouch: Vouch,
    ) -> None:
        """End every claimed verify, the whole run even when the adopter is
        cancelled meanwhile: nothing else holds their leases."""
        for verify in claimed:
            await self._cancel_adopted_verify(verify, vouch)

    async def _cancel_adopted_verify(self, claimed: _ClaimedVerify, vouch: Vouch) -> None:
        """Tear an adopted entry's verify down through the sanctioned pair; the
        abort-before-cancel ordering lives in :meth:`_teardown_verify_task`."""
        entry = claimed.entry
        logger.info(
            'Task %s: verify of %s passed and contains it — cancelling its '
            'in-flight verify; it lands on that verdict',
            entry.item.request.task_id, vouch.verdict.request_id,
        )
        await self._teardown_verify_task(
            claimed.lease, claimed.task, entry.item.request.task_id,
            cancel=VerifyCancel.of(VerifyCancelCause.TIP_ADOPTED, entry),
        )
        if entry.verify_task is claimed.task:
            entry.verify_task = None
        await self._cancel_and_release_tracked(claimed.lease)

    async def _land_chain_prefix(
        self,
        entry: InflightEntry,
        head_sha: str,
        verdict: VouchingVerdict | None,
        *,
        tip_coverage: TypecheckCoverage | None = None,
    ) -> tuple[str, int]:
        """Land ``entry.chain.links`` on main, in order, by CAS (task 3186, PRD δ).

        Returns the last sha the walk put on main (*head_sha* when it landed no
        link) and how many links it landed.
        Each link lands on *verdict*, the green tip's or, for an adopted entry,
        the adopting verify's, and names it (tasks 7810, 10995).

        THE link-landing site.  γ (task 3185) built the chain, verified its TIP
        and recorded the verdict, but landed nothing; this is the walk that lands
        a green tip's links, and it runs only from :meth:`_finalize_inflight`'s PASS arm,
        only after chain item #1 is confirmed on main at *head_sha*.

        SOUNDNESS.  ``links`` is a prefix of the members ``build_chain`` was
        given, in land order (``build_chain``'s decision-4 purity), so every
        member's landed tree is a SUBSET of the tip tree that just went green —
        each was verified, cumulatively, by the one verify that passed.  Landing them in that same order, each CASing
        against its PREDECESSOR's merge commit, reproduces on main exactly the
        history the tip was built from.

        DECISION #9 — ABORT, NEVER FAIL.  The walk stops at the FIRST advance
        that does not return ``'advanced'``.  Remaining links are left exactly
        as they were: still buffered, futures unresolved, no ``merge_attempt``
        emitted and no ``MergeOutcome('blocked')`` rendered, so they take their
        ordinary sequential path on a later round.  That silence is
        load-bearing, not laziness: a rendered failure would feed
        ``workflow.py``'s ``consecutive_merge_thrash`` ladder a deterministic
        signature on every deep round — the same false-positive-escalation
        class ``build_chain``'s decision-4 purity guards against upstream, and
        the PRD's "deep fails never feed thrash guard" boundary row.

        The one thing decision #9 does NOT license is swallowing a QUEUE-WIDE
        fault: an advance result in :data:`_HALT_ADVANCE_RESULTS` reports a
        shared main-checkout problem that recurs for every subsequent task, so
        the walk halts on it exactly as the head path does.  Silence is about
        not blaming the LINK.

        THREE ABORT ARMS, ONE DISPOSITION.  A non-``'advanced'`` result, a
        typed ``MergeVerifyLeaseContended``/``MergeVerifyLeaseHeld``, and a
        bare exception all end the same way — the link goes back to its exact
        lane slot via :meth:`MergeIntake.restore_buffered` and the walk stops.
        They differ only in their bookkeeping: the typed pair inherits task
        3003's DEFER classification and moves the shared contended-lane streak
        (:meth:`_advance_contended_lease_streak`), while a bare fault
        deliberately does not, so it cannot consume the budget that exists to
        surface a genuinely wedged lane holder.  None of the three renders a
        ``MergeOutcome``.  The typed arm is written BEFORE the generic one on
        purpose — that ORDER is the opt-in, mirroring merge_queue.py:18109.

        NO PERMITS ARE TOUCHED.  A chain link never acquired a ``SpecPermit`` or
        a ``CapPermit`` — it sat in a lane buffer for the whole round — so this
        walk must never call ``PermitLedger.release`` for it, which asserts on a
        non-live token and would break the structural identity
        ``slot_available + len(live) == depth``.  Retirement runs through
        :meth:`_resolve_or_drop_abandoned` (resolve + ``_retire_item``) alone.

        WHY THE HEAD PATH IS NOT REFACTORED INTO A SHARED HELPER.  The
        merge_queue.py extraction bar asks for a straight factoring or none at
        all, and this is not one: the head path owns a CAS RETRY LOOP, an
        ephemeral/warm ``merge_wt`` to dispose, ``_maybe_schedule_shadow_compare``,
        ``promote_warm_base_if_due``, a ``_GenerationChainContext`` and a
        ``started_monotonic`` — none of which a link has (it has no
        ``RealMergeItem`` at all, only a queued ``MergeRequest`` and a SHA).
        A landed link does tell the drift check, uncounted: the tip link's
        landing is what puts the green tip on main for it to sample (task 11001).  Unifying them would need a flag argument
        per difference, which the local standard rules out.  What IS shared is
        the terminal TRIO itself: ``_journal_landed_then_advance`` →
        ``_finalize_advanced_merge`` → ``_resolve_or_drop_abandoned``, called
        here in the same order and with the same contracts.
        """
        chain = entry.chain
        if chain is None or not chain.links:
            return head_sha, 0

        expected_main = head_sha
        landed = 0
        attribution = LandingAttribution(landed_via_chain=1, vouched_by=verdict)
        for task_id, merge_commit in chain.links:
            taken = self._intake.take_buffered(task_id)
            if taken is None:
                logger.info(
                    'deep chain walk: task %s is no longer buffered — stopping '
                    'after %d link(s); the pipeline owns it elsewhere',
                    task_id, landed,
                )
                break
            _lane, _idx, link_req = taken
            if self._request_abandoned(link_req):
                # Cancelled while the head verified: it must not land, and
                # every later link's tree contains it, so the walk ends here.
                self._intake.restore_buffered(_lane, _idx, link_req)
                break
            # Set the instant the link's future is resolved, which is the point
            # of no return: past it the link is TERMINAL and putting it back in
            # a lane buffer would re-merge an item that already landed.  Every
            # abort arm below therefore restores ONLY while this is False.
            link_resolved = False

            self._landing_link_ids = frozenset({link_req.request_id})
            try:
                # `merge_commit^2` is the branch tip build_chain's `--no-ff` merge
                # incorporated — the same derivation _finalize_advanced_merge
                # prefers, resolved here as well so the write-ahead LandedRow the
                # startup reconciler reads is not blank.
                branch_tip = await _resolve_second_parent(self._git_ops, merge_commit)
                adv_outcome = await _journal_landed_then_advance(
                    self._landed_outbox, self._git_ops,
                    task_id=link_req.task_id,
                    branch_tip_sha=branch_tip,
                    advanced_sha=merge_commit,
                    request_id=link_req.request_id,
                    attribution=attribution,
                    # None, deliberately: see _journal_landed_then_advance's own
                    # note.  A link's tree is the one the tip verdict covered, so
                    # opting out of advance_main's rebase-retry is the point — a
                    # rebased link would land a tree nothing verified.
                    merge_wt=None,
                    branch=link_req.branch.full_name,
                    max_attempts=1,
                    expected_main=expected_main,
                    reverify_on_rebase=True,
                )
                if adv_outcome.result != 'advanced':
                    # Decision #9: STALE-CAS ABORT.  Silent to the QUEUE by
                    # design — no outcome, no event, nothing for the thrash
                    # ladder to eat (see the docstring).  That silence is
                    # exactly why this line is a WARNING rather than the INFO
                    # an "expected race" would otherwise earn: it is the ONLY
                    # operator-visible trace of a short landing, so an
                    # unexplained "landed 1 of 4" has somewhere to be
                    # attributed.  It cannot be noisy at the shipped
                    # `chain_cap=0`, where the walk never runs at all.
                    logger.warning(
                        'deep chain walk: advance for task %s returned %r — '
                        'stopping after %d link(s); the rest stay queued',
                        task_id, adv_outcome.result, landed,
                    )
                    if adv_outcome.result in _HALT_ADVANCE_RESULTS:
                        # Not a per-link race: these codes report a SHARED
                        # main-checkout fault (unresolved conflicts in
                        # project_root's index, an unparkable dirty tree) that
                        # recurs identically for every subsequent task, which is
                        # why the head path halts the queue on them via
                        # _map_advance_failure.  Decision #9's silence is about
                        # not BLAMING the link; it was never a licence to
                        # swallow a queue-wide fault.  halt_for_wip only clears
                        # the lane events, so a double-halt is a no-op.
                        self.halt_for_wip(
                            f'advance_main: {adv_outcome.result} (deep chain)'
                        )
                    self._intake.restore_buffered(_lane, _idx, link_req)
                    break

                landed_sha = adv_outcome.advanced_sha or merge_commit
                outcome = await _finalize_advanced_merge(
                    self._git_ops, link_req, self._event_store,
                    merge_commit_fallback=merge_commit,
                    base_sha=expected_main,
                    # A link has no dispatch stamp — it never dispatched.  None is
                    # forwarded verbatim by _elapsed_ms, so the merge_attempt row
                    # simply carries no duration rather than a fabricated one.
                    started_monotonic=None,
                    cas_retries=self._cas_retries,
                    timeouts=self._post_merge_verify_timeouts,
                    enospc_retries=self._post_merge_verify_enospc_retries,
                    log_label=' (deep chain)',
                    # None, matching trains (PRD D9): γ2 generation auto-chaining
                    # is an equivalence-gate-FAILURE interceptor, and a link that
                    # reaches here was verified as part of the green tip.
                    chain_ctx=None,
                    merged_branch_tip=branch_tip,
                    advanced_sha=adv_outcome.advanced_sha,
                    typecheck_coverage=tip_coverage,
                )
                # Same ONE-per-landed-item unit as the head's stamp, and the same
                # placement rule: before the resolve, because the resolve is what
                # freezes the `merge_finalized` payload.
                outcome = outcome.attributed(attribution)
                # ── CONSERVATION: a chain consumes NO per-item permits ──────
                # This is the link's WHOLE retirement, and the absence below is
                # deliberate: `_resolve_or_drop_abandoned` resolves the future
                # and retires the request_id (best-effort TERMINAL + drop from
                # `_live_items`), and NOTHING releases a permit — because this
                # link never dispatched, so it never acquired a `SpecPermit`
                # or a `CapPermit` to give back.  Only the DISPATCHING item
                # carries `entry.permit`/`item.cap_permit`, and its release
                # stays where it is, in `_finalize_inflight`'s single
                # `finally`, so no walk exit can double-release it.
                #
                # Do NOT add a release here "for symmetry" with the head path.
                # `PermitLedger.release` raises AssertionError on a token it
                # never issued (merge_speculation_controller.py:213-239) — and
                # the `except Exception` below would SWALLOW it, so the damage
                # would show up only as a chain that mysteriously lands one
                # item; releasing the HEAD's token per link instead would
                # over-release the semaphore, lifting `slot_available` above
                # `depth` and licensing more concurrent speculation than the
                # operator configured.  Both are pinned by
                # test_merge_queue_deep_landing.py::TestChainWalkConsumesNoPermits.
                self._resolve_or_drop_abandoned(link_req, outcome)
                link_resolved = True
                landed += 1
                # task 3186 (PRD δ), review fix #2: this link's PREDECESSOR,
                # captured before `expected_main` moves on to become the NEXT
                # link's CAS base.  It is the `base_sha` the on_merge_landed
                # hook below must report — `harness._note_merge_all` runs
                # `git_ops.get_merge_diff_files(base_sha, head_sha)` over that
                # pair, so a degenerate `X..X` range arms every service-restart
                # coordinator with an EMPTY changed-file list and blinds the
                # pipeline-landing tripwire, silently, for every chain-landed
                # link.
                link_base = expected_main
                expected_main = landed_sha

                if outcome.status == 'done':
                    self._note_merge_landing(link_req.request_id)
                    if outcome.merge_sha is not None:
                        self._intake.note_main_sha(outcome.merge_sha)
                    if (
                        outcome.merge_sha is not None
                        and self._on_merge_landed is not None
                    ):
                        try:
                            await self._on_merge_landed(
                                # The PREDECESSOR, matching the head path's
                                # `item.base_sha`.  `adv_outcome.advanced_sha`
                                # is the NEW tip, so it is never a correct base
                                # — the old `or` fallback only ever masked that.
                                link_req.task_id, link_base, outcome.merge_sha,
                            )
                        except Exception:
                            logger.warning(
                                'on_merge_landed hook raised for task %s; ignoring '
                                '(fail-open)', link_req.task_id, exc_info=True,
                            )
                    await self._drift.note_landing(
                        link_req.config, verdict, task_id=link_req.task_id, counted=False,
                    )
            except (MergeVerifyLeaseContended, MergeVerifyLeaseHeld) as exc:
                # TASK 3003's DEFER CLASSIFICATION, INHERITED.  Placed BEFORE
                # the generic arm below — that ORDER is the whole opt-in, the
                # same shape as merge_queue.py:18109.  The lane was
                # unavailable, so the raiser refused to act UNPROTECTED; that
                # is a transient come-back-later, never a verdict about this
                # link.  Rendering it as MergeOutcome('blocked') would produce
                # a DETERMINISTIC reason string, hence an identical
                # merge_outcome_signature every round, which is precisely what
                # tripped workflow.py's consecutive_merge_thrash ladder into
                # false-positive human escalations before 3003.
                #
                # The streak bookkeeping is SHARED with the head path
                # (_advance_contended_lease_streak) so a task that defers
                # alternately on the two paths keeps ONE budget.  The terminal
                # cap-out is deliberately NOT replicated here: the walk is not
                # this link's sole advancer — restoring it hands it back to the
                # ordinary sequential path, whose own defer arm owns the
                # bound.  Capping out here would render the 'blocked' this arm
                # exists to avoid.
                _streak, _elapsed = self._advance_contended_lease_streak(
                    task_id, exc,
                )
                logger.warning(
                    'deep chain walk: merge-verify lane unavailable for task %s '
                    '(%s) — DEFERRING it and stopping after %d link(s) '
                    '(consecutive contended-lane defer #%d, %.0fs into the '
                    'streak); it keeps its queue slot and no outcome is '
                    'rendered', task_id, exc, landed, _streak, _elapsed,
                )
                if not link_resolved:
                    self._intake.restore_buffered(_lane, _idx, link_req)
                break
            except Exception:
                # PER-LINK CONTAINMENT, then STOP.  Contained so one bad link
                # cannot strand the accounting for the prefix that already
                # landed (the head-failure cascade's per-entry containment,
                # merge_queue.py:16240-16260, is the same shape); STOP because
                # the prefix is CONTIGUOUS — skipping this link and landing the
                # next would CAS it against a commit that never reached main.
                #
                # Deliberately NOT counted as lane contention: letting a
                # genuine git fault consume the contended-lane budget would
                # mask the real pathology the streak exists to surface.
                logger.warning(
                    'deep chain walk: task %s raised during its landing — '
                    'stopping after %d link(s); it keeps its queue slot and no '
                    'outcome is rendered', task_id, landed, exc_info=True,
                )
                if not link_resolved:
                    self._intake.restore_buffered(_lane, _idx, link_req)
                break
            finally:
                self._landing_link_ids = frozenset()

        logger.info(
            'deep chain walk: landed %d of %d chained link(s) on top of %s',
            landed, len(chain.links), head_sha[:8],
        )
        self._clear_unlanded_links(chain, landed)
        self._end_chain_reservation(
            entry.item.request.request_id, all_landed=landed == len(chain.links),
        )
        return expected_main, landed

    def _clear_unlanded_links(self, chain: ChainResult, landed: int) -> None:
        """A green batch's links the walk did not land are cleared at the tips it
        merged (plans/merge-pool-batches-prd.md 6.4); a link already resolved is not."""
        unlanded = list(zip(chain.link_request_ids, chain.link_tips, strict=True))[landed:]
        for request_id, tip in unlanded:
            live = self._live_items.get(request_id)
            if live is not None and not _request_of(live).result.done():
                self._batch_state.clear(request_id, tip)

    def _note_outcome(self, request: MergeRequest) -> None:
        """A request's outcome was delivered: the batch state records a landing with its kind."""
        if isinstance(request, GroupMergeRequest):
            return
        self._batch_state.note_outcome(request.request_id, landed=_delivered_landing(request.result))

    def _expire_chain_reservations(self) -> None:
        """Release every chain reservation past its deadline (the WARNING is
        the reservation module's) and record each tip dead.

        The release has already woken the merger. The tip verify keeps running;
        a passing tip's walk lands the still-buffered prefix and stops at the
        first link taken elsewhere.
        """
        for record in self._chain_reservations.expire():
            if record.tip is not None:
                self._record_dead_base(
                    record.tip,
                    killer=DeadBaseKiller(DeadBaseSite.CHAIN_RELEASED, record.owner_task_id),
                )

    def _end_chain_reservation(self, owner_request_id: str, *, all_landed: bool) -> None:
        """End *owner_request_id*'s chain reservation (idempotent).

        A confirmed tip whose links did not all land never reaches main, so it
        is recorded dead (INV-3): anything stacked on it is re-merged at
        dispatch or voided at adoption by the existing machinery.
        """
        record = self._chain_reservations.release(owner_request_id)
        if record is None or record.tip is None or all_landed:
            return
        self._record_dead_base(
            record.tip,
            killer=DeadBaseKiller(DeadBaseSite.CHAIN_RELEASED, record.owner_task_id),
        )

    async def _finalize_landed_by_successor(
        self,
        item: RealMergeItem,
        merge_wt: Path,
        *,
        spec_warm: bool,
        landed_sha: str,
        main_sha: str,
        typecheck_coverage: TypecheckCoverage | None = None,
    ) -> None:
        """Finalize *item* as landed by its own verified commit, which a later landing carried onto main.

        Task 7196 (the "already on main" slice of 6155).  Re-verifying here
        would gate main's own tree.  Main was moved by another item, so the
        landing-side work that belongs to the item that moved it (the chain
        walk, shadow compare, drift check, warm-base refresh, the landed hook)
        is not repeated, and the main-tip cache stays at *main_sha*, never
        regressing to *landed_sha*.
        """
        req = item.request
        logger.info(
            'Task %s: verified merge commit %s is already on main %s; '
            'finalizing as landed without a re-verify',
            req.task_id, landed_sha[:8], main_sha[:8],
        )
        await self._release_or_cleanup(merge_wt, spec_warm=spec_warm)
        outcome = await _finalize_advanced_merge(
            self._git_ops, req, self._event_store,
            merge_commit_fallback=landed_sha,
            base_sha=item.base_sha,
            started_monotonic=item.started_monotonic,
            cas_retries=self._cas_retries,
            timeouts=self._post_merge_verify_timeouts,
            enospc_retries=self._post_merge_verify_enospc_retries,
            log_label=' (already on main)',
            merged_branch_tip=item.merged_branch_tip,
            advanced_sha=landed_sha,
            typecheck_coverage=typecheck_coverage,
        )
        self._resolve_or_drop_abandoned(req, outcome)
        if outcome.status == 'done':
            self._note_merge_landing(req.request_id)
            self._intake.note_main_sha(main_sha)

    async def _own_verify_result(self, entry: InflightEntry) -> InflightVerifyResult | None:
        """*entry*'s own verify result, or None when its PASS is established
        without one (tasks 3186, 10995, 13291).

        None with no verify task (the pre-established compat reading), and
        for an entry that lands on a vouch when its own verify ended without a
        verdict: cancelled by the adoption, or RUNNER_UNAVAILABLE from a host
        lost while the adoption tore it down.  The adopting verdict is then
        this entry's verdict, and it lands from ``entry.merge_wt``.  ``vouch``
        is set before the adoption's cancel and by nothing else, so a
        cancellation of an un-vouched entry is external and propagates.
        DROPPED and REQUEUED are returned as they are: the verify has already
        retired or re-queued the request.
        """
        if entry.verify_task is None:
            return None
        try:
            vr = await entry.verify_task
        except asyncio.CancelledError:
            if not entry.lands_on_vouch:
                raise
            return None
        vouch = entry.vouch
        if vouch is None or vr.status != InflightStatus.RUNNER_UNAVAILABLE:
            return vr
        logger.info(
            'Task %s: its own verify ended runner-unavailable (%s), but verify %s '
            'passed and contains it; it lands on that verdict',
            entry.item.request.task_id, elide_middle(str(vr.reason)), vouch.verdict.request_id,
        )
        return None

    async def _finalize_inflight(self, entry: InflightEntry) -> bool:
        """Run the CAS advance_main + post-advance work for one in-flight item.

        This is the FINALIZE HALF of _verify_and_advance (the VERIFY HALF is
        VerifyDispatcher.run_inflight_verify).  Handles all entry kinds in one flat try/finally:

          PASSTHROUGH   — immediate_outcome (conflict/already_merged/blocked):
                          deliver in submission order (respecting already_delivered),
                          set _n_failed from outcome.status.
          FAIL/skip     — vr.outcome is not None: resolve req, _n_failed=True,
                          then clean merge_wt, return False.
          DROPPED       — sole-waiter abandoned: cancel_and_release, _n_failed=True.
          REQUEUED      — operator halt, a contended-lease defer, or a deep-tip
                          NON-adopting exit (the fail and error arms only, once
                          task 3186's δ made the pass arm adopt; item already
                          back on _queue): cancel_and_release, _n_failed=True.  The
                          flag means "this item did not LAND", not "this item
                          failed" — see the sentinel branch below for why that
                          reading is what makes it correct for all three, and
                          for the per-deep-round cost it implies.

        SENTINEL DISPOSITION (task 3082) — canonical statement; the sentinel
        branch below carries only a pointer back here.

        INVARIANT: a DROPPED or REQUEUED item is NOT finalizing and must never
        be recorded as such. That is why the VERIFYING -> FINALIZING hop sits
        AFTER the sentinel check rather than immediately past the ``await``
        (superseding task 2444's placement, which was necessary but not
        sufficient), and it is what makes the requeue-site ``_note_requeue``
        asymmetry harmless in BOTH directions: a registry left at VERIFYING
        would have the hop record a requeued item as FINALIZING and strand a
        phantom head (see :meth:`_finalizing_head_entry`), while a registry
        already bounced to QUEUED is neither fired-on nor tolerated by
        :meth:`_advance_if_at` and would escalate a rejected transition on
        every dead-verify abort. Below the sentinel check, neither shape
        reaches the hop at all.

        Both sentinel exits also dispose of the entry EXPLICITLY, because
        returning without a disposition leaves this ``InflightEntry`` in
        ``_live_items`` at a non-terminal state — a phantom finalize head for
        the rest of the process lifetime. The two exits get DIFFERENT
        dispositions deliberately:

          · DROPPED  — the sole waiter has gone, so nothing will ever re-enter
            for this request_id: :meth:`_retire_item` (TERMINAL + the
            ``_live_items`` pop) is the only correct end state. The abandon
            site in :meth:`VerifyDispatcher.run_inflight_verify` owns this too, so the call
            here is idempotent defence in depth, symmetric with REQUEUED.
          · REQUEUED — the request is on ``_queue`` and MUST re-enter through
            the drain, so retiring it would strand it in the opposite
            direction (:meth:`MergeIntake.buffer_owned_request` re-registers only when
            current is None, and TERMINAL is neither None nor QUEUED, so it
            would be coalesce-dropped on arrival). Bounce it to QUEUED
            instead, passing ``live_obj=req``.

        The REQUEUED repair is guarded on current == VERIFYING, the ONLY state
        a stranded in-flight requeue can present that also has a legal QUEUED
        edge. The guard is load-bearing, not cosmetic, in two directions: an
        unconditional call would attempt QUEUED -> QUEUED for the normal case
        (requeue site already bounced it), and a merely-not-QUEUED guard would
        fire on a legitimately RACED requeue — the merger loop's speculative
        look-ahead drains and buffers ``_queue`` while this method is suspended
        at ``await entry.verify_task``, so a correctly-wired requeue can already
        read LANE_BUFFERED/MERGING/AWAITING_VERIFY by the time we resume. Both
        would route an illegal edge into :meth:`_note_transition` and re-fire
        the very ``merge_lifecycle_transition_rejected`` escalation this fix
        retires. Defence in depth for a future requeue site that forgets the
        call — NOT a substitute for per-branch symmetry, which every requeue
        site still owns and which is pinned by the on_requeued/_note_requeue
        pairing tests in test_merge_queue_lifecycle_registry.py. A vacated
        entry is skipped: its VERIFYING is a re-dispatch's (task 4582).
          PASS          — vr.outcome is None, or no vr at all (see
                          :meth:`_own_verify_result`): CAS advance_main loop.

        A lease still held at finalize (the head's own verdict, a verdict kept
        on the persistent merge lane, or a pre-verdict exit) and the
        speculation slot are released in the single finally:
          · _cancel_release=True  → cancel_and_release  (DROPPED/REQUEUED,
                                    unless vacated: lease is None; and a gate
                                    re-verify interrupted mid-run, as an
                                    aborted train's lease is)
          · _cancel_release=False → release              (FAIL/PASS)
          · _skip_release=True    → no allocator call    (PASSTHROUGH: lease is None)
        _n_failed is carried in _n_failed_val (None → defer to 'not advanced').

        Returns True iff main was advanced successfully, False otherwise.

        PARKED GATE (task 6155): when the CAS rebases, the gate is launched
        onto ``entry.gate`` and this returns False with nothing released.  The
        caller re-parks the entry at the front of ``_inflight`` and calls again
        once ``entry.pending_task`` is done; that call resumes the CAS without
        re-running anything above it.  A gate that decided a full re-verify
        instead dispatches the head as its rebased commit and returns False
        with ``_inflight`` empty, the successors parked behind it to re-anchor
        on it (task 8525).

        warm_results are taken from vr.warm_results (the per-test map returned
        by VerifyDispatcher.run_inflight_verify) and threaded into _maybe_schedule_shadow_compare,
        restoring the same-candidate warm-vs-cold shadow compare (PRD §10 invariant
        6b).  When verify_task is None (compat shim / pre-established pass) there is
        no vr, so warm_results defaults to {}, matching the pre-refactor behaviour.

        FINALIZE RUNNING (task 3235): ``req.request_id`` sits in
        ``_finalize_running`` from the ``try`` to the top of its ``finally``,
        so a finalize in progress, its post-advance gates included, is never a
        phantom finalize head
        (``merge_lane/finalize_head_liveness.py::assess_finalize_head``).
        """
        item = entry.item
        req = item.request

        advanced = False
        _skip_release = False     # True → no allocator call (passthrough / no lease)
        _cancel_release = False   # True → cancel_and_release; False → release
        _n_failed_val = None      # None → defer to 'not advanced' in finally (PASS path)

        self._finalize_running.add(req.request_id)
        try:
            # ── Resume a head parked on its gate re-verify (task 6155) ───────
            # The prelude below already ran when the head parked, so the
            # resume goes straight back to the CAS.  An interrupted gate leaves
            # through the cancel-release, as it did when it was awaited inline.
            if entry.gate is not None:
                gate, entry.gate = entry.gate, None
                _cancel_release = True
                cleared = await gate.task
                _cancel_release = False
                if isinstance(cleared, ReverifyDispatch):
                    # Re-verifying as a dispatch is not a failure; a refused dispatch is.
                    _n_failed_val = not await self._dispatch_rebased_head(gate)
                    return False
                candidate = await self._candidate_after_gate(entry, gate, cleared)
                if candidate is None:
                    return False
                advanced = await self._advance_candidate(entry, candidate)
                return advanced

            # Finalize-head observability while we await entry.verify_task:
            # MQ-reliability kappa-b (task 2435) deleted the self._finalizing_head
            # field entirely — no assignment is needed here at all.  `entry` was
            # already registered in `_live_items` (at DISPATCHING -> VERIFYING,
            # via _inflight_append) before the caller popped it off self._inflight
            # via popleft(); it stays in `_live_items` untouched by this function
            # until _retire_item eventually removes it.  Being in `_live_items`
            # but absent from `self._inflight` (popped by the caller) is exactly
            # what makes :meth:`_finalizing_head_entry` find `entry` for the whole
            # duration of this call — the invisible finalize-gap window the old
            # field used to cover is now covered for free by registry membership.
            #
            # MQ-reliability kappa (task 2169) / lambda (task 2173): the registry
            # VERIFYING -> FINALIZING hop is deferred to AFTER the verify_task
            # await below, NOT fired here. While entry.verify_task is still
            # awaiting (a wedged/gated verify), the item is genuinely VERIFYING —
            # _finalizing_head_entry()'s phase (via _entry_phase) stays 'verifying'
            # across that await and only becomes 'finalizing' after it returns.
            # Firing the FINALIZING hop here (before the await) would mislabel a
            # wedged verify as finalizing (regression caught by esc-2173-6:
            # test_wedged_verify_is_armed_and_alarmed_then_resolves_cleanly). The hop
            # now fires just past the await AND just past the DROPPED/REQUEUED
            # sentinel check (task 3082 — a dropped/requeued item is not
            # finalizing), before the RU/fail/pass handling (all of which already
            # assume FINALIZING).

            # ── Pre-dispatch sentinels (abandon / operator-halt) ─────────────────────
            # Handled inline in VerifyDispatcher.dispatch: merge_wt already cleaned, req already
            # re-queued (REQUEUED_PREDISPATCH) or result already done (ABANDONED_PREDISPATCH).
            # Nothing to deliver; chain is stale → n_failed=True.
            if entry.status in (InflightStatus.ABANDONED_PREDISPATCH, InflightStatus.REQUEUED_PREDISPATCH):
                _n_failed_val = True
                _skip_release = True  # no lease
                return False

            # ── (b) PASSTHROUGH ─────────────────────────────────────────────
            # immediate_outcome entries (conflict/already_merged/blocked) with no
            # real verify task; deliver in submission order.
            if entry.passthrough_outcome is not None:
                # InflightEntry's shadow invariant (merge_types.py __post_init__)
                # guarantees a passthrough entry always wraps a DecidedItem (task ο).
                assert isinstance(item, DecidedItem)
                if not item.already_delivered and not req.result.done():
                    req.result.set_result(entry.passthrough_outcome)
                # Mirrors original verifier-loop line :6473:
                #   n_failed = item.immediate_outcome.status not in ('done', 'already_merged')
                _n_failed_val = (
                    entry.passthrough_outcome.status not in ('done', 'already_merged')
                )
                _skip_release = True  # passthrough entries have no lease
                # MQ-reliability kappa (task 2169): passthrough never reaches
                # FINALIZING (see the guard above) — retire straight from
                # whatever state it currently holds (DISPATCHING).
                self._retire_item(req.request_id)
                return entry.passthrough_outcome.status in ('done', 'already_merged')

            vr = await self._own_verify_result(entry)

            # ── (c) DROPPED / REQUEUED sentinels ────────────────────────────
            # See this method's docstring, SENTINEL DISPOSITION (task 3082):
            # deliberately ABOVE the VERIFYING -> FINALIZING hop below, because
            # a dropped/requeued item is not finalizing; DROPPED -> retire,
            # REQUEUED -> idempotent bounce to QUEUED, guarded on a non-vacated
            # entry and on VERIFYING so a merger-loop-raced requeue already past
            # QUEUED, or a re-dispatched incarnation, is left alone.
            if vr is not None and vr.status in _VERIFY_SETTLED_STATUSES:
                _cancel_release = True
                # abandon / operator-halt / deep-tip non-adoption → chain stale.
                #
                # THE DEEP-TIP CASE (task 3185 amend, reviewer_comprehensive
                # design): the chain arm's two NON-adopting exits reuse this
                # same REQUEUED sentinel, so a deep round lands here on a red
                # or errored tip once merge_deep.chain_cap > 0 — but no longer
                # on a green one, which task 3186's δ routes to the PASS arm
                # and its CAS walk instead.  `True` is CORRECT for it, and
                # for the identical reason it is correct for an operator halt:
                # the disposition this flag describes is "this item did NOT
                # land", not "this item failed".  A requeued item's merge
                # commit will never be main, so anything a successor merged on
                # top of it is stale and MUST be re-merged.  Marking the chain
                # stale is what forces that; `False` here would let a
                # speculative successor verify against a base that is now
                # garbage.  This is the same conservative reading as
                # `_void_and_remerge`'s `voided != failed` case in reverse:
                # there the item is still a valid candidate, here it is the
                # BASE that is gone.
                #
                # COST, so ζ/η1 can attribute it rather than rediscover it (the
                # PRD boundary row "Tip fail ⇒ chain discarded, zero queue
                # mutation, head path unaffected" describes the CHAIN, not this
                # downstream bookkeeping).  Per deep round, once cap > 0:
                #   * the next speculative dispatch takes the `previous_failed`
                #     branch, discards its already-built speculative merge and
                #     re-merges -- observable 1:1 as a `speculative_discard`
                #     event with reason='previous_failed', correlated with that
                #     round's `chain_items >= 2` merge_verify;
                #   * if downstream entries remain in `_inflight`, the
                #     head-failure cascade fires with `_head_was_requeued`
                #     True, so those verifies are cancelled and their requests
                #     manually requeued (NOT re-merged onto the stale tip) --
                #     again correct, for the same base-is-gone reason.
                # A chained head (alone in the frontier, PRD D5) reaches this
                # branch on a red tip as a slot-2 tip does, and its successors,
                # stacked on its dead chain tip, die in the cascade.
                _n_failed_val = True
                if vr.status == InflightStatus.DROPPED:
                    self._retire_item(req.request_id)
                elif (
                    not entry.vacated
                    and self._lifecycle.current(req.request_id) == ItemLifecycleState.VERIFYING
                ):
                    self._note_requeue(req.request_id, live_obj=req)
                return False

            # K6 (task 12439): a pass over a known red lands only while the book still holds
            # its cover; once an entry cleared it is requeued unblamed, still VERIFYING.
            if vr is not None and vr.outcome is None and not cover_holds(self._known_red, vr.known_red):
                await self._requeue_voided_known_red_pass(entry, vr)
                _cancel_release = True
                _n_failed_val = True
                return False

            # MQ-reliability lambda (task 2173): the verify await has returned, so
            # the item is now genuinely finalizing — fire the VERIFYING -> FINALIZING
            # hop here (deferred from the _finalizing_head assignment above so a
            # wedged verify reads VERIFYING, not FINALIZING). Guarded exactly as
            # before: passthrough / pre-dispatch-sentinel entries already returned
            # above and never reach here, but keep the guard explicit so the legal
            # edge (VERIFYING -> FINALIZING) is never mis-applied to an entry sitting
            # at DISPATCHING/QUEUED. Every path below (RUNNER_UNAVAILABLE's
            # FINALIZING -> MERGING, FAIL/skip, PASS) already assumes FINALIZING as
            # its from-state.
            #
            # task 3082: this hop sits below the DROPPED/REQUEUED sentinel check
            # above, not merely past the `await` — see this method's docstring,
            # SENTINEL DISPOSITION, for why both dispositions of the earlier
            # placement were wrong.
            #
            # task 2852 (SHARPER RCA mr-99585bb8): routed through _advance_if_at
            # instead of a hardcoded-from_state _note_transition call — a
            # double-finalize (this hop firing twice for the same request_id,
            # e.g. a re-entrant/duplicate finalize drive) now reads the
            # registry's CURRENT state first. When it is already past VERIFYING
            # and at one of the four states this method itself documents as
            # reachable here (FINALIZING/MERGING/GATE_REVERIFY/TERMINAL —
            # passed explicitly via `tolerate` below), the second hop
            # coalesces as a benign WARNING no-op instead of hitting
            # IllegalLifecycleTransition and firing a
            # merge_lifecycle_transition_rejected escalation. Any OTHER
            # current state (QUEUED/LANE_BUFFERED/AWAITING_VERIFY/
            # REDISPATCH_PARKED/DISPATCHING — this entry has not even
            # reached verify yet) is NOT in `tolerate` and still escalates:
            # that would be a genuine wiring/ordering bug, not a tolerated
            # duplicate (amendment review, task 2852).
            #
            # Scope note (amendment review, task 2852): only THIS hop is
            # wired through _advance_if_at. The downstream hardcoded-
            # from_state _note_transition calls later in this method (e.g.
            # FINALIZING -> MERGING / MERGING -> REDISPATCH_PARKED in the
            # RUNNER_UNAVAILABLE branch, FINALIZING <-> GATE_REVERIFY in the
            # CAS gate-retry loop) are UNCHANGED. That is safe for the
            # incident this task actually fixes: the SHARPER RCA's twin
            # (a distinct MergeRequest/InflightEntry object sharing a
            # request_id with an already-live original) can no longer reach
            # dispatch/verify/finalize AT ALL — `MergeIntake.buffer_owned_request`
            # (its re-entrant coalesce) now coalesces it at
            # the drain chokepoint, before it is ever buffered, dispatched,
            # or given its own InflightEntry. A second call to
            # `_finalize_inflight` for the SAME entry object happens only for
            # a head parked on its gate re-verify (task 6155), and that call
            # resumes at the CAS, below every hop here, so each still fires
            # once per entry. Should a future change introduce a path that
            # re-runs this prelude for one request_id, the downstream hops
            # would need the same tolerate-aware treatment as this one —
            # flagged here explicitly rather than silently assumed safe.
            if (
                entry.passthrough_outcome is None
                and entry.status not in (
                    InflightStatus.ABANDONED_PREDISPATCH,
                    InflightStatus.REQUEUED_PREDISPATCH,
                )
            ):
                self._advance_if_at(
                    req.request_id, ItemLifecycleState.VERIFYING,
                    ItemLifecycleState.FINALIZING, live_obj=entry,
                    tolerate=frozenset({
                        ItemLifecycleState.FINALIZING,
                        ItemLifecycleState.MERGING,
                        ItemLifecycleState.GATE_REVERIFY,
                        ItemLifecycleState.TERMINAL,
                    }),
                )

            # ── (d) RUNNER_UNAVAILABLE ───────────────────────────────────────
            # Remote runner died.  Quarantine the host (so acquire() skips it)
            # and re-dispatch the item on any free host — degrading gracefully to
            # serial-local rather than stalling.  Not a chain failure: _n_failed
            # stays False (the merge is still a valid candidate; it just needs
            # re-verify on a healthy host).
            #
            # Downstream speculative entries in _inflight correctness:
            # This function returns False, so _verifier_loop's head-failure
            # cascade (`if not _head_advanced and self._inflight:`) fires for
            # any downstream speculative entries.  The cascade cancels each
            # downstream verify task, cleans its worktree, re-merges it against
            # actual main (via _remerge), and front-queues it on the redispatch park in
            # submission order.  After the cascade, _inflight is empty and all
            # re-merged items are on the redispatch park in the correct order.
            # Downstream entries do NOT remain in _inflight with stale commits;
            # the cascade is the correctness mechanism, not the CAS backstop alone.
            if vr is not None and vr.status == InflightStatus.RUNNER_UNAVAILABLE:
                _skip_release = True   # quarantine_and_release handles the lease
                _n_failed_val = False  # not a chain failure
                # The verify normally benched and freed already
                # (_bench_from_verify, task 7266), leaving entry.lease None, so
                # the two lease-guarded calls below are the slot-less fallback.
                if entry.lease is not None and self._host_allocator is not None:
                    await self._host_allocator.quarantine_and_release(entry.lease)
                # ── Unavailability tracker + alarm (tasks 1795, 3043) ──────
                # Record the failure in the per-host streak tracker.  If the
                # streak reaches the configured threshold (or the time-based
                # threshold is exceeded via the reprobe loop) fire a dedup'd
                # L1 'verify_host_unreachable' escalation so an operator is
                # notified.  The dedup guard (has_open_l1) ensures exactly one
                # open alarm per host per downtime episode regardless of how
                # many RU events accumulate.
                #
                # Routed through the HostQuarantine.quarantine_unreachable chokepoint
                # (task 3043) so this path and the two strand paths (orphaned
                # verify task, PARKED-slot release) share ONE implementation of
                # "quarantine implies tracked".  quarantine_and_release above
                # still owns the LEASE/slot; the chokepoint owns the shared
                # quarantine set + tracker + alarm, and adding an
                # already-quarantined name to that set is a no-op.
                if entry.lease is not None:
                    self._host_quarantine.quarantine_unreachable(
                        entry.lease.name,
                        vr.reason or '<unknown>',
                        self._clock.now(),
                        kind=vr.kind,
                        identity=vr.identity,
                    )
                # ── Dispose of the RU'd merge worktree (task 3251) ──────────
                # VerifyDispatcher.run_inflight_verify returns merge_wt UN-cleaned precisely so
                # this chokepoint can dispose of it here, adjacent to the
                # _remerge that allocates its replacement.  It is FULLY
                # RECLAIMED, not merely deregistered: _remerge mints a fresh
                # _merge-<uuid> and never reuses this one, and _record_dead_base
                # four lines below has just declared its merge commit dead, so
                # there is nothing left to hold a worktree slot for.  Without
                # this the path stayed in _owned_merge_worktrees for the life of
                # the process — one stranded entry per RU re-dispatch — where
                # _touch_owned_merge_worktrees re-pinned its ROOT-inode mtime
                # every heartbeat (the liveness signal the disk-scan coalesce arm
                # reads), keep_worktrees exempted it from reaping, and
                # worktree_ledger_violations could not see it (that audit flags
                # only worktrees ABSENT from the ledger).
                #
                # _release_or_cleanup, NOT _cleanup_owned_merge_worktree: that
                # method's own documented selection rule makes this mandatory
                # wherever a spec_warm value is in scope, because the cold arm
                # would `git worktree remove` a pool-owned _spec- lane instead
                # of returning it FREE — remove_merge_worktree_guarded exempts
                # only the persistent merge/offline-deep trees (git_ops.py
                # :9406), so the lane would be destroyed on disk while
                # spec_warm_lane_pool still held it ASSIGNED: a permanently
                # lost slot, strictly worse than the ledger leak fixed here.
                #
                # Reachability, stated honestly (task 3251 amend): today
                # vr.spec_warm CANNOT be True on this path.  The warm swap runs
                # under `if lease.is_local` only, and a LOCAL lease dispatches
                # runner=None, which makes run_post_merge_verify build a
                # LocalRunner-only VerifyRunnerPool — and every
                # RunnerUnavailable raise site is inside RemoteRunner, so no
                # local-lease verify can raise it.
                # REMOTE leases can raise it but skip the warm swap, so their
                # merge_wt is a genuinely cold _merge-<uuid>.  The routing is
                # therefore defensive, and deliberately so: admitting one remote
                # into the local-lease pool (or giving LocalRunner a
                # RunnerUnavailable raise) would make it live with no other
                # edit, and the failure it prevents is unrecoverable.
                # VerifyDispatcher.run_inflight_verify's `except RunnerUnavailable` passes
                # spec_warm=_spec_warm so the flag is truthful if that day
                # comes; that propagation is pinned by
                # test_ru_local_lease_warm_lane_propagates_spec_warm and this
                # branch's routing by
                # test_ru_finalize_releases_warm_spec_lane_instead_of_removing_it.
                #
                # Ordered BEFORE _remerge (and after quarantine_and_release,
                # which is the time-sensitive half): _remerge may return a
                # worktree-less DecidedItem or raise, so disposing afterwards
                # would re-open the leak on exactly those paths.  This restores
                # parity with _void_and_remerge and the FAIL/skip branch, whose
                # disposal lines this one mirrors.  No contextlib.suppress: both
                # arms deregister unconditionally and both git_ops calls are
                # documented never-raise, so a residual directory degrades to an
                # ordinary unregistered orphan the grace-window reaper claims.
                await self._release_or_cleanup(vr.merge_wt, spec_warm=vr.spec_warm)
                # Re-merge onto its claimed base and front-insert into the redispatch park
                # so the item is retried before any newer queue arrivals.
                # The head-failure cascade (fired because this returns False) will
                # handle any downstream entries still in _inflight.
                #
                # MQ-reliability kappa (task 2169): the registry observes
                # MERGING for the duration of the _remerge() call, then the
                # re-merged item lands at REDISPATCH_PARKED — it re-enters the
                # pipeline via the redispatch park for a fresh dispatch attempt rather
                # than returning to FINALIZING/DISPATCHING, mirroring the
                # downstream head-failure cascade's own remerge-then-redispatch
                # shape.
                # INV-3 dangling-edge fix (task 2885 step-10, enforcement (c)):
                # the RU'd item's merge commit is orphaned by this re-merge —
                # record it dead so a straggler stacked on it is caught at
                # dispatch (parity with the head-failure cascade + Mechanism-2
                # discard remerge sites).
                # The entries still in _inflight die in the cascade: no tip.
                _ru_doomed = self._cascade_doomed_commits()
                self._record_item_commit_dead(
                    entry.item, DeadBaseSite.RUNNER_UNAVAILABLE, doomed=_ru_doomed,
                )
                self._note_transition(
                    req.request_id, ItemLifecycleState.FINALIZING,
                    ItemLifecycleState.MERGING, live_obj=entry,
                )
                # Re-anchor on the live frontier tip, else main: plans/merge-lane-policy-prd.md D1.
                _ru_claim = self._claim_with_entry_permit(
                    entry, await self._main_sha_or_empty('RUNNER_UNAVAILABLE re-merge'),
                    doomed=_ru_doomed,
                )
                _remerged_ru = await self._remerge_built_item(entry.item, claim=_ru_claim)
                self._note_transition(
                    req.request_id, ItemLifecycleState.MERGING,
                    ItemLifecycleState.REDISPATCH_PARKED, live_obj=_remerged_ru,
                )
                self._intake.request_redispatch(_remerged_ru, front=True)
                return False

            # task 2359: feed the rolling per-verify FAIL-rate window (a
            # normal pass/fail verify only — DROPPED/REQUEUED/
            # RUNNER_UNAVAILABLE sentinels already returned above and never
            # reach here). A skip (vr.outcome is not None) counts as a
            # non-pass for the flake-suppression heuristic.
            if vr is not None:
                self._record_verify_outcome(vr.outcome is None)

            # ── INV-3 chain-intact enforcement — adoption (PASS or FAIL) ─────
            # (PRD plans/merge-verdict-integrity-prd.md leaf γ, §1 INV-3.)
            # Hoisted to a single point BEFORE both the FAIL adoption branch and
            # the PASS CAS-advance loop so it governs EVERY adoptable verdict.  A
            # verdict — pass OR fail — verified against a DEAD base (a predecessor
            # merge commit that was failed / ejected / superseded / re-merged
            # since verify dispatch; the reify-5260 built-awaiting-host straggler:
            # a 43-min FAIL from an orphaned base blocked its task for ~30h) —
            # describes a tree that will NEVER be on main.  It is PHANTOM: a dead-
            # based FAIL must NEVER block the task and a dead-based PASS must NEVER
            # be advanced onto main.  VOID it via _void_and_remerge (emit
            # verdict_voided, re-merge onto its claimed base, re-park on the redispatch park,
            # leave req UNRESOLVED).  _n_failed_val is False — a merely-voided item
            # is NOT a failure, so it must not spuriously trigger the downstream
            # head-failure cascade off a request that never actually failed.
            #
            # DEPTH-AGNOSTIC: _chain_dead_link returns None for a live deep base
            # (a still-in-flight predecessor's merge_commit is not in the dead
            # set), so a deep multi-merge PASS with an intact chain falls straight
            # through to the normal CAS path — the deep-frontier probe campaign
            # stays unimpeded (PRD §6).
            #
            # Fail-open: a get_main_sha() error (or an empty read) SKIPS the check
            # and proceeds to normal FAIL/PASS adoption — INV-3 must never wedge
            # finalize on the #1-reliability hot path (PRD design decision 4:
            # degrade never).  A void missed here is caught again at the item's
            # next dispatch-time re-check (enforcement point (a)).
            _void_main = await self._main_sha_or_empty('INV-3 adoption check')
            _dead_link = (
                self._adoption_void_link(item, vr, _void_main) if _void_main else None
            )
            if _dead_link is not None:
                _n_failed_val = False  # voided ≠ failed → no false cascade
                return await self._void_and_remerge(entry, item, _dead_link, vr, _void_main)

            # ── (a) FAIL / skip ──────────────────────────────────────────────
            # `not entry.lands_on_vouch` is tasks 3186 and 10995, the
            # "Head-fail + tip-pass" boundary row: this entry's verify came back
            # RED about a tree a green verify's tree CONTAINS, so that verify
            # is the better evidence and this verdict is declined outright
            # — no `MergeOutcome('blocked')` is resolved for it and the prefix
            # behind it is not stranded.  Falls through to the PASS arm, which
            # lands it from :meth:`_landing_worktree`.
            #
            # DEFENSE IN DEPTH (review fix #4): the decline is additionally
            # gated on the outcome NOT having been delivered yet.
            # `entries_to_adopt` refuses a run holding an entry delivered
            # anything but a landing, but this entry's own verify can still
            # deliver between the adopter's claim and the cancel its teardown
            # sends.  Declining a delivered verdict does not un-deliver it: it merely
            # sends the entry to the PASS arm, which advances main and then has
            # its `'done'` silently dropped onto the resolved future.
            #
            # No await sits between this predicate and the resolve; the
            # worktree is released after it, so a containing green that comes
            # later finds the red delivered (task 12922;
            # contained_entries.py::run_rests_on_main).
            _delivered = req.result.done()
            if (
                vr is not None and vr.outcome is not None
                and (not entry.lands_on_vouch or _delivered)
            ):
                # I4 runs.db surface (task 2383 β, step 18): thread the skew
                # attribution verdict into a merge_attempt event so gamma's
                # digest.merge_disposition_counts (task 2384) is non-sentinel
                # on the production path.  MAIN_RED is excluded because it
                # already emitted 'main_health_red' when the outcome was built
                # (see classify_main_health_red, above).
                #
                # Amendment (task 3178 — the separately-reviewed widening the
                # round-2 note below deferred).  Keyed on GATHERED EVIDENCE
                # (`skew_evidence is not None`), deliberately NOT by adding
                # INDETERMINATE to the enum tuple, because that splits two
                # INDETERMINATEs the old blanket exclusion conflated:
                #
                #   * ADJUDICATED — the classifier RAN and cited implicated
                #     landings, but I7/I5 refused to promote them.  A bundle
                #     exists, so a row IS emitted carrying it.
                #   * SKIPPED / FAIL-OPEN — base facts absent so classification
                #     never ran, or the classifier raised (I3).  Nothing
                #     gathered, so NO row — byte-identical to pre-3178, which is
                #     why test_indeterminate_first_attempt_emits_no_disposition
                #     _key survives verbatim and I3's guarantee holds.
                #
                # (Why any of this exists: merge_disposition's module docstring,
                # THE I7 INCIDENT.  Persisting the evidence is the half that
                # makes the next false premise checkable.)
                #
                # Consumer caveat for 2384's digest.merge_disposition_counts: it
                # gains a real DENOMINATOR for the adjudicated-INDETERMINATE
                # bucket, but still has NONE for the skipped/fail-open bucket, so
                # rates over these rows must not be read as covering ALL
                # INDETERMINATE verify failures.  BRANCH_BUG implicates no
                # landings, so its skew_evidence is None and its row's payload
                # stays byte-identical too.
                #
                # Amendment (reviewer_comprehensive, round 3): BRANCH_BUG is
                # the COMMON case whenever the caller supplies dispatch-time
                # base facts (2357), so this guard is not just an
                # INDETERMINATE-vs-not distinction — it introduces a NET-NEW
                # merge_attempt row on the ordinary post-merge-verify-fail
                # path. Before β, the single-task verify-FAILURE finalize
                # branch emitted no merge_attempt row at all; the only other
                # `verify_failed` emit in this module is the train path
                # (~:3686), which is unaffected by this guard. Intended (it
                # is 2384's disposition denominator), but a consumer counting
                # merge_attempt rows or computing latency percentiles
                # (duration_ms is stamped here) over this event kind will see
                # new volume/outliers starting with this task — future
                # readers should not assume the speculative verify-fail path
                # was already emitting these rows pre-β.  Task 3178's widening
                # adds FURTHER volume on the adjudicated-INDETERMINATE path,
                # for the same reason and with the same caveat.
                if vr.outcome.disposition in (
                    MergeFailureDisposition.INTEGRATION_SKEW,
                    MergeFailureDisposition.BRANCH_BUG,
                ) or vr.outcome.skew_evidence is not None:
                    _emit_merge_attempt(
                        self._event_store, req.task_id, OutcomeKind.verify_failed,
                        disposition=vr.outcome.disposition,
                        skew_evidence=vr.outcome.skew_evidence,
                        duration_ms=_elapsed_ms(item.started_monotonic),
                    )
                self._release_red_set_on_block(req, entry, vr.outcome)
                self._resolve_or_drop_abandoned(req, vr.outcome)
                _n_failed_val = True
                await self._release_or_cleanup(vr.merge_wt, spec_warm=vr.spec_warm)
                return False

            # ── PASS: CAS advance_main ───────────────────────────────────────
            # Reached when verify passed (vr.outcome is None), verify_task=None,
            # or a fail verdict was declined above for a vouch.
            # Reached only by falling through the PASSTHROUGH/pre-dispatch returns
            # above, both of which return unconditionally for a DecidedItem-backed
            # entry — item is always a RealMergeItem here (task ο).
            assert isinstance(item, RealMergeItem)
            merge_commit = item.merge_result.merge_commit
            assert merge_commit is not None
            merge_commit = merge_commit.strip()

            # Thread warm_results from the warm-verify path through to
            # _maybe_schedule_shadow_compare so the same-candidate shadow compare
            # fires.  When vr is None (verify_task=None compat path) there is no
            # warm run, so default to {} — matching pre-refactor behaviour.
            _warm_results: dict[str, str] = vr.warm_results if vr is not None else {}

            # Short-circuit: if abandonment landed while verify completed,
            # skip the expensive CAS loop (mirrors _verify_and_advance :6934).
            # Retired as a gate cancelled mid-re-verify is, now that a full
            # gate re-verify is this verify (task 8525).
            if self._request_abandoned(req):
                handed_wt, handed_warm = self._handed_back_worktree(entry, vr)
                await self._release_or_cleanup(handed_wt, spec_warm=handed_warm)
                self._record_abandoned_item(item)
                self._retire_item(req.request_id)
                return False

            async with self._landing_worktree(entry, vr, merge_commit) as landing:
                candidate = LandingCandidate(
                    item=item,
                    cursor=CasCursor.start(
                        merge_commit, verified_on=item.base_sha,
                        spent=max(item.cas_retries, self._landing_retries_spent.get(req.request_id, 0)),
                    ),
                    merge_wt=landing.merge_wt,
                    spec_warm=landing.spec_warm, warm_results=_warm_results,
                    verified_commit=merge_commit,
                    own_verify_passed=own_verify_passed(vr, lands_on_vouch=entry.lands_on_vouch),
                    chain_vouch=chain_links_vouch(vr, entry.vouch),
                    typecheck_coverage=landing_typecheck_coverage(vr, entry.vouch),
                    schedule_dispatch=vr.schedule_dispatch if vr is not None else None,
                    known_red=vr.known_red if vr is not None else None,
                )
                self._note_rebased_head_cleared(entry, candidate)
                # ── Step 5: CAS advance_main ──────────────────────────────
                advanced = await self._advance_candidate(entry, candidate)
            return advanced

        finally:
            self._finalize_running.discard(req.request_id)
            # A head parked on its gate keeps its lease, permit, chain flag
            # and drift base until the call that resumes it ends.
            if entry.gate is None:
                # First, ahead of the awaits below: a raise or cancel there must
                # not leave the links reserved until the deadline (idempotent;
                # a landed chain already ended it).
                self._end_chain_reservation(req.request_id, all_landed=False)
                # Always: release the host lease (unless passthrough / already skipped),
                # release the speculation permit iff one was threaded, and update
                # _n_failed.
                if not _skip_release and entry.lease is not None and self._host_allocator is not None:
                    if _cancel_release:
                        await self._cancel_and_release_tracked(entry.lease)
                    else:
                        await self._host_allocator.release(entry.lease)
                # η: release THROUGH the ledger, guarded by the threaded token
                # rather than was_speculative — ledger.release(None) would
                # AttributeError on `.released`.
                if entry.permit is not None:
                    self._speculation_ledger.release(entry.permit)
                # _n_failed_val is set by non-PASS branches; None means use 'not advanced'
                # (the PASS-path semantics: True when CAS failed, False when advanced).
                self._n_failed = _n_failed_val if _n_failed_val is not None else not advanced
                # MQ-reliability kappa-b (task 2435): no finalize-head clear needed
                # here (self._finalizing_head field deleted) — _finalizing_head_entry()
                # stops finding `entry` the moment a caller retires it from
                # `_live_items` (or, for the RUNNER_UNAVAILABLE re-merge path above,
                # once it transitions off VERIFYING/GATE_REVERIFY/FINALIZING).
                # ι=1894 amend: defensive _drift_base cleanup — idempotent pop that covers
                # all terminal exit paths (blocked/error/halt/wip_halted/cas-exhausted/
                # rebased-gate-failure).  _note_merge_landing and _note_conflict_detected
                # both use pop(key, None), so re-popping an already-cleared entry is a no-op.
                self._drift_base.pop(req.request_id, None)

    async def _advance_candidate(
        self, entry: InflightEntry, candidate: LandingCandidate,
    ) -> bool:
        """CAS-advance main onto *candidate*, retrying a CAS lost to a moved main.

        The loop is ``merge_lane/cas_loop.py``'s, the one trains run, on this
        landing's ports (:class:`_LandingCasPorts`): each lost CAS spends one
        retry of the request's budget and retries against the re-read main.

        Returns True iff main now holds the candidate.  False with
        ``entry.gate`` set means the CAS rebased and the gate re-verify is
        parked on the entry; the next ``_finalize_inflight(entry)`` resumes
        from it with the rebased candidate.
        """
        step = await advance_past_lost_cas(
            _LandingCasPorts.for_landing(self, entry, candidate), candidate.cursor,
            budget=self.MAX_CAS_RETRIES,
        )
        if isinstance(step, CasExhausted):
            await self._block_exhausted_landing(candidate)
            return False
        candidate = candidate.reanchored(step.cursor, docs_superseded=candidate.docs_superseded)
        return await self._settle_advance(entry, candidate, step.advance)

    async def _settle_advance(
        self, entry: InflightEntry, candidate: LandingCandidate, adv_outcome: AdvanceOutcome,
    ) -> bool:
        """Route an advance of *candidate* that did not lose its CAS; True iff it landed."""
        req = candidate.item.request
        result = adv_outcome.result
        if result == 'advanced':
            await self._land_advanced_candidate(
                entry, candidate, adv_outcome.advanced_sha, entry.landing_attribution,
            )
            return True
        if result == 'rebased_pending_reverify':
            return await self._land_rebased_or_park_gate(entry, candidate, adv_outcome)
        abandoned_halt = result in _HALT_ADVANCE_RESULTS and self._request_abandoned(req)
        await self._release_or_cleanup(candidate.merge_wt, spec_warm=candidate.spec_warm)
        if abandoned_halt:
            return False
        outcome = await _map_advance_failure(
            self._git_ops, result,
            task_id=req.task_id,
            merge_commit_fallback=candidate.verified_commit,
            halt=self.halt_for_wip,
            unhalt=self.unhalt_wip,
            cas_retries=self._cas_retries,
            advanced_sha=adv_outcome.advanced_sha,
        )
        # task 2604: route through the unified terminal chokepoint
        # so _retire_item fires (mirrors the 'advanced' and
        # FAIL/skip branches) — a raw set_result() left the registry
        # entry non-terminal in _live_items forever.
        self._resolve_or_drop_abandoned(req, outcome)
        return False

    async def _block_exhausted_landing(self, candidate: LandingCandidate) -> None:
        """*candidate*'s CAS retry budget ran out: release its worktree and block its request."""
        req = candidate.item.request
        logger.warning(
            'Task %s: CAS retry limit exhausted (%d attempts)', req.task_id, self.MAX_CAS_RETRIES,
        )
        await self._release_or_cleanup(candidate.merge_wt, spec_warm=candidate.spec_warm)
        # task 2604: route through the unified terminal chokepoint so
        # _retire_item fires — a raw set_result() left the registry entry
        # non-terminal in _live_items forever.
        self._resolve_or_drop_abandoned(req, MergeOutcome(
            'blocked', reason=cas_exhausted_reason(req.task_id, self.MAX_CAS_RETRIES),
        ))

    async def _land_advanced_candidate(
        self,
        entry: InflightEntry,
        candidate: LandingCandidate,
        advanced_sha: str | None,
        attribution: LandingAttribution,
    ) -> None:
        """Finish a *candidate* the CAS has just put on main: release the commits it
        superseded through docs-class gates, resolve its request carrying the
        *attribution* its write-ahead row journaled, run the post-landing hooks,
        then land the rest of its chain in order."""
        self._dead_base_commits.release_landed_modulo_docs(*candidate.docs_superseded)
        item = candidate.item
        req = item.request
        merge_wt = candidate.merge_wt
        merge_commit = candidate.verified_commit
        _vr_spec_warm = candidate.spec_warm
        _warm_results = dict(candidate.warm_results)
        await self._release_or_cleanup(merge_wt, spec_warm=_vr_spec_warm)
        outcome = await _finalize_advanced_merge(
            self._git_ops, req, self._event_store,
            merge_commit_fallback=merge_commit,
            base_sha=item.base_sha,
            started_monotonic=item.started_monotonic,
            cas_retries=self._cas_retries,
            timeouts=self._post_merge_verify_timeouts,
            enospc_retries=self._post_merge_verify_enospc_retries,
            log_label=' (speculative)',
            chain_ctx=_GenerationChainContext(
                queue=self._queue,
                counts=self._generation_chain_counts,
                max_auto_generations=MAX_AUTO_CHAINED_GENERATIONS,
                maybe_auto_chain_generation=_maybe_auto_chain_generation,
                task_priority=self._task_priority,
            ),
            merged_branch_tip=item.merged_branch_tip,
            advanced_sha=advanced_sha,
            typecheck_coverage=candidate.typecheck_coverage,
        )
        # ── task 3186 (PRD δ), task 7810: the deep verify's yield ──
        # Stamped BEFORE the resolve, because the resolve is what
        # fires `_on_finalized` and therefore what freezes the
        # `merge_finalized` payload η1 reads.  ONE per landed item
        # (never the chain size k, never a position) — the unit is
        # pinned by the committed consumer, see
        # MergeOutcome.landed_via_chain's docstring.  Chain item #1
        # and an entry adopted on a green chain tip both count: the
        # adopted entry's own verify was torn down or declined, so the
        # tip's is the only verify it landed on.  An entry adopted on
        # a non-chain verify (task 10995), like an ordinary sequential
        # landing, keeps the field absent and falls out of the
        # canary's filter.
        outcome = outcome.attributed(attribution)
        self._resolve_or_drop_abandoned(req, outcome)
        if outcome.status == 'done':
            # ι=1894: record clean landing, pop drift base for this req
            self._note_merge_landing(req.request_id)
            # Task 2357 DEFECT 2: refresh the observation-only
            # intake's last-known main SHA cache here too — this land IS the
            # new main tip.  Without this, an idle merger (blocked in
            # _acquire_next_request, the cache's only other write
            # site) leaves snapshot()'s two_layer_invariants() fed a
            # stale SHA while the verifier keeps landing, producing
            # false §5.3 verify-base⊄frozen-tip positives.
            if outcome.merge_sha is not None:
                self._intake.note_main_sha(outcome.merge_sha)
            if (
                outcome.merge_sha is not None
                and self._on_merge_landed is not None
            ):
                try:
                    # PRIMARY in-process trigger for the offline
                    # deep-test lane: harness._note_merge_all fans
                    # out to _note_offline_lane (task 1951, β1).
                    # See the constructor comment above for the
                    # FALLBACK (orchestrator-down landings).
                    await self._on_merge_landed(
                        req.task_id, item.base_sha, outcome.merge_sha
                    )
                except Exception:
                    logger.warning(
                        'on_merge_landed hook raised for task %s; ignoring (fail-open)',
                        req.task_id,
                        exc_info=True,
                    )
            await _maybe_schedule_shadow_compare(
                self, self._git_ops, req, merge_commit,
                warm_results=_warm_results,
                escalation_queue=self._escalation_queue,
                event_store=self._event_store,
                verifier=self._verifier,
            )
            await self._drift.note_landing(
                req.config,
                resting_verdict(
                    attribution, candidate.chain_vouch,
                    VouchingVerdict(req.request_id, merge_commit, entry.verify_host),
                ),
                task_id=req.task_id,
                counted=True,
            )
            # Which landings promote, and when:
            # orchestrator/src/orchestrator/git_ops.py::GitOps::promote_warm_base_if_due.
            decision = await self._git_ops.promote_warm_base_if_due(merge_wt, candidate.built_commit)
            await self._warm_base_pin_alarm.observe(decision, candidate.built_commit)
        # ── task 3186 (PRD δ): THE IN-ORDER CAS WALK ────────────
        # Chain item #1 (this entry) is now on main; I2..Ik follow,
        # in order, on the SAME tip verdict's authority.  Placed
        # after the head's whole success block so the walk can
        # never run against a head that did not actually land.
        # Only `_advance_candidate`'s 'advanced' arm calls this
        # method, so a CAS-failed head never reaches the walk.
        #
        # `entry.chain` is read HERE for the first time — γ wrote
        # the field (in `VerifyDispatcher.dispatch`) and left it write-only
        # precisely for this consumer (`types.py::InflightEntry`).
        last_landed, links_landed = await self._land_chain_prefix(
            entry, advanced_sha or merge_commit, candidate.chain_vouch,
            tip_coverage=candidate.typecheck_coverage,
        )
        # One verdict's landing is one move of main, however many links it carried (task 12427).
        await schedule_record.record_landing(
            req.config,
            schedule_record.ScheduleLanding(
                candidate.schedule_dispatch, tip_commit=last_landed, moved_from=item.base_sha,
                members=1 + links_landed, task_id=req.task_id,
            ),
            event_store=self._event_store, escalation_queue=self._escalation_queue, now=datetime.now(UTC),
        )
        await clear_at_landing(
            self._known_red, candidate.known_red, repo=req.config.project_root, moved_sha=last_landed,
            walk_completed=entry.chain is None or links_landed == len(entry.chain.links),
        )

    async def _land_rebased_or_park_gate(
        self, entry: InflightEntry, candidate: LandingCandidate, adv_outcome: AdvanceOutcome,
    ) -> bool:
        """The CAS rebased *candidate* onto a main that moved under it.

        True when a successor already carried the candidate onto main.
        Otherwise :meth:`_park_gate_or_block_exhausted` either parks the rebased
        tree's gate re-verify on ``entry.gate`` or, when the rebase finds the
        retry budget spent, blocks the request.  Either way this returns False
        with no await after the park, so the caller sees the gate the moment
        this returns.

        The pre-rebase commit is recorded dead before the gate runs. If the
        gate clears it as ``GateClearance.docs_delta``, the commit is released
        again once the rebased head has actually landed
        (:meth:`_land_advanced_candidate`, task 6661), never before: a head
        that never lands must not let a successor carry its commits to main.
        A successor's PASS on a released commit is adopted; its FAIL is still
        voided (:meth:`_adoption_void_link`).
        """
        item = candidate.item
        req = item.request
        current_sha = candidate.cursor.sha
        tip = rebased_tip(adv_outcome, req.task_id)
        if await self._git_ops.is_ancestor_checked(current_sha, tip.rebased_onto) is True:
            await self._finalize_landed_by_successor(
                item, candidate.merge_wt, spec_warm=candidate.spec_warm,
                landed_sha=current_sha, main_sha=tip.rebased_onto,
                typecheck_coverage=candidate.typecheck_coverage,
            )
            return True
        # INV-3 (task 6273): the rebase superseded current_sha; it will never be on main.
        # Only rebased_sha can carry the head's work to main, in every gate arm,
        # so a merger holding current_sha stacks on it (D2).
        self._record_dead_base(
            current_sha, killer=DeadBaseKiller(DeadBaseSite.GATE_REBASED, req.task_id),
            notify_merger=False,
        )
        self._speculation_controller.on_base_invalidated(current_sha, LiveTip(tip.rebased_sha, req))
        await self._park_gate_or_block_exhausted(entry, candidate, tip)
        return False

    async def _park_gate_or_block_exhausted(
        self, entry: InflightEntry, candidate: LandingCandidate, tip: RebasedTip,
    ) -> None:
        """Spend a retry for the rebase to *tip*, then park its gate re-verify on ``entry.gate``.

        A spent budget blocks the request instead: no gate runs and the rebased
        commit is recorded dead.  Nothing is awaited after the park.
        """
        req = candidate.item.request
        opened = open_gate(
            _LandingCasPorts.for_landing(self, entry, candidate), candidate.cursor, tip,
            budget=self.MAX_CAS_RETRIES,
        )
        if isinstance(opened, CasExhausted):
            self._record_unlanded_rebase(tip.rebased_sha, req.task_id)
            await self._block_exhausted_landing(candidate)
            return

        self._note_transition(
            req.request_id, ItemLifecycleState.FINALIZING,
            ItemLifecycleState.GATE_REVERIFY, live_obj=entry,
        )
        entry.gate = PendingGate(
            task=asyncio.create_task(
                _gate_rebased_tip(
                    self, req, candidate.merge_wt, opened.span,
                    verify=functools.partial(self._verify_dispatch.gate_inline_verify, lease=entry.lease),
                    dispatch_reverify=True,
                    # The live ledger, not a copy: dispatch keeps registering
                    # worktrees while this gate runs, and a disk-pressure prune
                    # must spare them.
                    keep_worktrees=self._owned_merge_worktrees,
                ),
                name=f'merge-gate-{req.task_id}',
            ),
            candidate=dataclasses.replace(candidate, cursor=opened.cursor),
            rebased_sha=tip.rebased_sha,
            rebased_onto=tip.rebased_onto,
            started_at=self._clock.now(),
        )

    async def _candidate_after_gate(
        self, entry: InflightEntry, gate: PendingGate, cleared: MergeOutcome | GateClearance,
    ) -> LandingCandidate | None:
        """Turn a finished gate re-verify into the rebased candidate to land.

        None when the request is already resolved: the gate failed, or the
        request was cancelled while it ran.  The rebase already spent its retry
        when the gate was opened (:meth:`_park_gate_or_block_exhausted`).
        """
        candidate = gate.candidate
        req = candidate.item.request
        if isinstance(cleared, MergeOutcome):
            # task 2604: route through the unified terminal
            # chokepoint so _retire_item fires (mirrors the three
            # converted sites and the FAIL/skip branch). A raw
            # req.result.set_result() here left the registry entry
            # non-terminal (GATE_REVERIFY) in _live_items forever —
            # a ghost 'gate_reverify' item surfaced by
            # _finalizing_head_entry()/snapshot() whenever a rebased
            # request failed its post-rebase reverify gate. The
            # chokepoint already performs the not-done guard.
            self._record_unlanded_rebase(gate.rebased_sha, req.task_id)
            self._resolve_or_drop_abandoned(req, cleared)
            return None
        if await self._retire_if_cancelled_during_gate(gate):
            return None
        logger.info(
            'Task %s: gate cleared (%s); advancing with rebased SHA %.8s (retry %d/%d)',
            req.task_id, cleared, gate.rebased_sha, candidate.cursor.spent, self.MAX_CAS_RETRIES,
        )
        cursor = close_gate(
            _LandingCasPorts.for_landing(self, entry, candidate), candidate.cursor, gate.tip, cleared,
        )
        self._note_transition(
            req.request_id, ItemLifecycleState.GATE_REVERIFY,
            ItemLifecycleState.FINALIZING, live_obj=entry,
        )
        # Task 6661: only a docs-class supersession keeps a chain on the old commit
        # intact; any other clearance breaks it, so its successors keep INV-3's void.
        docs_superseded = (
            (*candidate.docs_superseded, candidate.cursor.sha)
            if cleared is GateClearance.docs_delta else ()
        )
        return candidate.reanchored(cursor, docs_superseded=docs_superseded)

    def _note_rebased_head_cleared(self, entry: InflightEntry, candidate: LandingCandidate) -> None:
        """A gate-rebased head's verify passed: record the clearance it advances on.

        The clearance a request advanced on is its ``merge_attempt{gate_retry}``
        row (reverify_gate_decision.py), and a dispatched re-verify is the
        head's own verify, so its PASS writes that row before the CAS, numbered
        by the retries the head carried across its re-dispatch.
        """
        if candidate.item.gate_rebase_of is None:
            return
        _LandingCasPorts.for_landing(self, entry, candidate).record(
            OutcomeKind.gate_retry, attempt=candidate.cursor.spent,
            gate_clearance=GateClearance.reverified,
        )

    async def _retire_if_cancelled_during_gate(self, gate: PendingGate) -> bool:
        """Retire *gate*'s request if it was cancelled while the gate ran; True when it was.

        Main has not moved and no CAS is in flight, so the request leaves as a
        failed gate does: the candidate's worktree is released, its rebased
        commit is recorded dead, and the request leaves the lane.  False leaves
        the request untouched.
        """
        candidate = gate.candidate
        req = candidate.item.request
        if not self._request_abandoned(req):
            return False
        self._record_unlanded_rebase(gate.rebased_sha, req.task_id)
        await self._release_or_cleanup(candidate.merge_wt, spec_warm=candidate.spec_warm)
        self._retire_item(req.request_id)
        return True

    async def _dispatch_rebased_head(self, gate: PendingGate) -> bool:
        """Hand the full re-verify *gate* decided on back to the lane as a dispatch.

        The head is rebuilt on its rebased commit in a fresh merge worktree
        (rebased_head.py::rebased_head_item) and parked at the front of the
        redispatch park, with every in-flight successor torn down and parked
        behind it to re-anchor at its own dispatch (plans/merge-lane-policy-prd.md
        D3).  ``_inflight`` is empty on return, so no head-failure cascade runs.
        The head's task is marked un-chained, so its re-verify covers its own
        rebased tree alone, a dispatch-time re-merge included (D3).  A request
        already alone keeps its alone entry, so a block of its rebased head
        still releases the rest of its red set.

        False when the head did not dispatch: its request was cancelled while
        the gate ran (:meth:`_retire_if_cancelled_during_gate`), or
        :meth:`_rebased_head_worktree` re-queued it.
        The merge-ahead cap permit is taken after the last await, so no
        cancellation strands it, and no await sits between the last park and
        the return.
        """
        candidate = gate.candidate
        req = candidate.item.request
        if await self._retire_if_cancelled_during_gate(gate):
            return False
        merge_wt = await self._rebased_head_worktree(gate)
        if merge_wt is None:
            return False
        successors = await self._repark_gate_successors(gate)
        head = rebased_head_item(
            candidate, rebased_sha=gate.rebased_sha, rebased_onto=gate.rebased_onto,
            merge_wt=merge_wt, cap_permit=self._merge_ahead_ledger.try_acquire(),
        )
        if not self._batch_state.alone(req.request_id):
            self._batch_state.verify_alone(
                [req.request_id], red_set=None, reason=AloneReason.REBASED_HEAD, scanning=False,
            )
        self._note_transition(
            req.request_id, ItemLifecycleState.GATE_REVERIFY,
            ItemLifecycleState.REDISPATCH_PARKED, live_obj=head,
        )
        for parked in reversed([head, *successors]):
            self._intake.request_redispatch(parked, front=True)
        return True

    async def _rebased_head_worktree(self, gate: PendingGate) -> Path | None:
        """A fresh merge worktree at *gate*'s rebased commit; the candidate's tree is released.

        None when it cannot be made (disk pressure, a git lock).  That is a
        transient infra fault, not a verdict, so the request is re-queued to
        merge afresh rather than blocked, and its rebased commit is recorded
        dead.
        """
        candidate = gate.candidate
        req = candidate.item.request
        try:
            merge_wt = await self._git_ops.create_ephemeral_verify_worktree(gate.rebased_sha)
        except Exception:
            logger.warning(
                'Task %s: no worktree for its rebased head %s; re-queued',
                req.task_id, gate.rebased_sha[:8], exc_info=True,
            )
            await self._release_or_cleanup(candidate.merge_wt, spec_warm=candidate.spec_warm)
            self._record_unlanded_rebase(gate.rebased_sha, req.task_id)
            self._requeue_request(req)
            return None
        self._register_owned_merge_worktree(merge_wt)
        await self._release_or_cleanup(candidate.merge_wt, spec_warm=candidate.spec_warm)
        return merge_wt

    @contextlib.asynccontextmanager
    async def _landing_worktree(
        self, entry: InflightEntry, vr: InflightVerifyResult | None, merge_commit: str,
    ) -> AsyncIterator[HeldWorktree]:
        """The worktree *entry* lands from.  For a red verdict declined for a vouch
        this releases what its verify handed back and makes a fresh one at the
        verified commit, released again here if the landing raises (task 13017).

        That red took its own worktree with it
        (``merge_lane/post_merge_verify.py::_PostMergeVerify``).
        """
        handed_wt, handed_warm = self._handed_back_worktree(entry, vr)
        if vr is None or vr.outcome is None:
            assert handed_wt is not None
            yield HeldWorktree(handed_wt, handed_warm)
            return
        await self._release_or_cleanup(handed_wt, spec_warm=handed_warm)
        fresh = await self._git_ops.create_ephemeral_verify_worktree(merge_commit)
        self._register_owned_merge_worktree(fresh)
        try:
            yield HeldWorktree(fresh, spec_warm=False)
        except BaseException:
            await self._cleanup_owned_merge_worktree(fresh)
            raise

    @staticmethod
    def _handed_back_worktree(
        entry: InflightEntry, vr: InflightVerifyResult | None,
    ) -> tuple[Path | None, bool]:
        """The worktree *entry*'s verify handed back and its warmth; with no
        *vr*, what ``_claim_for_vouch`` published onto the entry (tasks 3186, 10995)."""
        if vr is None:
            return entry.merge_wt, entry.spec_warm
        return vr.merge_wt, vr.spec_warm

    def _record_unlanded_rebase(self, rebased_sha: str, task_id: str) -> None:
        """Task *task_id*'s gated head leaves the lane without landing *rebased_sha*: it is dead.

        :meth:`_land_rebased_or_park_gate` pointed the merger at that commit
        (D2), so the merger is told, rather than left stacking on a commit
        that will never reach main.
        """
        self._record_dead_base(
            rebased_sha, killer=DeadBaseKiller(DeadBaseSite.GATE_UNLANDED, task_id),
        )

    @staticmethod
    def _abandoned_build_site(item: SpeculativeItem) -> DeadBaseSite:
        """The killer an abandoned build's commit is recorded under: GATE_UNLANDED
        for a dispatched rebased head, whose commit is the merger's tip (D2),
        ABANDONED for any other build."""
        if isinstance(item, RealMergeItem) and item.gate_rebase_of is not None:
            return DeadBaseSite.GATE_UNLANDED
        return DeadBaseSite.ABANDONED

    def _record_abandoned_item(self, item: SpeculativeItem) -> None:
        """*item*'s request was abandoned, so the commit it built will never land.

        Recorded dead under :meth:`_abandoned_build_site`'s killer, so a
        successor stacked on it is re-merged at its dispatch (INV-3) and a
        merger holding it re-anchors (D2).
        """
        self._record_item_commit_dead(item, self._abandoned_build_site(item))

    async def _repark_gate_successors(self, gate: PendingGate) -> list[SpeculativeItem]:
        """Tear down every in-flight successor of a head re-verified as a dispatch.

        Returns, in order, the items to park behind the head, through
        :meth:`_repark_torn_down_successor` as the head-failure cascade does.
        A successor stacked on the dead chain is parked with its permit and
        re-anchors at its own dispatch.  Any other is re-merged at once; the
        rebased head is not yet a frontier entry, so that re-merge falls to
        main, and its own dispatch re-anchors it on the rebased head.  One whose verify already vacated it is
        dropped: its request is back on the queue, or abandoned.  One whose
        teardown or re-merge raises is resolved blocked, and the rest are
        still parked.
        """
        successors = list(self._inflight)
        self._inflight_clear()
        parked: list[SpeculativeItem] = []
        for entry in successors:
            try:
                item = await self._repark_gate_successor(entry, gate.rebased_onto)
            except (asyncio.CancelledError, KeyboardInterrupt):
                raise
            except BaseException as exc:
                await self._resolve_torn_down_on_error(entry, exc)
                continue
            if item is not None:
                parked.append(item)
        return parked

    async def _repark_gate_successor(
        self, entry: InflightEntry, main_sha: str,
    ) -> SpeculativeItem | None:
        status = await self._tear_down_inflight_entry(entry, VerifyCancelCause.GATE_REANCHOR)
        if _settled_by_own_verify(entry, status):
            await self._discard_entry_merge_wt(entry)
            self._free_entry_permit(entry)
            return None
        return await self._repark_torn_down_successor(
            entry, DeadBaseSite.GATE_REANCHOR, 'gate successor re-merge', main_sha=main_sha,
        )

    async def _repark_torn_down_successor(
        self, entry: InflightEntry, site: DeadBaseSite, reader: str, *, main_sha: str,
    ) -> SpeculativeItem:
        """The item to re-park for torn-down successor *entry*.

        One stacked on a dead base is parked with its permit to re-anchor at
        its own dispatch (plans/merge-lane-policy-prd.md D1 as amended by task
        11002); its worktree is kept for that dispatch's INV-3 re-merge, which
        cleans it.  Any other is re-merged at once, reading main as *reader*.
        """
        if self._chain_dead_link(entry.item, main_sha) is not None:
            return self._park_for_reanchor(entry, site)
        await self._discard_entry_merge_wt(entry)
        return await self._remerge_torn_down_entry(entry, reader, site)

    def _park_for_reanchor(self, entry: InflightEntry, site: DeadBaseSite) -> SpeculativeItem:
        """*entry*'s item, stacked on a dead base and carrying its permit, re-parked
        to re-anchor at its dispatch.

        Its dead base is what makes the dispatch-time INV-3 check re-merge it;
        that check cleans its merge worktree first.  Its own commit is recorded
        dead too, killed at *site*, so a successor stacked on it is caught the
        same way; the merger is re-pointed once the replacement exists.  The
        registry is read dynamically, as :meth:`_remerge_torn_down_entry` reads
        it: a torn-down entry may be VERIFYING or GATE_REVERIFY, never
        FINALIZING, which only the popped head reaches.
        """
        self._record_item_commit_dead(entry.item, site, notify_merger=False)
        item = dataclasses.replace(entry.item, permit=entry.permit)
        entry.permit = None
        rid = item.request.request_id
        from_state = self._lifecycle.current(rid)
        if from_state is not None:
            self._note_transition(
                rid, from_state, ItemLifecycleState.REDISPATCH_PARKED, live_obj=item,
            )
        return item

    async def _discard_entry_merge_wt(self, entry: InflightEntry) -> None:
        if entry.merge_wt is not None:
            with contextlib.suppress(BaseException):
                await self._cleanup_owned_merge_worktree(entry.merge_wt)

    async def _remerge_torn_down_entry(
        self, entry: InflightEntry, reader: str, site: DeadBaseSite,
    ) -> SpeculativeItem:
        """Re-merge torn-down *entry* onto its claimed base; its permit moves to the claim.

        Its old commit is recorded dead first, killed at *site*, so a straggler
        stacked on it is caught at dispatch (task 2885, enforcement (c)).  The registry is read
        dynamically, as :meth:`_note_requeue` does: an unregistered request is
        a silent no-op.  Main is read only after the caller's teardown, so no
        await ever delays a successor's remote cancel.
        """
        self._record_item_commit_dead(entry.item, site)
        rid = entry.item.request.request_id
        from_state = self._lifecycle.current(rid)
        if from_state is not None:
            self._note_transition(rid, from_state, ItemLifecycleState.MERGING, live_obj=entry)
        # Re-anchor on the live frontier tip, else main: plans/merge-lane-policy-prd.md D1.
        claim = self._claim_with_entry_permit(entry, await self._main_sha_or_empty(reader))
        remerged = await self._remerge_built_item(entry.item, claim=claim)
        if from_state is not None:
            self._note_transition(
                rid, ItemLifecycleState.MERGING,
                ItemLifecycleState.REDISPATCH_PARKED, live_obj=remerged,
            )
        return remerged

    async def _resolve_torn_down_on_error(self, entry: InflightEntry, exc: BaseException) -> None:
        """Resolve a successor whose teardown or re-merge raised as blocked (task 1856).

        A lease the teardown already released was cleared, so the chokepoint
        never re-issues a non-idempotent remote cancel; one still set is this
        call's first and only release attempt (task 2160/η).
        """
        logger.exception('Task %s: unexpected cascade error', entry.item.request.task_id)
        await self._resolve_and_release(
            entry, MergeOutcome('blocked', reason=f'Verifier cascade error: {exc}'),
            chain_failed=True,
            cancel_lease=True,
        )

    async def _tear_down_inflight_entry(
        self, entry: InflightEntry, cause: VerifyCancelCause,
    ) -> InflightStatus | None:
        """End *entry*'s verify (cancelled for *cause*), its lease and its chain reservation,
        and give back the worktree a finished verify handed on with a verdict
        no finalize will now consume (task 11485).

        Returns the status the verify had already finished with, if any, so
        a caller can see a REQUEUED request that is back on the queue.  The
        lease is cleared once released: a remote cancel-and-release is not
        idempotent, so an error path must never issue it twice (task 2160/η).
        """
        status: InflightStatus | None = None
        task = entry.verify_task
        try:
            if task is not None:
                # A CancelledError propagates to stop the loop, rather than being
                # suppressed the way the stop() drain paths suppress it.
                await self._teardown_verify_task(
                    entry.lease, task, entry.item.request.task_id,
                    cancel=VerifyCancel.of(cause, entry),
                )
                if task.done() and not task.cancelled():
                    with contextlib.suppress(BaseException):
                        status = getattr(task.result(), 'status', None)
            if entry.lease is not None and self._host_allocator is not None:
                await self._cancel_and_release_tracked(entry.lease)
                entry.lease = None
            await self._release_verify_worktree(entry)
        finally:
            self._end_chain_reservation(entry.item.request.request_id, all_landed=False)
        return status

    async def _release_verify_worktree(self, entry: InflightEntry) -> None:
        """Release the worktree *entry*'s verify still holds, once (see VerifyWorktreeHandle)."""
        held = entry.verify_wt.take() if entry.verify_wt is not None else None
        if held is not None:
            await self._release_or_cleanup(held.merge_wt, spec_warm=held.spec_warm)

    def _frontier_base_commits(self) -> tuple[set[str], set[str]]:
        """The frozen prefix's merge commits, chain tips and gate-rebased heads a
        dispatch may be built on."""
        frozen = self._frozen_inflight_entries()
        stacked_on = {sha for e in frozen for sha in entry_bases(e)}
        rebased_heads = {e.gate.rebased_sha for e in frozen if e.gate is not None}
        rebased_heads |= rebased_head_commits(frozen)
        return stacked_on, rebased_heads

    def _live_tested_trees(self) -> tuple[TestedTree, ...]:
        """The published tested trees of the frozen prefix, a dispatch's possible bases."""
        return tuple(e.tree for e in self._frozen_inflight_entries() if e.tree is not None)

    async def dispatch_parked_rebased_head(
        self,
        request_id: str,
        launch: Callable[[RealMergeItem], Awaitable[InflightEntry | None]],
    ) -> InflightEntry | None:
        """Dispatch *request_id*'s gate-rebased head from the front of the redispatch park.

        The registry follows it REDISPATCH_PARKED -> DISPATCHING -> VERIFYING,
        as a DISPATCH-FILL dispatch's does; *launch* starts its verify in place
        of :meth:`VerifyDispatcher.dispatch`, and the entry is the caller's to finalize.
        None with nothing taken unless the park's front item is that head, and
        None when *launch* returns None.  This is the seam a direct-drive
        harness follows a head through its gate by, without the verifier loop.
        """
        parked = self._intake.pending_redispatch()
        head = parked[0] if parked else None
        if not (
            isinstance(head, RealMergeItem)
            and head.gate_rebase_of is not None
            and head.request.request_id == request_id
        ):
            return None
        self._intake.next_redispatch()
        self._note_transition(
            request_id, ItemLifecycleState.REDISPATCH_PARKED,
            ItemLifecycleState.DISPATCHING, live_obj=head,
        )
        entry = await launch(head)
        if entry is not None:
            self._note_transition(
                request_id, ItemLifecycleState.DISPATCHING,
                ItemLifecycleState.VERIFYING, live_obj=entry,
            )
        return entry

    def _park_undispatched(self, parked: ParkedDispatch, *, front: bool) -> None:
        """Park the item a dispatch that started no verify produced on the redispatch park."""
        item = parked.item
        self._parked_dispatches[parked.reason] += 1
        self._note_transition(
            item.request.request_id, ItemLifecycleState.DISPATCHING,
            ItemLifecycleState.REDISPATCH_PARKED, live_obj=item,
        )
        self._intake.request_redispatch(item, front=front)

    async def _dispatch_deciding(self, item: SpeculativeItem) -> InflightEntry | ParkedDispatch:
        """:meth:`VerifyDispatcher.dispatch`, publishing to a merger held on *item* (task
        7720) what *item*'s successors stack on: the dispatched entry's chain
        tip, else its own commit, which a dispatch-time re-merge replaced
        after the merger queued it. None on a raise, or when the entry built
        no commit. A :class:`ParkedDispatch` return decides nothing, since the
        item dispatches again later.

        The decision is published here, at dispatch, unless the dispatch
        reserved a chain (task 7824). Then its verify task publishes it once
        the build returns and the chain and tested tree are on the entry
        (``VerifyDispatcher._publish_build``); if that task ends first, the
        decision is None."""
        rid = item.request.request_id
        try:
            dispatched = await self._verify_dispatch.dispatch(item)
        except BaseException:
            self._lookahead_hold.decide(rid, None)
            raise
        if isinstance(dispatched, ParkedDispatch):
            return dispatched
        if dispatched.chain_plan is None:
            self._decide_lookahead(dispatched)
        else:
            self._lookahead_hold.decide_on_exit(rid, dispatched.verify_task)
        return dispatched

    def _decide_lookahead(self, entry: InflightEntry | None) -> None:
        """Publish *entry*'s successor base to a merger held on its request."""
        if entry is None:
            return
        self._lookahead_hold.decide(entry.item.request.request_id, entry_successor_base(entry))


# ── MQ-invariants iota (task 1994): resource-audit escalation ───────────────
#
# Module-level function (mirrors merge_request_ledger._alarm_merge_request_stuck,
# which is likewise a bare function rather than a worker method) fired by
# SpeculativeMergeWorker._check_resource_audit once a resource-conservation
# violation (I4 speculation permits/merge-ahead caps, I6 worktree ledger)
# persists across RESOURCE_AUDIT_ESCALATION_STREAK consecutive heartbeats.
# See speculation_accounting_violations / worktree_ledger_violations above
# for what each identity checks.

_RESOURCE_AUDIT_SENTINEL = '__merge_resource_leak__'
"""Fixed dedup sentinel task_id for resource-conservation-audit alarms.

Unlike ``_merge_request_stuck_sentinel`` (parameterized per request_id), this
audit is worker-level, not per-request — there is exactly one open/resolved
L1 at a time for the whole worker's resource-conservation health, so the
sentinel is a single fixed string rather than parameterized.
"""


_RESOURCE_AUDIT_AGE_FIGURE_RE = re.compile(r'\(age \d+(?:\.\d+)?s > grace ')
"""The one VOLATILE figure of a worktree-ledger violation string (task 3203).

Emitted by :meth:`SpeculativeMergeWorker.worktree_ledger_violations`; the
``age`` grows by ``_HEARTBEAT_POLL_S`` on every poll.  Kept module-level and
pre-compiled because :func:`_resource_audit_fingerprint` runs on every
heartbeat.

MATCHES THE AGE ONLY.  The trailing ``' > grace '`` is anchoring context, not
part of what is elided — the substitution puts it back verbatim, so the
``grace`` FIGURE stays in the fingerprint.  An earlier form of this pattern
swallowed the grace figure too, silently contradicting
:func:`_resource_audit_fingerprint`'s documented contract and coalescing away
a mid-episode change to
:attr:`LaneTimingBudgets.worktree_grace_secs` — the
operator would never have seen that the detection floor moved
(reviewer_comprehensive amendment; pinned by
``TestResourceAuditFingerprint``'s grace case).
"""


def _resource_audit_fingerprint(violations: Sequence[str]) -> tuple[str, ...]:
    """Reduce a resource-audit violation set to a stable coalescence key (task 3203).

    Two polls reporting the same underlying condition must produce the SAME
    fingerprint (so :class:`~orchestrator.log_coalesce.ExponentialLogCoalescer`
    coalesces the repeat), and any real change must produce a DIFFERENT one
    (so it re-logs immediately at full detail).

    ONLY THE AGE IS ELIDED.  The ``N`` in ``(age Ns > grace Ms)`` is the
    single figure of a worktree violation that changes every poll purely
    because the clock moved; left in, it would defeat any dedup whatsoever —
    a naive string-set comparison would read every poll as a change and log
    forever, which is exactly the pathology this task removes.  The
    substitution stops at ``' > grace '`` and puts that text back verbatim,
    so ``M`` survives into the key.

    EVERYTHING ELSE IS DELIBERATELY KEPT:

      * the reclaim DISPOSITION suffix — a tree crossing
        :attr:`LaneTimingBudgets.periodic_reap_min_age_secs` flips from
        "scheduled for automatic reclaim" to "reclaim overdue".  That is a
        genuine state transition (the reaper was supposed to have destroyed
        it and did not) and must force an immediate full-detail re-log rather
        than being swallowed mid-backoff.
      * the ``grace`` FIGURE — stable for a given caller, so keeping it costs
        nothing in steady state, while a deployment that moves
        :attr:`LaneTimingBudgets.worktree_grace_secs`
        SHOULD re-log at once: the detection floor moving mid-episode is
        precisely the kind of change an operator reading a coalesced line
        must not have hidden from them.  ``TestResourceAuditFingerprint``'s
        grace case pins this, since the regex once swallowed the figure and
        contradicted this paragraph unnoticed.
      * speculation-accounting strings, which pass through untouched.  Their
        counts (``slot_available(1) + live_permits(0) == 1, expected
        depth=2``) ARE the signal, not noise: a leak that grows from one
        permit to two is new information.

    Sorting makes the result order-independent, so an ``os.scandir``
    reordering its entries is not misread as a change.

    FAIL-SAFE BY CONSTRUCTION.  If ``worktree_ledger_violations``'s format
    ever drifts so this regex stops matching, the age leaks into the
    fingerprint, the fingerprint changes on every poll, and behaviour
    degrades to exactly the pre-3203 log-every-poll cadence — loud and
    over-reporting, never silent and under-reporting.
    ``TestResourceAuditFingerprint`` (test_merge_queue_resource_audit.py)
    pins the normaliser against that emitter's REAL output, so the drift is
    caught by a test first.

    Pure: no I/O, no clock, total (never raises for any string input).  Does
    not touch :meth:`~SpeculativeMergeWorker.worktree_ledger_violations`,
    :meth:`~SpeculativeMergeWorker.speculation_accounting_violations`, or
    :meth:`~SpeculativeMergeWorker.snapshot`.
    """
    return tuple(sorted(
        _RESOURCE_AUDIT_AGE_FIGURE_RE.sub('(age <elided> > grace ', v)
        for v in violations
    ))


def _alarm_resource_audit(
    escalation_queue: Any,
    violations: list[str],
    *,
    event_store: Any = None,
) -> None:
    """Submit a dedup'd L1 escalation for persisting resource-conservation violations.

    Modeled verbatim on
    :func:`orchestrator.merge_lane.request_ledger._alarm_merge_request_stuck`.
    Fires at most ONCE while an L1 escalation is open for
    :data:`_RESOURCE_AUDIT_SENTINEL`. Callers (see
    ``SpeculativeMergeWorker._check_resource_audit``) only invoke this after
    *violations* has persisted across
    ``SpeculativeMergeWorker.RESOURCE_AUDIT_ESCALATION_STREAK`` consecutive
    heartbeats, so a transient/racy leak (see
    ``worktree_ledger_violations``'s grace-window docstring) that
    self-resolves between heartbeats never trips an alarm.

    This is OBSERVATION + ESCALATION only — it never mutates queue/inflight/
    worktree state or halts the pipeline (PRD design decision 4: invariants
    escalate loudly, degrade never).

    * ``level=1`` (L1 blocking).
    * ``category='merge_resource_leak'``
    * ``task_id=_RESOURCE_AUDIT_SENTINEL`` (fixed — one audit per worker, not
      per-request).

    None-safe: returns immediately when *escalation_queue* is None.
    Dedup: returns immediately when an open L1 already exists for the sentinel.

    Args:
        escalation_queue: Live escalation queue or ``None``.
        violations: Non-empty list[str] — the combined output of
            ``SpeculativeMergeWorker.speculation_accounting_violations()``
            and ``SpeculativeMergeWorker.worktree_ledger_violations()``.
        event_store: Optional event store; when provided an
            ``EventType.escalation_created`` event is emitted.
    """
    if escalation_queue is None:
        return

    sentinel = _RESOURCE_AUDIT_SENTINEL

    # Dedup: don't re-alarm while an open L1 already exists.
    if escalation_queue.has_open_l1(sentinel):
        return

    count = len(violations)
    headline = violations[0] if violations else 'unknown violation'
    summary = (
        f'Merge queue resource-conservation audit found {count} '
        f'violation(s) persisting across consecutive heartbeats: {headline!r}'
        + (' (+ more — see detail)' if count > 1 else '')
    )
    detail = (
        'The following resource-conservation invariants (I4 speculation '
        'permits / merge-ahead caps, I6 worktree ledger) have been violated '
        'for multiple consecutive heartbeats:\n\n'
        + '\n'.join(f'- {v}' for v in violations)
        + '\n\n'
        'AUTOMATIC RECLAIM HAS ALREADY FAILED HERE (task 3622). Any worktree '
        'named above has outlived LaneTimingBudgets.periodic_reap_min_age_secs plus at least '
        'RESOURCE_AUDIT_REAP_GRACE_SWEEPS periodic reaper sweeps, so '
        '_maybe_reap_orphaned_merge_worktrees has already had multiple '
        'SCHEDULED opportunities to destroy it and the tree is still on disk '
        '— this is not a leak that is about to clean itself up. (A leak still inside '
        'that reclaim window is logged and censused in '
        "snapshot()['resource_audit'] but deliberately does not escalate.) "
        'Leaked permits/cap slots have no automatic reclaim at all and '
        'escalate from their first persisting heartbeat.\n\n'
        'The orchestrator has NOT halted or mutated any pipeline state — '
        'this is observation-only (PRD design decision 4).'
    )

    esc = Escalation(
        id=escalation_queue.make_id(sentinel),
        task_id=sentinel,
        agent_role='orchestrator-merge-resource-monitor',
        severity='blocking',
        level=1,
        category='merge_resource_leak',
        summary=summary,
        detail=detail,
        suggested_action=(
            "Inspect the merge worker's snapshot()['resource_audit'] key "
            '(speculation_accounting / worktree_ledger sub-lists) to '
            'identify the leaked permit, cap, or worktree; fix the code '
            'path that failed to release it. For a WORKTREE violation, start '
            'by asking why the periodic reaper did not remove it — at least '
            'two scheduled reaper sweeps have come and gone without it '
            'disappearing. THREE known reasons: (1) a still-held verify lease '
            "(remove_merge_worktree_guarded returns 'skipped_lease_held' and "
            'skips the tree regardless of age — look for the lease holder '
            'that never released); (2) a fail-open removal error '
            "(cleanup_merge_worktree logs 'failed for <path> — leaving for a "
            "later sweep' and continues, so grep the orchestrator log for "
            'that line and the exception under it); (3) the sweep never '
            'reached the tree at all — _maybe_reap_orphaned_merge_worktrees '
            'consumes its rate-limit slot (_last_reap_at = now) BEFORE '
            'awaiting the sweep, and _heartbeat_loop bounds that await with '
            'asyncio.wait_for(_reap_sweep_timeout_s, 120s default), so a '
            'timed-out or raising sweep burns an opportunity silently. Under '
            '(3) NEITHER of the first two log lines exists; the line to grep '
            "for is 'merge queue heartbeat: periodic reap failed'. Check (3) "
            'before concluding the removal path itself is broken.'
        ),
    )
    escalation_queue.submit(esc)

    if event_store is not None:
        event_store.emit(
            EventType.escalation_created,
            data={
                'violations': list(violations),
                'count': count,
            },
        )
