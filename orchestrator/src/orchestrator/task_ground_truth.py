"""TaskGroundTruth — the single ground-truth resolver (task 2242, W10-θ1).

PRD ``plans/harness-supervision-prd.md`` §5.4 (TG-1..3; survey findings 2.4 +
4.1, ground-truth half). ``TaskGroundTruth.derive_truth(tid)`` composes the
task's DB row, its live claimant from that row, its git
branch state, its worktree presence, its open escalations, and (for
deterministic tasks) its deploy phase into one frozen ``TruthReport``. A
single module-level ``_RECOVERY`` table then maps a ``TruthReport`` shape to
a ``RecoveryAction`` — see the comment above ``_RECOVERY`` for why this table
is deliberately distinct from W2's ``(from,to,actor)`` status-legality table.

This module delivers the resolver + table + unit tests ONLY. Migrating the
seven harness reconcile sweeps to call ``derive_truth``/``recovery_for``
instead of re-deriving recovery policy themselves is a separate task (θ2).

TG-1 (journal-first branch state) / TG-2 (one classification table) / TG-3
(liveness via the public accessor, not scheduler privates) are implemented
in :meth:`TaskGroundTruth.derive_truth` and :func:`classify_recovery` below.

Task 3533 widened :class:`EscalationRef` with ``severity`` and
``filing_claimant_run_id`` so refs can feed the shared
``escalation.pins.classify_pins`` predicate (spec
``docs/task-escalation-state-spec.md`` S6/E7) without a downstream re-read.
That boolean is now pin-class-aware (task 3541): ``_shape``'s escalation
element is ``classify_pins(...).vetoes_done_flip``, and the recovery/redispatch
half of the same classification is exposed to the sweep-side appliers as
:func:`report_pins_recovery` / :func:`report_pins_blocked_recovery`.
``classify_recovery`` and the ``_RECOVERY`` table itself are unchanged — task
eta rewired the KEY ELEMENT, never the table.

The live claimant is read from the task row alone (task 13140): the claimant
lease (``claimant_lease.py::ClaimantLease``) stamps every hold the
orchestrator process has onto it, best effort; the applier keeps a
process-local veto (``harness.py::Harness._holds_task``). :class:`Claimant`'s ``run_id`` is that row's
``claimant_run_id`` kept verbatim, so :func:`report_pins_recovery` can hand
``escalation.pins`` the report's own resolved identity, and live-vs-dead filer
discrimination is reachable.

Task 3539 added :attr:`RecoveryAction.CONVERT_TO_BLOCKED` and the four
escalation-pinned stranded rows (f)/(i)/(j)/(k) that map to it. It is a
LEGIBILITY action, NOT a recovery: it stops a churning ``in-progress`` row and
names the honest status for "pinned, awaiting a human". The converted task
KEEPS ITS PIN and does not self-heal — its exit is a human, or the shared
``classify_pins`` predicate ceasing to call the record pinning (the record is
resolved, or the orphan-L0 reaper promotes a dead-filer L0 to L1 and a human
consumes it).

That "does not self-heal" property is a statement about a pin OUTSIDE the set
the blocked arm relaxes on — ``orchestrator.recovery_pins.MERGE_REMEDIABLE_ESC_CATEGORIES``
off main, ``ON_MAIN_REMEDIABLE_ESC_CATEGORIES`` on main — and the APPLIER is
what makes it unconditionally true: a row pinned only by a record the blocked
arm relaxes on would be picked straight back up by its upgrade clauses on the
next sweep, so ``Harness._reconcile_one_stranded`` holds those rows at their
pre-3539 LEAVE instead of converting them, asking :func:`report_blocked_arm_would_move`
(amendment pass, review finding #3).
This table cannot express that — it keys on a BOOLEAN ``has_open_escalation``
and stays pure and config-free — which is exactly why the scoping lives with
the two sibling sweep-side clauses rather than here. The escalation veto itself is unchanged (no
new row maps to MARK_DONE); only the silent LEAVE that let the row churn
forever is replaced. Every CONVERT row is keyed ``TaskStatus.IN_PROGRESS``, so
conversion is structurally one-shot, and the ``pending`` / ``merge-deferred``
population stays task 4651's under the 2026-08-24 ownership ruling. This
module stays PURE and config-free: the observe-before-enforce gate lives in the
applier (``Harness._reconcile_one_stranded``, behind
``convert_to_blocked_enforce``), never here.
"""

from __future__ import annotations

import asyncio
import enum
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from escalation.pins import classify_pins
from pydantic import ValidationError
from shared.deploy_state import DeployPhase, DeployState
from shared.task_claimant import CLAIMANT_LIVENESS, carries_claimant, is_stranded_any_status
from shared.task_statuses import TaskStatus

from orchestrator.merge_lane.landed_outbox import MergeProvenance
from orchestrator.recovery_emission import LeaveReason, render_shape
from orchestrator.recovery_pins import (
    records_pin_blocked_done_flip,
    records_pin_blocked_recovery,
    records_pin_recovery,
    records_would_duplicate_a_handoff,
)

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from escalation.queue import EscalationQueue

    from orchestrator.git_ops import GitOps
    from orchestrator.scheduler import Scheduler

logger = logging.getLogger(__name__)

__all__ = [
    'BranchShaSource',
    'BranchState',
    'BranchStateKind',
    'Claimant',
    'EscalationRef',
    'LeaveReason',
    'ON_MAIN_BRANCH_KINDS',
    'RecoveryAction',
    'TaskGroundTruth',
    'TruthReport',
    'classify_recovery',
    'leave_reason',
    'recovery_shape_str',
    'report_blocked_arm_would_move',
    'report_pins_blocked_done_flip',
    'report_pins_blocked_recovery',
    'report_pins_recovery',
    'report_would_duplicate_a_handoff',
]


class BranchStateKind(enum.StrEnum):
    """The four resolvable shapes of a task's branch (PRD §5.4 chart).

    Genuine ``str`` members (mirrors ``shared.task_statuses.TaskStatus`` /
    ``shared.deploy_state.DeployPhase``) so equality against a plain string
    holds without an explicit ``.value``.
    """

    ON_MAIN = 'on_main'
    EXISTS_OFF_MAIN = 'exists_off_main'
    GONE_WITH_MERGE_MARKER = 'gone_with_merge_marker'
    GONE_NO_MARKER = 'gone_no_marker'


class BranchShaSource(enum.StrEnum):
    """Where a :class:`BranchState`'s ``sha`` came from."""

    JOURNAL = 'journal'
    CITATION = 'citation'
    BRANCH_TIP = 'branch_tip'
    MERGE_MARKER = 'merge_marker'


#: The sources whose sha names a landing commit independent of the branch ref.
_LANDING_SHA_SOURCES: frozenset[BranchShaSource] = frozenset({
    BranchShaSource.JOURNAL,
    BranchShaSource.CITATION,
    BranchShaSource.MERGE_MARKER,
})


#: The branch shapes that are evidence the work is ON MAIN.  The one definition
#: behind the blocked arm's MARK_DONE upgrade and the question of whether that
#: upgrade would fire (:func:`report_blocked_arm_would_move`).
ON_MAIN_BRANCH_KINDS: frozenset[BranchStateKind] = frozenset({
    BranchStateKind.ON_MAIN,
    BranchStateKind.GONE_WITH_MERGE_MARKER,
})


class RecoveryAction(enum.StrEnum):
    """The closed vocabulary of recovery actions ``_RECOVERY`` maps to."""

    MARK_DONE_WITH_PROVENANCE = 'mark_done_with_provenance'
    REVERT_TO_PENDING = 'revert_to_pending'
    RE_FILE_ESCALATION = 're_file_escalation'
    #: Task 3539 — a LEGIBILITY action, not a recovery.  Move a churning,
    #: escalation-pinned stranded ``in-progress`` row into the honest resting
    #: status for "pinned, awaiting a human".  It does NOT mean "recovered":
    #: the converted row keeps its pin.  See the module docstring's task-3539
    #: paragraph and the CONVERT rows' comment in ``_RECOVERY``.
    CONVERT_TO_BLOCKED = 'convert_to_blocked'
    LEAVE = 'leave'


@dataclass(frozen=True)
class BranchState:
    """A task's resolved branch state.

    ``sha`` is carried only for the ``on_main`` / ``gone_with_merge_marker``
    variants — ``exists_off_main`` and ``gone_no_marker`` have no associated
    merged sha, so it defaults to ``None`` for those. ``sha_source`` records
    which resolver arm produced ``sha``. ``landing_sha`` is that sha only when
    it names a landing commit independent of the branch ref, because the
    citation-disabled arm's sha is the branch's own tip and proves nothing
    about what landed.
    """

    kind: BranchStateKind
    sha: str | None = None
    sha_source: BranchShaSource | None = None

    def __post_init__(self) -> None:
        if self.sha_source is not None and self.sha is None:
            raise ValueError(
                f'BranchState invariant: sha_source={self.sha_source!r} '
                f'names no sha (kind={self.kind!r})'
            )

    @property
    def landing_sha(self) -> str | None:
        return self.sha if self.sha_source in _LANDING_SHA_SOURCES else None


@dataclass(frozen=True)
class Claimant:
    """The live claimant the task row carries.

    ``run_id`` is the row's ``claimant_run_id`` kept VERBATIM, already composed
    by its writer with ``shared.task_claimant.compose_claimant_run_id``
    (``'{run_id}/{session_id}/pid={owner_pid}'``): a workflow's own identity, or
    the claimant lease's ``claimant_lease.py::lease_claimant_run_id``. CAVEAT:
    that stored value may ITSELF be partial — ``TaskWorkflow`` stamps
    ``compose_claimant_run_id(self._process_run_id or '', ...)``, so a
    harness-less workflow writes ``'/{session_id}/pid={pid}'``. This resolver
    neither detects nor repairs it: ``shared.task_claimant`` ships no parser,
    so a composed value passes through whole. Normalising that PRODUCER is a
    3563 follow-up (ticket ``tkt_0RSGFS860E6VY37A7XH6S9FYCP``).

    A partial identity carries the ``/pid=`` marker, so it PASSES
    ``escalation.pins._norm_id``'s shape guard and then string-mismatches every
    fully composed filing identity, which ``classify_pins`` reads as "a
    DIFFERENT incarnation is live". A format mismatch is not proof the filer is
    dead.
    """

    run_id: str
    heartbeat_at: str | None


@dataclass(frozen=True)
class EscalationRef:
    """A lightweight reference to an open escalation.

    Severity and level must BOTH travel with every escalation reference — a
    predicate that cannot see severity cannot discriminate a pinning record
    from a non-pinning one (spec ``docs/task-escalation-state-spec.md`` S6/E7),
    which is why ``severity`` is carried here rather than re-read downstream.

    ``severity=''`` and ``filing_claimant_run_id=None`` both mean "unknown".
    Their semantics and the fail-safe rule are documented once, on
    ``escalation.pins.classify_pins`` (normative source: spec S6) — this
    docstring deliberately does not restate them.

    ``created_at`` is the record's filing time (the queue row's ``timestamp``),
    carried here because this ref is the ONLY record shape available at the
    reconcile-sweep veto site — re-reading the store there to fetch timestamps
    would break the one-read discipline this resolver already keeps.  ``None``
    means "unknown"; ``orchestrator.recovery_emission.escalation_ages_secs``
    maps that to a ``None`` age rather than dropping the id.

    ``members`` carries an L2's held member ids, so
    ``escalation.pins.pinned_only_by_human_parked`` can see a promoted hold
    without a second read.

    Every field after ``level`` is DEFAULTED so every existing construction
    site keeps working untouched.
    """

    id: str
    level: int
    category: str = ''
    severity: str = ''
    filing_claimant_run_id: str | None = None
    created_at: str | None = None
    members: tuple[str, ...] = ()


@dataclass(frozen=True)
class TruthReport:
    """The single ground-truth snapshot for one task (PRD §5.4).

    Frozen — a point-in-time snapshot, not a live view; callers re-derive
    via :meth:`TaskGroundTruth.derive_truth` for a fresh report.

    ``open_escalations == []`` is no longer ambiguous (task 3535): read it
    together with ``escalation_store_unavailable``, which distinguishes "the
    store was read and holds no open records" from "no read was possible".
    Those are the same two states ``escalation.pins.classify_pins(records=None)
    -> store_unavailable`` separates, and its store-correctness contract is the
    normative statement of why — this docstring deliberately does not restate it.

    ``escalation_store_unavailable`` is deliberately NOT folded into
    :func:`_shape`'s table key; see the comment there for the disposition that
    fold would change and who owns it.
    """

    db_status: str
    live_claimant: Claimant | None
    branch_state: BranchState
    worktree_present: bool
    # Read together with ``escalation_store_unavailable`` below — ``[]`` alone
    # is not proof that the task carries no open escalation.
    open_escalations: list[EscalationRef]
    deploy_phase: DeployPhase | None
    #: True when the escalation store could not be READ (no queue bound, or the
    #: read raised).  DEFAULTED so every existing construction site keeps
    #: working untouched.
    escalation_store_unavailable: bool = False


def _utc_now() -> datetime:
    """Default ``now_fn`` — real wall-clock UTC time."""
    return datetime.now(UTC)


class TaskGroundTruth:
    """Composes one task's DB/git/liveness/escalation/deploy signals into a
    single frozen :class:`TruthReport` (PRD §5.4).

    Collaborators are injected so :meth:`derive_truth` stays unit-testable
    with lightweight fakes — no reach-ins into any collaborator's private
    state. TG-3: no in-memory Scheduler liveness is consulted; the scheduler
    is a collaborator for ``get_task`` only, and liveness is read from the row
    the claimant lease (``claimant_lease.py::ClaimantLease``) keeps for every
    hold. ``MergeProvenance`` is
    deliberately NOT injected — its own contract is a process-global façade
    (see ``landed_outbox.py``), consumed as such via ``MergeProvenance.lookup``.
    """

    def __init__(
        self,
        git_ops: GitOps,
        scheduler: Scheduler,
        escalation_queue: EscalationQueue | None,
        worktree_resolver: Callable[[str], Path],
        *,
        now_fn: Callable[[], datetime] = _utc_now,
        heartbeat_ttl: timedelta = CLAIMANT_LIVENESS.stranded_ttl,
    ) -> None:
        self.git_ops = git_ops
        self.scheduler = scheduler
        self.escalation_queue = escalation_queue
        self.worktree_resolver = worktree_resolver
        self.now_fn = now_fn
        self.heartbeat_ttl = heartbeat_ttl

    async def derive_truth(self, tid: str) -> TruthReport:
        """Compose a fresh :class:`TruthReport` for *tid* (PRD §5.4).

        TG-1: ``branch_state`` resolves journal-first — see
        :meth:`_resolve_branch_state`. TG-3: ``live_claimant`` is read from
        the row — see :meth:`_resolve_live_claimant`. The task row is fetched
        exactly ONCE here and shared across ``db_status``,
        ``live_claimant`` and ``deploy_phase`` — no second fetch.

        ``_resolve_branch_state`` (git archaeology on a journal miss) and
        ``scheduler.get_task`` (the db row fetch) are mutually independent
        — neither reads the other's result — so they run concurrently via
        ``asyncio.gather`` rather than one after the other. θ2 calls
        ``derive_truth`` once per stranded task across seven reconcile
        sweeps, so serializing two independent awaits would needlessly
        double the per-task wall-clock in that hot path (review finding).
        """
        branch_state, task = await asyncio.gather(
            self._resolve_branch_state(tid),
            self.scheduler.get_task(tid),
        )
        task = task or {}
        worktree_path = self.worktree_resolver(tid)
        open_escalations, store_unavailable = self._resolve_open_escalations(tid)
        return TruthReport(
            db_status=task.get('status') or '',
            live_claimant=self._resolve_live_claimant(task),
            branch_state=branch_state,
            worktree_present=worktree_path.exists(),
            open_escalations=open_escalations,
            deploy_phase=self._resolve_deploy_phase(task.get('metadata')),
            escalation_store_unavailable=store_unavailable,
        )

    async def recovery_for(self, tid: str) -> tuple[TruthReport, RecoveryAction]:
        """Compose :meth:`derive_truth` -> :func:`classify_recovery` (TG-2).

        The thin seam θ2's seven harness reconcile sweeps call in place of
        re-deriving recovery policy themselves.
        """
        report = await self.derive_truth(tid)
        return report, classify_recovery(report)

    async def _resolve_branch_state(self, tid: str) -> BranchState:
        """Resolve *tid*'s branch state (TG-1: journal-first).

        ``MergeProvenance.lookup`` is consulted FIRST — a journal hit is
        authoritative and returns without any git I/O at all. Git
        archaeology only runs as a fallback on a journal miss.
        """
        row = MergeProvenance.lookup(tid)
        if row is not None:
            return BranchState(
                BranchStateKind.ON_MAIN, row.advanced_sha, BranchShaSource.JOURNAL,
            )

        # Git-archaeology fallback (journal miss). EXACTLY ONCE — this is
        # the sole owner of the is_ancestor -> resolve_branch_sha ->
        # find_merge_marker sequence (mirrors the archaeology previously
        # inlined per-sweep in harness._reconcile_one_stranded).
        branch = f'{self.git_ops.config.branch_prefix}{tid}'
        main_branch = self.git_ops.config.main_branch
        # Safe to call is_ancestor before confirming `branch` exists: per
        # git_ops.py, `_run` maps every git exit code to a plain
        # (rc, stdout, stderr) tuple, and `is_ancestor` reduces that to
        # `rc == 0` — so `git merge-base --is-ancestor` against a missing
        # ref exits non-zero ("fatal: not a valid object name") and is
        # folded into False exactly like a real non-ancestor result; it
        # never raises for that case. `_run` raises `git_run.py::WorktreeMissing` only
        # when the worktree directory itself (`cwd`) is gone, which is a
        # distinct failure mode from a missing branch ref inside an
        # existing worktree. (Verified by inspection against git_ops.py —
        # task 2242 amendment review finding #5; an integration-style test
        # against real git for this path is deferred to θ2 wiring, per that
        # review's own suggested fix.)
        if await self.git_ops.is_ancestor(branch, main_branch):
            # ON_MAIN attribution guard (task 2787, relaxed by task 2870):
            # is_ancestor(branch, main) is TRIVIALLY True for a zero-commit
            # branch whose tip == the main HEAD captured at branch-create time
            # (a FOREIGN task's merge commit) — resolve_branch_sha(branch)
            # would then hand back that foreign commit as this task's "landing"
            # sha and phantom-complete it (the 2729-stamped-with-2753's-merge
            # recurrence). Mirror landing_evidence.validate_landing_evidence's
            # (task-2870-relaxed) DISCOVERY mode: require a POSITIVE on-main
            # citation for tid (find_task_citation_commit's own docstring,
            # git_ops.py, prescribes exactly this to reject the degenerate
            # trivial-ancestor / foreign zero-commit case, which falls through
            # the `citation is None` arm below to EXISTS_OFF_MAIN). The former
            # FIX 2 bidirectional is_ancestor lineage guard tying that citation
            # to this branch is DROPPED (task 2870 / esc-5252-9): every ON_MAIN
            # caller has already established is_ancestor(branch, main), and
            # find_task_citation_commit greps `git log main`, so branch-ref
            # lineage is NOT the landing authority — a genuine on-main citation
            # whose branch ref has diverged/realigned (both is_ancestor
            # directions False) is still a real landing, and rejecting it
            # needlessly reverted an in-progress stranded task to pending.
            # This copy has no effect-anchor decision (unlike
            # validate_landing_evidence), so BOTH citation-lineage is_ancestor
            # calls are gone. The citation — not the raw branch tip — is the
            # authoritative landing sha.
            citation_pattern = self.git_ops.config.commit_citation_pattern
            if citation_pattern == '':
                # Citations EXPLICITLY disabled for this project (empty
                # commit_citation_pattern — distinct from None, which selects
                # the built-in default and keeps the guard active):
                # find_task_citation_commit always returns None here (its own
                # docstring, git_ops.py, short-circuits on ''), so the
                # attribution guard below could never find a citation and would
                # misclassify EVERY journal-miss ON_MAIN task — including a
                # genuinely-landed one — as EXISTS_OFF_MAIN, revert it to
                # pending, and re-dispatch-loop it until it re-lands. Retain the
                # pre-2787 legacy ON_MAIN(branch tip) classification for
                # citation-disabled projects: the same citation-disabled
                # degradation merge_queue._commits_already_merged documents
                # (merge_queue.py). dark-factory's default pattern is None, so
                # this arm is inert on this repo.
                sha = await self.git_ops.resolve_branch_sha(branch)
                return BranchState(
                    BranchStateKind.ON_MAIN, sha,
                    BranchShaSource.BRANCH_TIP if sha is not None else None,
                )
            citation = await self.git_ops.find_task_citation_commit(
                tid, pattern_template=citation_pattern,
            )
            if citation is not None:
                return BranchState(
                    BranchStateKind.ON_MAIN, citation, BranchShaSource.CITATION,
                )
            # Trivially-ancestor branch with no attributable citation is NOT a
            # landing. The branch ref genuinely exists (that is how is_ancestor
            # was evaluable), so classify EXISTS_OFF_MAIN — the recovery table
            # then reverts an in-progress task with no live claimant to pending
            # (re-dispatch) and leaves a blocked task alone.
            return BranchState(BranchStateKind.EXISTS_OFF_MAIN)

        if await self.git_ops.resolve_branch_sha(branch) is not None:
            # Branch ref still exists but is not an ancestor of main — no
            # merged sha to carry (BranchState docstring: sha is only
            # carried for on_main / gone_with_merge_marker).
            return BranchState(BranchStateKind.EXISTS_OFF_MAIN)

        marker_sha = await self.git_ops.find_merge_marker(branch)
        if marker_sha:
            return BranchState(
                BranchStateKind.GONE_WITH_MERGE_MARKER, marker_sha,
                BranchShaSource.MERGE_MARKER,
            )
        return BranchState(BranchStateKind.GONE_NO_MARKER)

    def _resolve_live_claimant(self, task: dict) -> Claimant | None:
        """The row's claimant, when it carries one and its heartbeat is within ``heartbeat_ttl`` of ``now_fn()``.

        The staleness read is status-agnostic (C4-E6): a claimant stale past
        ``heartbeat_ttl`` is dead on any status, so a stranded ``blocked`` row
        reaches ``_RECOVERY`` row (g). The legacy ``metadata.infra_hold``
        carve-out of ``is_stranded_any_status`` is retained, so such a row
        stays live; a row with no claimant at all is not live, whatever its
        flags (``carries_claimant``). Rationale:
        docs/prds/claimant-invariant-enforcement.md D4.
        """
        if not carries_claimant(task) or is_stranded_any_status(task, self.now_fn(), self.heartbeat_ttl):
            return None
        return Claimant(run_id=task['claimant_run_id'], heartbeat_at=task.get('heartbeat_at'))

    def _resolve_open_escalations(
        self, tid: str,
    ) -> tuple[list[EscalationRef], bool]:
        """Map *tid*'s pending escalations to refs, plus the store's readability.

        ``severity``, ``filing_claimant_run_id``, ``created_at`` and
        ``members`` travel with each ref so consumers can feed
        ``escalation.pins.classify_pins`` and
        ``escalation.pins.pinned_only_by_human_parked`` directly, and age a
        hold, without re-reading the store (spec
        ``docs/task-escalation-state-spec.md`` S6/E7).  ``row.severity or ''``
        normalises a null/absent severity to the unknown-severity sentinel, so
        the classifier reaches its documented fail-safe-to-pinning branch
        rather than raising.

        STORE-CORRECTNESS (spec S6; esc-3163 was a wrong-store read): this
        resolver reads the escalation store INJECTED by the task's owning
        orchestrator — never the reconciliation store.  Its second obligation —
        never substitute ``[]`` for a read that could not be performed — is why
        this returns a THIRD state rather than collapsing both into ``[]``;
        ``classify_pins``'s docstring is the normative statement of that
        contract and is not restated here.

        Returns:
            ``(refs, store_unavailable)``.  ``store_unavailable`` is True when
            no ``escalation_queue`` was injected, or when the read RAISED — a
            store fault degrades this one field (loudly, at WARNING) rather
            than aborting the whole ground-truth sweep, matching the
            deploy-state degradation elsewhere in this class.
        """
        if self.escalation_queue is None:
            return [], True
        try:
            rows = self.escalation_queue.get_by_task(tid, status='pending')
        except Exception:
            logger.warning(
                'task_ground_truth: escalation store read failed for task %s '
                '— reporting store_unavailable rather than "no open '
                'escalations" (non-fatal)', tid, exc_info=True,
            )
            return [], True
        return [
            EscalationRef(
                id=row.id,
                level=row.level,
                category=row.category,
                severity=row.severity or '',
                filing_claimant_run_id=row.filing_claimant_run_id,
                created_at=getattr(row, 'timestamp', None),
                members=tuple(row.members or ()),
            )
            for row in rows
        ], False

    def _resolve_deploy_phase(self, metadata: object) -> DeployPhase | None:
        """Resolve a deterministic task's ``deploy_state.phase`` (DS-1/ε).

        ``None`` when *metadata* isn't a mapping, when it carries no
        ``deploy_state`` slice at all, or when the slice fails to validate.

        ``DeployState.from_metadata`` only guards that the slice is a dict
        before doing ``cls(**slice_)`` — a metadata blob carrying a
        malformed slice (e.g. an invalid ``phase`` value, or one missing
        the required ``phase`` key) raises pydantic ``ValidationError``; a
        slice dict with non-string keys raises ``TypeError`` from that same
        ``**slice_`` unpack. This mirrors ``shared.task_metadata``'s
        identical ``except (ValidationError, TypeError)`` guard around the
        same ``submodel(**parsed[key])`` shape. Either failure degrades to
        "no deploy state" rather than aborting the whole ground-truth sweep
        for this task — exactly the partially-written/corrupt state this
        resolver exists to recover from (review finding #1).
        """
        if not isinstance(metadata, dict):
            return None
        try:
            deploy_state = DeployState.from_metadata(metadata)
        except (ValidationError, TypeError):
            return None
        return deploy_state.phase if deploy_state is not None else None


# ---------------------------------------------------------------------------
# TG-2 — the recovery-action classification table.
#
# `_RECOVERY` is a RECOVERY-action table (TruthReport-shape -> what a sweep
# should DO), deliberately DISTINCT from W2's `(from,to,actor)` status-
# LEGALITY table (task 2182: which status transitions are allowed for which
# actor). Recovery writes derived from this table's output still flow
# through the normal fused-memory chokepoint that W2's table validates —
# there is no seam collision (PRD §6 G4).
#
# Keyed on a discretized report-shape tuple (see `_shape`); any shape not
# explicitly listed here falls through to RecoveryAction.LEAVE via `.get`'s
# default — fail-safe by construction (never phantom-done on an
# unrecognized shape). In particular, every shape with a live claimant
# present is deliberately left OUT of this table: `_shape` already folds
# `live_claimant is not None` into the key, and no entry below has that
# element True, so any live-claimant shape (for any status/branch/deploy
# combination) resolves to the LEAVE default automatically.
# ---------------------------------------------------------------------------

_RecoveryShape = tuple[str, bool, BranchStateKind, bool, DeployPhase | None]

_RECOVERY: dict[_RecoveryShape, RecoveryAction] = {
    # (a) Stranded in-progress, branch already on main (journal or git
    # evidence), and no escalation already open at ANY level -> the work
    # landed; mark done with provenance. (If an escalation IS already open —
    # any level — the shape instead matches row (f)'s veto below.)
    (TaskStatus.IN_PROGRESS, False, BranchStateKind.ON_MAIN, False, None):
        RecoveryAction.MARK_DONE_WITH_PROVENANCE,
    # (b) Stranded in-progress, branch gone but a merge marker on main
    # confirms it landed -> same outcome as (a).
    (TaskStatus.IN_PROGRESS, False, BranchStateKind.GONE_WITH_MERGE_MARKER, False, None):
        RecoveryAction.MARK_DONE_WITH_PROVENANCE,
    # (c) Stranded in-progress, branch still exists off-main -> no landing
    # evidence; safe to re-dispatch from pending.
    (TaskStatus.IN_PROGRESS, False, BranchStateKind.EXISTS_OFF_MAIN, False, None):
        RecoveryAction.REVERT_TO_PENDING,
    # (d) Stranded in-progress, branch gone with no marker -> no landing
    # evidence either; same revert-to-pending outcome as (c).
    (TaskStatus.IN_PROGRESS, False, BranchStateKind.GONE_NO_MARKER, False, None):
        RecoveryAction.REVERT_TO_PENDING,
    # (f)/(i)/(j)/(k) — THE FOUR ESCALATION-PINNED STRANDED ROWS (task 3539).
    #
    # An escalation already open at ANY level (L0/L1/L2 — not just L1) is the
    # deliberate human/automation-handoff signal, and a sweep must never
    # second-guess it into a mark-done, even with on-main landing evidence
    # (review finding #1: this used to check level==1 only, so an open L2
    # slipped through and still hit row (a)'s auto-flip). That veto is
    # UNCHANGED — none of these rows maps to MARK_DONE_WITH_PROVENANCE.
    #
    # What changed is the OTHER half. Row (f) used to map to LEAVE, so the
    # sweep held SILENTLY and the row churned `in-progress` forever: measured
    # 39 consecutive `recovery_vetoed` emissions over 10.5h on task 3717,
    # re-dispatched over and over because `in-progress` is a dispatchable
    # status. The table now names the honest resting status instead. The
    # other three branch shapes were never even in the table (they fell
    # through to the LEAVE default) and churn identically, so all four
    # convert.
    #
    # CONVERT_TO_BLOCKED DOES NOT MEAN "RECOVERED". The converted row arrives
    # in `blocked` STILL CARRYING ITS PIN; its exit is a human, or the shared
    # `classify_pins` predicate ceasing to call that record pinning — never an
    # automatic self-heal from this table. (Mechanically:
    # `recovery_pins.MERGE_REMEDIABLE_ESC_CATEGORIES` is {'stranded_blocked'}
    # and `only_merge_remediable` is an `all(...)`, so a `task_failure` pin
    # fails both blocked-arm upgrade clauses; and this table's only BLOCKED
    # row, (g), keys the escalation element False.)
    #
    # Since task 3541 that exit has a SECOND automatic route, and it is the one
    # spec S6 assigns: the orphan-L0 reaper promotes a converted row's aged-out
    # dead-filer L0 to L1 for visibility, after which the record is a genuine
    # QUEUE_HANDOFF with a supervised consumer. The row still does not
    # self-heal — a human or the auto-watcher consumes the promoted record —
    # but it stops being invisible.
    #
    # READ THAT PARENTHESIS AS THE PRECONDITION IT IS, not as a property of
    # every converting row (amendment pass, review finding #3). It holds for a
    # `task_failure` pin — the measured 3717 population — and NOT for a
    # `stranded_blocked` one (or, on main, a `preexisting_main_break` one),
    # which `only_merge_remediable` accepts, so the next sweep's blocked-arm
    # clauses would move the converted row again (MARK_DONE on main, RE_FILE
    # off it). The applier therefore holds such rows at their pre-3539 LEAVE
    # and only genuinely at-rest rows reach the conversion; the scoping clause
    # in `Harness._reconcile_one_stranded` asks `report_blocked_arm_would_move`.
    #
    # Every CONVERT row is keyed `TaskStatus.IN_PROGRESS` BY CONSTRUCTION.
    # That single fact does two jobs: a converted (`blocked`) task can never
    # match a CONVERT row again, so conversion is structurally one-shot and
    # idempotent with no persisted counter; and it keeps this task out of
    # task 4651's `pending` / `merge-deferred` territory under the 2026-08-24
    # ownership ruling (gate task 4673 / esc-4673-1). Both properties are
    # pinned as tests in orchestrator/tests/test_convert_to_blocked.py, not
    # merely asserted here.
    #
    # The applier ships this in LOG MODE behind `convert_to_blocked_enforce`
    # (config.py, default False) — see Harness._reconcile_one_stranded.
    (TaskStatus.IN_PROGRESS, False, BranchStateKind.ON_MAIN, True, None):
        RecoveryAction.CONVERT_TO_BLOCKED,
    # (i) Same shape, branch deleted but a merge marker confirms the landing.
    (TaskStatus.IN_PROGRESS, False, BranchStateKind.GONE_WITH_MERGE_MARKER, True, None):
        RecoveryAction.CONVERT_TO_BLOCKED,
    # (j) Same shape with the branch still off-main. Without the pin this is
    # row (c)'s REVERT_TO_PENDING; the pin vetoes that re-dispatch, and
    # before 3539 the veto left the row churning instead of resting.
    (TaskStatus.IN_PROGRESS, False, BranchStateKind.EXISTS_OFF_MAIN, True, None):
        RecoveryAction.CONVERT_TO_BLOCKED,
    # (k) Same shape with the branch gone and no marker — row (d)'s revert,
    # vetoed identically. Note this row is deploy_phase=None, so the D1
    # crashed-mid-deploy shape (row (h), DeployPhase.RAN) is untouched.
    (TaskStatus.IN_PROGRESS, False, BranchStateKind.GONE_NO_MARKER, True, None):
        RecoveryAction.CONVERT_TO_BLOCKED,
    # (g) Stranded 'blocked' with no landing evidence and no escalation
    # already open at any level: blocked discipline forbids a silent
    # blocked->pending revert, so the sweep must re-file an escalation
    # rather than guess. If an escalation IS already open (any level), the
    # shape is absent from this table and falls through to the LEAVE
    # default — re-filing over an already-open escalation would risk a
    # duplicate/competing one (review finding #1).
    (TaskStatus.BLOCKED, False, BranchStateKind.GONE_NO_MARKER, False, None):
        RecoveryAction.RE_FILE_ESCALATION,
    # (h) D1: a deterministic deploy crashed between 'ran' and 'verified',
    # with no escalation already open at any level. This is a NAMED,
    # in-flight deploy state — never phantom-done and never silently
    # reverted (that would re-run a deploy that may have already taken
    # effect); re-file an escalation for a human/DS-2 gate. A
    # DeployPhase.RAN task typically already carries the runner's own
    # born-at-L2 escalation, in which case the shape falls through to the
    # LEAVE default instead — same duplicate-escalation avoidance as row
    # (g) (review finding #1).
    (TaskStatus.IN_PROGRESS, False, BranchStateKind.GONE_NO_MARKER, False, DeployPhase.RAN):
        RecoveryAction.RE_FILE_ESCALATION,
    # Deliberately-unmapped deploy phases (VERIFIED / FAILED / SCHEDULED /
    # ESCALATED / DONE): `RAN` is the only deploy_phase this table
    # discriminates on, because it is the sole phase D1 names as a crashed
    # in-flight deploy (PRD §7) — every other stranded-in-progress shape
    # falls through to the LEAVE default below, and that is a deliberate,
    # tested choice (see TestClassifyRecovery's
    # test_h2_deploy_phase_failed_defaults_to_leave_deliberately /
    # test_h3_deploy_phase_verified_defaults_to_leave_deliberately), not an
    # accidental gap:
    #   - VERIFIED / DONE are terminal-success phases; a task stranded
    #     alongside one is an inconsistent/degenerate shape, not the D1
    #     crashed-mid-deploy case, so there is no evidence-backed action
    #     to take beyond LEAVE.
    #   - FAILED / ESCALATED already have their OWN mandatory recovery path
    #     in the DS-2 deploy-phase state machine itself — `_LEGAL` (see
    #     orchestrator/deploy_state.py) requires FAILED -> ESCALATED to file
    #     a loud escalation via `enforce_transition`'s `escalation_sink`
    #     ("DS-2 loudness — never silently dropped"). A second,
    #     independent RE_FILE_ESCALATION from this table for the same
    #     failure would risk a duplicate/competing escalation rather than
    #     deferring to that dedicated machinery.
    # If fleet experience shows a stranded FAILED deploy genuinely needs a
    # THIRD path (neither DS-2's own escalation nor this table), that is a
    # follow-up table row for whoever owns that evidence — not a guess here.
}


def _live_claimant_id(report: TruthReport) -> str | None:
    """*report*'s live incarnation identity, for ``classify_pins``, or ``None``.

    ``Claimant.run_id`` is the row's composed claimant identity, kept verbatim
    (see :class:`Claimant` for its partial-composition caveat), which is the
    precondition ``classify_pins``'s ``live_claimant_id`` states.
    """
    return report.live_claimant.run_id if report.live_claimant is not None else None


def _vetoes_done_flip(report: TruthReport) -> bool:
    """Does any open record on *report* veto a done-flip? (spec S6, PRD D3).

    THE answer `_shape` keys the table's escalation element on and
    :func:`leave_reason` link 3 reports, derived once here so the two can never
    disagree.  True for ANY non-info open record at ANY level (L0/L1/L2): an
    open record is the same "don't second-guess a pending human/automation
    handoff" signal regardless of which tier holds it, which is why rows
    (a)/(f) and (g)/(h) all key off this one boolean (review finding #1: a
    level-1-only check let an open L2 slip through row (a)'s veto and let rows
    (g)/(h) re-file over an already-open L0/L2).

    WHY ``vetoes_done_flip`` AND NOT ``pins`` (PRD D3, boundary rows #7/#9).
    The two are the same classification read for two different questions, and
    this table asks the CONSERVATIVE one.  ``pins`` treats a DEAD_L0 as
    non-pinning, so keying on it here would drop an on-main stranded row whose
    filer died into row (a) and phantom-complete it past an unconsumed handoff.
    ``vetoes_done_flip`` keeps every dead-L0 and queue-handoff strand on the
    CONVERT rows (f)/(i)/(j)/(k) — which is what boundary #7 ("conversion
    proceeds, not LEAVE") and #21 ("landed-but-pinned converts and completes")
    actually ask for.  ``pins``'s dead-L0 relaxation is consumed at the
    RECOVERY/REDISPATCH sites instead, through :func:`report_pins_recovery`.
    The single disposition this changes relative to the pre-3541
    ``bool(report.open_escalations)`` is boundary #8: an info-severity-only
    strand stops keying True and takes the plain revert-to-pending path.

    Liveness cannot change this answer (both non-info buckets veto it, and the
    liveness links only move a record BETWEEN those buckets), but it is passed
    accurately anyway so the call reads honestly and so a future reader is not
    misled into thinking this seam ignores liveness by design.
    """
    # `task_id=''`: `classify_pins` echoes it onto the report purely for
    # structured-emission attribution and never filters records against it, and
    # a `TruthReport` carries no task id.  Nothing is emitted from here — one
    # attribute is read and the report discarded — so there is nothing to
    # attribute.
    #
    # `records=report.open_escalations`, never `records=None`.  DELIBERATELY
    # not folded in: report.escalation_store_unavailable.
    # Today a queue-absent or read-failing store yields open_escalations == []
    # here, so a stranded in-progress task with an off-main branch classifies
    # REVERT_TO_PENDING (row (c)).  Making store-unavailable pin would flip
    # that exact shape to LEAVE — a real disposition change during a store
    # outage, with its own operator flip and soak gate.  Task eta (3541)
    # RECONSIDERED this fold while making the element pin-class-aware and
    # deliberately DECLINED it, so it is a standing decision rather than an
    # oversight.  This function performs no READ of its own — it is handed a
    # report — and classify_pins store-correctness obligation 2 binds the
    # caller that PERFORMED a failed read, so `records=None` would be a false
    # claim here, not a fail-safe.  The third state keeps travelling separately
    # on `report.escalation_store_unavailable` and is already surfaced by
    # `leave_reason` link 2 and the emitted
    # recovery_left(reason=escalation_store_unavailable).
    # TestStoreUnavailableChangesNoDisposition pins the unchanged
    # classification so the fold cannot happen by accident.
    return classify_pins(
        '',
        report.open_escalations,
        live_claimant=report.live_claimant is not None,
        live_claimant_id=_live_claimant_id(report),
    ).vetoes_done_flip


def _shape(report: TruthReport) -> _RecoveryShape:
    """Discretize *report* to the tuple `_RECOVERY` is keyed on.

    The escalation element is :func:`_vetoes_done_flip`; see there for which of
    ``classify_pins``'s two answers this table asks for and why.
    """
    return (
        report.db_status,
        report.live_claimant is not None,
        report.branch_state.kind,
        _vetoes_done_flip(report),
        report.deploy_phase,
    )


def classify_recovery(report: TruthReport) -> RecoveryAction:
    """Map *report* to a recovery action via the single `_RECOVERY` table (TG-2).

    Any shape absent from `_RECOVERY` — including every shape with a live
    claimant present — defaults to `RecoveryAction.LEAVE` (fail-safe: never
    phantom-done, never guess on an unrecognized shape).
    """
    return _RECOVERY.get(_shape(report), RecoveryAction.LEAVE)


# ---------------------------------------------------------------------------
# Task 3535 (beta) — DESCRIBING a LEAVE, never deciding one.
#
# Both functions below are PURE and add no decision: `classify_recovery`'s body
# and the `_RECOVERY` table above are untouched.  They exist so every veto site
# can emit a structured account of the disposition it ALREADY reached.  The
# canonical WHY for that mechanism lives in
# orchestrator/src/orchestrator/recovery_emission.py (module docstring).
#
# THE PRECEDENCE CHAIN, evaluated top to bottom (same discipline as
# escalation/pins.py's documented chain: re-ordering these links changes what
# an operator is told, so change them deliberately).
#
#   1. live_claimant present            -> LIVE_CLAIMANT
#      A held task is not stranded; there is nothing to recover yet.  Above
#      everything else because a pinned-AND-held task is simply running, and
#      because this is the healthy majority of every sweep (it emits nothing).
#   2. escalation_store_unavailable     -> ESCALATION_STORE_UNAVAILABLE
#      "we could not READ the store" is a strictly better explanation than any
#      conclusion drawn from the empty list that outage produced.  Above
#      escalation_pinned only for completeness — an unavailable store always
#      yields open_escalations == [] — and above unmapped_shape because the
#      shape is only unmapped as a CONSEQUENCE of the failed read.
#   3. `_shape`'s escalation element     -> ESCALATION_PINNED
#      The veto proper: a record actively held back an action the table would
#      otherwise have taken.  Boundary #9 (row (f)) lands here.  Reads the SAME
#      `classify_pins(...).vetoes_done_flip` answer `_shape` keyed the table on
#      (task 3541) rather than re-deriving `bool(report.open_escalations)`: a
#      LEAVE reached with only an info record open is not a PIN, and labelling
#      it `escalation_pinned` would tell an operator a handoff is holding a
#      task when nothing is.
#   4. deploy_phase present             -> DEPLOY_PHASE_IN_FLIGHT
#      One of the deliberately-unmapped phases (VERIFIED / FAILED / SCHEDULED /
#      ESCALATED / DONE — see the note in `_RECOVERY`).  Below link 3 because a
#      deploy holding an open record is PINNED, not merely in flight.
#   5. otherwise                        -> UNMAPPED_SHAPE
#      The table's fail-safe default reached on its own merits.
# ---------------------------------------------------------------------------


def leave_reason(report: TruthReport) -> LeaveReason | None:
    """Describe WHY *report* classified :attr:`RecoveryAction.LEAVE`.

    Returns ``None`` whenever :func:`classify_recovery` did NOT return LEAVE,
    so a caller can never mislabel an action it actually took as a hold.

    See the precedence chain above for the ordering and its rationale.  Pure:
    no I/O, no mutation, and no influence on the disposition itself.
    """
    if classify_recovery(report) is not RecoveryAction.LEAVE:
        return None
    if report.live_claimant is not None:
        return LeaveReason.live_claimant
    if report.escalation_store_unavailable:
        return LeaveReason.escalation_store_unavailable
    if _vetoes_done_flip(report):
        return LeaveReason.escalation_pinned
    if report.deploy_phase is not None:
        return LeaveReason.deploy_phase_in_flight
    return LeaveReason.unmapped_shape


# ---------------------------------------------------------------------------
# Task 3541 (eta) — the RECOVERY/REDISPATCH half of the same classification.
#
# `_vetoes_done_flip` above answers the conservative MARK_DONE question the
# `_RECOVERY` table keys on.  The two adapters below answer the other one —
# `PinReport.pins`, which deliberately does NOT treat a dead-filer L0 as
# pinning — for the sweep-side APPLIERS that act on the table's output.  They
# are report-shaped wrappers over `orchestrator.recovery_pins` and add no
# policy: their whole job is to unpack a `TruthReport` into the arguments the
# shared predicate takes, so `Harness._reconcile_one_stranded` consumes the
# resolver's own answer instead of re-deriving a sixth `bool(open)` copy
# (INV-5).  `task_id=''` for the reason given in `_vetoes_done_flip`.
#
# Both pass `report.open_escalations` and never `records=None`, so the
# store-unavailable non-fold documented there holds uniformly across the
# resolver AND its appliers; the third state keeps travelling on
# `report.escalation_store_unavailable`.
# ---------------------------------------------------------------------------


def report_pins_recovery(report: TruthReport) -> bool:
    """Do *report*'s open records pin the task against recovery?

    ``escalation.pins.classify_pins(...).pins``, read off the report.  See
    :func:`orchestrator.recovery_pins.records_pin_recovery`.
    """
    return records_pin_recovery(
        '',
        report.open_escalations,
        live_claimant=report.live_claimant is not None,
        live_claimant_id=_live_claimant_id(report),
    )


def report_pins_blocked_recovery(report: TruthReport) -> bool:
    """Do *report*'s open records pin a BLOCKED task against its self-heal?

    :func:`report_pins_recovery` narrowed by the merge-remediable relaxation.
    See :func:`orchestrator.recovery_pins.records_pin_blocked_recovery`.
    """
    return records_pin_blocked_recovery(
        '',
        report.open_escalations,
        live_claimant=report.live_claimant is not None,
        live_claimant_id=_live_claimant_id(report),
    )


def report_pins_blocked_done_flip(report: TruthReport) -> bool:
    """Do *report*'s open records forbid flipping a BLOCKED task to done?

    :func:`report_pins_blocked_recovery`'s twin; they differ on exactly two
    input classes (a dead-filer L0, and a ``preexisting_main_break``-only pin,
    which only the done-flip relaxes).  See
    :func:`orchestrator.recovery_pins.records_pin_blocked_done_flip`.
    """
    return records_pin_blocked_done_flip(
        '',
        report.open_escalations,
        live_claimant=report.live_claimant is not None,
        live_claimant_id=_live_claimant_id(report),
    )


def report_blocked_arm_would_move(report: TruthReport) -> bool:
    """Would a blocked-arm upgrade clause move a BLOCKED row with these records?

    The blocked arm's own question, asked about a row that is NOT yet blocked:
    "if this were status ``blocked`` next sweep, would the self-heal clauses of
    ``Harness._reconcile_one_stranded`` act on it?"  True when the recovery
    predicate lets go (the EXISTS_OFF_MAIN re-file clause may fire), or when the
    branch is ON MAIN and the done-flip predicate lets go.  The CONVERT scoping
    clause consumes it so a converted row can only ever be one that ``blocked``
    genuinely rests (task 3539 amendment).

    One function so the clause never re-spells the two predicates: they diverge
    on exactly the rows task 4645 enumerates, and the clause must follow both.
    """
    if not report_pins_blocked_recovery(report):
        return True
    return (
        report.branch_state.kind in ON_MAIN_BRANCH_KINDS
        and not report_pins_blocked_done_flip(report)
    )


def report_would_duplicate_a_handoff(report: TruthReport) -> bool:
    """Does a record with an OWNER already sit on *report*'s task?

    The re-file DEDUP question, report-shaped.  See
    :func:`orchestrator.recovery_pins.records_would_duplicate_a_handoff`.
    """
    return records_would_duplicate_a_handoff(
        '',
        report.open_escalations,
        live_claimant=report.live_claimant is not None,
        live_claimant_id=_live_claimant_id(report),
    )


def recovery_shape_str(report: TruthReport) -> str:
    """Render *report*'s discretized shape as the emitted ``shape`` string.

    Delegates to ``recovery_emission.render_shape`` over EXACTLY the tuple
    :func:`_shape` builds its ``_RECOVERY`` key from — by splatting ``_shape``'s
    own output, not by re-listing the elements.  That binding is what keeps an
    emitted shape string from drifting away from the table key it describes.
    """
    return render_shape(*_shape(report))
