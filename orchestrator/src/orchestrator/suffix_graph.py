"""Suffix-conflict graph and bounce-state tracker (MQ-refactor task δ=1988).

Extracted verbatim from the merge-lane worker (:mod:`orchestrator.merge_lane.worker`):
the two-layer suffix-conflict machinery — ``SuffixConflictGraph`` (the
immutable conflict-graph dataclass) and ``EMPTY_SUFFIX_CONFLICT_GRAPH`` (its
sentinel empty instance) — plus a NEW :class:`SuffixConflictTracker` class
that owns the state (``graph`` / ``signature`` / ``last_known_main_sha`` /
``bounce_registry``) and logic (``recompute()`` /
``bounce_conflicting_suffix_items()``) that previously lived directly on
``SpeculativeMergeWorker``.  The pre-package alias module that also
re-exported them is gone (task 5037).  This module is a lane component kept
outside the package.

``orchestrator.merge_lane.intake_buffers::MergeIntake`` owns the one
``SuffixConflictTracker`` instance, beside the lane buffers it reads, and
exposes its state as read properties (``suffix_conflict_graph``,
``suffix_conflict_signature``, ``last_known_main_sha``, ``bounce_registry``)
and two thin async methods (``recompute_suffix_conflict_graph()``,
``bounce_conflicting_suffix_items()``).  The tracker itself never holds a
worker reference: GitOps access, lane-buffer access, frozen-prefix reads, and
lifecycle retirement are injected as narrow *re-reading* callables
(``git_ops``, ``lane_buffers``, ``frozen_requests``, ``frozen_prefix_tip``,
``retire_item``) that look up the caller's live attribute on every call — not
a value or bound method captured once at construction — so the tracker is
unit-testable standalone AND stays correct if the caller later reassigns e.g.
``worker._git_ops`` (amend: reviewer
robustness_stale_reference / consistency, task δ=1988).

The escalation path reads the worker-resident constant
``NEEDS_REBASE_REASON_PREFIX``, which stays in ``merge_lane/worker.py``, and
resolves it through a function-local (deferred) import from
:mod:`orchestrator.merge_lane.worker` rather than a top-level import.  This
mirrors the reach-back convention of :mod:`orchestrator.merge_lane.liveness` /
:mod:`orchestrator.merge_lane.drift` and keeps this module free of any
top-level import of the worker (which would deadlock module load, since the
worker imports this module at module level and needs it fully defined first).
``MERGE_LANES`` is imported at the top from :mod:`orchestrator.merge_lane.intake`,
which loads neither the worker nor this module.  The bounce cap is not a
constant: it is ``merge_pool.bounce_cap`` on the :class:`MergePoolConfig` the
tracker holds, read at each bounce (task 9935).
"""

from __future__ import annotations

import collections
import dataclasses
import functools
import logging
import secrets
from collections.abc import Callable, Iterable, Mapping
from types import MappingProxyType

from orchestrator.git_ops import ConflictProbe, GitOps
from orchestrator.merge_lane.intake import MERGE_LANES
from orchestrator.merge_lane.outcome_facts import ConflictEvidence, MergeBlockCategory
from orchestrator.merge_lane.types import (
    GroupMergeRequest,
    MergeBounceRegistry,
    MergeOutcome,
    MergeRequest,
)
from orchestrator.merge_pool_config import MergePoolConfig, MergePoolOrder
from orchestrator.overlap_footprint import Footprint, get_overlap_detector
from orchestrator.rebase_recovery import WedgedWorktreeError

logger = logging.getLogger('orchestrator.merge_lane')


@dataclasses.dataclass(frozen=True)
class SuffixConflictGraph:
    """Immutable conflict-graph over the unfrozen merge-queue suffix (task δ=1889).

    Holds two distinct pair-edge relations and one per-item marker:

    * **footprint_edges** — pairs whose changed-path footprints overlap (γ seam).
      Drives future ζ (ordering) consumers; computed cheaply via path-set
      intersection without forking git.

    * **textual_edges** — pairs with genuine 3-way textual conflicts (β seam).
      Pruned to footprint-overlapping pairs only (textual ⇒ footprint contract).
      Drives future η (bounce) consumers; each entry represents a confirmed
      git merge-tree conflict.

    * **conflicts_with_main** — request_ids of suffix items that conflict with
      the current main tip (the δ user-signal).

    **Node identity** — request_id (the stable per-MergeRequest UUID, e.g.
    ``'mr-a1b2c3d4'``).  Nodes are stored in the pool order at the last
    recompute (``MergeIntake.pool_order``; a reorder alone does not
    recompute), so the tuple doubles as the ordered view of the suffix.

    **Immutability** — frozen dataclass; every field is a frozenset or tuple
    so the graph can be shared safely across the async event loop without
    copying.

    See also: EMPTY_SUFFIX_CONFLICT_GRAPH (module constant for the zero case).
    """

    nodes: tuple[str, ...]
    """Request IDs in pool order at the last recompute (a reorder alone does not recompute)."""

    textual_edges: frozenset[frozenset[str]]
    """Unordered pairs {rid_a, rid_b} with a confirmed 3-way textual conflict."""

    footprint_edges: frozenset[frozenset[str]]
    """Unordered pairs {rid_a, rid_b} whose changed-path footprints overlap."""

    conflicts_with_main: frozenset[str]
    """Request IDs that conflict with the current main tip."""

    conflict_evidence: Mapping[str, ConflictEvidence] = dataclasses.field(
        default_factory=lambda: MappingProxyType({}),
    )
    """What the frozen-tip probe saw for each rid in ``conflicts_with_main``
    (task 7302); a rid whose probe failed open has no entry."""

    def __post_init__(self) -> None:
        stray = sorted(set(self.conflict_evidence) - self.conflicts_with_main)
        if stray:
            raise ValueError(
                f'conflict_evidence names rids not in conflicts_with_main: {stray}'
            )

    def textual_neighbors(self, rid: str) -> frozenset[str]:
        """Return the set of request_ids connected to *rid* via textual_edges."""
        return frozenset(
            next(iter(edge - {rid}))
            for edge in self.textual_edges
            if rid in edge
        )

    def footprint_neighbors(self, rid: str) -> frozenset[str]:
        """Return the set of request_ids connected to *rid* via footprint_edges."""
        return frozenset(
            next(iter(edge - {rid}))
            for edge in self.footprint_edges
            if rid in edge
        )

    def to_snapshot_dict(self) -> dict:
        """Return a JSON-safe dict representation suitable for heartbeat snapshots.

        Output format:
          nodes: list[str]                 — in pool order at the last recompute
                                             (a reorder alone does not recompute)
          textual_edges: list[list[str]]   — each inner list sorted; outer sorted
          footprint_edges: list[list[str]] — same shape as textual_edges
          conflicts_with_main: list[str]   — sorted
        """
        return {
            'nodes': list(self.nodes),
            'textual_edges': sorted(sorted(edge) for edge in self.textual_edges),
            'footprint_edges': sorted(sorted(edge) for edge in self.footprint_edges),
            'conflicts_with_main': sorted(self.conflicts_with_main),
        }


EMPTY_SUFFIX_CONFLICT_GRAPH = SuffixConflictGraph(
    nodes=(),
    textual_edges=frozenset(),
    footprint_edges=frozenset(),
    conflicts_with_main=frozenset(),
)
"""Sentinel empty SuffixConflictGraph for the default/zero-suffix case."""


@dataclasses.dataclass(frozen=True)
class SuffixSignature:
    """What a conflict graph was computed over: the waiting request ids, the main
    SHA and the pool order (task 9935).

    A set, not a sequence: a reorder of the same requests (a promotion) leaves
    every edge as it was, while a flip of ``merge_pool.order`` changes the
    footprint rule and so forces a recompute.
    """

    waiting: frozenset[str]
    main_sha: str
    order: MergePoolOrder


@functools.lru_cache(maxsize=1)
def _needs_rebase_reason_prefix() -> str:
    """Resolve the worker's NEEDS_REBASE_REASON_PREFIX once.

    It stays in ``merge_lane/worker.py`` (see module docstring).  The
    function-local (deferred) import is required to avoid deadlocking the
    worker's own module load, but that constraint only binds at *module import
    time*; by the time :meth:`SuffixConflictTracker._escalate` actually runs
    (the merge-acquire hot path), both modules are already fully loaded.
    Memoizing the lookup here means those hot-path calls pay for the
    sys.modules dict lookup + attribute rebind once, not on every call (amend:
    reviewer performance).
    """
    from orchestrator.merge_lane.worker import NEEDS_REBASE_REASON_PREFIX
    return NEEDS_REBASE_REASON_PREFIX


class SuffixConflictTracker:
    """Owns the two-layer suffix-conflict state + logic (task δ=1988).

    Constructed with six narrow accessor callables — ``git_ops``,
    ``lane_buffers``, ``frozen_requests``, ``frozen_prefix_tip``,
    ``retire_item``, ``is_hidden`` — instead of a worker reference, so the
    tracker is fully unit-testable without a :class:`SpeculativeMergeWorker`.
    ``retire_item`` is required: a request diverted out of its lane must leave
    the caller's lifecycle registry too. ``is_hidden`` names the requests the
    bounce leaves alone: a deep chain's link under its tip verify, and a
    member waiting in a culprit scan.  All
    six are captured as callables (not
    their values, and not a bound-method snapshot) so the tracker always
    re-reads the caller's live state at call time, including a
    :class:`~orchestrator.git_ops.GitOps` reassigned on the caller *after*
    this tracker was constructed (e.g. ``worker._git_ops = new_instance``;
    amend: reviewer robustness_stale_reference / consistency).

    Attributes:
        graph: The current :class:`SuffixConflictGraph` (starts at the empty
            sentinel).
        signature: The :class:`SuffixSignature` of the last successful
            :meth:`recompute`, or ``None`` before the first compute (or after
            invalidation by a bounce).
        last_known_main_sha: The real main SHA cached at the last successful
            :meth:`recompute` call.
        bounce_registry: Per-branch bounce counter for the needs-rebase cap.
    """

    def __init__(
        self,
        *,
        git_ops: Callable[[], GitOps],
        lane_buffers: Callable[[], dict[str, collections.deque[MergeRequest]]],
        frozen_requests: Callable[[], tuple[MergeRequest, ...]],
        frozen_prefix_tip: Callable[[str], str],
        retire_item: Callable[[str], None],
        is_hidden: Callable[[str], bool],
        waiting: Callable[[], Iterable[MergeRequest]],
        settings: MergePoolConfig,
    ) -> None:
        self._git_ops = git_ops
        self._waiting = waiting
        self._settings = settings
        self._is_hidden = is_hidden
        self._lane_buffers = lane_buffers
        self._frozen_requests = frozen_requests
        self._frozen_prefix_tip = frozen_prefix_tip
        self._retire_item = retire_item
        self.graph: SuffixConflictGraph = EMPTY_SUFFIX_CONFLICT_GRAPH
        self.signature: SuffixSignature | None = None
        self.last_known_main_sha: str | None = None
        self.bounce_registry: MergeBounceRegistry = MergeBounceRegistry()
        self._escalations_issued: int = 0
        self._incarnation: str = secrets.token_hex(4)

    def _lane_holding(self, req: MergeRequest) -> str | None:
        """The lane whose buffer holds *req* now (identity match), or None.

        Read at the moment of use (task 7494).  The bounce runs on the merger
        task and awaits a rebase per item; during that await two removers on
        other coroutines can take a request out of the buffers: the verifier
        task's deep-chain walk
        (``orchestrator/src/orchestrator/merge_lane/intake_buffers.py::MergeIntake.take_buffered``)
        and ``stop()``'s ``MergeIntake.drain_lanes_for_shutdown``.  A relane
        (``MergeIntake.relane_waiting``) changes only ``req.lane``: the
        request stays in the buffer it sits in until the merger re-buckets it
        at its next pick, so it is found there, whatever ``req.lane`` says.
        """
        buffers = self._lane_buffers()
        for lane in MERGE_LANES:
            if any(held is req for held in buffers[lane]):
                return lane
        return None

    def _escalate(
        self, req: MergeRequest, detail: str, evidence: ConflictEvidence | None,
    ) -> int | None:
        """Divert *req* out of the lane holding it now, retire it from the
        caller's lifecycle registry, and resolve it blocked; return the ordinal.

        The lane is looked up at call time by identity, through
        :meth:`_lane_holding`, not taken from the bounce's pre-loop index or
        from ``req.lane``.  When no lane buffer holds *req* any more, whoever
        took it out during an earlier await owns it, so return None without
        retiring or resolving anything (task 7494).

        Its reason never repeats, not even across a restart (guard and why:
        ``orchestrator/tests/test_merge_queue_bounce.py::TestBounceEscalationsNeverFeedTheThrashLadder``).

        Trade-off note (robustness_premature_escalation): the frozen tip is
        speculative — the frozen items are still verifying and may fail.  A
        branch clean vs bare main can thus be escalated for a collision with an
        item that never lands.  Accepted: the steward resolves it, and if the
        frozen item fails, the branch requeues without prejudice.
        """
        lane = self._lane_holding(req)
        if lane is None:
            return None
        NEEDS_REBASE_REASON_PREFIX = _needs_rebase_reason_prefix()
        self._escalations_issued += 1
        ordinal = self._escalations_issued
        branch = req.branch.bare_id
        self._lane_buffers()[lane].remove(req)
        self._retire_item(req.request_id)
        self.bounce_registry.clear(branch)  # fresh slate on resubmission
        outcome = MergeOutcome(
            status='blocked',
            reason=(
                f'{NEEDS_REBASE_REASON_PREFIX}: branch {branch!r} {detail} '
                f'(bounce escalation #{ordinal} of tracker {self._incarnation})'
            ),
            block_category=MergeBlockCategory.MERGE_NEEDS_REBASE,
            conflict_evidence=evidence,
        )
        if not req.result.done():
            req.result.set_result(outcome)
        return ordinal

    async def recompute(self) -> None:
        """Recompute and store the conflict-graph over the unfrozen suffix (task δ=1889).

        Enumerates the waiting requests in pool order (the ``waiting`` port,
        task 9935), resolves each item's branch head SHA and changed-paths footprint,
        builds footprint_edges (γ path-overlap) and textual_edges (β 3-way merge
        probe), and marks items that conflict with the current main tip.

        **Debounce** — short-circuits when the :class:`SuffixSignature` (the SET
        of waiting request_ids, main_sha, ``merge_pool.order``) is unchanged
        since the last recompute.  A submit/resubmit (new request_id), a
        landing (item removed + main advances) or a flip of the order breaks
        the signature and forces a full recompute; a reorder of the same
        requests does not, because no edge depends on the order.  Within a recompute, merge_tree_conflicts results are
        memoized by (base_sha, head_sha) to avoid duplicate probes.

        **Fail-open** — any probe error → conservative (treat as conflict/edge);
        items with missing branch refs are skipped without aborting.  Never raises.

        **Footprint** — under ``merge_pool.order`` ``'priority'`` it is what
        the branch itself changed, ``get_branch_changed_files(head)``
        (main...head, three-dot); a returned error is a probe error.  Under
        ``'arrival'`` it is approximated via ``get_changed_files(main_sha,
        head)`` (current-main..head delta), which also counts files main
        changed after the branch was cut, and can under-report a branch's
        footprint when main has since converged to identical content.

        **Textual pruning** — the β/γ contract idealises textual-conflict ⇒
        footprint-overlap.
        Downstream ζ/η consumers should treat ``footprint_edges`` as a
        best-effort (not guaranteed-complete) superset.  Only
        footprint-overlapping pairs are probed via merge_tree_conflicts,
        collapsing the O(n²) forks to the overlap subset; a missed footprint
        edge means the textual probe is skipped, so a genuine textual conflict
        could be silently omitted from ``textual_edges``.

        This method is async (forks git subprocesses) while snapshot() stays
        synchronous and cheap (reads the stored graph; no await).
        """
        # ── 1. Build ordered suffix list ──────────────────────────────────────
        # ε=1890 defensive exclusion: frozen items (currently verifying) must
        # never appear as suffix-graph nodes — the frozen/suffix partition is
        # invariant (§5.3). Compute the frozen-rid set once, then filter.
        frozen_rids: frozenset[str] = frozenset(
            req.request_id for req in self._frozen_requests()
        )
        suffix = [req for req in self._waiting() if req.request_id not in frozen_rids]
        ordered_rids = tuple(req.request_id for req in suffix)
        order = self._settings.order

        # ── 2. Debounce: fetch main_sha once, compare signature ───────────────
        try:
            main_sha = await self._git_ops().get_main_sha()
        except Exception:
            logger.warning('recompute_suffix_conflict_graph: get_main_sha failed; skipping')
            return

        # λ=1895 — cache the real main SHA BEFORE the debounce early-return so
        # it stays fresh even when the signature is unchanged and we return early.
        # snapshot()'s two_layer_invariants() call reads this field, not
        # _newest_frozen_commit() (the frozen-stack tip), to avoid a spurious
        # base-chain violation during normal in-flight verify.
        self.last_known_main_sha = main_sha

        sig = SuffixSignature(frozenset(ordered_rids), main_sha, order)
        if sig == self.signature:
            return  # Suffix + main unchanged — prior graph is still valid

        # ── 3. Empty suffix → sentinel ────────────────────────────────────────
        if not suffix:
            self.graph = EMPTY_SUFFIX_CONFLICT_GRAPH
            self.signature = sig
            return

        # ── 4. Resolve branch heads + footprints ─────────────────────────────
        # Per-item: (head_sha | None, changed_paths | None)
        heads: list[str | None] = []
        changed_paths_list: list[list[str] | None] = []
        # Initialised exactly once here so that a get_changed_files failure
        # (set to True below) survives into the signature-caching gate at the
        # end of this method.  Do NOT re-initialise this flag in later steps.
        _any_probe_error = False

        for req in suffix:
            ref = None
            head = None
            try:
                # Mirror resolve_queued_branch_ref: try prefixed form first
                # (bare-id contract: task/X wins), then bare.  Capturing the
                # SHA in the same pass avoids a redundant third rev-parse vs
                # the previous resolve_queued_branch_ref + resolve_branch_sha
                # pattern (each call forks a git subprocess).
                # task ν: req.branch.full_name IS the branch's real ref (a
                # non-task branch was resolved to it at intake), so a single
                # resolve replaces the old prefixed-then-bare try-both.
                prefixed = req.branch.full_name
                sha = await self._git_ops().resolve_branch_sha(prefixed)
                if sha is not None:
                    ref, head = prefixed, sha
            except Exception:
                logger.warning(
                    'recompute_suffix_conflict_graph: resolve_queued_branch_ref(%r) raised; '
                    'treating item as missing ref', req.branch.bare_id, exc_info=True,
                )
                ref = None
                head = None
            heads.append(head)

            if head is None:
                changed_paths_list.append(None)
                continue
            paths = await self._footprint(order, main_sha, head, ref)
            _any_probe_error = _any_probe_error or paths is None
            changed_paths_list.append(paths)

        # ── 5. Build footprint_edges via path-set intersection ────────────────
        detector = get_overlap_detector(None)
        footprint_edges: set[frozenset[str]] = set()

        # Precompute footprints once per item — avoids O(E·n) recomputation
        # inside the O(n²) pairwise loop (each detector.footprint() call
        # allocates a fresh frozenset; hoisting it drops that to O(n)).
        footprints_list: list[Footprint | None] = [
            detector.footprint(p) if p is not None else None
            for p in changed_paths_list
        ]

        for i in range(len(suffix)):
            fp_i = footprints_list[i]
            if fp_i is None:
                continue  # missing ref — skip pairwise comparison for this item
            for j in range(i + 1, len(suffix)):
                fp_j = footprints_list[j]
                if fp_j is None:
                    continue
                try:
                    overlap = detector.overlaps(fp_i, fp_j)
                except Exception:
                    logger.warning(
                        'recompute_suffix_conflict_graph: footprint overlap check '
                        'raised for pair (%s, %s); treating as overlap (fail-open)',
                        suffix[i].request_id, suffix[j].request_id,
                        exc_info=True,
                    )
                    overlap = True
                if overlap:
                    footprint_edges.add(frozenset({
                        suffix[i].request_id,
                        suffix[j].request_id,
                    }))

        # ── 6. Build textual_edges via merge_tree_conflicts (β) ──────────────
        # Only probe footprint-overlapping pairs (textual ⇒ footprint contract
        # from γ; note footprint is an approximation — see docstring caveat —
        # so a genuine textual conflict without a footprint edge is possible).
        # Memoize results by frozenset({head_a, head_b}) within this recompute
        # so a pair is probed at most once even when re-ordered.
        # None = the probe raised; treated as a conflict (fail-open).
        _probe_cache: dict[frozenset[str], ConflictProbe | None] = {}
        textual_edges: set[frozenset[str]] = set()

        # Build once — invariant across all footprint-edge iterations (O(n) vs O(E·n)).
        idx_map = {req.request_id: k for k, req in enumerate(suffix)}

        for fp_edge in footprint_edges:
            rids = tuple(fp_edge)
            i_idx = idx_map.get(rids[0])
            j_idx = idx_map.get(rids[1])
            if i_idx is None or j_idx is None:
                continue
            head_i = heads[i_idx]
            head_j = heads[j_idx]
            if head_i is None or head_j is None:
                # Conservative: missing ref → treat as textual conflict
                textual_edges.add(fp_edge)
                continue
            cache_key = frozenset({head_i, head_j})
            if cache_key in _probe_cache:
                pair_probe = _probe_cache[cache_key]
            else:
                try:
                    pair_probe = await self._git_ops().merge_tree_conflicts(head_i, head_j)
                except Exception:
                    logger.warning(
                        'recompute_suffix_conflict_graph: merge_tree_conflicts raised '
                        'for pair (%s, %s); treating as conflict (fail-open)',
                        suffix[i_idx].request_id, suffix[j_idx].request_id,
                        exc_info=True,
                    )
                    pair_probe = None
                    _any_probe_error = True
                _probe_cache[cache_key] = pair_probe
            if pair_probe is None or not pair_probe.clean:
                textual_edges.add(fp_edge)

        # ── 7. Probe each suffix item vs the frozen-prefix tip (η=1892) ──────────
        # η repoints the probe base from bare main_sha to frozen_prefix_tip().
        # When the frozen prefix is non-empty, the tip is the newest frozen
        # item's merge_commit (the speculative stack top that suffix items must
        # stack onto); when the frozen prefix is empty, frozen_prefix_tip()
        # returns main_sha unchanged, so δ's empty-prefix behaviour is
        # byte-identical to before.  This realizes "bounce the younger, let the
        # older proceed": the older item is already in the frozen prefix
        # (verifying), the younger sits in the suffix — probing the suffix item
        # against the frozen tip flags exactly the younger for a needs_rebase
        # bounce before it consumes a verify slot.
        # The _probe_cache is keyed by frozenset({probe_base, head}) so that any
        # pair already probed in the textual-edge step reuses its cached result.
        # The frozen prefix moves while the steps above await git, so the
        # counterparts are read together with the tip they describe.
        counterparts = tuple(req.task_id for req in self._frozen_requests())
        probe_base = self._frozen_prefix_tip(main_sha)
        conflicts_with_main: set[str] = set()
        evidence: dict[str, ConflictEvidence] = {}
        for k, req in enumerate(suffix):
            head = heads[k]
            if head is None:
                # Missing ref → skip (branch gone; no conservative mark here
                # because we can't even tell if the branch exists; skipping is
                # safer than always-conflicting for a deleted-branch item).
                continue
            cache_key = frozenset({probe_base, head})
            if cache_key in _probe_cache:
                tip_probe = _probe_cache[cache_key]
            else:
                try:
                    tip_probe = await self._git_ops().merge_tree_conflicts(probe_base, head)
                except Exception:
                    logger.warning(
                        'recompute_suffix_conflict_graph: merge_tree_conflicts(frozen_tip, %s) '
                        'raised for item %s; treating as conflicts_with_main (fail-open)',
                        head, req.request_id,
                        exc_info=True,
                    )
                    tip_probe = None
                    _any_probe_error = True
                _probe_cache[cache_key] = tip_probe
            if tip_probe is None:
                conflicts_with_main.add(req.request_id)
            elif not tip_probe.clean:
                conflicts_with_main.add(req.request_id)
                evidence[req.request_id] = ConflictEvidence(
                    conflicted_paths=tuple(tip_probe.conflicted_paths),
                    counterpart_task_ids=counterparts,
                )

        # ── 8. Store ──────────────────────────────────────────────────────────
        self.graph = SuffixConflictGraph(
            nodes=ordered_rids,
            textual_edges=frozenset(textual_edges),
            footprint_edges=frozenset(footprint_edges),
            conflicts_with_main=frozenset(conflicts_with_main),
            conflict_evidence=MappingProxyType(evidence),
        )
        # Only cache the debounce signature when every probe succeeded.  A
        # transient error leaves the signature un-stored so the next tick
        # re-probes rather than serving a stale conservative result behind the
        # debounce.
        if not _any_probe_error:
            self.signature = sig

    async def _footprint(
        self, order: MergePoolOrder, main_sha: str, head: str, ref: str | None,
    ) -> list[str] | None:
        """The paths branch *head* is taken to change, or None when the probe failed.

        Under ``'priority'`` what the branch itself changed (three-dot, against
        the main branch); under ``'arrival'`` the current-main..head delta.
        """
        if order == 'priority':
            paths, error = await self._git_ops().get_branch_changed_files(head)
            if error is None:
                return paths
            logger.warning(
                'recompute_suffix_conflict_graph: get_branch_changed_files failed for %r: %s; '
                'treating footprint as unknown', ref, error,
            )
            return None
        try:
            return await self._git_ops().get_changed_files(main_sha, head)
        except Exception:
            logger.warning(
                'recompute_suffix_conflict_graph: get_changed_files failed for %r; '
                'treating footprint as unknown', ref, exc_info=True,
            )
            return None

    async def _rebase_onto_frozen_tip(self, req: MergeRequest, frozen_tip: str) -> str | None:
        """Rebase *req* onto *frozen_tip*; the escalation reason when it did not land."""
        try:
            if await self._git_ops().rebase_onto_main(req.worktree, onto=frozen_tip):
                return None
        except WedgedWorktreeError as wedged:
            return (
                f'failed to rebase onto frozen tip {frozen_tip!r} and its abort left '
                f'the worktree mid-rebase: {wedged}'
            )
        return f'has a real rebase conflict onto frozen tip {frozen_tip!r}'

    async def bounce_conflicting_suffix_items(self) -> None:
        """η=1892 graph-time bounce: divert suffix items that conflict with the frozen tip.

        For each request_id in ``graph.conflicts_with_main``:

        1. Skip :class:`GroupMergeRequest` items (trains keep their existing
           TRAIN_REBASE_CONFLICT path), requests a deep chain reserves, and
           requests no lane buffer holds any more.  During an earlier item's
           rebase await, the verifier task's deep-chain walk
           (``MergeIntake.take_buffered``) or ``stop()``'s
           ``MergeIntake.drain_lanes_for_shutdown`` can take a request out of
           the buffers; its new owner has it, so it is neither rebased,
           counted, retired nor resolved here.  A relane during that await
           changes only ``req.lane``, so the request is bounced from the
           buffer it still occupies (task 7494; :meth:`_lane_holding`).
        2. Emit a structured ``needs_rebase`` log line.
        3. Bump the bounce registry; if the count exceeds
           ``merge_pool.bounce_cap`` (read now, so a reload retunes it) → escalate via :meth:`_escalate` (ordinal-bearing reason) WITHOUT
           rebasing.
        4. Else: attempt a mechanical rebase onto the frozen tip via
           ``rebase_onto_main(req.worktree, onto=frozen_tip)``.
           - True (clean) → leave the item in the lane buffer (re-queue);
             the future and ``merge_first_enqueued_at`` are untouched.
           - False (real conflict) → escalate via :meth:`_escalate`
             (ordinal-bearing reason); so does a ``WedgedWorktreeError``,
             whose reason says the abort left the worktree mid-rebase.

        After processing any bounce, set ``signature = None`` so the next
        :meth:`recompute` call re-probes reality (prevents a successfully-
        rebased item from being re-bounced off a stale graph).

        Called by :meth:`SpeculativeMergeWorker._acquire_next_request`
        immediately after :meth:`recompute` and before ``MergeIntake.pop_next_pickable()``,
        so bounced/escalated items are diverted before consuming a verify slot.

        Fail-open: if ``get_main_sha()`` raises, log a warning and return
        without touching any item.
        """
        if not self.graph.conflicts_with_main:
            return  # nothing to bounce — leave signature intact

        # Use the same main_sha that recompute() used to populate
        # conflicts_with_main.  A concurrent asyncio task (e.g. a verify
        # completion that mutates _inflight) can change the frozen prefix between
        # recompute() and here; a freshly-fetched main_sha would give a frozen_tip
        # inconsistent with the probe_base that actually flagged the conflict —
        # causing an unnecessary rebase/escalation off a stale graph (TOCTOU).
        # Reading signature.main_sha (stored by the debounce) gives exactly the
        # same base used during recompute().
        # Fall back to a fresh fetch only when the signature is None (cleared by a
        # prior bounce in the same acquire cycle — rare, but handle fail-open).
        if self.signature is not None:
            main_sha = self.signature.main_sha
        else:
            try:
                main_sha = await self._git_ops().get_main_sha()
            except Exception:
                logger.warning(
                    '_bounce_conflicting_suffix_items: get_main_sha failed; skipping bounce'
                )
                return

        frozen_tip = self._frozen_prefix_tip(main_sha)

        # A rid → MergeRequest index over all lane buffers, used only to find
        # the request object.  Its buffer is looked up when the request is
        # used: an earlier item's rebase await can let another coroutine take
        # it out of the buffers (task 7494; _lane_holding names who).
        rid_to_req: dict[str, MergeRequest] = {}
        for lane in MERGE_LANES:
            for req in self._lane_buffers()[lane]:
                rid_to_req[req.request_id] = req

        _any_bounced = False

        for rid in self.graph.conflicts_with_main:
            req = rid_to_req.get(rid)
            if req is None:
                continue  # item already gone (escalated or removed)
            if isinstance(req, GroupMergeRequest):
                continue  # trains keep their own TRAIN_REBASE_CONFLICT path
            if self._is_hidden(rid):
                # A deep chain's link (task 7720) is under a tip verify, and
                # the walk lands its built merge commit, not its branch; a
                # culprit scan's member (task 11052) waits for its scan.
                continue
            if self._lane_holding(req) is None:
                # Left the buffers during an earlier item's await: its new
                # owner has it.
                continue

            branch = req.branch.bare_id
            logger.info(
                '_bounce_conflicting_suffix_items: needs_rebase task_id=%s rid=%s '
                'branch=%s frozen_tip=%s',
                req.task_id, rid, branch, frozen_tip,
            )

            count = self.bounce_registry.record_bounce(branch)
            _any_bounced = True

            bounce_cap = self._settings.bounce_cap
            if count > bounce_cap:
                # Cap exceeded — escalate WITHOUT rebasing.
                ordinal = self._escalate(
                    req, f'bounce cap exceeded (count={count}, cap={bounce_cap})',
                    self.graph.conflict_evidence.get(rid),
                )
                if ordinal is not None:
                    logger.warning(
                        '_bounce_conflicting_suffix_items: cap exceeded task_id=%s '
                        'branch=%s count=%d cap=%d escalation=#%d; escalating without rebase',
                        req.task_id, branch, count, bounce_cap, ordinal,
                    )
                continue

            # Attempt mechanical rebase onto the frozen tip.
            unlanded = await self._rebase_onto_frozen_tip(req, frozen_tip)
            if unlanded is None:
                # Clean rebase — item stays in the lane buffer (re-queued).
                # Future and merge_first_enqueued_at are untouched.
                #
                # Downstream path note (design_double_rebase): the next call to
                # MergeIntake.pop_next_pickable() may pick this item for dispatch.  The
                # dispatch loop calls merge_to_main() which performs a
                # ``git merge --no-ff`` — NOT another rebase — so there is no
                # double-rebase hazard.  If actual_main has advanced past
                # frozen_tip since the bounce, the merge integrates those extra
                # main commits; this is expected behaviour for a speculative
                # queue.  pre_rebased is intentionally not updated: skip_verify
                # is always False for single-item merges (task-1724), so updating
                # it would be a no-op.
                logger.info(
                    '_bounce_conflicting_suffix_items: clean rebase; re-queued '
                    'task_id=%s branch=%s onto=%s',
                    req.task_id, branch, frozen_tip,
                )
            else:
                # Real conflict or wedged worktree — remove from lane buffer and escalate.
                ordinal = self._escalate(
                    req, unlanded, self.graph.conflict_evidence.get(rid),
                )
                if ordinal is not None:
                    logger.warning(
                        '_bounce_conflicting_suffix_items: rebase did not land task_id=%s '
                        'branch=%s onto=%s escalation=#%d; escalating: %s',
                        req.task_id, branch, frozen_tip, ordinal, unlanded,
                    )

        if _any_bounced:
            # Invalidate the debounce signature so the next recompute re-probes
            # reality.  A clean rebase mutates the branch HEAD; an escalated
            # item removes an entry — in both cases the cached graph is stale.
            self.signature = None
