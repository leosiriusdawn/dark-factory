"""The ten post-write identity passes over one Graphiti episode write, run under the caller's identity lock."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import re
from collections.abc import Awaitable, Collection, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, TypeVar

from shared.streak import KeyedStreaks

from fused_memory.backends.graphiti_client import ActiveEdgesError, AmbiguousEntityError
from fused_memory.backends.relates_to_schema import edge_is_active
from fused_memory.escalators.referent_repair_storm_escalator import (
    emit_referent_repair_storm_escalation,
)
from fused_memory.recon_state.dependency_direction_check import (
    DependencyDirectionFinding,
    build_dependency_index,
    check_dependency_direction,
    extract_dependency_facts,
)
from fused_memory.services.corroboration_commentary import remove_corroboration_commentary_edges
from fused_memory.utils.canonical_labels import Referent, parse_node_name, scan_content
from fused_memory.utils.referent_resolution import (
    REFERENT_SOURCES,
    ReferentSet,
    local_referent,
)
from fused_memory.utils.referent_verification import (
    _REFERENT_FINDING_WARN_CAP,
    REFERENT_CHECKS,
    REFERENT_FINDING_AXES,
    ReferentFinding,
    ReferentStats,
    _candidate_pool,
    _candidate_targets,
    _endpoint_referent,
    _implausible_target_reason,
    _referent_sort_key,
    _unresolvable_reason,
)
from fused_memory.utils.task_naming import (
    group_task_node_families,
    task_node_referent,
)

if TYPE_CHECKING:
    from fused_memory.backends.graphiti_client import GraphitiBackend
    from fused_memory.backends.task_backend_protocol import TaskBackendProtocol
    from fused_memory.services.write_journal import WriteJournal

logger = logging.getLogger(__name__)

_T = TypeVar('_T')


# The canonical relational verb for dependency facts, as in
# routing/classifier.py::_CATEGORY_PATTERNS.
_DEPENDENCY_FACT_RE = re.compile(r'\bdepends on\b', re.I)


def is_dependency_fact(fact: str | None) -> bool:
    """Return True when *fact* says ``depends on`` (case-insensitive, whole words)."""
    return bool(fact) and _DEPENDENCY_FACT_RE.search(fact) is not None  # type: ignore[arg-type]


# A priority override has several sub-attributes (boost_tier, pinned,
# reserve_now, TTL) that coexist as distinct valid edges on one subject, so the
# "priority override" phrase alone does not name a single-valued predicate.
# Each scalar matcher therefore requires the phrase AND its own token, in
# either order. The separators accept runs of hyphens and any whitespace,
# newlines included, because the facts are LLM-generated text.
_PRIORITY_OVERRIDE_TTL_FACT_RE = re.compile(
    r'\bpriority[-\s]+override\b.*\bTTL\b|\bTTL\b.*\bpriority[-\s]+override\b',
    re.I | re.S,
)
# reserve_now also accepts an underscore separator.
_PRIORITY_OVERRIDE_RESERVE_NOW_FACT_RE = re.compile(
    r'\bpriority[-\s]+override\b.*\breserve[-\s_]+now\b'
    r'|\breserve[-\s_]+now\b.*\bpriority[-\s]+override\b',
    re.I | re.S,
)


def is_priority_override_ttl_fact(fact: str | None) -> bool:
    """Return True when *fact* states a priority-override TTL value."""
    return (
        bool(fact) and _PRIORITY_OVERRIDE_TTL_FACT_RE.search(fact) is not None  # type: ignore[arg-type]
    )


def is_priority_override_reserve_now_fact(fact: str | None) -> bool:
    """Return True when *fact* states a priority-override reserve_now value."""
    return (
        bool(fact)
        and _PRIORITY_OVERRIDE_RESERVE_NOW_FACT_RE.search(fact) is not None  # type: ignore[arg-type]
    )


def is_priority_override_scalar_fact(fact: str | None) -> bool:
    """Return True when *fact* states any single-valued priority-override scalar.

    This union cannot tell TTL from reserve_now, so it must not decide which
    edge a fresh fact supersedes; ``priority_override_scalar_predicates`` does.
    """
    return is_priority_override_ttl_fact(fact) or is_priority_override_reserve_now_fact(fact)


_PRIORITY_OVERRIDE_SCALAR_PREDICATES: tuple[tuple[str, Any], ...] = (
    ('ttl', is_priority_override_ttl_fact),
    ('reserve_now', is_priority_override_reserve_now_fact),
)


def priority_override_scalar_predicates(fact: str | None) -> frozenset[str]:
    """Return the scalar classes *fact* states, a subset of ``{'ttl', 'reserve_now'}``.

    A set rather than one name, so a fact naming both scalars keeps both.
    """
    if not fact:
        return frozenset()
    return frozenset(
        name for name, matcher in _PRIORITY_OVERRIDE_SCALAR_PREDICATES if matcher(fact)
    )


@dataclass
class ReconcileStats:
    """What one ``EpisodeIdentityReconciler.run`` did, pass by pass.

    Each int field is the count its pass returned. All zeros with no
    ``errors`` means the episode was already converged.
    """

    corroboration_commentary_edges_removed: int = 0
    edges_deduped: int = 0
    dependency_edges_restored: int = 0
    sibling_edges_restored: int = 0
    stale_ttl_edges_invalidated: int = 0
    nodes_resolved: int = 0
    task_names_normalized: int = 0
    #: The verification pass's findings: which edge, which end, which check,
    #: and what it should have pointed at.
    referent_stats: ReferentStats = field(default_factory=lambda: ReferentStats())
    #: What the repair pass did about each finding, refusals included.
    repair_stats: ReferentRepairStats = field(
        default_factory=lambda: ReferentRepairStats()
    )
    #: One record per dependency-direction finding; a record whose
    #: ``contradicts_ground_truth`` is true names an edge that was retired.
    dependency_direction_findings: list[dict] = field(default_factory=list)
    #: The label of every pass that raised; its field keeps its default.
    errors: list[str] = field(default_factory=list)

    @property
    def dependency_direction_flagged(self) -> int:
        """The number of dependency-direction findings reported this run."""
        return len(self.dependency_direction_findings)


class RepairOutcome(StrEnum):
    """What the repair pass did about one finding."""

    #: ensure_entity_node then reassign_edge ran. ``moved=False`` here is
    #: reassign_edge's no-op on an edge that was already correct.
    REPAIRED = 'repaired'
    #: Left alone on purpose, nothing written. ``reason`` says which refusal:
    #: no determinable target, an implausible whole-set-fallback target, or a
    #: target name shared by several nodes (``AmbiguousEntityError``).
    UNREPAIRABLE = 'unrepairable'
    #: Both ends of one edge would land on one node, so the edge was skipped whole.
    DEGENERATE = 'degenerate'
    #: Nothing written because the backend did not cooperate: a write raised,
    #: or the target lookup was degraded so existence was unknown. An
    #: infrastructure signal, kept apart from the refusals.
    FAILED = 'failed'


#: Consecutive repairing episodes, per group, before the storm alarm fires.
#: Why ten: plans/review-all-s26-memory-service-write-path-and-graph-client-prd.md
#: §Rationale rehomed.
REFERENT_REPAIR_STREAK_THRESHOLD: int = 10


@dataclass(frozen=True, kw_only=True)
class ReferentRepair:
    """What the repair pass did about one :class:`ReferentFinding`, refusals included.

    Frozen with a tuple collection, so a consumer cannot rewrite the evidence;
    the emptied-node stamp is applied with :func:`dataclasses.replace`.
    """

    edge_uuid: str
    #: ``'source'`` or ``'target'``; with :attr:`edge_uuid`, the finding answered.
    which_end: str
    #: A bare string is coerced, and an unregistered one refused.
    outcome: RepairOutcome
    #: The node the end hung off, as ``reassign_edge`` re-read it when it ran.
    old_endpoint_uuid: str
    #: The verification check that produced the finding.
    check: str
    #: The node the end now points at; ``''`` unless repaired.
    new_endpoint_uuid: str = ''
    #: The target's canonical ``node_name``; ``''`` when no target was determined.
    intended_referent: str = ''
    #: Whether ``ensure_entity_node`` minted the target rather than resolving it.
    minted: bool = False
    #: Whether ``reassign_edge`` actually moved the endpoint.
    moved: bool = False
    #: Nodes whose summary reflects the repaired edge set: what
    #: ``reassign_edge`` refreshed plus what the backstop refreshed after it.
    summaries_refreshed: tuple[str, ...] = ()
    #: The emptied node the cleanup deleted, else ``''``.
    deleted_emptied_node: str = ''
    #: Why nothing was repaired: the finding's own reason (no target), the
    #: implausibility sentence, the duplicate-name refusal, the exception text,
    #: or the degraded-lookup deferral.
    reason: str = ''

    def __post_init__(self) -> None:
        try:
            outcome = RepairOutcome(self.outcome)
        except ValueError:
            raise ValueError(
                f'unregistered repair outcome {self.outcome!r}; registered outcomes are '
                f'{[member.value for member in RepairOutcome]}. Add it to RepairOutcome '
                'rather than recording a disposition no consumer can key off.'
            ) from None
        object.__setattr__(self, 'outcome', outcome)

    def to_dict(self) -> dict[str, Any]:
        """A JSON-safe dict keyed by field name; the tuple renders as a list."""
        return {
            'edge_uuid': self.edge_uuid,
            'which_end': self.which_end,
            'outcome': self.outcome.value,
            'old_endpoint_uuid': self.old_endpoint_uuid,
            'new_endpoint_uuid': self.new_endpoint_uuid,
            'intended_referent': self.intended_referent,
            'check': self.check,
            'minted': self.minted,
            'moved': self.moved,
            'summaries_refreshed': list(self.summaries_refreshed),
            'deleted_emptied_node': self.deleted_emptied_node,
            'reason': self.reason,
        }


@dataclass
class ReferentRepairStats:
    """One repair pass's records; every count is derived from them, never stored."""

    repairs: list[ReferentRepair] = field(default_factory=list)

    @property
    def repaired(self) -> int:
        """Endpoints actually moved (``moved=True``), so an already-correct edge is not counted."""
        return sum(
            1 for r in self.repairs if r.outcome == RepairOutcome.REPAIRED and r.moved
        )

    @property
    def flagged_unrepairable(self) -> int:
        """Records left alone on purpose: unrepairable plus degenerate, never failed."""
        return sum(
            1 for r in self.repairs
            if r.outcome in (RepairOutcome.UNREPAIRABLE, RepairOutcome.DEGENERATE)
        )

    @property
    def degenerate_edges(self) -> int:
        """Edges skipped whole; a degenerate edge has one record per end."""
        return len({r.edge_uuid for r in self.repairs if r.outcome == RepairOutcome.DEGENERATE})

    @property
    def failed(self) -> int:
        """Records the backend thwarted; nothing was written for them."""
        return sum(1 for r in self.repairs if r.outcome == RepairOutcome.FAILED)

    @property
    def nodes_minted(self) -> int:
        """Repair targets ``ensure_entity_node`` created."""
        return sum(1 for r in self.repairs if r.minted)

    @property
    def nodes_deleted(self) -> int:
        """Distinct emptied nodes deleted; one deletion may be stamped on several records."""
        return len({
            r.deleted_emptied_node for r in self.repairs if r.deleted_emptied_node
        })


class IdentityLockNotHeld(RuntimeError):
    """run() was called by a task that does not hold the group's identity lock."""

    def __init__(self, group_id: str) -> None:
        super().__init__(
            f'identity reconcile for group {group_id!r} refused: the calling task does not '
            f'hold its identity lock; call run() inside graphiti.identity_lock({group_id!r})'
        )
        self.group_id = group_id


@dataclass(frozen=True)
class EpisodeWriteResult:
    """What one graphiti_core ``add_episode`` result says about the write, read once.

    ``from_graphiti`` is the one defensive extraction of that result: the
    passes run after the episode is durable, so an unreadable shape must
    degrade to empty rather than raise.
    """

    episode_uuid: str | None
    edges: tuple[Any, ...]
    nodes: tuple[Any, ...]

    @classmethod
    def from_graphiti(cls, result: Any) -> EpisodeWriteResult:
        """Read *result*'s edges (``edges``, else ``entity_edges``), nodes and episode uuid.

        An edge uuid listed more than once is read once, as its last copy:
        graphiti_core returns ``resolved_edges + invalidated_edges`` without
        deduping and saves them in that order, each save replacing the edge's
        properties, so the last copy is what the store holds.

        ``episode_uuid`` is ``None`` unless ``result.episode.uuid`` is a
        non-empty ``str``; a property that raises counts as absent.
        """
        if result is None:
            return cls(episode_uuid=None, edges=(), nodes=())
        edges = getattr(result, 'edges', None) or getattr(result, 'entity_edges', None) or ()
        nodes = getattr(result, 'nodes', None) or ()
        try:
            uuid = getattr(getattr(result, 'episode', None), 'uuid', None)
        except Exception:
            uuid = None
        return cls(
            episode_uuid=uuid if isinstance(uuid, str) and uuid else None,
            edges=cls._last_copy_of_each_edge(edges),
            nodes=tuple(nodes),
        )

    @staticmethod
    def _last_copy_of_each_edge(edges: Collection[Any]) -> tuple[Any, ...]:
        """One edge per uuid, in first-listed order; an edge without one is kept as it is."""
        by_identity: dict[str | int, Any] = {}
        for edge in edges:
            uuid = getattr(edge, 'uuid', None)
            by_identity[uuid if isinstance(uuid, str) and uuid else id(edge)] = edge
        return tuple(by_identity.values())

    @property
    def minted_edges(self) -> tuple[Any, ...]:
        """The edges this episode extracted; graphiti_core sets ``episodes=[episode.uuid]`` on extraction and appends on a dedupe hit.

        Source: docs/ruling-overreach-guard-design-2026-10-01/design.md §2.5.
        """
        if self.episode_uuid is None:
            return ()
        return tuple(
            edge for edge in self.edges
            if (episodes := getattr(edge, 'episodes', None)) and episodes[0] == self.episode_uuid
        )

    def without_edges(self, uuids: Collection[str]) -> EpisodeWriteResult:
        return dataclasses.replace(
            self, edges=tuple(edge for edge in self.edges if getattr(edge, 'uuid', None) not in uuids),
        )


@dataclass(frozen=True)
class IdentityCounts:
    """A read-only snapshot of the reconciler's counters.

    The first three are monotonic process-lifetime totals a reader samples and
    differences; every bucket exists from construction.
    """

    #: Graphiti write ATTEMPTS per referent source, counted before add_episode,
    #: so a retried or dead-lettered item counts once per attempt and the
    #: counter stays live through a backend outage. Read it as a rate.
    referent_sources: Mapping[str, int]
    #: Verification findings per check, which partition the findings, and per
    #: finding axis, counted alongside the check, so the buckets do not sum.
    findings: Mapping[str, int]
    #: Repair totals: repaired, flagged_unrepairable, failed, nodes_minted, nodes_deleted.
    repairs: Mapping[str, int]
    #: The live per-group consecutive-repair streak, a gauge rather than a total.
    repair_streaks: Mapping[str, int]


_EDGE_END_ATTRS: tuple[tuple[str, str], ...] = (
    ('source', 'source_node_uuid'), ('target', 'target_node_uuid'),
)


@dataclass(frozen=True)
class _TaskLabelledEnd:
    """One edge end whose node name is a canonical task label, with the referents its edge's fact cites."""

    edge_uuid: str
    which_end: str
    endpoint_uuid: str
    endpoint_name: str
    referent: Referent
    other_referent: Referent | None
    cited: frozenset[Referent]


def _finding_for(
    end: _TaskLabelledEnd,
    check: str,
    *,
    group_id: str,
    declared: frozenset[Referent],
    declared_names: tuple[str, ...],
    ambiguous: frozenset[Referent],
    source: str,
) -> ReferentFinding:
    """The *check* finding for *end*; it names a target only when exactly one candidate survives."""
    candidates = _candidate_targets(
        referents=declared,
        cited=end.cited,
        endpoint=end.referent,
        other_endpoint=end.other_referent,
        ambiguous=ambiguous,
        source=source,
    )
    resolvable = len(candidates) == 1
    return ReferentFinding(
        edge_uuid=end.edge_uuid,
        which_end=end.which_end,
        group_id=group_id,
        project_id=group_id,
        check=check,
        old_endpoint_uuid=end.endpoint_uuid,
        old_endpoint_name=end.endpoint_name,
        endpoint_referent=end.referent,
        referent_set=declared_names,
        cited=tuple(r.node_name for r in sorted(end.cited, key=_referent_sort_key)),
        intended_referent=candidates[0] if resolvable else None,
        resolvable=resolvable,
        reason='' if resolvable else _unresolvable_reason(
            candidates,
            pool=_candidate_pool(
                referents=declared, cited=end.cited, endpoint=end.referent,
                ambiguous=ambiguous, source=source,
            ),
            cited=end.cited,
            endpoint=end.referent,
            other_endpoint=end.other_referent,
            ambiguous=ambiguous,
            source=source,
        ),
    )


class EpisodeIdentityReconciler:
    """Runs the identity passes over one episode write and owns their counters."""

    def __init__(
        self,
        *,
        graphiti: GraphitiBackend,
        write_journal: WriteJournal,
        known_projects: Mapping[str, str],
        taskmaster: TaskBackendProtocol | None,
        repair_streak_threshold: int = REFERENT_REPAIR_STREAK_THRESHOLD,
    ) -> None:
        self._graphiti = graphiti
        self._write_journal = write_journal
        self._known_projects: Mapping[str, str] = MappingProxyType(dict(known_projects))
        self._taskmaster = taskmaster
        self._repair_streak_threshold = repair_streak_threshold
        self._referent_source_counts: dict[str, int] = dict.fromkeys(REFERENT_SOURCES, 0)
        self._referent_finding_counts: dict[str, int] = dict.fromkeys(
            (*REFERENT_CHECKS, *REFERENT_FINDING_AXES), 0,
        )
        # Per group_id: the escalation queue is per-project, so one project's
        # clean writes must not reset another's run. Only the counts are read;
        # the storm gate thresholds them itself.
        self._referent_repair_streaks: KeyedStreaks[str] = KeyedStreaks(threshold=1)
        self._referent_repair_counts: dict[str, int] = dict.fromkeys(
            ('repaired', 'flagged_unrepairable', 'failed', 'nodes_minted', 'nodes_deleted'), 0,
        )
        self._dependency_direction_skip_logged = False

    @staticmethod
    def _normalize_fact(text: str) -> str:
        """Lowercase *text* and collapse its whitespace, as graphiti_core does.

        Two facts that differ only in case or spacing compare equal.
        """
        return re.sub(r'\s+', ' ', text.lower()).strip()

    async def _dedup_episode_edges(
        self, write: EpisodeWriteResult, *, group_id: str
    ) -> tuple[int, frozenset[str]]:
        """Delete all but one of the write's edges sharing one fact between one node pair.

        Edges are grouped by (source node, target node, normalized fact), and
        each group keeps its first active edge, else its first. The delete is
        irreversible, so a kept edge's uuid is never passed to it.
        Returns the number of edges ``bulk_remove_edges`` removed and the uuids
        it was given.
        """
        edges = write.edges
        if not edges:
            return 0, frozenset()

        survivors: dict[tuple[str, str, str], Any] = {}
        for edge in edges:
            src_uuid = getattr(edge, 'source_node_uuid', '') or ''
            tgt_uuid = getattr(edge, 'target_node_uuid', '') or ''
            fact_norm = self._normalize_fact(getattr(edge, 'fact', '') or '')
            key = (src_uuid, tgt_uuid, fact_norm)
            survivor = survivors.setdefault(key, edge)
            if edge_is_active(edge) and not edge_is_active(survivor):
                survivors[key] = edge

        kept = {getattr(edge, 'uuid', '') or '' for edge in survivors.values()}
        listed = dict.fromkeys(getattr(edge, 'uuid', '') or '' for edge in edges)
        doomed = [uuid for uuid in listed if uuid not in kept]
        if not doomed:
            return 0, frozenset()

        logger.info('Deduplicating %d edge(s) after add_episode', len(doomed))
        removed = await self._graphiti.bulk_remove_edges(doomed, group_id=group_id)
        return removed, frozenset(doomed)

    async def _dedup_episode_nodes(self, write: EpisodeWriteResult, *, group_id: str) -> int:
        """Collapse exact-name duplicates of every entity name the write touched.

        graphiti_core resolves an extracted node only against hybrid-search
        candidates, so it can mint a second node under a name that already
        exists. Each distinct name goes through
        ``GraphitiBackend._resolve_or_create_entity``, which resolves a lone
        match, no-ops on none and merges two or more into one survivor.

        A name whose resolve raises is logged and skipped; the next episode
        touching it heals it. Returns the number of names that resolved to a
        node, which counts resolves, not merges.
        """
        nodes = write.nodes
        if not nodes:
            return 0

        names: list[str] = []
        seen: set[str] = set()
        for node in nodes:
            name = getattr(node, 'name', '') or ''
            if not name or name in seen:
                continue
            seen.add(name)
            names.append(name)

        resolved = 0
        failed = 0
        for name in names:
            try:
                uuid = await self._graphiti._resolve_or_create_entity(name, group_id=group_id)
                if uuid is not None:
                    resolved += 1
            except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                raise
            except Exception:
                # Best-effort: a transient backend error (lock contention,
                # write timeout) must not fail an already-committed episode
                # write.  Log and continue so the episode reports success.
                logger.exception(
                    'Failed to resolve exact-name entity %r after add_episode; '
                    'will retry on next episode',
                    name,
                )
                failed += 1

        if resolved > 0:
            logger.info('Resolved %d exact-name entity/entities after add_episode', resolved)
        if failed > 0:
            logger.warning(
                'Failed to resolve %d exact-name entity/entities after add_episode',
                failed,
            )
        return resolved

    async def _restore_superseded_dependency_edges(
        self, write: EpisodeWriteResult, *, group_id: str
    ) -> int:
        """Clear ``invalid_at`` on every invalidated dependency-fact edge the write touched.

        Dependencies are additive, so graphiti_core's edge resolution never
        supersedes one legitimately; a real removal goes through
        ``remove_dependency`` instead. An edge whose restore raises is logged
        and skipped. Returns the number of edges restored.
        """
        edges = write.edges
        if not edges:
            return 0

        restored = 0
        failed = 0
        for edge in edges:
            if edge_is_active(edge):
                continue
            fact = getattr(edge, 'fact', '') or ''
            if not is_dependency_fact(fact):
                continue
            edge_uuid = getattr(edge, 'uuid', '') or ''
            try:
                await self._graphiti.update_edge(
                    edge_uuid, group_id=group_id, clear_invalid_at=True
                )
                restored += 1
            except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                raise
            except Exception:
                # Best-effort: a transient backend error (lock contention,
                # write timeout) must not fail an already-committed episode
                # write.  Log and continue so the episode reports success.
                logger.exception(
                    'Failed to restore dependency edge %s; will retry on next episode',
                    edge_uuid,
                )
                failed += 1

        if restored > 0:
            logger.info(
                'Restored %d falsely-superseded dependency edge(s) after add_episode',
                restored,
            )
        if failed > 0:
            logger.warning(
                'Failed to restore %d dependency edge(s) after add_episode',
                failed,
            )
        return restored

    async def _restore_falsely_superseded_sibling_edges(
        self, write: EpisodeWriteResult, *, group_id: str
    ) -> int:
        """Clear ``invalid_at`` on invalidated edges whose node pair no valid edge in the write restates.

        A legitimate supersession replaces a fact between two nodes with a
        newer fact between the same two, so an invalidated edge whose
        (source, target) pair no surviving edge of this write restates was
        superseded only for sharing a node with the new fact. An invalidated
        edge whose pair IS restated may be a real contradiction and is left
        alone. Dependency-fact edges are skipped: the dependency restore pass
        owns them. An edge whose restore raises is logged and skipped.
        Returns the number of edges restored.
        """
        edges = write.edges
        if not edges:
            return 0

        restated_pairs: set[tuple[str, str]] = set()
        for edge in edges:
            if not edge_is_active(edge):
                continue
            src = getattr(edge, 'source_node_uuid', '') or ''
            tgt = getattr(edge, 'target_node_uuid', '') or ''
            restated_pairs.add((src, tgt))

        restored = 0
        failed = 0
        for edge in edges:
            if edge_is_active(edge):
                continue
            if is_dependency_fact(getattr(edge, 'fact', '') or ''):
                # Exclusively _restore_superseded_dependency_edges's domain —
                # it already restores every invalidated dependency edge
                # unconditionally, earlier in the same post-write chain.
                continue
            src = getattr(edge, 'source_node_uuid', '') or ''
            tgt = getattr(edge, 'target_node_uuid', '') or ''
            if (src, tgt) in restated_pairs:
                # Same-node-pair invalidation: possibly a legitimate
                # contradiction. Leave to the LLM's judgment.
                continue
            edge_uuid = getattr(edge, 'uuid', '') or ''
            try:
                await self._graphiti.update_edge(
                    edge_uuid, group_id=group_id, clear_invalid_at=True
                )
                restored += 1
            except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                raise
            except Exception:
                # Best-effort: a transient backend error (lock contention,
                # write timeout) must not fail an already-committed episode
                # write.  Log and continue so the episode reports success.
                logger.exception(
                    'Failed to restore sibling edge %s; will retry on next episode',
                    edge_uuid,
                )
                failed += 1

        if restored > 0:
            logger.info(
                'Restored %d falsely-superseded sibling edge(s) after add_episode',
                restored,
            )
        if failed > 0:
            logger.warning(
                'Failed to restore %d sibling edge(s) after add_episode',
                failed,
            )
        return restored

    async def _invalidate_stale_superseded_ttl_edges(
        self, write: EpisodeWriteResult, *, group_id: str
    ) -> int:
        """Invalidate valid priority-override scalar edges that a fresh edge of the write supersedes.

        A fresh edge is a valid edge of the write that states a TTL or
        reserve_now scalar (``priority_override_scalar_predicates``). For each
        fresh edge's subject (source) node, every other valid edge on that node
        stating one of the same scalar classes is invalidated, so the newest
        write is the only valid edge of its (subject, scalar) shape. A
        candidate of a different class is left alone: TTL and reserve_now
        coexist on one subject.

        Only the subject is queried. ``get_valid_edges_for_node`` is
        undirected, and the target of a scalar fact is a value node shared by
        every subject that ever stated that scalar, so querying it would
        reach other subjects' edges.

        Each stale edge is stamped with the newest ``valid_at`` among its own
        subject's fresh edges, else now (UTC), and invalidated at most once.
        A write with no fresh edge issues no query. An edge whose
        invalidation raises is logged and skipped. Returns the number of edges
        invalidated.
        """
        edges = write.edges
        if not edges:
            return 0

        keep_uuids: set[str] = set()
        subject_node_uuids: set[str] = set()
        subject_predicates: dict[str, set[str]] = {}
        subject_stamps: dict[str, datetime] = {}
        for edge in edges:
            if not edge_is_active(edge):
                continue
            fresh_predicates = priority_override_scalar_predicates(
                getattr(edge, 'fact', '') or ''
            )
            if not fresh_predicates:
                continue
            edge_uuid = getattr(edge, 'uuid', '') or ''
            if edge_uuid:
                keep_uuids.add(edge_uuid)
            src = getattr(edge, 'source_node_uuid', '') or ''
            valid_at = getattr(edge, 'valid_at', None)
            if src:
                subject_node_uuids.add(src)
                subject_predicates.setdefault(src, set()).update(fresh_predicates)
                if valid_at is not None and (
                    src not in subject_stamps or valid_at > subject_stamps[src]
                ):
                    subject_stamps[src] = valid_at

        if not keep_uuids:
            return 0

        invalidated = 0
        failed = 0
        processed_uuids: set[str] = set()
        for node_uuid in subject_node_uuids:
            candidates = await self._graphiti.get_valid_edges_for_node(
                node_uuid, group_id=group_id,
            )
            stamp = subject_stamps.get(node_uuid) or datetime.now(UTC)
            fresh_classes = subject_predicates.get(node_uuid, set())
            for candidate in candidates:
                candidate_uuid = candidate.get('uuid', '') or ''
                if not candidate_uuid or candidate_uuid in keep_uuids:
                    continue
                candidate_classes = priority_override_scalar_predicates(
                    candidate.get('fact', '') or ''
                )
                if not (candidate_classes & fresh_classes):
                    continue
                if candidate_uuid in processed_uuids:
                    continue
                processed_uuids.add(candidate_uuid)
                try:
                    await self._graphiti.update_edge(
                        candidate_uuid, group_id=group_id, invalid_at=stamp,
                    )
                    invalidated += 1
                except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                    raise
                except Exception:
                    # Best-effort: a transient backend error (lock contention,
                    # write timeout) must not fail an already-committed episode
                    # write.  Log and continue so the episode reports success.
                    logger.exception(
                        'Failed to invalidate stale priority-override/TTL edge %s; '
                        'will retry on next episode',
                        candidate_uuid,
                    )
                    failed += 1

        if invalidated > 0:
            logger.info(
                'Invalidated %d stale superseded priority-override/TTL edge(s) '
                'after add_episode',
                invalidated,
            )
        if failed > 0:
            logger.warning(
                'Failed to invalidate %d stale priority-override/TTL edge(s) after add_episode',
                failed,
            )
        return invalidated

    async def _check_dependency_direction(
        self, write: EpisodeWriteResult, *, group_id: str
    ) -> list[dict]:
        """Report extracted dependency facts whose direction Taskmaster rejects.

        The classification rules live in
        ``recon_state/dependency_direction_check.py``.

        - An episode with no dependency fact returns ``[]`` without reading
          Taskmaster.
        - The project root is the group's entry in the known projects, with no
          fallback. Task ids overlap across projects, so an unregistered group
          is refused with a WARNING rather than judged against another
          project's graph.
        - A finding that contradicts ground truth retires its edge with
          ``invalid_at`` only; the fact text is never rewritten. An UNSUPPORTED
          finding is reported and its edge stays valid.
        - Best-effort: a failed read or a failed retire never raises, and a
          missing Taskmaster is logged once and never raises.
          ``CancelledError``, ``KeyboardInterrupt`` and ``SystemExit``
          propagate.

        Returns:
            One record (``DependencyDirectionFinding.to_dict()``) per reported
            finding. A contradicting finding is reported only once its edge
            has actually been retired.
        """
        facts = extract_dependency_facts(write.edges)
        if not facts:
            return []
        if self._taskmaster is None:
            if not self._dependency_direction_skip_logged:
                self._dependency_direction_skip_logged = True
                logger.info(
                    'dependency_direction_check_skipped: reason=%s facts=%d',
                    'no task backend wired (config.taskmaster absent)', len(facts),
                )
            return []
        project_root = self._known_projects.get(group_id)
        if not project_root:
            logger.warning(
                'Dependency-direction check SKIPPED for group_id=%r: the group is '
                'absent from `_known_projects` (%d known project(s)), and no '
                'fallback root is used. %d dependency fact(s) go unchecked.',
                group_id, len(self._known_projects), len(facts),
            )
            return []

        try:
            edge_map = await self._taskmaster.get_dependency_edges(project_root)
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            raise
        except Exception:
            logger.exception(
                'Dependency-direction check could not read ground truth for %s; '
                'skipping this episode',
                project_root,
            )
            return []

        index = build_dependency_index(edge_map or {})
        records: list[dict] = []
        for finding in check_dependency_direction(facts, index):
            record = await self._report_dependency_direction_finding(
                finding, group_id=group_id,
            )
            if record is not None:
                records.append(record)
        return records

    async def _report_dependency_direction_finding(
        self, finding: DependencyDirectionFinding, *, group_id: str
    ) -> dict | None:
        """Log *finding*, retiring its edge if it contradicts ground truth.

        Returns its record, or ``None`` when the retire failed.
        """
        record = finding.to_dict()
        if not finding.contradicts_ground_truth:
            logger.warning(
                'Extracted dependency fact is unsupported by Taskmaster ground '
                'truth (%s), edge %s left valid: %r — %s',
                finding.classification, finding.edge_uuid, finding.fact,
                record['ground_truth'],
            )
            return record
        logger.warning(
            'Extracted dependency fact contradicts Taskmaster ground truth (%s), '
            'retiring edge %s: %r — %s',
            finding.classification, finding.edge_uuid, finding.fact,
            record['ground_truth'],
        )
        try:
            await self._graphiti.update_edge(
                finding.edge_uuid, group_id=group_id, invalid_at=datetime.now(UTC),
            )
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            raise
        except Exception:
            logger.exception(
                'Failed to retire direction-mismatched edge %s; '
                'will retry on the next episode that re-asserts it',
                finding.edge_uuid,
            )
            return None
        return record

    async def _normalize_task_node_names(self, write: EpisodeWriteResult, *, group_id: str) -> int:
        """Collapse every spelling of each touched task's node onto one node named 'Task N'.

        Extraction mints task nodes under whatever spelling the text used
        ('task 132', 'tasks 153', 'task #1153'), so one task can split into a
        family of nodes. For each distinct task the write's nodes name, even
        when the write itself used the canonical spelling, one
        ``find_entity_nodes_by_name_substring`` probe on the number fetches
        candidates and ``group_task_node_families`` keeps the family members
        (why the rule is applied here and not in Cypher:
        ``plans/review-all-s26-memory-service-write-path-and-graph-client-prd.md``
        §Rationale rehomed).

        The family's first member in the backend's survivor-first order
        (highest provenance rank, then oldest, then uuid) survives. Every
        other member is merged into it, and only then is it renamed to the
        canonical name, so a failure part way never leaves two nodes named
        'Task N'. A family whose repair raises is logged and skipped. Returns
        the number of merges plus renames.
        """
        nodes = write.nodes
        if not nodes:
            return 0

        referents: dict[Referent, None] = {}
        for node in nodes:
            referent = task_node_referent(getattr(node, 'name', '') or '')
            if referent is not None:
                referents[referent] = None

        fixed = 0
        failed = 0
        for referent in referents:
            try:
                candidates = await self._graphiti.find_entity_nodes_by_name_substring(
                    referent.number, group_id=group_id,
                )
                members = group_task_node_families(candidates).get(referent, [])
                if not members:
                    continue
                survivor = members[0]
                for member in members[1:]:
                    await self._graphiti.merge_entities(
                        member['uuid'], survivor['uuid'], group_id=group_id,
                    )
                    fixed += 1
                if survivor['name'] != referent.node_name:
                    await self._graphiti.rename_entity_node(
                        survivor['uuid'], referent.node_name, group_id=group_id,
                    )
                    fixed += 1
            except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                raise
            except Exception:
                # Best-effort: a transient backend error (lock contention,
                # write timeout) must not fail an already-committed episode
                # write. Log and continue so the episode reports success.
                logger.exception(
                    'Failed to normalize task node family %r after add_episode; '
                    'will retry on next episode',
                    referent.node_name,
                )
                failed += 1

        if fixed > 0:
            logger.info(
                'Normalized %d task-entity node name(s) after add_episode', fixed,
            )
        if failed > 0:
            logger.warning(
                'Failed to normalize %d task-entity node family/families after add_episode',
                failed,
            )
        return fixed

    async def _verify_episode_referents(
        self, write: EpisodeWriteResult, *, group_id: str, referents: ReferentSet,
        content: str = '', referent_source: str = 'derived',
        ambiguous: ReferentSet | None = None,
    ) -> ReferentStats:
        """Record each edge end of *write* that hangs off a task node the write
        does not declare itself to be about; nothing is written to the graph. An
        end fails set membership when its referent is not in *referents*, and
        otherwise fails per-edge pairing when its edge's fact cites another
        declared referent but not the end's own. An undeclared end whose project
        qualifier names no registered project is counted and skipped instead. A
        finding names its target only when exactly one candidate survives.
        ``ambiguous=None`` re-derives the ambiguity set from *content*, while
        ``()`` is believed. Empty *referents* or an edgeless write is a no-op.
        Why the rules are shaped this way:
        ``plans/review-all-s26-memory-service-write-path-and-graph-client-prd.md``
        §Rationale rehomed, and the per-rule test classes of
        ``fused-memory/tests/test_referent_verification.py``.
        """
        if not referents or not write.edges:
            return ReferentStats()
        ambiguous_referents = self._ambiguity_set(ambiguous, content=content, group_id=group_id)
        task_ends, unresolved = self._walk_edge_endpoints(
            write, self._index_nodes(write), group_id=group_id,
        )
        findings, unregistered_qualifier = self._verification_findings(
            task_ends, group_id=group_id, referents=referents,
            ambiguous=ambiguous_referents, referent_source=referent_source,
        )
        stamped = await self._with_intended_endpoint_uuids(findings, group_id=group_id)
        await self._record_findings(
            stamped, group_id=group_id, episode_uuid=write.episode_uuid or '',
        )
        return ReferentStats(
            edges_scanned=len(write.edges),
            endpoints_checked=len(task_ends),
            endpoints_unresolved=unresolved,
            endpoints_unregistered_qualifier=unregistered_qualifier,
            findings=stamped,
        )

    @staticmethod
    def _ambiguity_set(
        ambiguous: ReferentSet | None, *, content: str, group_id: str,
    ) -> frozenset[Referent]:
        """The ambiguous referents, each localised to *group_id*: the producer's
        *ambiguous* when it sent one, even ``()``, and otherwise a permissive
        scan of *content*.
        """
        if ambiguous is None:
            ambiguous = scan_content(content, group_id=group_id).ambiguous if content else ()
        return frozenset(local_referent(ref, group_id=group_id) for ref in ambiguous)

    @staticmethod
    def _index_nodes(write: EpisodeWriteResult) -> dict[str, str]:
        """The name of each node of *write* that has both a uuid and a name, keyed by uuid."""
        names_by_uuid: dict[str, str] = {}
        for node in write.nodes:
            node_uuid = getattr(node, 'uuid', '') or ''
            node_name = getattr(node, 'name', '') or ''
            if node_uuid and node_name:
                names_by_uuid[node_uuid] = node_name
        return names_by_uuid

    @staticmethod
    def _walk_edge_endpoints(
        write: EpisodeWriteResult, names_by_uuid: Mapping[str, str], *, group_id: str,
    ) -> tuple[list[_TaskLabelledEnd], int]:
        """Every end of *write*'s edges whose node name is a task label, and how
        many ends name no node in *names_by_uuid*; an edge with a task-labelled
        end has its fact scanned once, permissively, for the referents both its
        ends are judged against.
        """
        task_ends: list[_TaskLabelledEnd] = []
        unresolved = 0
        for edge in write.edges:
            edge_uuid = getattr(edge, 'uuid', '') or ''
            endpoint_uuids = [getattr(edge, attr, '') or '' for _, attr in _EDGE_END_ATTRS]
            endpoint_names = [names_by_uuid.get(uuid, '') for uuid in endpoint_uuids]
            unresolved += endpoint_names.count('')
            parsed = [_endpoint_referent(name, group_id=group_id) for name in endpoint_names]
            if all(referent is None for referent in parsed):
                continue
            cited = frozenset(
                scan_content(getattr(edge, 'fact', '') or '', group_id=group_id).refs
            )
            for index, (which_end, _) in enumerate(_EDGE_END_ATTRS):
                referent = parsed[index]
                if referent is None:
                    continue
                task_ends.append(_TaskLabelledEnd(
                    edge_uuid=edge_uuid,
                    which_end=which_end,
                    endpoint_uuid=endpoint_uuids[index],
                    endpoint_name=endpoint_names[index],
                    referent=referent,
                    other_referent=parsed[1 - index],
                    cited=cited,
                ))
        return task_ends, unresolved

    def _verification_findings(
        self, task_ends: list[_TaskLabelledEnd], *, group_id: str,
        referents: ReferentSet, ambiguous: frozenset[Referent], referent_source: str,
    ) -> tuple[list[ReferentFinding], int]:
        """One finding per end that fails set membership or, being declared,
        per-edge pairing, and how many undeclared ends were skipped instead,
        each logged at INFO, because their qualifier names no registered project.
        """
        declared = frozenset(referents)
        declared_names = tuple(r.node_name for r in referents)
        findings: list[ReferentFinding] = []
        unregistered_qualifier = 0
        for end in task_ends:
            cited_declared = end.cited & declared
            if end.referent not in declared:
                qualifier = end.referent.project_id
                if qualifier and qualifier not in self._known_projects:
                    unregistered_qualifier += 1
                    logger.info(
                        'Referent verification skipped an endpoint whose '
                        'project qualifier is not a known project: %s',
                        {
                            'edge_uuid': end.edge_uuid,
                            'which_end': end.which_end,
                            'endpoint_name': end.endpoint_name,
                            'qualifier': qualifier,
                        },
                    )
                    continue
                check = 'set-membership'
            elif cited_declared and end.referent not in end.cited:
                check = 'per-edge-pairing'
            else:
                continue
            findings.append(_finding_for(
                end, check, group_id=group_id, declared=declared,
                declared_names=declared_names, ambiguous=ambiguous, source=referent_source,
            ))
        return findings, unregistered_qualifier

    async def _with_intended_endpoint_uuids(
        self, findings: list[ReferentFinding], *, group_id: str,
    ) -> list[ReferentFinding]:
        """*findings*, each one that names a target stamped with that node's uuid
        and whether its lookup degraded; one lookup per distinct target name.
        """
        lookup_by_name: dict[str, tuple[str | None, bool]] = {}
        stamped: list[ReferentFinding] = []
        for finding in findings:
            if finding.intended_referent is None:
                stamped.append(finding)
                continue
            name = finding.intended_referent.node_name
            if name not in lookup_by_name:
                lookup_by_name[name] = await self._intended_endpoint_uuid(
                    name, group_id=group_id,
                )
            endpoint_uuid, degraded = lookup_by_name[name]
            stamped.append(dataclasses.replace(
                finding, new_endpoint_uuid=endpoint_uuid, uuid_lookup_degraded=degraded,
            ))
        return stamped

    async def _record_findings(
        self, findings: list[ReferentFinding], *, group_id: str, episode_uuid: str,
    ) -> None:
        """Count every finding, log it (corroborated ones at INFO, the rest at
        WARNING up to a per-episode cap, then one storm line), and journal the
        resolvable ones in a single batch.
        """
        warned = 0
        suppressed = 0
        for finding in findings:
            self._referent_finding_counts[finding.check] += 1
            if not finding.resolvable:
                self._referent_finding_counts['unresolvable'] += 1
            if finding.corroborated:
                self._referent_finding_counts['corroborated'] += 1
                level = logging.INFO
            elif warned < _REFERENT_FINDING_WARN_CAP:
                level = logging.WARNING
                warned += 1
            else:
                suppressed += 1
                continue
            if logger.isEnabledFor(level):
                logger.log(level, 'Referent verification finding: %s', finding.to_dict())

        to_journal = [finding.to_dict() for finding in findings if finding.resolvable]
        if to_journal:
            await self._write_journal.log_referent_findings(
                to_journal, group_id=group_id, episode_uuid=episode_uuid,
            )

        if suppressed:
            logger.warning(
                'Referent verification finding storm: %d further finding(s) '
                'suppressed from this episode after the first %d were logged '
                'individually; per-check totals for the episode: %s. Every '
                'finding is on the return value and in the counters — only the '
                'log is capped.',
                suppressed,
                _REFERENT_FINDING_WARN_CAP,
                {
                    check: sum(1 for f in findings if f.check == check)
                    for check in REFERENT_CHECKS
                },
            )

    async def _intended_endpoint_uuid(
        self, name: str, *, group_id: str
    ) -> tuple[str | None, bool]:
        """Look up the uuid of the node *name* denotes through
        ``get_nodes_by_exact_name``, never writing, and return
        ``(uuid_or_None, degraded)``. Zero or several matching nodes give
        ``(None, False)``, because the repair resolves-or-mints either way. A
        lookup that raised gives ``(None, True)``, so the repair defers rather
        than mints (see :attr:`ReferentFinding.uuid_lookup_degraded`);
        cancellation, ``KeyboardInterrupt`` and ``SystemExit`` propagate.
        """
        try:
            rows = await self._graphiti.get_nodes_by_exact_name(
                name, group_id=group_id,
            )
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            raise
        except Exception:
            logger.warning(
                'Failed to resolve intended referent %r to a node uuid during '
                'referent verification; recording the finding without one',
                name, exc_info=True,
            )
            return None, True
        return (rows[0]['uuid'] if len(rows) == 1 else None), False

    async def _repair_episode_referents(
        self, stats: ReferentStats, *, group_id: str, episode_uuid: str = ''
    ) -> ReferentRepairStats:
        """Repair the edge ends verification found on the wrong node and return
        one record per finding. Findings are grouped by edge, in verification's
        order; an edge whose findings would put both ends on one node is
        skipped whole, and every other edge goes through
        :meth:`_repair_edge_findings`. Then the nodes the repairs emptied are
        cleaned up, the group's streak is recorded, and the storm alarm fires at
        the threshold. The uuid handed to ``reassign_edge`` is always
        ``ensure_entity_node``'s return, never the finding's
        ``new_endpoint_uuid``. *episode_uuid* is read only by the cleanup's
        foreign-relationship check, where ``''`` excludes nothing. Why:
        ``plans/review-all-s26-memory-service-write-path-and-graph-client-prd.md``
        §Rationale rehomed.
        """
        repair_stats = ReferentRepairStats()
        findings_by_edge: dict[str, list[ReferentFinding]] = {}
        for finding in stats.findings:
            findings_by_edge.setdefault(finding.edge_uuid, []).append(finding)

        endpoint_names: dict[str, str] = {
            f.old_endpoint_uuid: f.old_endpoint_name for f in stats.findings
        }

        for edge_uuid, edge_findings in findings_by_edge.items():
            if self._is_degenerate_edge(edge_findings):
                logger.warning(
                    'Referent repair: skipping degenerate edge %s WHOLE — both '
                    'ends would sit on one node (endpoints %s); repairing '
                    'either end alone would leave the edge half-attributed, '
                    'and repairing both would fold it into a self-referential '
                    'RELATES_TO. Recorded and left alone: %s',
                    edge_uuid,
                    sorted({f.old_endpoint_uuid for f in edge_findings}),
                    [f.to_dict() for f in edge_findings],
                )
                for finding in edge_findings:
                    repair_stats.repairs.append(ReferentRepair(
                        edge_uuid=finding.edge_uuid,
                        which_end=finding.which_end,
                        outcome=RepairOutcome.DEGENERATE,
                        old_endpoint_uuid=finding.old_endpoint_uuid,
                        check=finding.check,
                        reason=(
                            'both ends of this edge would sit on one node; '
                            'skipped whole rather than half-moved'
                        ),
                    ))
                continue

            await self._repair_edge_findings(
                edge_findings, repair_stats, group_id=group_id,
            )

        await self._cleanup_emptied_nodes(
            repair_stats, endpoint_names,
            group_id=group_id, episode_uuid=episode_uuid,
        )

        streak = self._record_referent_repair_pass(
            stats, repair_stats, group_id=group_id,
        )
        if streak is not None and streak >= self._repair_streak_threshold:
            await self._escalate_referent_repair_storm(
                repair_stats, group_id=group_id, streak=streak,
            )

        return repair_stats

    def _record_referent_repair_pass(
        self,
        stats: ReferentStats,
        repair_stats: ReferentRepairStats,
        *,
        group_id: str,
    ) -> int | None:
        """Add one pass to the repair totals and update the group's streak.

        The totals always accumulate. The streak counts consecutive episodes
        that moved an endpoint, by one per episode however many moved:

        * at least one endpoint moved: the streak grows by one;
        * nothing moved but a repair failed: unchanged, and no key is created,
          since a backend fault is evidence neither of a storm nor of health;
        * nothing moved and verification checked an endpoint: the run ends,
          the positive health signal;
        * nothing moved and nothing was checked: unchanged, no key created.

        Only a pass that looked and found nothing ends a run, so the common
        episode that checks nothing cannot keep the alarm from ever reaching
        the threshold.

        Returns the streak after an increment, else ``None``. The gate
        thresholds this value rather than re-reading the streak, so a pass that
        merely leaves a breached streak in place never re-pages.
        """
        self._referent_repair_counts['repaired'] += repair_stats.repaired
        self._referent_repair_counts['flagged_unrepairable'] += (
            repair_stats.flagged_unrepairable
        )
        self._referent_repair_counts['failed'] += repair_stats.failed
        self._referent_repair_counts['nodes_minted'] += repair_stats.nodes_minted
        self._referent_repair_counts['nodes_deleted'] += repair_stats.nodes_deleted

        if repair_stats.repaired:
            return self._referent_repair_streaks.failure(group_id).count
        if repair_stats.failed:
            return None
        if stats.endpoints_checked:
            self._referent_repair_streaks.success(group_id)
        return None

    async def _escalate_referent_repair_storm(
        self,
        repair_stats: ReferentRepairStats,
        *,
        group_id: str,
        streak: int,
    ) -> None:
        """File the repair-storm alarm for *group_id*; never raises a generic exception.

        It runs on every breach (``streak >= threshold``); folding a sustained
        storm into one operator entry is the escalator's dedupe. The project
        root is the group's entry in the known projects with no fallback: a
        missing root is logged as a refusal rather than filed into the server's
        working directory. The filing is blocking filesystem I/O, so it runs
        through ``asyncio.to_thread`` and is awaited, with the identity lock
        still held. A filing failure is logged and swallowed, since the
        repairs it reports have already committed; cancellation propagates.
        """
        project_root = self._known_projects.get(group_id)
        if not project_root:
            # A REFUSAL, never a guess. Structured so the operator who finds
            # this line has everything the escalation would have carried.
            logger.warning(
                'referent repair storm in group_id=%r (streak=%d, threshold=%d, '
                '%d repair(s) this episode) could NOT be escalated: the group '
                'is absent from `_known_projects`, so no project queue can be '
                'resolved. Not falling back to config.taskmaster.project_root '
                '(it defaults to the server cwd, where nobody is watching). '
                'Repairs continue. Records: %s',
                group_id, streak, self._repair_streak_threshold,
                repair_stats.repaired,
                [r.to_dict() for r in repair_stats.repairs],
            )
            return

        try:
            await asyncio.to_thread(
                emit_referent_repair_storm_escalation,
                project_root,
                project_id=group_id,
                streak=streak,
                threshold=self._repair_streak_threshold,
                repairs=repair_stats.repaired,
                records=[r.to_dict() for r in repair_stats.repairs],
            )
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            raise
        except Exception:
            logger.warning(
                'referent repair storm alarm for group_id=%r (streak=%d) could '
                'not be filed; the repairs themselves already committed and are '
                'unaffected',
                group_id, streak, exc_info=True,
            )

    async def _cleanup_emptied_nodes(
        self,
        repair_stats: ReferentRepairStats,
        endpoint_names: Mapping[str, str],
        *,
        group_id: str,
        episode_uuid: str = '',
    ) -> None:
        """Delete the nodes this pass emptied, when all four conditions hold.

        It runs after every reassignment of the episode, and checks in this
        order, cheapest first:

        1. A record moved an endpoint off the node (``repaired`` with
           ``moved=True``). The node that gained the edge is never a candidate.
        2. The name the finding reported parses as a canonical task label
           (``parse_node_name``, which is anchored, so 'Task 42 orchestrator'
           survives). A node with no known name is skipped.
        3. ``get_valid_edges_for_node`` returns nothing.
        4. ``count_foreign_relationships`` returns 0: nothing but this
           episode's own MENTIONS is attached, invalidated RELATES_TO history
           included.

        Condition 3 sees only valid RELATES_TO, while the delete is a DETACH
        DELETE, so a project-owned 'Task N' whose edges the stale-TTL pass just
        invalidated would otherwise lose its history. ``delete_entity(force=False)``
        re-runs condition 3's query, which only guards the race where the node
        gains a valid edge before the delete. Both imprecisions of condition 4
        (a self-loop counts twice; ``episode_uuid=''`` excludes nothing) only
        ever refuse a delete; if it refuses unexpectedly, investigate the node
        rather than relaxing the check.

        A deletion is stamped onto the matching records with
        :func:`dataclasses.replace`. A candidate whose check or delete raises
        is logged and skipped; cancellation propagates.
        """
        candidates: list[str] = []
        for record in repair_stats.repairs:
            if record.outcome != RepairOutcome.REPAIRED or not record.moved:
                continue
            uuid = record.old_endpoint_uuid
            if uuid in candidates:
                continue
            name = endpoint_names.get(uuid, '')
            if not name or parse_node_name(name) is None:
                continue
            candidates.append(uuid)

        for uuid in candidates:
            try:
                remaining = await self._graphiti.get_valid_edges_for_node(
                    uuid, group_id=group_id,
                )
                if remaining:
                    continue
                # CONDITION 4, and the only thing standing between this cleanup
                # and destroying a real entity's temporal history. Runs LAST
                # because it is the most expensive: an untyped degree query,
                # issued only for candidates that already passed the two free
                # local checks and the cheap typed one.
                foreign = await self._graphiti.count_foreign_relationships(
                    uuid, group_id=group_id, episode_uuid=episode_uuid,
                )
                if foreign:
                    logger.info(
                        'Referent repair: not deleting emptied node %s — it '
                        'still has %d relationship(s) that a DETACH DELETE '
                        'would destroy (invalidated RELATES_TO history, or '
                        'MENTIONS from an episode other than %r). The endpoint '
                        'move stands; the node does too',
                        uuid, foreign, episode_uuid,
                    )
                    continue
                await self._graphiti.delete_entity(
                    uuid, group_id=group_id, force=False,
                )
            except ActiveEdgesError:
                # A LOST RACE, not a failure: the node gained an edge between
                # our read and the delete, and force=False refused. Exactly
                # what that argument is for. INFO, because the outcome is
                # correct — the node is still there and still has an edge.
                logger.info(
                    'Referent repair: not deleting emptied node %s — it '
                    'gained a valid edge between the emptiness check and the '
                    'delete, and delete_entity(force=False) refused',
                    uuid,
                )
                continue
            except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                raise
            except Exception:
                # PER-CANDIDATE, and guarded SEPARATELY from the reassignments
                # above rather than sharing the outer `_run_pass`. `_run_pass`
                # substitutes an EMPTY ReferentRepairStats on a raise, which
                # would discard the structured record of every reassignment
                # that had ALREADY COMMITTED to the graph — reporting zero
                # repairs for an episode that performed several. That is the
                # exact silent-degradation shape INV-2 and the
                # no-silent-fail-soft invariant rule out. Cleanup is
                # opportunistic hygiene; the reassignment is the correctness
                # fix, and their failure domains must not be shared.
                #
                # Per-candidate so one node whose emptiness cannot be read does
                # not strand every other phantom node behind it.
                logger.warning(
                    'Referent repair: emptied-node cleanup failed for node %s; '
                    'the endpoint move(s) that emptied it already committed '
                    'and stand, but the node may remain as a phantom entity',
                    uuid, exc_info=True,
                )
                continue
            logger.info(
                'Referent repair: deleted emptied node %s (%r) — this pass '
                'moved its last edge off it',
                uuid, endpoint_names.get(uuid, ''),
            )
            for index, record in enumerate(repair_stats.repairs):
                if (
                    record.outcome == RepairOutcome.REPAIRED and record.moved
                    and record.old_endpoint_uuid == uuid
                ):
                    repair_stats.repairs[index] = dataclasses.replace(
                        record, deleted_emptied_node=uuid,
                    )

    @staticmethod
    def _is_degenerate_edge(findings: list[ReferentFinding]) -> bool:
        """Would repairing this edge's findings leave both ends on one node?

        True when two findings share an old endpoint (a self-loop on the wrong
        node), or two resolvable findings target the same rendered
        ``node_name``, which is what ``ensure_entity_node`` keys on (two
        Referents differing only in ``kind`` render the same name). Decided
        before any write, because ``reassign_edge``'s self-loop refusal would
        arrive after the first end had already moved.
        """
        if len(findings) < 2:
            return False
        endpoints = [f.old_endpoint_uuid for f in findings]
        if len(set(endpoints)) < len(endpoints):
            return True
        targets = [
            f.intended_referent.node_name for f in findings
            if f.resolvable and f.intended_referent is not None
        ]
        return len(set(targets)) < len(targets)

    async def _repair_edge_findings(
        self,
        findings: list[ReferentFinding],
        repair_stats: ReferentRepairStats,
        *,
        group_id: str,
    ) -> None:
        """Repair one non-degenerate edge's findings, recording each.

        Four dispositions leave a finding unwritten, checked in this order:

        1. No target was determined: ``unrepairable`` with verification's reason.
        2. The target lookup was degraded: ``failed``, deferred.
        3. A whole-set-fallback target that is not plausible
           (``_implausible_target_reason``): ``unrepairable``, never minted.
        4. ``ensure_entity_node`` raises ``AmbiguousEntityError`` because the
           target name is shared: ``unrepairable``.

        Otherwise ``ensure_entity_node`` then ``reassign_edge`` run under one
        guard, whose other failures record ``failed``. After a committed move
        the summary backstop runs under a separate guard, so its failure can
        never turn a real repair into ``failed``.
        """
        for finding in findings:
            intended = finding.intended_referent
            if not finding.resolvable or intended is None:
                # NEVER GUESS: no target was determined, so the finding is recorded
                # with verification's own reason, verbatim, and left alone.
                repair_stats.repairs.append(ReferentRepair(
                    edge_uuid=finding.edge_uuid,
                    which_end=finding.which_end,
                    outcome=RepairOutcome.UNREPAIRABLE,
                    old_endpoint_uuid=finding.old_endpoint_uuid,
                    check=finding.check,
                    reason=finding.reason,
                ))
                continue

            if finding.uuid_lookup_degraded:
                # The target lookup was degraded, so whether the node exists is
                # unknown: deferred as 'failed' rather than resolved or minted.
                logger.warning(
                    'Referent repair DEFERRED for edge %s (%s end): the lookup '
                    'of target %r was degraded, so the edge is left unrepaired '
                    'and recorded as failed: %s',
                    finding.edge_uuid, finding.which_end, intended.node_name,
                    finding.to_dict(),
                )
                repair_stats.repairs.append(ReferentRepair(
                    edge_uuid=finding.edge_uuid,
                    which_end=finding.which_end,
                    outcome=RepairOutcome.FAILED,
                    old_endpoint_uuid=finding.old_endpoint_uuid,
                    check=finding.check,
                    intended_referent=intended.node_name,
                    reason=(
                        f'the lookup of repair target {intended.node_name!r} '
                        'was DEGRADED (the backend did not answer), so whether '
                        'that node exists is unknown; the repair is deferred '
                        'rather than resolving-or-minting off an incomplete read'
                    ),
                ))
                continue

            if not finding.target_cited:
                # A whole-set-fallback target (the fact does not cite it) must be
                # plausible before ensure_entity_node can mint it. Existence is read
                # from verification's lookup, made under this same lock; a stale None
                # can only refuse.
                reason = _implausible_target_reason(
                    intended,
                    known_projects=self._known_projects,
                    target_node_exists=finding.new_endpoint_uuid is not None,
                )
                if reason:
                    logger.warning(
                        'Referent repair REFUSED for edge %s (%s end, endpoint '
                        '%r): the nominated target %r is not plausible, so the '
                        'edge is left unrepaired and recorded as such. %s',
                        finding.edge_uuid, finding.which_end,
                        finding.old_endpoint_name, intended.node_name, reason,
                    )
                    repair_stats.repairs.append(ReferentRepair(
                        edge_uuid=finding.edge_uuid,
                        which_end=finding.which_end,
                        outcome=RepairOutcome.UNREPAIRABLE,
                        old_endpoint_uuid=finding.old_endpoint_uuid,
                        check=finding.check,
                        intended_referent=intended.node_name,
                        reason=reason,
                    ))
                    continue

            # Per-finding containment: each finding names a distinct edge end, so
            # one failure must not abort the rest.
            try:
                target_uuid = await self._graphiti.ensure_entity_node(
                    intended.node_name, group_id=group_id,
                    # Never merge as a side effect of moving an edge; a shared name
                    # raises AmbiguousEntityError instead.
                    merge_duplicates=False,
                )
                result = await self._graphiti.reassign_edge(
                    finding.edge_uuid, target_uuid,
                    which_end=finding.which_end, group_id=group_id,
                )
                moved = bool(result.get('moved'))
            except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                raise
            except AmbiguousEntityError as exc:
                # Ahead of the generic arm: a duplicate-name refusal is the graph
                # needing a human, not a backend fault, so it is 'unrepairable' with
                # the group named from the exception's structured fields.
                logger.warning(
                    'Referent repair REFUSED for one edge end: the target name '
                    '%r resolves to %d nodes in %s, and collapsing them is not '
                    'this path to make. The edge is left unrepaired and '
                    'recorded as such: %s',
                    exc.name, len(exc.uuids), group_id, finding.to_dict(),
                )
                repair_stats.repairs.append(ReferentRepair(
                    edge_uuid=finding.edge_uuid,
                    which_end=finding.which_end,
                    outcome=RepairOutcome.UNREPAIRABLE,
                    old_endpoint_uuid=finding.old_endpoint_uuid,
                    check=finding.check,
                    intended_referent=intended.node_name,
                    reason=(
                        f'Repair target {exc.name!r} names a duplicate-name '
                        f'group in {exc.group_id!r}: {list(exc.uuids)!r}. '
                        'Collapsing them is irreversible and is deliberately '
                        'NOT done by the repair path — adjudicate the '
                        'duplicates by hand.'
                    ),
                ))
                continue
            except Exception as exc:
                logger.warning(
                    'Referent repair FAILED for one edge end; it is left '
                    'unrepaired and recorded as such (%s): %s',
                    exc, finding.to_dict(), exc_info=True,
                )
                repair_stats.repairs.append(ReferentRepair(
                    edge_uuid=finding.edge_uuid,
                    which_end=finding.which_end,
                    outcome=RepairOutcome.FAILED,
                    old_endpoint_uuid=finding.old_endpoint_uuid,
                    check=finding.check,
                    intended_referent=intended.node_name,
                    reason=f'{type(exc).__name__}: {exc}',
                ))
                continue

            # The move has committed, so a backstop failure must not book it as
            # 'failed'. Only a malformed result reaches this arm; the fallback
            # reports what reassign_edge said it refreshed, read so it cannot raise.
            refreshed: tuple[str, ...] = ()
            if moved:
                try:
                    refreshed = await self._backstop_endpoint_summaries(
                        result, group_id=group_id,
                    )
                except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                    raise
                except Exception:
                    logger.warning(
                        'Referent repair: the backstop summary refresh failed '
                        'wholesale for edge %s; the endpoint move already '
                        'committed and STANDS, and is recorded as a repair. '
                        'Only the summary regeneration is in doubt',
                        finding.edge_uuid, exc_info=True,
                    )
                    reported = (
                        result.get('refreshed_nodes')
                        if isinstance(result, dict) else None
                    )
                    refreshed = (
                        tuple(reported)
                        if isinstance(reported, (list, tuple)) else ()
                    )
            record = ReferentRepair(
                edge_uuid=finding.edge_uuid,
                which_end=finding.which_end,
                outcome=RepairOutcome.REPAIRED,
                # From reassign_edge's topology re-read, NOT from the finding.
                old_endpoint_uuid=result.get(
                    'old_endpoint_uuid', finding.old_endpoint_uuid,
                ),
                check=finding.check,
                new_endpoint_uuid=target_uuid,
                intended_referent=intended.node_name,
                # Verification found no node of this name under this same lock, and a
                # degraded lookup or a shared name never reaches here, so None means
                # the target was minted.
                minted=finding.new_endpoint_uuid is None,
                moved=moved,
                summaries_refreshed=refreshed,
            )
            repair_stats.repairs.append(record)

            if moved:
                # One INFO line per executed repair, gated on `moved` as
                # ReferentRepairStats.repaired is, so the two counts agree. It adds
                # only the group and the old endpoint's name to the record, and omits
                # deleted_emptied_node, which the cleanup stamps after this loop.
                settled = {
                    key: value
                    for key, value in record.to_dict().items()
                    if key != 'deleted_emptied_node'
                }
                logger.info(
                    'Referent repair executed: %s',
                    {
                        **settled,
                        'group_id': group_id,
                        'old_endpoint_name': finding.old_endpoint_name,
                    },
                )

    async def _backstop_endpoint_summaries(
        self, result: dict[str, Any], *, group_id: str
    ) -> tuple[str, ...]:
        """Refresh whichever affected endpoint summary ``reassign_edge`` did not report refreshing.

        ``reassign_edge`` refreshes both affected endpoints itself but swallows
        a per-node failure, reporting only successes in ``refreshed_nodes``.
        Refreshing just the remainder keeps the old endpoint's summary from
        still naming a referent it no longer carries, at no cost when nothing
        failed. A failed refresh here is logged and skipped, since the move has
        committed; cancellation propagates. A stale sentence carried by a
        VALID edge is not repaired here (why:
        ``plans/review-all-s26-memory-service-write-path-and-graph-client-prd.md``
        §Rationale rehomed).

        Returns what is now refreshed: the reported nodes plus this backstop's.
        """
        already = list(result.get('refreshed_nodes') or ())
        affected = [
            result.get('old_endpoint_uuid'), result.get('new_endpoint_uuid'),
        ]
        refreshed = list(already)
        for node_uuid in affected:
            if not node_uuid or node_uuid in refreshed:
                continue
            try:
                await self._graphiti.refresh_entity_summary(
                    node_uuid, group_id=group_id,
                )
            except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                raise
            except Exception:
                logger.warning(
                    'Referent repair: backstop summary refresh failed for node '
                    '%s (edge %s); the endpoint move already committed and '
                    'stands, but that node\'s summary may still name the '
                    'referent the edge no longer hangs off',
                    node_uuid, result.get('uuid'), exc_info=True,
                )
                continue
            refreshed.append(node_uuid)
        return tuple(refreshed)

    async def run(
        self,
        result: Any,
        *,
        group_id: str,
        referents: ReferentSet,
        ambiguous: ReferentSet | None,
        content: str,
        referent_source: str,
    ) -> ReconcileStats:
        """Run the ten identity passes over one ``add_episode`` *result*, in body order.

        The caller must hold ``graphiti.identity_lock(group_id)``; otherwise
        this raises ``IdentityLockNotHeld`` before touching the backend.
        *result* is read once through ``EpisodeWriteResult.from_graphiti``.

        The passes run in the order the body awaits them: the
        corroboration-commentary removal, the four edge passes, node dedup, task-name normalisation, referent verification,
        the repair of what verification found, and the dependency-direction
        check. Why that order:
        ``plans/review-all-s26-memory-service-write-path-and-graph-client-prd.md``
        §Rationale rehomed.

        A pass that raises is logged, its label is appended to
        ``ReconcileStats.errors``, its field keeps its default, and the later
        passes still run. Cancellation, ``KeyboardInterrupt`` and
        ``SystemExit`` propagate at once.

        *referents* is the set the write declared itself to be about; empty
        makes verification a no-op. *ambiguous* is the producer's ambiguity
        set; ``None`` (a row without one) makes verification re-derive it
        from *content*.
        """
        if not self._graphiti.identity_lock_held(group_id):
            raise IdentityLockNotHeld(group_id)
        write = EpisodeWriteResult.from_graphiti(result)
        stats = ReconcileStats()
        removed = await self._run_pass(
            stats, 'remove_corroboration_commentary_edges',
            remove_corroboration_commentary_edges(
                self._graphiti, write.minted_edges,
                group_id=group_id, episode_uuid=write.episode_uuid or '',
            ),
            (),
        )
        stats.corroboration_commentary_edges_removed = len(removed)
        write = write.without_edges(removed)
        stats.edges_deduped, deduped = await self._run_pass(
            stats, '_dedup_episode_edges',
            self._dedup_episode_edges(write, group_id=group_id), (0, frozenset()),
        )
        write = write.without_edges(deduped)
        stats.dependency_edges_restored = await self._run_pass(
            stats, '_restore_superseded_dependency_edges',
            self._restore_superseded_dependency_edges(write, group_id=group_id), 0,
        )
        stats.sibling_edges_restored = await self._run_pass(
            stats, '_restore_falsely_superseded_sibling_edges',
            self._restore_falsely_superseded_sibling_edges(write, group_id=group_id), 0,
        )
        stats.stale_ttl_edges_invalidated = await self._run_pass(
            stats, '_invalidate_stale_superseded_ttl_edges',
            self._invalidate_stale_superseded_ttl_edges(write, group_id=group_id), 0,
        )
        stats.nodes_resolved = await self._run_pass(
            stats, '_dedup_episode_nodes',
            self._dedup_episode_nodes(write, group_id=group_id), 0,
        )
        stats.task_names_normalized = await self._run_pass(
            stats, '_normalize_task_node_names',
            self._normalize_task_node_names(write, group_id=group_id), 0,
        )
        stats.referent_stats = await self._run_pass(
            stats, '_verify_episode_referents',
            self._verify_episode_referents(
                write, group_id=group_id, referents=referents,
                content=content, referent_source=referent_source,
                ambiguous=ambiguous,
            ),
            ReferentStats(),
        )
        # The repair consumes the verification's findings, so it is built only
        # after they exist; on a failed verification it walks none.
        stats.repair_stats = await self._run_pass(
            stats, '_repair_episode_referents',
            self._repair_episode_referents(
                stats.referent_stats, group_id=group_id,
                episode_uuid=write.episode_uuid or '',
            ),
            ReferentRepairStats(),
        )
        stats.dependency_direction_findings = await self._run_pass(
            stats, '_check_dependency_direction',
            self._check_dependency_direction(write, group_id=group_id), [],
        )
        return stats

    @staticmethod
    async def _run_pass(
        stats: ReconcileStats, label: str, coro: Awaitable[_T], default: _T,
    ) -> _T:
        """Await one pass; on failure log it, record *label* in ``stats.errors`` and return *default*.

        Cancellation, ``KeyboardInterrupt`` and ``SystemExit`` propagate.
        """
        try:
            return await coro
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            raise
        except Exception:
            logger.exception(
                'Sub-pass %s failed during the episode identity reconcile; '
                'continuing with the remaining sub-passes',
                label,
            )
            stats.errors.append(label)
            return default

    def record_referent_source(self, source: str) -> None:
        """Count one Graphiti write attempt under its referent source; call it before ``add_episode``."""
        self._referent_source_counts[source] += 1

    @property
    def counts(self) -> IdentityCounts:
        """A frozen snapshot of every counter and the live repair streaks."""
        streaks = self._referent_repair_streaks
        return IdentityCounts(
            referent_sources=MappingProxyType(dict(self._referent_source_counts)),
            findings=MappingProxyType(dict(self._referent_finding_counts)),
            repairs=MappingProxyType(dict(self._referent_repair_counts)),
            repair_streaks=MappingProxyType(
                {group: streaks.count(group) for group in streaks.tracked_keys},
            ),
        )
