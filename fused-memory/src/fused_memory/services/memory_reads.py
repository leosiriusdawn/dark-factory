"""The read queries MemoryService answers over the stores it was built with."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, NamedTuple, TypeVar, cast

from fused_memory.backends.relates_to_schema import edge_is_active
from fused_memory.models.enums import GRAPHITI_PRIMARY, MemoryCategory, SourceStore
from fused_memory.models.memory import (
    MemoryResult,
    graphiti_hit_attribution,
    mem0_category,
    mem0_hit_attribution,
)
from fused_memory.models.scope import Scope
from fused_memory.recon_state.recon_pool_map import CYCLE_SUMMARY_TTL_DAYS
from fused_memory.reconciliation.summary_pool import decode_cycle_summary_agent_outcome
from fused_memory.services import store_records
from fused_memory.services.id_resolver import IdResolver
from fused_memory.services.journaled_ops import journaled_op
from fused_memory.services.memory_metadata_policy import normalize_task_id_metadata
from fused_memory.services.read_telemetry import (
    fallback_search_summary,
    summarize_search_query,
    summarize_search_results,
)
from fused_memory.services.store_records import (
    created_at_to_utc_iso,
    degrade_or_reraise,
    edge_to_dict,
    node_to_dict,
    serialize_temporal,
    store_failure_diagnostics,
)
from fused_memory.services.topic_anchor import apply_topic_anchor, resolve_topic_anchor_enabled
from fused_memory.utils.async_utils import gather_or_raise

if TYPE_CHECKING:
    from fused_memory.backends.edge_detail import EdgeDetail
    from fused_memory.backends.episode_toolcall_leak_scan import EpisodeToolcallLeakScan
    from fused_memory.backends.graphiti_client import DatedEdgeDict, EdgeDict, GraphitiBackend
    from fused_memory.backends.mem0_client import Mem0Backend
    from fused_memory.backends.paged_read import PagedRead
    from fused_memory.config.schema import FusedMemoryConfig
    from fused_memory.models.memory import ReadRouteResult
    from fused_memory.recon_state.journal import ReconciliationJournal
    from fused_memory.recon_state.recon_ledger import ReconLedgerRecord, ReconLedgerStore
    from fused_memory.routing.router import ReadRouter
    from fused_memory.services.write_journal import WriteJournal

logger = logging.getLogger(__name__)


# Reciprocal Rank Fusion constant for the cross-store merge in
# MemoryService.search (task 3658, PRD D4 — deliberately a module constant, not
# config: it is part of the documented read contract, not an operator knob).
#
# The consequence worth internalizing: because K dominates the ranks in play
# (limit is typically <= 20), the fused value is an ORDINAL, never a similarity.
# Every possible score lives in the narrow band 1/(K+1) .. 1/(K+limit) — for
# K=60, roughly 0.0164 down to 0.0125. Do not read a fused score as "how
# similar"; per-store truth lives in metadata['store_score'].
RRF_K = 60


def _rrf_score(rank: int) -> float:
    """Reciprocal Rank Fusion score for a 1-based per-store rank (task 3658).

    The value is ORDINAL, never a similarity: rank-1 scores 1/(RRF_K + 1) =
    1/61 ~ 0.0164 and rank-2 scores 1/62 ~ 0.0161, regardless of how good
    either result actually is.  Consumers must not compare it across API
    versions or treat it as a distance; the honest per-store signal is
    ``metadata['store_score']`` (the Mem0 cosine; ``None`` for Graphiti, which
    exposes no scores at all — the very reason RRF was chosen over score
    calibration).

    The PRD writes fusion as ``Σ over stores of 1/(K + rank_store(r))``, but
    that sum degenerates to this single term for every result here: Graphiti
    results are keyed by edge uuid and Mem0 results by memory id, and there is
    no cross-store dedup anywhere in the pipeline, so no result is ever
    contributed by more than one store.  A real multi-term accumulator would be
    dead code no input can exercise.

    That degeneracy is exactly what fixes the Mem0 shut-out: with one term per
    result, the merged order becomes a rank INTERLEAVE (graphiti-1, mem0-1,
    graphiti-2, mem0-2, ...) rather than one store's results wholesale
    preceding the other's.
    """
    return 1.0 / (RRF_K + rank)


def _decode_mem0_tombstone(record: ReconLedgerRecord) -> dict | None:
    """A ``mem0_tombstone`` row's payload plus its own timestamps, or ``None`` (one WARNING).

    The one decode behind ``MemoryReads.get_mem0_deletion_tombstone`` and
    ``MemoryReads.find_mem0_deletion_tombstones``; that first method's
    docstring says why the row's timestamps are added under their own names.
    """
    try:
        payload = json.loads(record.payload_json)
    except (TypeError, ValueError):
        payload = None
    if not isinstance(payload, dict):
        logger.warning(
            'mem0 tombstone: unreadable payload for memory_id=%s in project=%s; '
            'reporting no tombstone',
            record.task_id,
            record.project_id,
            extra={'project_id': record.project_id, 'memory_id': record.task_id},
        )
        return None
    return {
        **payload,
        'tombstone_created_at': record.created_at,
        'tombstone_expires_at': record.expires_at,
    }


class MemoryNotFoundError(Exception):
    """Raised when a mem0 memory id is not found."""


def _edge_provenance(edge: Any) -> list[str]:
    return [str(ep) for ep in (getattr(edge, 'episodes', None) or [])]


def _surviving_search_edges(
    edges: Sequence[Any], planned_uuids: set[str], *, include_planned: bool, limit: int,
) -> list[tuple[Any, bool]]:
    """The first *limit* search edges a caller sees, each paired with whether it is planned-only.

    A retired edge is dropped, and so is a planned-only edge (every provenance
    episode planned) unless *include_planned*.
    """
    survivors: list[tuple[Any, bool]] = []
    for edge in edges:
        if len(survivors) >= limit:
            break
        if not edge_is_active(edge):
            continue
        provenance = _edge_provenance(edge)
        is_planned = bool(provenance) and all(ep in planned_uuids for ep in provenance)
        if is_planned and not include_planned:
            continue
        survivors.append((edge, is_planned))
    return survivors


def _edge_endpoint_uuids(edge: Any) -> tuple[str, ...]:
    """The distinct node uuids a graphiti-core ``EntityEdge`` joins, source first."""
    ends = (getattr(edge, 'source_node_uuid', None), getattr(edge, 'target_node_uuid', None))
    return tuple(dict.fromkeys(node_uuid for node_uuid in ends if node_uuid))


def _graph_search_result(
    edge: Any, rank: int, *, is_planned: bool, node_names: Mapping[str, str],
) -> MemoryResult:
    """A surviving search edge as a MemoryResult naming its endpoints, source first."""
    metadata: dict[str, Any] = {'store_rank': rank, 'store_score': None}
    if is_planned:
        metadata['planned'] = True
    return MemoryResult(
        id=getattr(edge, 'uuid', str(rank)),
        content=getattr(edge, 'fact', str(edge)),
        category=None,
        source_store=SourceStore.graphiti,
        relevance_score=_rrf_score(rank),
        provenance=_edge_provenance(edge),
        temporal=serialize_temporal(
            getattr(edge, 'valid_at', None), getattr(edge, 'invalid_at', None),
        ),
        entities=list(dict.fromkeys(
            node_names[node_uuid]
            for node_uuid in _edge_endpoint_uuids(edge)
            if node_uuid in node_names
        )),
        metadata=metadata,
        created_at=created_at_to_utc_iso(getattr(edge, 'created_at', None)),
        **graphiti_hit_attribution(getattr(edge, 'group_id', None)),
    )


class SearchResults(list):
    """list subclass returned by MemoryService.search carrying in-band degrade metadata.

    All ~11 internal list-consuming callers (context_assembler, targeted, flag_dedup,
    mem0_dedup, task_knowledge_sync) keep working unchanged — only tools.py reads the
    extra attributes (task 1812).

    Attributes:
        degraded: True when one or more selected stores raised or timed out.
        failed_stores: List of store name strings (SourceStore.value) that failed.
        failure_diagnostics: List of structured failure-diagnostic dicts (task 2653),
            one per failed store — see store_failure_diagnostics. Empty when
            degraded is False.

    .. warning::
        The `degraded`, `failed_stores`, and `failure_diagnostics` metadata do
        **not** survive list-returning operations (slicing, sorted(), concatenation,
        list comprehensions).  Those operations return a plain ``list``, silently
        dropping the degrade metadata. Callers that need the metadata after a
        transform should read the attributes *before* the transform, or pass the
        SearchResults object directly without intermediate list operations.
    """

    def __init__(
        self,
        iterable=(),
        *,
        degraded: bool = False,
        failed_stores=None,
        failure_diagnostics=None,
    ):
        super().__init__(iterable)
        self.degraded = degraded
        self.failed_stores: list[str] = failed_stores if failed_stores is not None else []
        self.failure_diagnostics: list[dict] = (
            failure_diagnostics if failure_diagnostics is not None else []
        )


def _search_result_summary(results: SearchResults, project_id: str) -> dict[str, Any]:
    """The journaled ``result_summary`` of a causation-tagged ``MemoryService.search``.

    The second producer of the shape whose single home is
    ``read_telemetry.py::summarize_search_results`` (INV-5). It summarises the
    RAW results, unlike the MCP tool site's GROUPED payload: grouping is applied
    only at the MCP boundary, so below it the raw list is what the caller gets.
    A telemetry fault must never break a search, so a raising summariser falls
    back to the full envelope marked ``telemetry_error``, never a bare count.
    """
    try:
        return summarize_search_results(results, failed_stores=results.failed_stores)
    except Exception:
        logger.warning(
            'search telemetry FAILED for project=%s; journalling the '
            'telemetry_error envelope',
            project_id,
            exc_info=True,
        )
        return fallback_search_summary(len(results), failed_stores=results.failed_stores)


class StoreFanOut(NamedTuple):
    """Every hit the routed stores returned, unranked, and which stores failed."""

    hits: list[MemoryResult]
    primary_store: SourceStore
    failed_stores: tuple[SourceStore, ...]
    failure_diagnostics: tuple[dict, ...]

    def search_results(self, window: list[MemoryResult]) -> SearchResults:
        """*window* carrying this fan-out's degrade metadata."""
        return SearchResults(
            window,
            degraded=bool(self.failed_stores),
            failed_stores=[s.value for s in self.failed_stores],
            failure_diagnostics=list(self.failure_diagnostics),
        )


def _fuse_and_filter(
    hits: list[MemoryResult],
    *,
    primary_store: SourceStore,
    categories: list[str] | None,
) -> list[MemoryResult]:
    """*hits* in fused order, narrowed to *categories*.

    Sorted by Reciprocal Rank Fusion score descending (task 3658, PRD D4).  The
    router's primary store is only a TIEBREAK, so neither store can fill
    ``limit`` and shut the other out; store rank is the final tiebreak, which
    makes the order total.  ``store_rank`` is read defensively, so a hit that
    lacks it can never raise here.

    Mem0 hits are already category-scoped server-side (``Mem0Backend.search``
    pushdown, task 1083), so the filter is defence-in-depth for them.  A
    Graphiti hit with no category survives when *categories* overlaps
    ``GRAPHITI_PRIMARY``, and when the overlap is one it is replaced by a copy
    carrying that category.  Never mutates *hits* or any element of it.
    """
    def sort_key(r: MemoryResult) -> tuple[float, int, int]:
        primary_rank = 0 if r.source_store == primary_store else 1
        return (-r.relevance_score, primary_rank, r.metadata.get('store_rank', 0))

    ranked = sorted(hits, key=sort_key)
    if not categories:
        return ranked
    cat_set = {MemoryCategory(c) for c in categories}
    graphiti_overlap = cat_set & GRAPHITI_PRIMARY
    ranked = [
        r for r in ranked
        if r.category in cat_set
        or (
            r.source_store == SourceStore.graphiti
            and r.category is None
            and graphiti_overlap
        )
    ]
    if len(graphiti_overlap) != 1:
        return ranked
    inferred = next(iter(graphiti_overlap))
    return [
        r.model_copy(update={'category': inferred})
        if r.source_store == SourceStore.graphiti and r.category is None
        else r
        for r in ranked
    ]


@dataclass(frozen=True)
class StoreInventory:
    """Which stores answered a listing, and what they hold.

    Each store contributes one pair: its listing, or the error that stopped
    it. Exactly one of each pair is set.
    """

    graph_ids: tuple[str, ...] | None
    graphiti_error: str | None
    mem0_projects: tuple[tuple[str, str], ...] | None
    mem0_error: str | None

    def __post_init__(self) -> None:
        for store, listing, error in (
            ('graphiti', self.graph_ids, self.graphiti_error),
            ('mem0', self.mem0_projects, self.mem0_error),
        ):
            if (listing is None) == (error is None):
                raise ValueError(
                    f'StoreInventory {store}: exactly one of listing and error must be set, '
                    f'got listing={listing!r} error={error!r}'
                )


_T = TypeVar('_T')


async def _listed(
    read: Awaitable[Iterable[_T]], timeout_seconds: float | None,
) -> tuple[tuple[_T, ...] | None, str | None]:
    """One store's listing as ``(items, None)``, or ``(None, error)`` when it failed or timed out."""
    try:
        async with asyncio.timeout(timeout_seconds):
            return tuple(await read), None
    except Exception as exc:
        return None, str(exc) or type(exc).__name__


class MemoryReads:
    """Read queries over the stores, router, journal and recon stores it was built with; it never writes a store."""

    def __init__(
        self,
        *,
        graphiti: GraphitiBackend,
        mem0: Mem0Backend,
        router: ReadRouter,
        config: FusedMemoryConfig,
        write_journal: WriteJournal,
        recon_ledger: ReconLedgerStore | None,
        recon_journal: ReconciliationJournal | None,
        planned_uuids: Callable[[str], Awaitable[set[str]]],
    ) -> None:
        """*config* is read live per call; *planned_uuids* answers a graph group's planned-only episode uuids at search time."""
        self._graphiti = graphiti
        self._mem0 = mem0
        self._router = router
        self._config = config
        self._write_journal = write_journal
        self._recon_ledger = recon_ledger
        self._recon_journal = recon_journal
        self._planned_uuids = planned_uuids

    @property
    def _journaled_op(self):
        """:func:`journaled_op` on this reader's journal.

        Unannotated on purpose: pyright infers the partial's remaining
        signature, so every call site's keywords stay checked.
        """
        return functools.partial(journaled_op, self._write_journal)

    # ------------------------------------------------------------------
    # Read: search
    #
    # Cross-store merge is Reciprocal Rank Fusion with RRF_K (task 3658, PRD
    # D4). The router's primary_store is a TIEBREAK, not precedence: it used to
    # order results wholesale, which let one store fill `limit` and made the
    # other structurally unreachable no matter how well it matched. Graphiti
    # emits no synthesized scores any more — it has none of its own to report,
    # which is why fusion is by rank rather than by calibrated score. See
    # `_rrf_score` and the `search` docstring for the full consumer contract.
    # ------------------------------------------------------------------

    async def search(
        self,
        query: str,
        project_id: str = 'main',
        categories: list[str] | None = None,
        stores: list[str] | None = None,
        limit: int = 10,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        include_planned: bool = False,
        anchor_topics: bool = True,
    ) -> list[MemoryResult]:
        """Unified search across both stores with automatic fan-out.

        When include_planned=False (default), edges and memories from planning
        episodes (temporal_context='planning') are excluded.  Set include_planned=True
        to include them — useful for reconciliation and auditing.

        Ordering (task 3658, PRD D4).  Each responding store ranks its own
        results — Mem0 by cosine descending, Graphiti by its backend rank — and
        the two are merged by Reciprocal Rank Fusion with ``K = RRF_K``, ties
        broken by (router primary store, store-internal rank).  The router's
        primary store is a TIEBREAK ONLY; it is no longer precedence, so
        neither store can fill ``limit`` and shut the other out.

        Scores.  ``relevance_score`` is the fused RRF value and is **ORDINAL,
        never a similarity**: single-store rank-1 is 1/61 ~ 0.0164 no matter
        how good the match is.  Do not threshold it, do not compare it across
        API versions, and do not compare it to a cosine.  Per-store truth lives
        in ``metadata``:

          - ``store_rank`` — int, 1-based rank within the store that returned
            it (over that store's surviving results; deliberately not
            renumbered by the category filter, since it is a per-store
            telemetry fact rather than a position in the merged output).
          - ``store_score`` — the Mem0 cosine, verbatim; ``None`` for Graphiti,
            whose public search() exposes no scores at all.

        ``degraded`` / ``failed_stores`` / ``failure_diagnostics`` and
        per-store error absorption are unchanged: a store that raises or times
        out is absorbed, and the surviving store's results are still returned.

        ``anchor_topics`` (task 3111).  The topic pin PROMOTES rather than
        adds: the window stays exactly ``limit`` long, so each pinned canonical
        evicts the lowest-ranked hit, and a pinned canonical carries no
        ``metadata['store_score']``.  That trade suits an agent-facing read and
        is wrong for a machine consumer that reads the window as a CANDIDATE
        SET, so such a caller passes ``anchor_topics=False``: one that
        thresholds or post-filters the window (the procedural_knowledge
        near-duplicate write guard in ``server/tools.py``), an idempotency
        check (``reconciliation/mem0_dedup.find_prior_memories``), or a marker
        sweep (``reconciliation/stages/task_knowledge_sync._query_stage2_flags``).
        The default stays ``True``, so a caller that forgets the flag gets the
        anchored behaviour rather than a silent correctness bug.  The pin is
        ``services/topic_anchor.py::apply_topic_anchor``.

        A call carrying ``causation_id`` (the reconciliation paths) journals
        one ``kind='read'`` row; a degraded, raising or cancelled search
        journals it as failed.
        """
        async with self._journal_search(
            query, project_id=project_id, agent_id=agent_id, session_id=session_id,
            limit=limit, causation_id=causation_id,
        ) as record:
            fanned = await self._fan_out(
                query, project_id=project_id, agent_id=agent_id, session_id=session_id,
                stores=stores, categories=categories, limit=limit,
                include_planned=include_planned,
            )
            ranked = _fuse_and_filter(
                fanned.hits, primary_store=fanned.primary_store, categories=categories,
            )
            window = ranked[:limit]
            if anchor_topics and resolve_topic_anchor_enabled(self._config.reconciliation):
                window = await apply_topic_anchor(
                    ranked,
                    limit=limit,
                    lookup=functools.partial(self.get_memories_by_metadata, project_id),
                    include_planned=include_planned,
                    categories=categories,
                )
            results = fanned.search_results(window)
            record(results)
        return results

    @contextlib.asynccontextmanager
    async def _journal_search(
        self,
        query: str,
        *,
        project_id: str,
        agent_id: str | None,
        session_id: str | None,
        limit: int,
        causation_id: str | None,
    ) -> AsyncIterator[Callable[[SearchResults], None]]:
        """Journal the search run inside the block; yields the recorder of its results.

        Without *causation_id* nothing is journaled and the recorder does
        nothing.  With one, the block runs inside one ``kind='read'`` journaled
        op on the RAW *project_id*: a raise or cancellation journals it as
        failed, and so does a degraded result handed to the recorder.
        """
        if not causation_id:
            yield lambda _results: None
            return
        async with self._journaled_op(
            'search', {**summarize_search_query(query), 'limit': limit},
            kind='read', source='mcp_tool', project_id=project_id,
            agent_id=agent_id, session_id=session_id, causation_id=causation_id,
        ) as op:
            def record(results: SearchResults) -> None:
                op.result_summary = _search_result_summary(results, project_id)
                if results.degraded:
                    op.fail('degraded: ' + ', '.join(results.failed_stores))

            yield record

    async def _fan_out(
        self,
        query: str,
        *,
        project_id: str,
        agent_id: str | None,
        session_id: str | None,
        stores: list[str] | None,
        categories: list[str] | None,
        limit: int,
        include_planned: bool,
    ) -> StoreFanOut:
        """Search every routed store concurrently within ``queue.search_timeout_seconds``.

        A store that times out or raises is absorbed into ``failed_stores`` and
        ``failure_diagnostics``; the surviving stores' hits are still returned.
        """
        scope = Scope(project_id=project_id, agent_id=agent_id, session_id=session_id)
        stores_override = [SourceStore(s) for s in stores] if stores else None
        route: ReadRouteResult = await self._router.route(query, stores_override)

        search_timeout = self._config.queue.search_timeout_seconds
        store_list: list[SourceStore] = []
        task_list: list[asyncio.Task] = []
        if SourceStore.graphiti in route.stores:
            store_list.append(SourceStore.graphiti)
            task_list.append(asyncio.create_task(
                self._search_graphiti(query, scope, limit, include_planned=include_planned)
            ))
        if SourceStore.mem0 in route.stores:
            store_list.append(SourceStore.mem0)
            task_list.append(asyncio.create_task(
                self._search_mem0(query, scope, limit, include_planned=include_planned, categories=categories)
            ))

        hits: list[MemoryResult] = []
        failed_stores: list[SourceStore] = []
        failure_diagnostics: list[dict] = []
        if task_list:
            done, pending = await asyncio.wait(
                task_list, timeout=search_timeout, return_when=asyncio.ALL_COMPLETED
            )
            for t in pending:
                t.cancel()

            timed_out_stores = [
                store_list[i] for i, t in enumerate(task_list) if t in pending
            ]
            if timed_out_stores:
                logger.warning(
                    f'Search timed out for stores: {[s.value for s in timed_out_stores]}'
                )
            failed_stores.extend(timed_out_stores)
            failure_diagnostics.extend(
                store_failure_diagnostics(
                    store, None, query=query, project_id=project_id, reason='timeout'
                )
                for store in timed_out_stores
            )

            for i, t in enumerate(task_list):
                if t not in done:
                    continue
                try:
                    hits.extend(t.result())
                except Exception as e:
                    diag = store_failure_diagnostics(
                        store_list[i], e, query=query, project_id=project_id, reason='exception'
                    )
                    logger.warning('search.store_failed', extra=diag)
                    failed_stores.append(store_list[i])
                    failure_diagnostics.append(diag)

        return StoreFanOut(
            hits, route.primary_store, tuple(failed_stores), tuple(failure_diagnostics),
        )

    async def _search_graphiti(
        self, query: str, scope: Scope, limit: int, include_planned: bool = False
    ) -> list[MemoryResult]:
        """Search Graphiti and convert results to MemoryResult.

        When include_planned=False (default), edges whose entire provenance is
        composed of planned-only episodes are excluded.  When include_planned=True,
        those edges are returned and marked with metadata['planned'] = True.

        Results are ranked by Graphiti's own backend ordering and carry, in
        metadata (task 3658):

          - ``store_rank``: 1-based rank, contiguous over the SURVIVING edges
            (an edge dropped for ``invalid_at`` or planned-only provenance does
            not consume a rank).
          - ``store_score``: always ``None`` — Graphiti's public ``search()``
            exposes no scores, and synthesizing one would be a lie the
            cross-store merge would then act on.

        ``relevance_score`` is the ordinal ``_rrf_score(store_rank)``, not a
        similarity.

        ``entities`` names each hit's endpoints, source first, from one
        ``get_node_names_by_uuids`` read over the survivors; that read is not
        caught, so its failure fails this leg.
        """
        edges = await self._graphiti.search(
            query=query,
            group_ids=[scope.graphiti_group_id],
            num_results=int(limit * 1.5) + 1,
        )

        # Fetch planned UUIDs once (avoid per-edge DB hits).
        planned_uuids = await self._planned_uuids(scope.graphiti_group_id)

        survivors = _surviving_search_edges(
            edges, planned_uuids, include_planned=include_planned, limit=limit,
        )
        endpoint_uuids = list(dict.fromkeys(
            node_uuid for edge, _ in survivors for node_uuid in _edge_endpoint_uuids(edge)
        ))
        names = (
            await self._graphiti.get_node_names_by_uuids(
                endpoint_uuids, group_id=scope.graphiti_group_id,
            )
            if endpoint_uuids else {}
        )
        # Rank over SURVIVORS only (task 3658): RRF maps rank directly to score,
        # so a gap would silently penalize Graphiti for facts the caller never sees.
        return [
            _graph_search_result(edge, rank, is_planned=is_planned, node_names=names)
            for rank, (edge, is_planned) in enumerate(survivors, start=1)
        ]

    async def _search_mem0(
        self,
        query: str,
        scope: Scope,
        limit: int,
        include_planned: bool = False,
        categories: list[str] | None = None,
    ) -> list[MemoryResult]:
        """Search Mem0 and convert results to MemoryResult.

        When include_planned=False (default), results tagged with planned=True
        in their metadata are excluded.  When include_planned=True they are returned.

        Results are ranked by Mem0's own cosine-descending ordering and carry,
        in metadata (task 3658):

          - ``store_rank``: 1-based rank, contiguous over the SURVIVING results
            (a result dropped for ``planned`` does not consume a rank).
          - ``store_score``: Mem0's raw cosine, verbatim and un-clamped — the
            honest per-store signal for the E1 retrieval probe and the task
            3212 telemetry.

        ``relevance_score`` is the ordinal ``_rrf_score(store_rank)``: the
        cosine no longer reaches it, so it is no longer comparable to a
        similarity.
        """
        # Forward categories so Mem0Backend pushes the filter down to Qdrant
        # (task 1083: prevents false-negatives caused by post-filtering on
        # an already-truncated top-N that excludes low-ranked matching memories).
        response = await self._mem0.search(query=query, scope=scope, limit=limit, categories=categories)
        mem0_results = response.get('results', [])
        results = []
        for item in mem0_results:
            content = item.get('memory', '')
            score = float(item.get('score', 0.0))
            meta = item.get('metadata', {}) or {}

            # Filter out planning-tagged results unless explicitly requested.
            if meta.get('planned') is True and not include_planned:
                continue

            category = mem0_category(meta)

            # Rank over SURVIVORS only (task 3658) — a result skipped above must
            # not consume a rank, since RRF maps rank directly to score.
            rank = len(results) + 1

            # COPY before stamping: `meta` is the dict object handed back by
            # Mem0Backend.search, i.e. the caller's own response structure.
            # Stamping into it would mutate that response in place.  The cosine
            # is stored raw and un-clamped — store_score is a plain dict value
            # with no pydantic bound, and clamping would corrupt the honest
            # per-store signal.  (The old min(score, 1.0) existed only to
            # satisfy MemoryResult.relevance_score's le=1.0; the RRF value is
            # <= 1/61, so that clamp is no longer needed there either.)
            metadata = dict(meta)
            metadata['store_rank'] = rank
            metadata['store_score'] = score

            results.append(MemoryResult(
                id=item.get('id', ''),
                content=content,
                category=category,
                source_store=SourceStore.mem0,
                relevance_score=_rrf_score(rank),
                metadata=metadata,
                created_at=item.get('created_at'),
                **mem0_hit_attribution(item, meta),
            ))
        return results

    # ------------------------------------------------------------------
    # Read: get_entity
    # ------------------------------------------------------------------

    async def get_entity(
        self,
        name: str,
        project_id: str = 'main',
        *,
        edge_limit: int = 10,
    ) -> dict:
        """Entity lookup in Graphiti — returns nodes + edges.

        Tries an exact, case-sensitive name match first (via
        graphiti.get_nodes_by_exact_name): canonical labels like "Task 115" resolve to
        the exact node instead of scattering across fuzzy neighbours. On an exact hit,
        fuzzy node search (search_nodes) is skipped entirely, and edges are fetched
        from each resolved node's uuid via graphiti.get_valid_edges_for_node (a uuid
        traversal) instead of a semantic fact search — this keeps edges consistent
        with the resolved node(s) rather than scattering across unrelated nodes that
        happen to be textually similar. When multiple nodes share the exact name
        (duplicate-name pathology), edges are fetched for every matched uuid and
        unioned, deduped by edge uuid, so `edges` stays consistent with the full
        `nodes` array. Only the fuzzy fallback below uses the semantic edge search.
        On no exact match, falls back to the fuzzy gather path.

        Concurrent Graphiti calls — both the exact-match branch's per-uuid
        get_valid_edges_for_node fetches and the fuzzy fallback's node/edge
        search — run via asyncio.gather(return_exceptions=True). This ensures no
        call becomes an orphaned background task in the error path: gather()
        awaits every coroutine to settlement before returning, even when one (or
        more) raise an exception. If any call fails, all exceptions are logged
        (warning) then the first exception is re-raised.

        Performance trade-off: the exact-match lookup below is a serial round-trip
        that runs in front of the fuzzy gather on every call — its result (hit vs.
        miss) gates which branch runs, so it cannot be folded into the concurrent
        gather(). This adds one extra round-trip of latency even to calls that end
        up on the fuzzy path. Accepted because canonical-label lookups (e.g.
        "Task 115") are this fast path's primary target; gating it behind a
        name-pattern regex was considered and rejected (see plan design_decisions)
        as added complexity that would leave non-numeric exact lookups (e.g.
        "Auth Service") still exposed to fuzzy neighbours for no benefit.

        Edge cap: `edge_limit` (default 10) applies ONLY to the fuzzy-fallback
        branch, where edges are gathered via a single graphiti.search() call
        passing edge_limit as num_results. graphiti.search returns edges in
        RELEVANCE-ranked order, so when an entity has more than `edge_limit`
        valid edges, the lowest-ranked ones are silently dropped — raise
        edge_limit to fetch more, or cross-check completeness via a direct
        search() call. The exact-match branch does NOT use edge_limit: its
        get_valid_edges_for_node traversal returns every valid edge for the
        resolved node uuid(s), uncapped. Both branches exclude invalidated
        edges (invalid_at set): the exact branch at the Cypher level
        (backends/relates_to_schema.py::ACTIVE_EDGE_PREDICATE), and the fuzzy
        branch via `relates_to_schema.py::edge_is_active` applied to the search() results,
        mirroring search()'s own drop (task 312) — so neither branch surfaces
        superseded facts (task 2726). Neither filters on `expired_at`: a
        restored edge keeps it (task 4714).

        EXACT vs. FUZZY edge sets are fundamentally different — TOPOLOGICAL
        vs. SEMANTIC — and comparing them across branches will produce
        false-positive "missing edges" findings. The exact branch's
        get_valid_edges_for_node (graphiti_client.py) runs a plain, uncached
        Cypher MATCH — `MATCH (n:Entity {uuid: $uuid})-[e:RELATES_TO]-()
        WHERE e.invalid_at IS NULL` — with no LIMIT and no ranking: it
        returns every RELATES_TO edge that is graph-connected to the
        resolved node uuid(s), full stop. The fuzzy branch's graphiti.search()
        instead does a semantic/relevance search over edge fact TEXT, which
        can surface edges whose fact merely mentions the entity's name (or is
        contextually related) without that edge being RELATES_TO-incident on
        this node at all. So an edge that appears in a search() result for
        this entity's name but is ABSENT from get_entity's exact-branch
        `edges` is not necessarily an omission bug — it may simply not be
        topologically connected to the resolved node. Before flagging
        get_entity as "silently omitting valid edges," confirm which branch
        was actually compared: the topological get_valid_edges_for_node set,
        or a semantic search() set. (This exact confusion produced a
        cross-project false positive: solar_challenge_platform's Stage-1
        reconciliation flagged get_entity for `review/briefing.yaml` as
        omitting edges found via search(); it became dark_factory task 2404,
        cancelled 2026-07-09 once the architect confirmed it was expected
        topological-vs-semantic divergence, not a bug.)

        Degraded fallback: if an embedding-provider rate-limit or quota error
        (openai.RateLimitError or a duck-typed equivalent — see
        store_records.py::is_rate_limit_or_quota_error) is raised by either the exact-match or
        fuzzy-fallback Graphiti calls, this returns the degraded superset
        dict {'nodes': [], 'edges': [], 'degraded': True, 'failed_stores':
        ['graphiti']} instead of raising. The RESPONSE SHAPE mirrors
        search()'s degraded/failed_stores convention, but the TRIGGER is
        narrower than search()'s: search() degrades on ANY per-store
        Exception (task 1812), whereas get_entity degrades ONLY on a
        classified rate-limit/quota error — a Graphiti connection failure,
        timeout, or other backend error still propagates as a hard
        exception here, unlike search(). All other errors (including
        asyncio.CancelledError, a BaseException that never reaches this
        except clause) propagate unchanged.
        """
        # NOTE: each try/except below wraps ONLY the awaited Graphiti calls, not
        # the local dict-building that follows a successful gather (node_to_dict/
        # edge_to_dict, the edge-dedup loop). Keeping that pure data-transformation
        # code outside the guarded region means a bug there raises normally instead
        # of risking mis-classification as a degraded quota error (see plan review).
        try:
            # See "Performance trade-off" above: this call is intentionally serial —
            # its 0/1/many result decides whether the fuzzy gather runs at all.
            exact = await self._graphiti.get_nodes_by_exact_name(name, group_id=project_id)
            if exact:
                uuids = [uuid for n in exact if (uuid := n.get('uuid'))]
                # Two-tier check via gather_or_raise (fused_memory.utils.async_utils),
                # mirroring the fuzzy fallback below: return_exceptions=True ensures a
                # transient failure in one concurrent get_valid_edges_for_node call
                # cannot leave sibling coroutines running as orphaned background
                # tasks. Pass 1 re-raises structured-cancellation signals; Pass 2
                # logs every exception, then raises the first (get_entity's local
                # Pass-2 semantics — see async_utils docstring).
                edge_results = await gather_or_raise(
                    (self._graphiti.get_valid_edges_for_node(u, group_id=project_id) for u in uuids),
                    label='get_entity: get_valid_edges_for_node failed',
                    logger=logger,
                )
        except Exception as exc:
            return degrade_or_reraise(exc, name)

        if exact:
            edge_lists = cast(list, edge_results)
            # Duplicate-name matches each contribute their own edges; dedup by
            # edge uuid so `edges` stays consistent with the (possibly
            # multi-node) `nodes` array instead of double-counting shared edges.
            seen: set = set()
            edges = []
            for edge_list in edge_lists:
                for e in edge_list:
                    edge_uuid = e.get('uuid')
                    if edge_uuid is not None:
                        if edge_uuid in seen:
                            continue
                        seen.add(edge_uuid)
                    edges.append(e)
            node_data = [node_to_dict(n) for n in exact]
            edge_data = [edge_to_dict(e) for e in edges]
            return {'nodes': node_data, 'edges': edge_data}

        try:
            # Two-tier check via gather_or_raise (fused_memory.utils.async_utils).
            # Both coroutines settle before either is inspected (no orphans).
            # Pass 1: re-raises structured-cancellation signals (CancelledError,
            #   KeyboardInterrupt, SystemExit) before any per-call logging —
            #   cancellation takes precedence over application-level failures
            #   regardless of position in the results list.
            # Pass 2: logs each captured Exception and raises the first — these
            #   are application-level failures from the Graphiti backend.
            results = await gather_or_raise(
                (
                    self._graphiti.search_nodes(
                        query=name,
                        group_ids=[project_id],
                        max_nodes=5,
                    ),
                    self._graphiti.search(
                        query=name,
                        group_ids=[project_id],
                        num_results=edge_limit,
                    ),
                ),
                label='get_entity: Graphiti call failed',
                logger=logger,
            )
        except Exception as exc:
            return degrade_or_reraise(exc, name)

        nodes = cast(list, results[0])
        edges = cast(list, results[1])

        node_data = [node_to_dict(n) for n in nodes]
        # Drop superseded edges (invalid_at set) so the fuzzy/semantic branch
        # presents the same valid-edge semantics as the exact/topological branch
        # (get_valid_edges_for_node's Cypher
        # backends/relates_to_schema.py::ACTIVE_EDGE_PREDICATE) and as
        # search() (task 312) — otherwise an agent resolving via the fuzzy
        # fallback could silently act on a stale fact (task 2726).
        edge_data = [edge_to_dict(e) for e in edges if edge_is_active(e)]

        return {'nodes': node_data, 'edges': edge_data}

    # ------------------------------------------------------------------
    # Read: get_edge (serves cite_edge and get_edge_by_uuid)
    # ------------------------------------------------------------------

    async def get_edge(self, edge_uuid: str, project_id: str) -> EdgeDetail:
        """The RELATES_TO edge *edge_uuid*, active or retired, with its endpoints.

        Raises EdgeNotFoundError on a miss, EdgeUuidNotUniqueError when more
        than one edge carries the uuid.
        """
        return await self._graphiti.get_edge_detail(edge_uuid, group_id=project_id)

    # ------------------------------------------------------------------
    # Read: get_entity_by_uuid (topological direct-UUID diagnostic — task 2086)
    # ------------------------------------------------------------------

    async def get_entity_by_uuid(self, entity_uuid: str, project_id: str) -> dict:
        """Fetch a single Entity node by UUID from Graphiti (topological readback).

        Unlike get_entity (name-based, with fuzzy fallback and a semantic edge
        gather), this is a direct UUID lookup with no edge gather — intended as
        a diagnostic for confirming node identity without the fuzzy/semantic
        matching that can mask duplicate-node pathology.

        Returns {uuid, name, summary} on success.  Raises NodeNotFoundError on
        miss.  group_id is mapped from project_id to match the Graphiti storage
        convention.
        """
        name, summary = await self._graphiti.get_node_text(entity_uuid, group_id=project_id)
        return {'uuid': entity_uuid, 'name': name, 'summary': summary}

    # ------------------------------------------------------------------
    # Read: get_memory (thin dispatcher for cite_memory — task β)
    # ------------------------------------------------------------------

    async def get_memory(self, memory_id: str, store: str, project_id: str) -> dict:
        """Fetch a memory by id from either Graphiti or Mem0.

        Returns a minimal metadata fingerprint dict:
          {category, agent_id, created_at} for mem0;
          {name, fact_snippet} for graphiti.

        WHERE EACH MEM0 FIELD LIVES, and why it is not obvious.  mem0's
        ``Memory.get`` / ``AsyncMemory.get`` (verified against installed mem0
        1.0.11, ``mem0/memory/main.py``) do not hand back the stored Qdrant
        payload as-is.  They LIFT ``promoted_payload_keys`` — ``user_id``,
        ``agent_id``, ``run_id``, ``actor_id``, ``role`` — to the record's TOP
        LEVEL, and EXCLUDE those same keys from ``metadata`` via
        ``core_and_promoted_keys``.  Every other payload key, ``category``
        among them, stays INSIDE ``metadata``.  So the correct reads are
        split across two levels, and reading either field at the other one
        yields ``None`` for every record ever stored — which is the defect
        task 5265 fixed, after 5/5 real ``cite_memory`` calls came back with
        ``category`` and ``agent_id`` null against payloads that carried both.

        TWO TRAPS the reads below must survive, both measured against the
        installed package:
          * ``metadata`` can be literally ``None``, not merely absent:
            ``MemoryItem.model_dump()`` always emits ``metadata: None`` and
            ``result_item['metadata']`` is overwritten only ``if
            additional_metadata:``.  The ``or {}`` is load-bearing.
          * a promoted key is copied only ``if key in memory.payload``, so
            ``agent_id`` can be absent from the record entirely — hence
            ``.get()``, never a subscript.

        AUDIT OF THE REMAINING PROMOTED KEYS.  ``agent_id`` is the only one
        this fingerprint touches.  ``user_id`` / ``run_id`` / ``actor_id`` /
        ``role`` are equally available at the top level and are deliberately
        NOT added: the three-key shape is a contract with
        ``ReconReportState.cite_memory``, ``reconciliation/prompts/__init__``
        and ``cli_stage_runner``'s JSON schema.

        This read is deliberately NOT re-routed through
        ``Mem0Backend.get_point_by_id`` to share
        ``reconciliation/citation_repair.py::_fingerprint_from_record``'s
        extraction: that would read ``created_at`` off the unnormalised raw
        payload instead of mem0's ``_normalize_iso_timestamp_to_utc`` value,
        regressing the one field that was always correct.  The two extractions
        agree on VALUES while still reading different SHAPES; that agreement
        is pinned by a test rather than by unifying the call path.

        Raises:
            EdgeNotFoundError: graphiti path, edge absent.
            MemoryNotFoundError: mem0 path, the id genuinely does not exist.
            TimeoutError: PROPAGATED from the backend read, never converted.

        A MISS and a TIMEOUT must never be conflated, in either direction:
        this function is where the two are still distinguishable, and
        ``ReconReportState.cite_memory`` renders a ``MemoryNotFoundError`` as
        ``memory_not_found`` — a false absence in a durable report.  The full
        chain, and the corroboration gate that bounds it, are stated once at
        ``backends/mem0_client.py::Mem0Backend.get``; do not re-derive them
        here.  Do not add a ``try/except TimeoutError`` either: ``Mem0Backend.
        get`` propagates precisely so this function can tell the two apart.
        """
        if store == 'graphiti':
            name, fact = await self._graphiti.get_edge_text(memory_id, group_id=project_id)
            return {'name': name, 'fact_snippet': fact[:120]}

        # mem0 path
        scope = Scope(project_id=project_id)
        rec = await self._mem0.get(memory_id, scope)
        if rec is None:
            raise MemoryNotFoundError(memory_id)
        metadata = rec.get('metadata') or {}
        return {
            'category': metadata.get('category'),
            'agent_id': rec.get('agent_id'),
            'created_at': rec.get('created_at'),
        }

    # ------------------------------------------------------------------
    # Read: get_episodes
    # ------------------------------------------------------------------

    async def get_episodes(
        self,
        project_id: str = 'main',
        last_n: int = 10,
    ) -> list[dict]:
        """Retrieve raw episodes from Graphiti."""
        episodes = await self._graphiti.retrieve_episodes(
            group_ids=[project_id],
            last_n=last_n,
        )
        return [
            {
                'uuid': getattr(ep, 'uuid', None),
                'name': getattr(ep, 'name', None),
                'content': getattr(ep, 'content', None),
                'created_at': created_at_to_utc_iso(getattr(ep, 'created_at', None)),
                'source': getattr(ep, 'source', None),
                'group_id': getattr(ep, 'group_id', None),
            }
            for ep in episodes
        ]

    # ------------------------------------------------------------------
    # Read: get_episode_content
    # ------------------------------------------------------------------

    async def get_episode_content(self, episode_uuid: str, project_id: str) -> str | None:
        """Fetch a single episode's original source text by UUID.

        Thin passthrough to graphiti.get_episode_by_uuid. Unlike get_episodes
        (recent-N only) or search results (edge/fact text only), this is the
        by-UUID episode-body lookup needed by the reconciliation promotion-time
        batch-plan gate (task 2033) to run is_batch_plan_framing on the
        episode's actual content. Returns None when the episode is not found;
        a Graphiti read timeout propagates as ``TimeoutError`` (see
        ``GraphitiBackend.get_episode_by_uuid``).
        """
        node = await self._graphiti.get_episode_by_uuid(episode_uuid, group_id=project_id)
        return getattr(node, 'content', None) if node is not None else None

    # ------------------------------------------------------------------
    # Read: deterministic metadata count
    # ------------------------------------------------------------------

    async def count_memories_by_metadata(
        self,
        project_id: str,
        filters: dict,
    ) -> int:
        return await store_records.count_memories_by_metadata(self._mem0, project_id, filters)

    async def scan_memory_content(
        self,
        project_id: str,
        needles: list[str] | None = None,
        *,
        filters: dict | None = None,
        exhaustive: bool = False,
        limit: int | None = None,
    ) -> dict:
        """Literal substring scan over Mem0 payload TEXT (task 3083, WORK b).

        Thin passthrough to ``Mem0Backend.scan_payload_text``. Neither semantic
        (``search``) nor metadata equality
        (``count_memories_by_metadata``/``get_memories_by_metadata``) — it
        matches the memory TEXT itself, which is the capability whose absence
        made the tool-call XML leak corpus unsweepable: a leaked serialized
        fragment carries almost no semantic signal, so a live 2026-07-26
        semantic probe for it returned zero.

        *needles* and *filters* of ``None`` are passed through AS ``None``;
        the backend supplies the default needle set from
        ``fused_memory.utils.toolcall_xml_leak.PREFILTER_NEEDLES`` so the
        sentinels are defined in exactly one place. The caller's collections
        are copied before use and never mutated.

        A ``task_id`` filter is normalized to str on the COPY, exactly as
        ``count_memories_by_metadata``/``get_memories_by_metadata`` do — see
        ``normalize_task_id_metadata``'s docstring. The backend turns every
        filter entry into a ``MatchValue`` equality condition and Qdrant's
        payload filter is TYPE-SENSITIVE, so without this an int ``task_id``
        would match nothing and return an empty scan with no error: a
        silently-wrong clean verdict, which is the exact failure class this
        tool exists to eliminate.

        Returns ``{'matches': [...], 'scanned': int, 'truncated': bool,
        'collection': str}`` — a verbatim passthrough of
        ``Mem0Backend.scan_payload_text``'s result.

        ``collection`` names the Qdrant collection the backend actually
        scrolled. It is part of the shape because a scan result is a
        MEASUREMENT of a collection, and one that does not identify what it
        measured cannot be audited later (task 3243). Note that the MCP
        ``scan_memory_content`` tool rebuilds its response from an explicit
        key whitelist and deliberately does NOT forward this key; direct
        callers of this method — such as
        ``scripts/sweep_toolcall_xml_leak.py`` — do receive it.

        A Qdrant read-timeout is PROPAGATED (raises ``TimeoutError``), not
        returned as an empty match list — a timed-out scan must never be
        mistaken for a clean corpus — and is surfaced at the MCP boundary as
        ``{'error', 'error_type': 'TimeoutError'}`` by ``@mcp_tool_errors``.
        """
        scope = Scope(project_id=project_id)
        scan_filters = None
        if filters is not None:
            scan_filters = dict(filters)
            normalize_task_id_metadata(scan_filters)
        return await self._mem0.scan_payload_text(
            scope=scope,
            needles=list(needles) if needles is not None else None,
            filters=scan_filters,
            exhaustive=exhaustive,
            limit=limit,
        )

    async def scan_episode_toolcall_leaks(self, project_id: str) -> EpisodeToolcallLeakScan:
        """The Graphiti counterpart of :meth:`scan_memory_content`: which of the
        project's episodes carry a leaked tool-call fragment."""
        return await self._graphiti.scan_episode_toolcall_leaks(group_id=project_id)

    async def get_memories_by_metadata(
        self,
        project_id: str,
        filters: dict,
        limit: int = 1000,
    ) -> list[dict]:
        return await store_records.get_memories_by_metadata(self._mem0, project_id, filters, limit)

    async def get_memory_by_id(
        self,
        project_id: str,
        memory_id: str,
    ) -> dict | None:
        return await store_records.get_memory_by_id(self._mem0, project_id, memory_id)

    async def cosine_to_memories(
        self, *, query: str, memory_ids: Sequence[str], project_id: str,
    ) -> dict[str, float]:
        """The Mem0 cosine of *query* to each listed memory id: ``{id: cosine}``.

        On the scale search stamps as ``metadata['store_score']``; ids not in
        the store are omitted.  Errors propagate: the caller owns any fail-open.
        """
        return await self._mem0.cosine_to_points(query, memory_ids, Scope(project_id=project_id))

    async def get_mem0_deletion_tombstone(
        self,
        project_id: str,
        memory_id: str,
    ) -> dict | None:
        """Why a tombstoning delete path deleted Mem0 record *memory_id*, or ``None``.

        Reads the ``mem0_tombstone`` ledger row written by the
        :mod:`~fused_memory.reconciliation.mem0_tombstone` writers after a
        confirmed delete on a tombstoning path (enumerated in that module's
        docstring), and returns its decoded payload: which delete path took
        the record (``deleter``), which run
        performed the deletion (``deleting_run_id``), which agent issued it
        (``deleting_agent_id``, ``None`` for a Python sweep), when
        (``deleted_at``), the surviving canonical that absorbed it
        (``absorbed_by``, ``None`` when nothing did), and the victim's
        identifying metadata (``kind``, ``record_type``, ``source``,
        ``recon_pool``, ``run_id``, ``created_at``).

        The row's own timestamps are added as ``tombstone_created_at`` /
        ``tombstone_expires_at`` rather than merged bare, because the payload
        already carries a ``created_at`` — the VICTIM's, i.e. how old the
        evicted record was — while the row's is when the tombstone was
        written. Flattening them together would clobber the former with the
        latter, reproducing exactly the kind of run/timestamp conflation that
        made the original recon-gate-165 report unreadable.

        **Strictly additive** (task 3041): this is a sibling of
        :meth:`get_memory_by_id`, which is deliberately left untouched. Its
        ``None``-on-miss contract is load-bearing for at least three
        in-process callers (``reconciliation/citation_verifier.py``,
        reconciliation stage1, and ``server/recon_report.py``'s
        ``cite_memory``), all of which branch on ``is None``; widening it to
        return a dict-with-tombstone would silently flip every one of them.
        The tombstone is instead surfaced at the MCP boundary, on
        ``server/tools.py``'s ``get_memory_by_id`` not-found branch, so the
        exact query that dead-ended for the audit now self-explains.

        Fail-safe throughout — a tombstone is diagnostic, so a problem
        reading one must never be worse than not having it. No ledger wired
        (``recon_ledger_enabled=False``, the same constructor-time
        ``recon_ledger=None`` that :meth:`get_cycle_summary_presence`
        reads), no row, a payload that is
        undecodable or not a JSON object, and a *raising* store read (ledger
        not initialized, SQLite locked/corrupt, aiosqlite thread error) all
        return ``None``.

        The two FAULT cases — malformed payload and a raising store read —
        each log one WARNING (the latter with ``exc_info``); the two ordinary
        states (no ledger, no row) log nothing. That split is the point: a
        broken tombstone store must not be indistinguishable from "no
        tombstone exists", which is the same undiscoverability class task 3041
        was filed to fix (loud-over-silent / no-silent-fail-soft, see
        ``docs/legibility/design-invariants.md``). The store guard lives HERE
        rather than only at the MCP boundary so that "fail-safe throughout"
        holds for every caller, not just the one that happens to wrap it
        (reviewer finding robustness, task 3041 amendment pass).

        ``None`` therefore means "no readable tombstone", which covers both
        "never deliberately deleted" and "the tombstone expired past
        :data:`~fused_memory.reconciliation.mem0_tombstone.MEM0_TOMBSTONE_TTL_DAYS`".
        A tombstone proves deliberate deletion; its absence does not prove
        the converse.
        """
        ledger = self._recon_ledger
        if ledger is None:
            return None
        try:
            record = await ledger.get_mem0_tombstone(project_id, memory_id)
        except Exception:
            # A FAULT, not an ordinary state — the caller cannot tell this
            # apart from "no tombstone exists" by the return value alone, so
            # it must be loud in the log even though the return degrades.
            logger.warning(
                'get_mem0_deletion_tombstone: tombstone store read FAILED for '
                'memory_id=%s in project=%s; reporting no tombstone',
                memory_id,
                project_id,
                exc_info=True,
                extra={'project_id': project_id, 'memory_id': memory_id},
            )
            return None
        if record is None:
            return None
        return _decode_mem0_tombstone(record)

    async def find_mem0_deletion_tombstones(
        self, project_id: str, prefix: str
    ) -> list[dict] | None:
        """Every readable tombstone whose memory id starts with *prefix*, or ``None``.

        Feeds the uuid-prefix miss report (PRD C4, task 5323): the tombstone
        store is keyed by the full id, so a prefix needs a listing, read in
        one query. Each row decodes exactly as :meth:`get_mem0_deletion_tombstone`
        decodes it, tagged with its ``memory_id``.

        ``None`` means the tombstone store could not be read: no ledger is
        wired, or the listing raised (one WARNING). It is never ``[]``, which a
        reader would take for "nothing with this prefix was reaped" (INV-11).
        """
        ledger = self._recon_ledger
        if ledger is None:
            return None
        try:
            records = await ledger.mem0_tombstones_with_prefix(project_id, prefix)
        except Exception:
            logger.warning(
                'find_mem0_deletion_tombstones: tombstone store listing FAILED for '
                'prefix=%s in project=%s; reporting tombstones unchecked',
                prefix,
                project_id,
                exc_info=True,
                extra={'project_id': project_id, 'prefix': prefix},
            )
            return None
        found: list[dict] = []
        for record in records:
            decoded = _decode_mem0_tombstone(record)
            if decoded is not None:
                found.append({'memory_id': record.task_id, **decoded})
        return found

    # ------------------------------------------------------------------
    # Read: cycle_summary ledger presence (task 2436, τ1)
    # ------------------------------------------------------------------

    async def get_cycle_summary_presence(
        self,
        project_id: str,
        run_id: str,
        stage: str,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Report whether the AUTHORITATIVE cycle_summary ReconLedgerStore row exists.

        Thin read against ``ReconLedgerStore.get_by_identity``, mapping
        ``stage`` to the ledger's ``flag_type`` column to disambiguate the
        Stage 1 (``memory_consolidator``) vs Stage 2 (``task_knowledge_sync``)
        rows written under the same ``run_id`` (see
        ``summary_pool.write_cycle_summary``). This is the definitive presence
        check Stage 3 uses instead of relying solely on the best-effort Mem0
        mirror.

        Returns an INCONCLUSIVE ``{'present': False, 'ledger_available':
        False, ...}`` when no ledger is wired — mirrors
        ``write_cycle_summary`` returning ``False`` when unwired. Callers
        must not read that as a definitive absence.

        The returned dict also carries a ``remediation`` field (task 2652)
        sourced from the row's ``payload_json['remediation']`` marker (see
        ``summary_pool.write_cycle_summary``): ``True``/``False`` for a
        present row written under this change, or ``None`` when the row is
        absent, the ledger is unwired, the row predates this change and
        lacks the key (legacy), or the key is present but holds a non-bool
        value (corrupted/hand-edited row) — lets Stage 3 disambiguate a
        remediation run's expected missing Stage 1 (``memory_consolidator``)
        cycle_summary — Stage 1 still runs a focused turn on such a pass and
        may still emit findings; it only skips its own per-cycle summary
        write, by design (task 2652) — from a genuine Stage 1 write failure.

        ``agent_outcome`` (task 5982) is the row's ``StageAgentOutcome`` value
        as stamped by ``write_cycle_summary``, or ``None`` for an absent,
        unwired, legacy or corrupt row. A present row whose outcome is not
        ``'completed'`` records a stage agent that did not run to completion
        (e.g. ``'zero_output_timeout'``: killed by the startup-wedge watchdog
        before its first turn) — not a clean zero-work cycle. See
        plans/recon-stage-startup-wedge-rca-2026-09-27.md.

        **Typed absence (task 3731).** ``present=False`` on its own conflates
        four unrelated situations, only ONE of which is a defect:

        1. the stage RAN and its ledger write was lost — a genuine gap;
        2. the stage never ran (the run died before reaching it);
        3. the row existed and was reaped by ``ReconLedgerStore.gc()``, which
           hard-DELETEs, leaving nothing to distinguish it from (2);
        4. nothing is wired to answer the question.

        ``reason`` names which one, resolved by joining the ``runs`` table —
        which carries no TTL and so outlives the ledger — through
        ``recon_journal``. It is single-valued and evaluated top-down:

        ================== ========================================= ========
        reason             meaning                                   expected
        ================== ========================================= ========
        present            row found                                 True
        ledger_unavailable no ledger wired                           None
        run_unknown        journal unwired, no runs row, read
                           raised, stage_reports unparseable, or
                           the run is in flight and has not
                           settled its stage_reports yet             None
        stage_not_run      SETTLED runs row present, stage absent
                           from stage_reports                        False
        expired            run older than the retention window, so
                           any row would have been gc()'d            None
        missing            stage ran, within retention, no row       True
        ================== ========================================= ========

        ``stage_not_run`` deliberately outranks ``expired``: it is a positive
        fact from the never-reaped ``runs`` table and stays true regardless of
        TTL, whereas ``expired`` only says the evidence was destroyed.

        ``stage_not_run`` is reachable only for a run whose ``stage_reports``
        have SETTLED (the journal projection's ``settled`` verdict, see
        ``recon_state/journal.py::ReconciliationJournal._stage_reports_are_settled``).
        A run still executing
        has not had the blob written yet, so the absence of a stage key there is
        not evidence — and Stage 3 checks the CURRENT run from inside the
        still-running stage loop, which is the common case, not an edge one.
        Such a run reports ``run_unknown``, sending the caller to its existing
        fallback rather than declaring the stage never ran. That covers the
        adopt-and-resume case too, where the run is executing again behind a
        disk status that still reads ``'interrupted'``.

        **The consumer rule is: flag a genuine gap ONLY when ``present`` is
        False AND ``expected`` is True.** ``expected=False`` means there was
        nothing to write; ``expected=None`` means the question is unanswerable
        and the caller should fall through to its existing best-effort
        fallback exactly as it does today.

        ``run_status`` is carried as evidence for a finding's report line and
        is **DIAGNOSTIC ONLY — never gate on it**. Gating on it looks right on
        the majority case and is wrong: three measured ``failed`` runs really
        did execute Stage 2 and lose the ledger write, so a status gate would
        suppress precisely the real data-loss findings it appears to filter.

        Residual false negative, accepted deliberately: if a stage ran but
        BOTH its ``stage_reports`` entry and its ledger row were lost, this
        reports ``stage_not_run`` and the gap is suppressed. That is the
        fail-safe direction — never flag on uncertainty — and matches the
        contract's existing inconclusive-means-do-not-report norm (PRD
        plans/stage3-ledger-presence-prd.md §8.3).

        Now that reaping is routine, ``present=False`` on any run older than
        the retention window carries NO information about whether the stage
        wrote a summary — the row would have been hard-DELETEd either way.
        That is exactly why ``expected`` is ``None`` there rather than True.

        *now* injects the clock for the retention comparison, matching the
        convention ``ReconLedgerStore`` and ``summary_pool.write_cycle_summary``
        already follow, so tests can pin the boundary deterministically. The
        MCP tool surface does not expose it.
        """
        ledger = self._recon_ledger
        journal = self._recon_journal
        if ledger is None:
            return {
                'present': False,
                'ledger_available': False,
                'project_id': project_id,
                'run_id': run_id,
                'stage': stage,
                'remediation': None,
                'agent_outcome': None,
                'reason': 'ledger_unavailable',
                'expected': None,
                'run_lookup_available': journal is not None,
                'run_status': None,
            }
        # Presence is intentionally state-agnostic here: any row matching the
        # five-part identity counts as present, regardless of `record.state`.
        # This is safe because cycle_summary rows are always upserted with a
        # fixed state='active' by write_cycle_summary — no writer ever flips
        # a cycle_summary row to a different state — and expiry is a hard
        # DELETE via ReconLedgerStore.gc(), not a soft-delete/supersede. If a
        # future writer introduces a non-active cycle_summary state, revisit
        # this to filter on `record.state == 'active'`.
        record = await ledger.get_by_identity(
            project_id,
            record_kind='cycle_summary',
            task_id='',
            flag_type=stage,
            run_id=run_id,
        )
        remediation: bool | None = None
        agent_outcome: str | None = None
        if record is not None:
            # Guard ONLY this parse — not the get_by_identity read above — so
            # a malformed payload degrades to remediation=None rather than
            # crashing presence detection, while a genuine ledger read error
            # still propagates uncaught (test_ledger_read_error_is_not_swallowed_as_definitive_absent).
            # The runs-table guard below follows the same rule for the same
            # reason: it wraps only the journal read, never the ledger read.
            try:
                payload = json.loads(record.payload_json)
            except (TypeError, ValueError):
                payload = None
            raw_remediation = payload.get('remediation') if isinstance(payload, dict) else None
            # write_cycle_summary always stamps a bool, so this should
            # already be True/False/absent — but coerce defensively: a
            # corrupted/hand-edited row with a non-bool value (e.g. the
            # string "yes") must degrade to None (report-as-missing), not
            # be trusted as a suppression signal for Stage 3 (task 2652
            # amendment).
            remediation = raw_remediation if isinstance(raw_remediation, bool) else None
            decoded = decode_cycle_summary_agent_outcome(record)
            agent_outcome = decoded.value if decoded is not None else None

        reason, expected, run_status = await self._classify_summary_absence(
            journal,
            project_id,
            run_id,
            stage,
            present=record is not None,
            now=now or datetime.now(UTC),
        )
        return {
            'present': record is not None,
            'ledger_available': True,
            'project_id': project_id,
            'run_id': run_id,
            'stage': stage,
            'remediation': remediation,
            'agent_outcome': agent_outcome,
            'reason': reason,
            'expected': expected,
            'run_lookup_available': journal is not None,
            'run_status': run_status,
        }

    async def _classify_summary_absence(
        self,
        journal: ReconciliationJournal | None,
        project_id: str,
        run_id: str,
        stage: str,
        *,
        present: bool,
        now: datetime,
    ) -> tuple[str, bool | None, str | None]:
        """Explain an absent cycle_summary row as ``(reason, expected, run_status)``.

        See :meth:`get_cycle_summary_presence` for the full ladder. Best-effort
        by construction: it only ever EXPLAINS an absence the ledger has
        already established, so every failure degrades to the inconclusive
        ``run_unknown`` rather than propagating.
        """
        if present:
            # Presence needs no explanation — don't pay for the runs query.
            return 'present', True, None
        if journal is None:
            return 'run_unknown', None, None

        try:
            execution = await journal.get_run_stage_execution(project_id, run_id, stage)
        except Exception:
            # A FAULT, not an ordinary state — the caller cannot tell a broken
            # runs lookup from an unrecorded run by the return value alone.
            logger.warning(
                'get_cycle_summary_presence: runs lookup FAILED for run_id=%s '
                'stage=%s in project=%s; cannot type the absence',
                run_id,
                stage,
                project_id,
                exc_info=True,
                extra={'project_id': project_id, 'run_id': run_id, 'stage': stage},
            )
            return 'run_unknown', None, None

        if execution is None:
            return 'run_unknown', None, None
        run_status = execution['status']
        if execution['stage_ran'] is None:
            return 'run_unknown', None, run_status
        if execution['stage_ran'] is False:
            if not execution['settled']:
                # The blob is not a finished account of this run, so the
                # absence of the key is not evidence of anything.
                return 'run_unknown', None, run_status
            # Checked BEFORE retention: a positive fact from the never-reaped
            # runs table, true regardless of TTL.
            return 'stage_not_run', False, run_status

        # The stage ran. Whether its missing row is data loss depends on
        # whether the row could still exist at all: past the retention window
        # gc() has hard-DELETEd it either way, so absence says nothing.
        #
        # Aged from started_at, never completed_at, because the two cliffs must
        # not cross. write_cycle_summary stamps expires_at from ITS OWN write
        # time, which falls between the two: the run row is completed only
        # after the whole stage loop — after Stage 3's LLM turn, and far later
        # for an interrupted-then-resumed run. Aging from completed_at would
        # put the reader's cliff AFTER gc()'s, and every absence in that window
        # would read as a confident `missing` for a row that was merely reaped.
        # started_at is always <= the write time, so the reader's cliff lands
        # at or before gc()'s and the ambiguous window degrades to the
        # inconclusive `expired` — the fail-safe direction.
        reference_iso = execution['started_at']
        try:
            reference = datetime.fromisoformat(reference_iso)
            # A naive journal timestamp is UTC, the convention every other
            # reader of this column already applies (throughput.py,
            # summary_pool.py::_assume_utc). Normalising INSIDE the guard keeps
            # the docstring's promise that every failure here degrades to
            # run_unknown: a residual mixed-awareness comparison raises
            # TypeError, which a read-only presence check must not propagate.
            if reference.tzinfo is None:
                reference = reference.replace(tzinfo=UTC)
            expired = reference + timedelta(days=CYCLE_SUMMARY_TTL_DAYS) < now
        except (TypeError, ValueError):
            logger.warning(
                'get_cycle_summary_presence: could not age run timestamp %r '
                'for run_id=%s stage=%s in project=%s; cannot age the absence',
                reference_iso,
                run_id,
                stage,
                project_id,
                extra={'project_id': project_id, 'run_id': run_id, 'stage': stage},
            )
            return 'run_unknown', None, run_status
        if expired:
            return 'expired', None, run_status
        return 'missing', True, run_status

    # ------------------------------------------------------------------
    # Read surface (C7): what in-process consumers read, never which backend
    # ------------------------------------------------------------------

    async def valid_edges_for_node(
        self, node_uuid: str, *, project_id: str,
    ) -> list[DatedEdgeDict]:
        return await self._graphiti.get_valid_edges_for_node(node_uuid, group_id=project_id)

    async def enumerate_valid_edges(
        self, *, project_id: str,
    ) -> tuple[dict[str, list[EdgeDict]], PagedRead]:
        return await self._graphiti.enumerate_all_valid_edges(group_id=project_id)

    async def enumerate_valid_edges_mentioning(
        self, needle: str, *, project_id: str,
    ) -> tuple[dict[str, list[EdgeDict]], PagedRead]:
        return await self._graphiti.enumerate_valid_edges_mentioning(needle, group_id=project_id)

    async def find_duplicate_entity_nodes(self, name: str, *, project_id: str) -> list[dict]:
        return await self._graphiti.find_duplicate_entity_nodes(name, group_id=project_id)

    async def list_memories(self, *, project_id: str, limit: int) -> dict[str, Any]:
        return await self._mem0.get_all(Scope(project_id=project_id), limit=limit)

    async def list_graph_indices(self, *, project_id: str) -> list[dict]:
        return await self._graphiti.list_indices(group_id=project_id)

    def id_resolver(self) -> IdResolver:
        """An IdResolver over this service's stores, reading config live per call."""
        return IdResolver(
            mem0=self._mem0,
            graphiti=self._graphiti,
            tombstones=self.find_mem0_deletion_tombstones,
            collection_prefix=self._config.mem0.collection_prefix,
            read_timeout_seconds=self._config.queue.backend_read_timeout_seconds,
        )

    async def list_graph_ids(self) -> tuple[str, ...]:
        """The graph store's graph ids alone; a store failure raises."""
        return tuple(await self._graphiti.list_graphs())

    async def store_inventory(self, *, timeout_seconds: float | None = None) -> StoreInventory:
        """List both stores concurrently, each under its own optional timeout."""
        (graph_ids, graphiti_error), (mem0_projects, mem0_error) = await asyncio.gather(
            _listed(self.list_graph_ids(), timeout_seconds),
            _listed(self._mem0.list_projects(), timeout_seconds),
        )
        return StoreInventory(
            graph_ids=graph_ids, graphiti_error=graphiti_error,
            mem0_projects=mem0_projects, mem0_error=mem0_error,
        )
