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

from fused_memory.backends.graphiti_client import NodeNotFoundError
from fused_memory.backends.relates_to_schema import edge_is_active
from fused_memory.memory_metadata import declaration
from fused_memory.models.enums import GRAPHITI_PRIMARY, MemoryCategory, SourceStore
from fused_memory.models.memory import (
    MemoryResult,
    graphiti_hit_attribution,
    mem0_category,
    mem0_hit_attribution,
)
from fused_memory.models.scope import Scope
from fused_memory.recon_state.cycle_summary_payload import decode_cycle_summary_agent_outcome
from fused_memory.recon_state.recon_pool_map import CYCLE_SUMMARY_TTL_DAYS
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
from fused_memory.utils.referent_resolution import DeclaredLink, union_links
from fused_memory.utils.validation import canonicalize_project_id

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


# Reciprocal Rank Fusion constant for search's cross-store merge: part of the
# read contract, not an operator knob. See _rrf_score for why scores are ordinal.
RRF_K = 60


def _rrf_score(rank: int) -> float:
    """Reciprocal Rank Fusion score for a 1-based per-store rank.

    ORDINAL, never a similarity: rank 1 scores 1/(RRF_K + 1) ~ 0.0164 however
    good the match, so never threshold it or compare it with a cosine or across
    API versions. The per-store truth is ``metadata['store_score']`` (the Mem0
    cosine; ``None`` for Graphiti, which exposes no scores). No result comes
    from two stores, so the fused sum is this one term and the merge
    interleaves the stores' ranks.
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


def _episode_record(ep: Any) -> dict:
    """One Graphiti episode node as the record get_episodes and get_episode reply with."""
    return {
        'uuid': getattr(ep, 'uuid', None),
        'name': getattr(ep, 'name', None),
        'content': getattr(ep, 'content', None),
        'created_at': created_at_to_utc_iso(getattr(ep, 'created_at', None)),
        'source': getattr(ep, 'source', None),
        'group_id': getattr(ep, 'group_id', None),
    }


def _graph_search_result(
    edge: Any,
    rank: int,
    *,
    is_planned: bool,
    node_names: Mapping[str, str],
    episode_links: Mapping[str, tuple[DeclaredLink, ...]],
) -> MemoryResult:
    """A surviving search edge as a MemoryResult naming its endpoints, source first,
    declaring the union of its provenance episodes' links."""
    metadata: dict[str, Any] = {'store_rank': rank, 'store_score': None}
    if is_planned:
        metadata['planned'] = True
    provenance = _edge_provenance(edge)
    return MemoryResult(
        id=getattr(edge, 'uuid', str(rank)),
        content=getattr(edge, 'fact', str(edge)),
        category=None,
        source_store=SourceStore.graphiti,
        relevance_score=_rrf_score(rank),
        provenance=provenance,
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
        declared_links=union_links(
            link for episode in provenance for link in episode_links.get(episode, ())
        ),
    )


class SearchResults(list):
    """The list MemoryService.search returns, carrying its degrade metadata.

    Attributes:
        degraded: True when a selected store raised or timed out.
        failed_stores: The failed stores' ``SourceStore.value`` names.
        failure_diagnostics: One structured dict per failed store
            (``store_failure_diagnostics``); empty when not degraded.
        declared_links_unavailable: Why the graph hits' declared links could
            not be read, or None. The hits are returned without them; this is
            not a degrade.

    Slicing, sorting, concatenation and comprehensions return a plain ``list``
    without these attributes: read them before transforming.
    """

    def __init__(
        self,
        iterable=(),
        *,
        degraded: bool = False,
        failed_stores=None,
        failure_diagnostics=None,
        declared_links_unavailable: str | None = None,
    ):
        super().__init__(iterable)
        self.degraded = degraded
        self.declared_links_unavailable = declared_links_unavailable
        self.failed_stores: list[str] = failed_stores if failed_stores is not None else []
        self.failure_diagnostics: list[dict] = (
            failure_diagnostics if failure_diagnostics is not None else []
        )


def _search_result_summary(results: SearchResults, project_id: str) -> dict[str, Any]:
    """The journaled ``result_summary`` of a causation-tagged search, over the raw (ungrouped) results.

    The shape's single home is ``read_telemetry.py::summarize_search_results``.
    A raising summariser falls back to the ``telemetry_error`` envelope; it
    never breaks the search.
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


class StoreLeg(NamedTuple):
    """One store's hits, and why their declared links could not be read, if a leg reads them and could not."""

    hits: list[MemoryResult]
    declared_links_unavailable: str | None = None


class DeclaredLinksNotOpen(RuntimeError):
    """No declared link registry is open: a steady condition its opener already logged, not a read failure."""


class StoreFanOut(NamedTuple):
    """Every hit the routed stores returned, unranked, which stores failed, and any unread declared links."""

    hits: list[MemoryResult]
    primary_store: SourceStore
    failed_stores: tuple[SourceStore, ...]
    failure_diagnostics: tuple[dict, ...]
    declared_links_unavailable: str | None = None

    def search_results(self, window: list[MemoryResult]) -> SearchResults:
        """*window* carrying this fan-out's degrade metadata."""
        return SearchResults(
            window,
            degraded=bool(self.failed_stores),
            failed_stores=[s.value for s in self.failed_stores],
            failure_diagnostics=list(self.failure_diagnostics),
            declared_links_unavailable=self.declared_links_unavailable,
        )


def _fuse_and_filter(
    hits: list[MemoryResult],
    *,
    primary_store: SourceStore,
    categories: list[str] | None,
) -> list[MemoryResult]:
    """*hits* sorted by RRF score, then router primary store, then store rank, and narrowed to *categories*.

    A Graphiti hit has no category: it survives when *categories* overlaps
    ``GRAPHITI_PRIMARY``, and takes that category when the overlap is exactly
    one. Mem0 hits are already filtered by ``Mem0Backend.search``. Never
    mutates *hits* or its elements.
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
        declared_links: Callable[[Sequence[str]], Awaitable[Mapping[str, tuple[DeclaredLink, ...]]]],
    ) -> None:
        """*config* is read live per call; *planned_uuids* answers a graph group's planned-only episode uuids
        at search time, and *declared_links* the links each asked episode's writer declared."""
        self._graphiti = graphiti
        self._mem0 = mem0
        self._router = router
        self._config = config
        self._write_journal = write_journal
        self._recon_ledger = recon_ledger
        self._recon_journal = recon_journal
        self._planned_uuids = planned_uuids
        self._declared_links = declared_links

    @property
    def _journaled_op(self):
        """:func:`journaled_op` on this reader's journal.

        Unannotated on purpose: pyright infers the partial's remaining
        signature, so every call site's keywords stay checked.
        """
        return functools.partial(journaled_op, self._write_journal)

    # ------------------------------------------------------------------
    # Read: search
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
    ) -> SearchResults:
        """Search the routed stores concurrently and fuse their hits by rank.

        ``include_planned=False`` drops edges and memories from planning episodes;
        ``True`` returns them, marked ``metadata['planned']``.

        Each store ranks its own hits and the merge is by :func:`_rrf_score`, ties
        broken by router primary store, then store rank, so ``relevance_score`` is
        ordinal. ``metadata`` carries ``store_rank`` (1-based within its store, not
        renumbered by the category filter) and ``store_score`` (the Mem0 cosine;
        ``None`` for Graphiti). A store that raises or times out is absorbed into
        ``degraded`` / ``failed_stores`` / ``failure_diagnostics``.

        ``anchor_topics`` pins topic canonicals by PROMOTION: the window stays
        ``limit`` long, each pin evicting the lowest hit, and a pinned canonical has
        no ``store_score``. A caller that reads the window as a candidate set
        (thresholds or post-filters it) passes ``anchor_topics=False``. The pin is
        ``services/topic_anchor.py::apply_topic_anchor``.

        With *causation_id* one ``kind='read'`` row is journaled; a degraded,
        raising or cancelled search journals it as failed.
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
        declared_links_unavailable: str | None = None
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
                    leg = t.result()
                except Exception as e:
                    diag = store_failure_diagnostics(
                        store_list[i], e, query=query, project_id=project_id, reason='exception'
                    )
                    logger.warning('search.store_failed', extra=diag)
                    failed_stores.append(store_list[i])
                    failure_diagnostics.append(diag)
                    continue
                hits.extend(leg.hits)
                declared_links_unavailable = declared_links_unavailable or leg.declared_links_unavailable

        return StoreFanOut(
            hits, route.primary_store, tuple(failed_stores), tuple(failure_diagnostics),
            declared_links_unavailable,
        )

    async def _search_graphiti(
        self, query: str, scope: Scope, limit: int, include_planned: bool = False
    ) -> StoreLeg:
        """Graphiti's hits as MemoryResults, in backend rank order over the surviving edges.

        Retired edges are dropped, and so are planned-only edges (every provenance
        episode planned) unless *include_planned*, which marks them
        ``metadata['planned']``. ``store_rank`` counts survivors only, since it
        fixes the score; ``store_score`` is ``None``. ``entities`` names each hit's
        endpoints, source first, from one read whose failure fails this leg.
        ``declared_links`` comes from one registry read, concurrent with the
        name read, whose failure only leaves the hits without them, its reason
        returned beside them.
        """
        edges = await self._graphiti.search(
            query=query,
            group_ids=[scope.graphiti_group_id],
            num_results=int(limit * 1.5) + 1,
        )

        # Fetched once, not per edge.
        planned_uuids = await self._planned_uuids(scope.graphiti_group_id)

        survivors = _surviving_search_edges(
            edges, planned_uuids, include_planned=include_planned, limit=limit,
        )
        endpoint_uuids = list(dict.fromkeys(
            node_uuid for edge, _ in survivors for node_uuid in _edge_endpoint_uuids(edge)
        ))
        names, (episode_links, unavailable) = await asyncio.gather(
            self._endpoint_names(endpoint_uuids, scope.graphiti_group_id),
            self._episode_links(survivors),
        )
        return StoreLeg([
            _graph_search_result(
                edge, rank, is_planned=is_planned, node_names=names, episode_links=episode_links,
            )
            for rank, (edge, is_planned) in enumerate(survivors, start=1)
        ], unavailable)

    async def _endpoint_names(self, endpoint_uuids: list[str], group_id: str) -> Mapping[str, str]:
        if not endpoint_uuids:
            return {}
        return await self._graphiti.get_node_names_by_uuids(endpoint_uuids, group_id=group_id)

    async def _episode_links(
        self, survivors: Sequence[tuple[Any, bool]],
    ) -> tuple[Mapping[str, tuple[DeclaredLink, ...]], str | None]:
        """The declared links of every survivor's provenance episodes, from one read; a failed read gives none and its reason."""
        episodes = list(dict.fromkeys(
            episode for edge, _ in survivors for episode in _edge_provenance(edge)
        ))
        if not episodes:
            return {}, None
        try:
            return await self._declared_links(episodes), None
        except DeclaredLinksNotOpen as exc:
            reason = f'declared link registry could not be read: {exc}'
            logger.debug('search: %s', reason)
            return {}, reason
        except Exception as exc:
            reason = f'declared link registry could not be read: {type(exc).__name__}: {exc}'
            logger.warning('search: %s', reason, exc_info=True)
            return {}, reason

    async def _search_mem0(
        self,
        query: str,
        scope: Scope,
        limit: int,
        include_planned: bool = False,
        categories: list[str] | None = None,
    ) -> StoreLeg:
        """Mem0's hits as MemoryResults, in cosine order over the surviving results.

        Planned hits are dropped unless *include_planned*. ``store_rank`` counts
        survivors only; ``store_score`` is the raw, unclamped cosine.
        """
        # Pushed down to Qdrant: filtering an already-truncated top-N would miss matches.
        response = await self._mem0.search(query=query, scope=scope, limit=limit, categories=categories)
        mem0_results = response.get('results', [])
        results = []
        for item in mem0_results:
            content = item.get('memory', '')
            score = float(item.get('score', 0.0))
            meta = item.get('metadata', {}) or {}

            if meta.get('planned') is True and not include_planned:
                continue

            category = mem0_category(meta)

            rank = len(results) + 1

            # A copy: `meta` belongs to the backend's response. The cosine stays unclamped.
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
                declared_links=declaration(meta).task_links,
            ))
        return StoreLeg(results)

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
        """Graphiti nodes named *name* with their active edges: ``{'nodes': [...], 'edges': [...]}``.

        An exact, case-sensitive name match runs first. On a hit the edges are
        every active edge incident on each matched node: TOPOLOGICAL, uncapped,
        deduplicated by uuid across duplicate-name nodes. On a miss a fuzzy node
        search and a SEMANTIC search over fact text run instead, the edges capped
        at *edge_limit* in relevance order. The two edge sets differ by design: an
        edge that search() returns for this name need not be incident on the node,
        so its absence from the exact branch is not an omission. Neither branch
        returns a retired edge.

        A rate-limit or quota error from the embedding provider returns
        ``{'nodes': [], 'edges': [], 'degraded': True, 'failed_stores':
        ['graphiti']}``. Unlike search(), no other error degrades: it propagates,
        and so does cancellation.
        """
        # Each try wraps only the awaited Graphiti calls, so a bug in the dict
        # building below raises rather than degrading as a quota error.
        try:
            # Serial: its result decides whether the fuzzy branch runs.
            exact = await self._graphiti.get_nodes_by_exact_name(name, group_id=project_id)
            if exact:
                uuids = [uuid for n in exact if (uuid := n.get('uuid'))]
                edge_results = await gather_or_raise(
                    (self._graphiti.get_valid_edges_for_node(u, group_id=project_id) for u in uuids),
                    label='get_entity: get_valid_edges_for_node failed',
                    logger=logger,
                )
        except Exception as exc:
            return degrade_or_reraise(exc, name)

        if exact:
            edge_lists = cast(list, edge_results)
            # Deduplicated by edge uuid across duplicate-name nodes.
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
        # Retired edges are dropped, as the exact branch's Cypher does.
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
    # Read: get_entity_by_uuid
    # ------------------------------------------------------------------

    async def get_entity_by_uuid(self, entity_uuid: str, project_id: str) -> dict:
        """The Entity node *entity_uuid* as ``{uuid, name, summary}``, with no edge gather; NodeNotFoundError on a miss."""
        name, summary = await self._graphiti.get_node_text(entity_uuid, group_id=project_id)
        return {'uuid': entity_uuid, 'name': name, 'summary': summary}

    # ------------------------------------------------------------------
    # Read: get_memory
    # ------------------------------------------------------------------

    async def get_memory(self, memory_id: str, store: str, project_id: str) -> dict:
        """A fingerprint of *memory_id*: ``{category, agent_id, created_at}`` from mem0, ``{name, fact_snippet}`` from graphiti.

        mem0's ``get`` lifts ``agent_id`` (with the other promoted keys) to the
        record's top level and leaves ``category`` inside ``metadata``, so the two
        are read at different levels. ``metadata`` may be ``None`` and ``agent_id``
        may be absent. The three-key shape is a contract with
        ``ReconReportState.cite_memory``.

        Raises:
            EdgeNotFoundError: graphiti path, edge absent.
            MemoryNotFoundError: mem0 path, the id does not exist.
            TimeoutError: propagated from the backend read, never converted.

        A miss and a timeout must never be conflated: ``cite_memory`` renders
        ``MemoryNotFoundError`` as ``memory_not_found``. The full chain is stated
        at ``backends/mem0_client.py::Mem0Backend.get``.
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
        return [_episode_record(ep) for ep in episodes]

    # ------------------------------------------------------------------
    # Read: get_episode (one episode by uuid)
    # ------------------------------------------------------------------

    async def get_episode(self, episode_uuid: str, project_id: str) -> dict:
        """Episode *episode_uuid* as a get_episodes record.

        Scoped as redact_episode_content's write is (uuid AND the canonical
        group_id the backend stores): a node whose own group_id names another
        project is a miss, so the read never offers text the redaction cannot
        reach, and a non-canonical *project_id* reaches what the redaction
        reaches.

        Raises:
            NodeNotFoundError: no such episode in *project_id*, carrying the
                message redaction's own miss carries.
            TimeoutError: the Graphiti read overran, never read as a miss.
        """
        group_id = canonicalize_project_id(project_id)
        node = await self._graphiti.get_episode_by_uuid(episode_uuid, group_id=group_id)
        if node is None or getattr(node, 'group_id', None) != group_id:
            raise NodeNotFoundError(f'Episodic node not found in group {group_id}: {episode_uuid}')
        return _episode_record(node)

    # ------------------------------------------------------------------
    # Read: get_episode_content
    # ------------------------------------------------------------------

    async def get_episode_content(self, episode_uuid: str, project_id: str) -> str | None:
        """The source text of episode *episode_uuid*, or None when it is not found; a Graphiti read timeout raises TimeoutError."""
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
        """Literal substring scan over Mem0 payload TEXT: neither semantic nor a metadata-equality read.

        ``None`` *needles* and *filters* pass through as ``None``, and the backend
        supplies the default needles. The caller's collections are copied, and a
        ``task_id`` filter is normalized to str on the copy, since Qdrant's payload
        filter is type-sensitive and would otherwise match nothing silently.

        Returns ``Mem0Backend.scan_payload_text``'s result verbatim:
        ``{'matches', 'scanned', 'truncated', 'collection'}``, ``collection`` naming
        the collection scanned. A read timeout raises ``TimeoutError``, never an
        empty match list.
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

    async def get_memories_by_ids(
        self, project_id: str, memory_ids: Sequence[str],
    ) -> dict[str, dict]:
        return await store_records.get_memories_by_ids(self._mem0, project_id, memory_ids)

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

        Returns the ``mem0_tombstone`` ledger row's decoded payload: ``deleter``,
        ``deleting_run_id``, ``deleting_agent_id``, ``deleted_at``,
        ``absorbed_by`` and the victim's ``kind``, ``record_type``, ``source``,
        ``recon_pool``, ``run_id`` and ``created_at``, plus the row's own
        ``tombstone_created_at`` / ``tombstone_expires_at``, prefixed because the
        payload's ``created_at`` is the victim's.

        A sibling of :meth:`get_memory_by_id`, whose ``None``-on-miss contract is
        left alone. Fail-safe: no ledger, no row, an undecodable payload and a
        raising store read all return ``None``. The two faults each log one
        WARNING; the ordinary absences log nothing. ``None`` does not prove the
        record was never deliberately deleted: its tombstone may have expired.
        """
        ledger = self._recon_ledger
        if ledger is None:
            return None
        try:
            record = await ledger.get_mem0_tombstone(project_id, memory_id)
        except Exception:
            # A fault, unlike an ordinary absence: loud, though the return degrades.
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
    # Read: cycle_summary ledger presence
    # ------------------------------------------------------------------

    async def get_cycle_summary_presence(
        self,
        project_id: str,
        run_id: str,
        stage: str,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Whether the cycle_summary ledger row for (*project_id*, *run_id*, *stage*) exists, and if not, why.

        *stage* is matched against the row's ``flag_type``. The dict carries
        ``present``, ``ledger_available``, the identity, ``remediation`` and
        ``agent_outcome`` from the row (``None`` when absent, legacy or corrupt),
        ``reason``, ``expected``, ``run_lookup_available`` and ``run_status``.
        ``reason`` is single-valued and evaluated top-down:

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

        **Consumer rule: flag a gap ONLY when ``present`` is False AND
        ``expected`` is True.** ``expected=None`` is unanswerable, so the caller
        keeps its best-effort fallback. ``run_status`` is DIAGNOSTIC ONLY; never
        gate on it. A ledger read error propagates. *now* injects the retention
        clock; the MCP tool does not expose it.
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
        # Any row with this identity counts, whatever its state: cycle_summary
        # rows are only upserted 'active' and expire by hard DELETE.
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
            # Only the parse is guarded: a malformed payload degrades to
            # remediation=None, while a ledger read error propagates.
            try:
                payload = json.loads(record.payload_json)
            except (TypeError, ValueError):
                payload = None
            raw_remediation = payload.get('remediation') if isinstance(payload, dict) else None
            # A non-bool (corrupt) value degrades to None, never a suppression signal.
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
        """Explain an absent cycle_summary row as ``(reason, expected, run_status)``; every failure degrades to ``run_unknown``."""
        if present:
            # Presence needs no explanation — don't pay for the runs query.
            return 'present', True, None
        if journal is None:
            return 'run_unknown', None, None

        try:
            execution = await journal.get_run_stage_execution(project_id, run_id, stage)
        except Exception:
            # A fault: a broken runs lookup must not look like an unrecorded run.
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
                # An unsettled blob is not evidence that the stage did not run.
                return 'run_unknown', None, run_status
            # Before retention: a fact from the never-reaped runs table.
            return 'stage_not_run', False, run_status

        # Past the retention window gc() has deleted the row either way. Aged from
        # started_at, not completed_at: the row's expires_at is stamped at its
        # write, between the two, so this cliff lands at or before gc()'s and an
        # ambiguous absence reads `expired`, not `missing`.
        reference_iso = execution['started_at']
        try:
            reference = datetime.fromisoformat(reference_iso)
            # A naive journal timestamp is UTC; normalized inside the guard so any
            # mixed-awareness compare still degrades to run_unknown.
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
        """An IdResolver over this reader's stores, reading config live per call."""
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
