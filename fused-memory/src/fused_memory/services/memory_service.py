"""Core orchestration layer — owns backends, classifier, router, durable queue."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import json
import logging
import time
import uuid as uuid_mod
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, assert_never

from graphiti_core.nodes import EpisodeType

from fused_memory.backends.graphiti_client import (
    GraphitiBackend,
    build_llm_client,
)
from fused_memory.backends.graphiti_entity_types import entity_types_for
from fused_memory.backends.mem0_client import (
    Mem0Backend,
)
from fused_memory.config.schema import (
    FusedMemoryConfig,
)
from fused_memory.memory_metadata import (
    RelatedNoteReference,
    child_parent_id,
    stamp_declaration,
    stamp_related_note,
)
from fused_memory.middleware import dead_letter_escalator
from fused_memory.models.enums import (
    CATEGORY_SOURCE_METADATA_KEY,
    MEM0_PRIMARY,
    CategorySource,
    ClassificationFallback,
    MemoryCategory,
    SourceStore,
    routes_to_graphiti,
    routes_to_mem0,
)
from fused_memory.models.known_projects_remedy import KNOWN_PROJECTS_REMEDY
from fused_memory.models.memory import (
    AddEpisodeResponse,
    AddMemoryResponse,
    EpisodeStatus,
    render_add_memory_message,
)
from fused_memory.models.reconciliation import (
    EventSource,
    EventType,
    ReconciliationEvent,
)
from fused_memory.models.scope import (
    Scope,
    configured_primary_root,
)
from fused_memory.reconciliation.flag_record_contract import (
    enforce_flag_record_write_contract,
)
from fused_memory.routing.classifier import WriteClassifier
from fused_memory.routing.router import ReadRouter
from fused_memory.services import (
    mem0_retry_backlog_alarm,
    mem0_write_retry,
    overreach_guard,
)
from fused_memory.services.billing_exhaustion_alarm import (
    ApiKeyCreditsParkGuard,
    BillingExhaustionAlarm,
)
from fused_memory.services.billing_park_policy import BillingParkPolicy
from fused_memory.services.classification_fallback_alarm import (
    ClassificationFallbackAlarm,
    journal_params,
)
from fused_memory.services.corroboration_commentary import is_corroboration_commentary
from fused_memory.services.declared_link_registry import (
    DeclaredLinkRegistry,
    record_declared_links,
)
from fused_memory.services.durable_queue import (
    DeadLetterEvent,
    DurableWriteQueue,
    release_attempt_budget,
)
from fused_memory.services.episode_identity import (
    EpisodeIdentityReconciler,
    EpisodeWriteResult,
)
from fused_memory.services.foreign_hold_deferrals import ForeignHoldGate
from fused_memory.services.graph_mutations import GraphMutations, RemoveEdgesResult
from fused_memory.services.journaled_ops import EventSink, journaled_backend_call, journaled_op
from fused_memory.services.mem0_add_outcome import (
    RAISED_MEM0_ADD,
    Mem0AddOutcome,
    Mem0LegResult,
    read_mem0_add_result,
)
from fused_memory.services.mem0_write_retry import (
    DEFAULT_MEM0_RETRY_POLICY,
    Mem0RetryPassSummary,
    Mem0RetryPolicy,
    OnMem0Landed,
    TransientProviderFailure,
    classify_transient_provider_failure,
    mem0_write_op_landed,
    retry_reason,
)
from fused_memory.services.memory_metadata_census import (
    UnknownKeyStormDetector,
)
from fused_memory.services.memory_metadata_policy import (
    apply_cycle_summary_metadata_tagging,
    apply_memory_metadata_validation,
    normalize_task_id_metadata,
    stamp_unverified_claim,
)
from fused_memory.services.memory_mutations import DescendantScan, MemoryMutations
from fused_memory.services.memory_reads import DeclaredLinksNotOpen, MemoryReads
from fused_memory.services.overreach_shadow import (
    OverreachShadow,
    open_overreach_shadow,
    shadow_job_from_write,
)
from fused_memory.services.plan_cap_alarm import PlanCapAlarm
from fused_memory.services.plan_route import (
    DetachedPlanCapListener,
    PlanRoute,
    PlanRouteParkGuard,
    PlanRouteSite,
)
from fused_memory.services.planned_episode_registry import PlannedEpisodeRegistry
from fused_memory.services.provider_billing import (
    BillingSource,
    classify_billing_exhaustion,
)
from fused_memory.services.queued_writes import (
    DecodedReferents,
    QueueCallback,
    QueuedEpisodeWrite,
    QueuedGraphitiMemoryWrite,
    QueuedMem0Add,
    QueuedMem0Fact,
    QueuedWrite,
    WriteEnvelope,
)
from fused_memory.services.write_journal import (
    IntentAuthorization,
    Mem0IntentStatus,
    Mem0WriteMethod,
    decode_mem0_intent_metadata,
    decode_mem0_intent_write_method,
)
from fused_memory.utils.referent_resolution import (
    Declaration,
    DeclaredLink,
    parse_declaration,
    resolve_referents,
)
from fused_memory.utils.validation import _safe_repr

if TYPE_CHECKING:
    from fused_memory.backends.edge_detail import EdgeDetail
    from fused_memory.backends.episode_toolcall_leak_scan import EpisodeToolcallLeakScan
    from fused_memory.backends.graphiti_client import DatedEdgeDict, EdgeDict
    from fused_memory.backends.paged_read import PagedRead
    from fused_memory.backends.task_backend_protocol import TaskBackendProtocol
    from fused_memory.models.memory import MemoryResult
    from fused_memory.recon_state.event_buffer import EventBuffer
    from fused_memory.recon_state.journal import ReconciliationJournal
    from fused_memory.recon_state.recon_ledger import ReconLedgerStore
    from fused_memory.services.id_resolver import IdResolver
    from fused_memory.services.memory_reads import StoreInventory
    from fused_memory.services.write_journal import WriteJournal

logger = logging.getLogger(__name__)

# Per-sub-close budget for MemoryService._safe_close: a hung network-driver close
# cannot starve the durable-flush closes after it. server/main.py's
# _MEMORY_CLOSE_STEP_TIMEOUT must dominate MemoryService.close_budget_secs()
# (TestShutdownBudgetArithmetic).
_SUBCLOSE_TIMEOUT = 3.0

# SDK connection-pool releases (classifier, router) only close local idle sockets: httpx opens its TLS streams with standard_compatible=False, so no close waits on the peer.
# They run after every durable-flush close and lose nothing if cut short.
_POOL_RELEASE_TIMEOUT = 0.5

# The overreach shadow's close cancels its judge jobs rather than draining them, but its sidecar's close still runs a best-effort WAL checkpoint.
# A cut at this budget abandons only that compaction; the connection still shuts (shared/src/shared/async_sqlite_base.py::AtomicConnection.close).
_SHADOW_CLOSE_TIMEOUT = 0.5

_REGISTRY_CLOSE_TIMEOUT = 0.5

# The durable-queue group_id prefix of a project's Mem0 writes; its Graphiti
# writes use the bare project_id. Written by _dual_write_callback, read by
# _project_id_from_queue_group_id.
_MEM0_GROUP_PREFIX = 'mem0_'


# Mem0Backend.add() pins infer=False, so a successful add returns exactly one
# result and an empty one is anomalous (the empty-result WARNING). Flip this in
# lockstep if that pin is ever lifted.
_MEM0_ADD_INFER_PINNED_FALSE = True


def _require_standalone_mem0_note(meta: dict[str, Any], *, write_mem0: bool) -> None:
    """Refuse a related-note reference on a write that keeps no standalone Mem0 note.

    Invariant (PRD write-triage-shadow §3): the reference rides on the NEW
    standalone note, so the write must reach Mem0 and must not be a child.
    A non-``str`` ``kind`` means "not a child", left for the kind validator to
    refuse.
    """
    is_child = child_parent_id(meta) is not None
    if not write_mem0 or is_child:
        raise ValueError(
            'related_note needs a standalone Mem0 note: '
            f'reaches_mem0={write_mem0}, child={is_child} '
            '(the reference is never carried by a Graphiti-only write or a child)'
        )


class MemoryService:
    """Central orchestration — fused read/write across Graphiti + Mem0."""

    def __init__(
        self,
        config: FusedMemoryConfig,
        *,
        write_journal: WriteJournal,
        known_projects: Mapping[str, str],
        graphiti: GraphitiBackend | None = None,
        mem0: Mem0Backend | None = None,
        taskmaster: TaskBackendProtocol | None = None,
        recon_journal: ReconciliationJournal | None = None,
        recon_ledger: ReconLedgerStore | None = None,
        planned_registry: PlannedEpisodeRegistry | None = None,
        declared_link_registry: DeclaredLinkRegistry | None = None,
        mem0_retry_policy: Mem0RetryPolicy = DEFAULT_MEM0_RETRY_POLICY,
        queue_clock: Callable[[], float] = time.time,
    ):
        """*queue_clock* schedules the durable queue, and the plan route, whose probe times become parked rows' horizons."""
        self.config = config
        self._mem0_retry_policy = mem0_retry_policy
        self._queue_clock = queue_clock
        self._graphiti = GraphitiBackend(config) if graphiti is None else graphiti
        self._mem0 = Mem0Backend(config) if mem0 is None else mem0
        self.classifier = WriteClassifier(config)
        self.router = ReadRouter(config)
        self._billing_alarm = BillingExhaustionAlarm(
            resolve_project_root=lambda: configured_primary_root(self.config.taskmaster) or None,
        )
        def queue_moment() -> datetime:
            return datetime.fromtimestamp(queue_clock(), UTC)

        self._plan_cap_alarm = PlanCapAlarm(
            resolve_project_root=lambda: configured_primary_root(self.config.taskmaster) or None,
            count_parked_or_in_flight=self._count_parked_or_in_flight_writes,
            clock=queue_moment,
        )
        self.plan_route = PlanRoute(
            config.plan_route, listener=DetachedPlanCapListener(self._plan_cap_alarm),
            clock=queue_moment,
        )
        qcfg = config.queue
        self.durable_queue = DurableWriteQueue(
            data_dir=qcfg.data_dir,
            execute_write=self._execute_durable_write,
            workers_per_group=qcfg.workers_per_group,
            semaphore_limit=qcfg.semaphore_limit,
            max_attempts=qcfg.max_attempts,
            retry_base_seconds=qcfg.retry_base_seconds,
            retry_max_delay_seconds=qcfg.retry_max_delay_seconds,
            write_timeout_seconds=qcfg.write_timeout_seconds,
            write_timeout_max_seconds=qcfg.write_timeout_max_seconds,
            transient_max_attempts=qcfg.transient_max_attempts,
            transient_error_names=qcfg.transient_error_names,
            on_terminal=self._record_queue_terminal_outcome,
            on_dead_letter=self._report_queue_dead_letter,
            park_policy=BillingParkPolicy({
                BillingSource.API_KEY_CREDITS: ApiKeyCreditsParkGuard(self._billing_alarm),
                BillingSource.PLAN_CAP: PlanRouteParkGuard(self.plan_route),
            }),
            # Late-bound, so a backend double finished after construction is
            # the one asked.
            foreign_hold_gate=ForeignHoldGate(
                claim_gate=lambda group_id: self._graphiti.foreign_hold(group_id),
                holder_of=lambda group_id: self._graphiti.identity_holder(group_id),
                poll_seconds=qcfg.foreign_hold_poll_seconds,
                alarm_after_seconds=qcfg.foreign_hold_alarm_seconds,
            ),
            clock=self._queue_clock,
        )
        self.durable_queue.register_callback(
            QueueCallback.DUAL_WRITE_EPISODE, self._dual_write_callback
        )
        self.durable_queue.register_callback(
            QueueCallback.REFRESH_ENTITY_SUMMARIES, self._refresh_summaries_callback
        )
        self._events = EventSink()
        self._write_journal = write_journal
        self.taskmaster = taskmaster
        self.planned_episode_registry = planned_registry
        self.declared_link_registry = declared_link_registry
        # Public: recon's O4 handoff reads flags through it (task 6137).
        self.overreach_shadow: OverreachShadow | None = None
        # Constructor-only: GraphMutations (merge invalidation) and MemoryReads
        # (tombstone and cycle-summary reads) take these same stores below, so
        # reassigning either attribute later reaches neither. The recon journal
        # is only read; the harness owns every journal write.
        self.recon_ledger = recon_ledger
        self.recon_journal = recon_journal
        # {project_id: project_root}, copied so a later mutation of the
        # caller's map cannot change resolution under an in-flight escalation.
        self._known_projects = dict(known_projects)
        self.identity = EpisodeIdentityReconciler(
            graphiti=self._graphiti,
            write_journal=write_journal,
            known_projects=self._known_projects,
            taskmaster=taskmaster,
        )
        self._graph_mutations = GraphMutations(
            graphiti=self._graphiti,
            write_journal=write_journal,
            config=config,
            known_projects=self._known_projects,
            events=self._events,
            recon_ledger=recon_ledger,
        )
        self._reads = MemoryReads(
            graphiti=self._graphiti,
            mem0=self._mem0,
            router=self.router,
            config=config,
            write_journal=write_journal,
            recon_ledger=recon_ledger,
            recon_journal=recon_journal,
            planned_uuids=self._planned_uuids,
            declared_links=self._declared_links,
        )
        # One detector per process, so its window accumulates across writes;
        # hence the storm-tuning config leaves are restart-only.
        self._metadata_storm_detector = UnknownKeyStormDetector(
            threshold=config.memory_metadata.unknown_key_storm_threshold,
            window_seconds=config.memory_metadata.unknown_key_storm_window_seconds,
        )
        self._memory_mutations = MemoryMutations(
            mem0=self._mem0,
            graphiti=self._graphiti,
            write_journal=write_journal,
            config=config,
            known_projects=self._known_projects,
            events=self._events,
            metadata_storm=self._metadata_storm_detector,
        )
        logger.info(
            'MemoryService constructed: %s. Remedy if unintended: %s.',
            {
                'known_project_count': len(self._known_projects),
                'referent_narrowing': 'active' if self._known_projects else 'permissive',
                'task_backend': 'absent' if taskmaster is None else 'wired',
            },
            KNOWN_PROJECTS_REMEDY,
        )
        # INV-4 storm escape for WriteClassifier LLM fallbacks on the unlabelled
        # write path: services/classification_fallback_alarm.py.
        self._classification_fallback_alarm = ClassificationFallbackAlarm()
        # Process-start baselines for uptime reporting
        self._started_at: datetime = datetime.now(UTC)
        self._start_monotonic: float = time.monotonic()

    def set_event_buffer(self, buffer: EventBuffer) -> None:
        """Wire the reconciliation event buffer: the one setter allowed, and only before start()."""
        if self.durable_queue.started:
            raise RuntimeError('event_buffer wired after start()')
        self._events.wire(buffer)

    @property
    def write_journal(self) -> WriteJournal:
        """The service's journal, for readers outside the package that journal through it (reconciliation/context_assembler.py)."""
        return self._write_journal

    @property
    def mem0_update_storm_tracked_agents(self) -> frozenset[str]:
        return self._memory_mutations.mem0_update_storm_tracked_agents

    async def _count_parked_writes(self) -> int:
        return (await self.durable_queue.get_stats())['counts'].get('parked', 0)

    async def _count_parked_or_in_flight_writes(self) -> int:
        counts = (await self.durable_queue.get_stats())['counts']
        return counts.get('parked', 0) + counts.get('in_flight', 0)

    async def _global_parked_count(self, queue_stats: object, project_id: str | None) -> int:
        """The global parked count, read from *queue_stats* when they are unscoped."""
        if project_id is None and isinstance(queue_stats, dict) and 'counts' in queue_stats:
            return queue_stats['counts'].get('parked', 0)
        return await self._count_parked_writes()

    async def _plan_route_status(
        self, queue_stats: object, project_id: str | None,
    ) -> dict[str, Any]:
        """get_status's plan_route field. A queue that cannot be counted costs
        only ``parked_items`` (None), never the latch."""
        try:
            parked_items: int | None = await self._global_parked_count(queue_stats, project_id)
        except Exception:
            logger.warning(
                'get_status: could not count parked writes; plan_route reports parked_items=None',
                exc_info=True,
            )
            parked_items = None
        return self.plan_route.state().to_status(
            parked_items=parked_items, escalation_id=self._plan_cap_alarm.escalation_id(),
        )

    async def initialize(self) -> None:
        """Open the backends, the planned and declared-link registries, the overreach shadow, the billing alarm's restored state and the queue store's schema; start nothing."""
        await self._graphiti.initialize(
            llm_client=build_llm_client(
                self.config,
                gated_http_client_for=functools.partial(
                    self.plan_route.http_client_for, site=PlanRouteSite.GRAPHITI,
                ),
            ),
        )

        # Co-located with the durable queue's data; an injected registry is kept.
        if self.planned_episode_registry is None:
            self.planned_episode_registry = PlannedEpisodeRegistry(
                data_dir=self.config.queue.data_dir,
            )
            await self.planned_episode_registry.initialize()
        if self.declared_link_registry is None:
            self.declared_link_registry = DeclaredLinkRegistry(data_dir=self.config.queue.data_dir)
            await self.declared_link_registry.initialize()

        try:
            self.overreach_shadow = await open_overreach_shadow(
                self.config, read_edges=self._graphiti.get_edges_by_uuids,
            )
        except Exception:
            logger.warning('overreach shadow failed to open; running without it', exc_info=True)

        await self._billing_alarm.restore()
        await self.durable_queue.initialize()

        logger.info('MemoryService initialized')

    async def initialize_for_reads(self) -> None:
        """Open only what search, count_memories_by_metadata and get_memories_by_metadata need.

        Opens no durable write queue store and opens the planned and declared
        link registries read-only, unless one is already wired, which it keeps
        as initialize() does; a registry whose file is absent stays None. Like
        initialize(), it writes nothing to the graph. It does NOT make the
        service write-proof: mem0 writes would still reach Qdrant.
        """
        await self._graphiti.initialize()

        if self.planned_episode_registry is None:
            self.planned_episode_registry = await self._open_planned_registry_read_only()
        if self.declared_link_registry is None:
            self.declared_link_registry = await self._open_declared_link_registry_read_only()

        logger.info('MemoryService initialized for reads')

    async def run_startup_maintenance(self) -> None:
        """Run the graph's startup maintenance; the server's alone, called by run_server right after initialize(), so maintenance_service never runs it."""
        await self._graphiti.run_startup_maintenance()
        logger.info('MemoryService startup maintenance ran')

    async def start(self) -> None:
        """Start the durable queue's workers once wiring is done; a second call is a no-op."""
        if self.durable_queue.started:
            return
        await self.durable_queue.start()
        logger.info('MemoryService started')

    async def _open_planned_registry_read_only(self) -> PlannedEpisodeRegistry | None:
        data_dir = self.config.queue.data_dir
        try:
            return await PlannedEpisodeRegistry.open_read_only(data_dir)
        except FileNotFoundError:
            logger.warning(
                'no planned episode registry under %s; search will filter no '
                'planned-only Graphiti edges',
                data_dir,
            )
            return None

    async def _open_declared_link_registry_read_only(self) -> DeclaredLinkRegistry | None:
        data_dir = self.config.queue.data_dir
        try:
            return await DeclaredLinkRegistry.open_read_only(data_dir)
        except FileNotFoundError:
            logger.warning(
                'no declared link registry under %s; graph search hits will carry no declared links',
                data_dir,
            )
            return None

    async def _safe_close(self, label: str, resource: Any, timeout: float) -> None:
        """Close one resource within *timeout*; log a failure or an overrun, never raise.

        An overrun cancels the close, which is data-safe for every resource
        here: the network drivers only tear down sockets, and the aiosqlite
        stores commit every row before close(), which then only checkpoints.
        """
        start = time.monotonic()
        try:
            close_task = asyncio.ensure_future(resource.close())
        except Exception:
            # A synchronous raise, or a close() that is not awaitable.
            logger.exception('MemoryService.close: %s.close failed', label)
            return
        # An overrun shows as `pending`, so a TimeoutError raised by close()
        # itself stays a generic failure rather than an overrun.
        _, pending = await asyncio.wait({close_task}, timeout=timeout)
        if pending:
            close_task.cancel()
            with contextlib.suppress(BaseException):
                await close_task
            logger.warning(
                'MemoryService.close: %s.close exceeded %.1fs budget '
                '(elapsed %.2fs) — cancelled to avoid starving later closes',
                label,
                timeout,
                time.monotonic() - start,
            )
            return
        try:
            close_task.result()
        except Exception:
            logger.exception('MemoryService.close: %s.close failed', label)
        else:
            logger.debug(
                'MemoryService.close: %s.close completed in %.2fs',
                label,
                time.monotonic() - start,
            )

    def _bounded_closes(self) -> tuple[tuple[str, Any, float], ...]:
        """Each sub-close close() runs, in order, with its time budget."""
        return (
            ('durable_queue', self.durable_queue, _SUBCLOSE_TIMEOUT),
            ('overreach_shadow', self.overreach_shadow, _SHADOW_CLOSE_TIMEOUT),
            ('graphiti', self._graphiti, _SUBCLOSE_TIMEOUT),
            ('mem0', self._mem0, _SUBCLOSE_TIMEOUT),
            ('write_journal', self._write_journal, _SUBCLOSE_TIMEOUT),
            ('event_buffer', self._events.buffer, _SUBCLOSE_TIMEOUT),
            ('planned_episode_registry', self.planned_episode_registry, _SUBCLOSE_TIMEOUT),
            # Every record commits per call, so a cut abandons only the WAL checkpoint.
            ('declared_link_registry', self.declared_link_registry, _REGISTRY_CLOSE_TIMEOUT),
            ('classifier', self.classifier, _POOL_RELEASE_TIMEOUT),
            ('router', self.router, _POOL_RELEASE_TIMEOUT),
        )

    def close_budget_secs(self) -> float:
        """Worst-case seconds close() can take: every sub-close's budget, summed."""
        return sum(timeout for _, _, timeout in self._bounded_closes())

    async def close(self) -> None:
        for label, resource, timeout in self._bounded_closes():
            if resource is not None:
                await self._safe_close(label, resource, timeout)

    # ------------------------------------------------------------------
    # Journal helper
    # ------------------------------------------------------------------

    @property
    def _journaled_op(self):
        """:func:`journaled_op` on this service's journal.

        Unannotated on purpose: pyright infers the partial's remaining
        signature, so every call site's keywords stay checked.
        """
        return functools.partial(journaled_op, self._write_journal)

    async def _record_queue_terminal_outcome(
        self,
        write_op_id: str,
        terminal_status: str,
        error: str | None = None,
    ) -> None:
        """Write a durable-queue terminal outcome back onto its write_op row.

        Passed to ``DurableWriteQueue(on_terminal=...)`` in ``__init__``.
        Because it lives at the queue seam, every enqueue site inherits the
        write-back: ``add_episode``, ``add_memory``'s Graphiti leg, and the
        retained ``mem0_add`` dispatcher alike.
        """
        await self._write_journal.record_terminal_outcome(
            write_op_id=write_op_id,
            terminal_status=terminal_status,
            terminal_error=error,
        )

    def _project_id_from_queue_group_id(self, group_id: str) -> str:
        """The project a durable-queue ``group_id`` belongs to, from injected data only.

        In order: an exact ``_known_projects`` match (a project may itself be
        named ``mem0_x``); else the ``mem0_`` prefix stripped, whether or not
        the rest is known; else *group_id* unchanged, so the caller warns
        rather than guesses. Never ``config.taskmaster.project_root``.
        """
        if group_id in self._known_projects:
            return group_id
        if group_id.startswith(_MEM0_GROUP_PREFIX):
            return group_id[len(_MEM0_GROUP_PREFIX):]
        return group_id

    async def _report_queue_dead_letter(self, event: DeadLetterEvent) -> None:
        """Escalate a permanently abandoned durable write to its project's queue.

        Wired as the queue's ``on_dead_letter``, so every enqueue site inherits
        it, rows without a write_op_id included. A project with no known root
        gets a WARNING and no filing: like
        ``services/graph_mutations.py::GraphMutations._record_entity_mint``, it
        never falls back to ``config.taskmaster.project_root``.
        """
        project_id = self._project_id_from_queue_group_id(event.group_id)
        project_root = self._known_projects.get(project_id)
        if not project_root:
            logger.warning(
                'durable write dead-letter for operation=%r in project_id=%r '
                '(group_id=%r, queue_item_id=%s, attempts=%s) could NOT be '
                'escalated: the project is absent from `_known_projects`, so '
                'no project queue can be resolved. %s to restore this alarm. '
                'error=%r',
                event.operation, project_id, event.group_id, event.item_id,
                event.attempts, KNOWN_PROJECTS_REMEDY, event.error,
            )
            return

        value = event.value
        content_preview = value.written_text if value is not None else event.raw_payload
        # The id the caller was HANDED and is holding: add_episode's correlation
        # id, never an episode uuid (esc-3583-5).
        caller_reference = value.correlation_id if isinstance(value, QueuedEpisodeWrite) else None

        try:
            # EscalationQueue.submit is a synchronous fsync'd write; off the
            # loop, so it cannot stall the workers draining every other group.
            await asyncio.to_thread(
                dead_letter_escalator.emit_dead_letter_escalation,
                project_root,
                project_id=project_id,
                operation=event.operation,
                group_id=event.group_id,
                item_id=event.item_id,
                attempts=event.attempts,
                error=event.error,
                error_class=event.failure.error_class,
                post_execute=event.post_execute,
                content_preview=content_preview,
                write_op_id=event.write_op_id,
                caller_reference=caller_reference,
            )
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            raise
        except Exception:
            # The escalator never raises; the queue worker must keep draining if it does.
            logger.exception(
                'durable write dead-letter escalation failed for operation=%r '
                'in project_id=%r (queue_item_id=%s)',
                event.operation, project_id, event.item_id,
            )

    @staticmethod
    def _mem0_payload_digest(
        content: str,
        project_id: str | None,
        agent_id: str | None,
        session_id: str | None,
        category: str | None,
        metadata: dict | None,
    ) -> str | None:
        """sha256 over the canonical mem0 write payload — audit/idempotency key.

        Used to stamp the write-ahead ``mem0_intent`` (task 2710) so a
        dead-lettered intent carries a stable fingerprint of exactly what
        would have been written, for audit and manual replay.

        Never raises, like ``WriteJournal.log_mem0_intent``: on failure it logs
        at ERROR and returns None.
        """
        try:
            canonical = json.dumps(
                {
                    'content': content,
                    'project_id': project_id,
                    'agent_id': agent_id,
                    'session_id': session_id,
                    'category': category,
                    'metadata': metadata or {},
                },
                sort_keys=True,
                ensure_ascii=False,
            )
            return hashlib.sha256(canonical.encode('utf-8')).hexdigest()
        except Exception as e:
            logger.error(
                'mem0 payload digest could not be computed (%s: %s); the '
                'mem0_intent is journaled without a digest',
                type(e).__name__,
                e,
            )
            return None

    # ------------------------------------------------------------------
    # Durable queue: execute write dispatcher
    # ------------------------------------------------------------------

    async def _execute_durable_write(self, value: QueuedWrite) -> Any:
        """Route a decoded queued write to its backend executor."""
        match value:
            case QueuedEpisodeWrite() | QueuedGraphitiMemoryWrite():
                return await self._execute_graphiti_write(value)
            case QueuedMem0Fact():
                return await self._execute_mem0_classify_and_add(value)
            case QueuedMem0Add():
                return await self._execute_mem0_write(value)
            case _:
                assert_never(value)

    def _submit_overreach_shadow(
        self, result: Any, *, group_id: str, content: str, category: MemoryCategory | None,
    ) -> None:
        """Hand a landed class write to the overreach shadow; a failure never fails the write."""
        if self.overreach_shadow is None or not overreach_guard.is_guarded_category(category):
            return
        try:
            job = shadow_job_from_write(
                result, group_id=group_id, content=content, category=category,
            )
            if job is not None:
                self.overreach_shadow.submit(job)
        except Exception:
            logger.warning('overreach shadow: submit failed for group_id=%r',
                           group_id, exc_info=True)

    async def _execute_graphiti_write(
        self, value: QueuedEpisodeWrite | QueuedGraphitiMemoryWrite
    ) -> Any:
        """Run a queued Graphiti write under its group's identity lock, then register a planning episode.

        ``add_episode`` always gets ``uuid=None``: graphiti_core treats
        ``uuid=`` as a LOAD instruction, so any other value raises
        ``NodeNotFoundError`` for a new episode. A planning episode registers
        the uuid graphiti_core minted (``result.episode.uuid``), the only one
        ``services/memory_reads.py::MemoryReads._search_graphiti`` can match
        against edge provenance. This is the only production caller of
        ``GraphitiBackend.add_episode``; a new caller must keep both rules.
        """
        try:
            episode_type = EpisodeType[value.source]
        except KeyError:
            episode_type = EpisodeType.text
        envelope = value.envelope
        group_id = envelope.group_id
        match value:
            case QueuedEpisodeWrite():
                temporal_context = value.temporal_context
                reference_time = value.reference_time
                correlation_id = value.correlation_id
                memory_category = None
            case QueuedGraphitiMemoryWrite():
                temporal_context = None
                reference_time = None
                correlation_id = None
                # The overreach shadow's class key.
                memory_category = overreach_guard.category_of(value.memory_category)
        # Verified inside the identity-lock section below, so no wrongly
        # attached state is visible between the write and its verification.
        referents = value.referents

        # add_episode and the post-write reconcile are one critical section under
        # the per-group identity lock, so entity identity is a write-time
        # guarantee. Every Graphiti write for a group serializes here; Mem0
        # writes never take this lock. The one unbounded in-process holder, which
        # never waits on another process's hold beyond one poll window:
        # ForeignHoldDeferred returns the row to the queue, its attempt unspent.
        async with self._graphiti.identity_lock(
            group_id, timeout=None,
            defer_foreign_after=self.config.queue.foreign_hold_poll_seconds,
        ):
            # INV-4: every attempt is counted before add_episode, failures
            # included; a deferral is not an attempt.
            self.identity.record_referent_source(referents.source)
            result = await journaled_backend_call(
                self._write_journal,
                write_op_id=envelope.write_op_id,
                causation_id=envelope.causation_id,
                backend='graphiti',
                operation='add_episode',
                # The durable half of the referent telemetry, from the same
                # decode as the in-process counter above. Its one reader is
                # services/referent_telemetry.py, which keys off group_id and
                # referent_source: rename either in both places.
                payload={
                    'content': value.content[:200],
                    'group_id': group_id,
                    'referent_source': referents.source,
                    'referent_count': len(referents.refs),
                },
                coro=self._graphiti.add_episode(
                    name=value.name,
                    content=value.content,
                    source=episode_type,
                    group_id=group_id,
                    source_description=value.source_description,
                    uuid=None,  # always: see the docstring
                    temporal_context=temporal_context,
                    reference_time=reference_time,
                    unverified_claim=value.unverified_claim,
                    extraction_category=memory_category,
                    entity_types=entity_types_for(referents.refs),
                ),
                # The only LLM-bearing Graphiti path; deletes and edge updates stay unprobed.
                token_probe=self._graphiti.token_probe,
                on_landed=release_attempt_budget,
            )
            reconcile_stats = await self.identity.run(
                result, group_id=group_id, referents=referents.refs,
                # `ambiguous` is None for rows that predate it, and then the
                # FULL `content` is the legacy fallback's input. `referent_source`
                # keeps an ambient task_id from counting as edge evidence.
                ambiguous=referents.ambiguous,
                content=value.content,
                referent_source=referents.source,
            )
            logger.debug(
                'Reconciled episode identity for group_id=%r: %r',
                group_id, reconcile_stats,
            )

        # After the lock: the judge needs no identity lock, and an LLM round trip
        # inside it would serialize every decision write for the group
        # (design.md §6 'Lock placement').
        self._submit_overreach_shadow(
            result, group_id=group_id, content=value.content, category=memory_category,
        )

        # from_graphiti tolerates a None or malformed result.
        real_uuid = EpisodeWriteResult.from_graphiti(result).episode_uuid
        await record_declared_links(
            self.declared_link_registry, self._write_journal,
            episode_uuid=real_uuid, project_id=envelope.project_id, links=value.declared_links,
            write_op_id=envelope.write_op_id, causation_id=envelope.causation_id,
        )
        # The only record tying the enqueue-time correlation id to the node
        # created. Memory writes carry no correlation id.
        if isinstance(value, QueuedEpisodeWrite):
            logger.info(
                '%s write executed: correlation_id=%r -> episode_uuid=%r '
                '(group_id=%r, causation_id=%r)',
                value.operation.value, correlation_id, real_uuid,
                group_id, envelope.causation_id,
            )

        # Register or warn, never fall through: a missed registration is
        # otherwise invisible until planning content leaks into default search.
        if temporal_context == 'planning' and self.planned_episode_registry is not None:
            episode_uuid = real_uuid
            if episode_uuid and group_id:
                await self.planned_episode_registry.register(episode_uuid, group_id)
            else:
                missing = ' and '.join(
                    part for part, absent in (
                        ('result.episode.uuid', not episode_uuid),
                        ('group_id', not group_id),
                    ) if absent
                )
                logger.warning(
                    'Skipping planned episode registration (%s missing): this '
                    'planning episode will NOT be filtered out of default search '
                    'results. correlation_id=%r group_id=%r causation_id=%r '
                    'episode_uuid=%r',
                    missing, correlation_id, group_id, envelope.causation_id,
                    episode_uuid,
                )

        return result

    async def _execute_mem0_write(self, value: QueuedMem0Add) -> Any:
        """Execute a queued Mem0 add operation."""
        envelope = value.envelope
        causation_id = envelope.causation_id
        scope = Scope(
            project_id=envelope.project_id,
            agent_id=envelope.agent_id,
            session_id=envelope.session_id,
        )
        metadata = dict(value.metadata)

        async with self._journaled_op(
            'add_memory',
            {'content': value.content[:200], 'category': metadata.get('category', '')},
            source='durable_queue', project_id=envelope.project_id,
            agent_id=envelope.agent_id, session_id=envelope.session_id,
            causation_id=causation_id, write_op_id=envelope.write_op_id,
        ) as op:
            result = await journaled_backend_call(
                self._write_journal,
                write_op_id=op.write_op_id,
                causation_id=causation_id,
                backend='mem0',
                operation='add',
                payload={'content': value.content[:200]},
                coro=self._mem0.add(
                    content=value.content, scope=scope, metadata=metadata
                ),
                on_landed=release_attempt_budget,
            )
            op.result_summary = str(result)[:500] if result else None
        return result

    async def _record_classification_fallback(
        self, fallback: ClassificationFallback | None, project_id: str
    ) -> None:
        await self._classification_fallback_alarm.record(
            fallback,
            project_id=project_id,
            project_root=self._known_projects.get(project_id),
        )

    async def _execute_mem0_classify_and_add(self, value: QueuedMem0Fact) -> Any:
        """Classify a fact extracted from an episode and write to Mem0 if appropriate."""
        fact_text = value.fact_text
        causation_id = value.envelope.causation_id
        temporal_context = value.temporal_context
        unverified_claim = value.unverified_claim
        scope = Scope(
            project_id=value.envelope.project_id,
            agent_id=value.envelope.agent_id,
            session_id=value.envelope.session_id,
        )

        classification = await self.classifier.classify(fact_text)
        if classification.primary not in MEM0_PRIMARY and classification.secondary is None:
            return None  # Not Mem0-bound

        metadata = {
            'category': classification.primary.value,
            CATEGORY_SOURCE_METADATA_KEY: CategorySource.auto.value,
            'source': 'episode_extraction',
            'confidence': classification.confidence,
        }
        if classification.secondary:
            metadata['secondary_category'] = classification.secondary.value
        if temporal_context == 'planning':
            metadata['planned'] = True
        # Absent rather than False when untagged, so a filter on it matches only flagged facts.
        if unverified_claim:
            metadata['unverified_claim'] = True

        async with self._journaled_op(
            'add_memory',
            {
                'content': fact_text[:200],
                'category': classification.primary.value,
                **journal_params(classification.fallback),
            },
            source='dual_write', provenance='derived', project_id=scope.project_id,
            agent_id=scope.agent_id, session_id=scope.session_id,
            causation_id=causation_id, write_op_id=value.envelope.write_op_id,
        ) as op:
            result = await journaled_backend_call(
                self._write_journal,
                write_op_id=op.write_op_id,
                causation_id=causation_id,
                backend='mem0',
                operation='add',
                payload={'content': fact_text[:200]},
                coro=self._mem0.add(content=fact_text, scope=scope, metadata=metadata),
                on_landed=release_attempt_budget,
            )
            # Only once the write has landed: a failed write is retried through this
            # whole executor, and a retry must not count the same fact again.
            await self._record_classification_fallback(classification.fallback, scope.project_id)
            op.result_summary = str(result)[:500] if result else None

        logger.debug(f'Durable dual-wrote fact to Mem0: {fact_text[:80]}')
        return result

    async def _refresh_entity_summaries_from_result(
        self, result: Any, group_id: str
    ) -> None:
        """Rebuild the summary of every node an edge in *result* touches, best-effort.

        graphiti_core changes edges during ingestion without telling the
        caller which nodes moved. A ``None`` result or one without edges is a
        no-op, and a failed refresh is logged and skipped.
        """
        edges = EpisodeWriteResult.from_graphiti(result).edges
        if not edges:
            return

        uuids: dict[str, None] = {}  # ordered dedup set
        for edge in edges:
            src_uuid = getattr(edge, 'source_node_uuid', '') or ''
            tgt_uuid = getattr(edge, 'target_node_uuid', '') or ''
            if src_uuid:
                uuids[src_uuid] = None
            if tgt_uuid:
                uuids[tgt_uuid] = None

        for node_uuid in uuids:
            try:
                await self._graphiti.refresh_entity_summary(node_uuid, group_id=group_id)
            except Exception as exc:
                logger.warning(
                    'post-ingest refresh_entity_summary failed for uuid=%s group=%s: %s',
                    node_uuid, group_id, exc,
                )

    async def _dual_write_callback(self, value: QueuedWrite, result: Any) -> None:
        """Enqueue each extracted fact as its own Mem0 queue row, then refresh the touched nodes' summaries.

        One row per fact gives each its own retry and dead-letter handling.
        """
        if not isinstance(value, QueuedEpisodeWrite):
            raise TypeError(
                f'the dual-write callback takes a QueuedEpisodeWrite, got {type(value).__name__}'
            )
        if result is None:
            return

        edges = EpisodeWriteResult.from_graphiti(result).edges

        envelope = value.envelope
        if edges:
            fact_envelope = WriteEnvelope(
                project_id=envelope.project_id,
                group_id=f'{_MEM0_GROUP_PREFIX}{envelope.project_id}',
                agent_id=envelope.agent_id,
                session_id=envelope.session_id,
                causation_id=envelope.causation_id,
            )
            # Every derived fact inherits the episode's unverified_claim tag.
            batch = [
                (
                    QueuedMem0Fact.extracted(
                        fact_envelope,
                        fact_text=getattr(edge, 'fact', None) or str(edge),
                        temporal_context=value.temporal_context,
                        unverified_claim=value.unverified_claim,
                    ),
                    None,
                )
                for edge in edges
                if not is_corroboration_commentary(getattr(edge, 'fact', None))
            ]
            if batch:
                await self.durable_queue.enqueue_batch(batch)

        await self._refresh_entity_summaries_from_result(result, group_id=envelope.group_id)

    async def _refresh_summaries_callback(self, value: QueuedWrite, result: Any) -> None:
        """The summary refresh alone, for writes whose Mem0 leg is handled elsewhere (add_memory, replay_from_store)."""
        await self._refresh_entity_summaries_from_result(result, group_id=value.envelope.group_id)

    # ------------------------------------------------------------------
    # Write: add_episode
    # ------------------------------------------------------------------

    async def add_episode(
        self,
        content: str,
        source: str = 'text',
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        reference_time: datetime | None = None,
        source_description: str = '',
        causation_id: str | None = None,
        temporal_context: str | None = None,
        unverified_claim: bool = False,
        _source: str = 'mcp_tool',
        declared_referents: list[dict] | None = None,
    ) -> AddEpisodeResponse:
        """Durably enqueue an episode and return at once.

        ``unverified_claim`` labels, never rejects: the Graphiti node and every
        derived Mem0 fact carry it.

        ``AddEpisodeResponse.episode_id`` is a ``corr_``-prefixed CORRELATION
        id, not an episode uuid: the node does not exist until the queued write
        runs, and ``_execute_graphiti_write`` logs the two together. The
        enqueued value never carries a uuid (see that method's docstring).

        ``declared_referents`` is tri-state and each state is distinct on the
        wire: ``None`` never considered (the derived scan runs), ``[]``
        considered and none apply (a declaration of the empty set), ``[...]``
        declared. The precedence is ``declared > derived > none``; there is no
        metadata rung, as this method takes no metadata. Its task links and
        relation words ride the queued write into the declared link registry,
        under the episode graphiti_core mints. A malformed list
        raises ``InputValidationError`` before anything is enqueued; a
        contradicting declaration is refused at the tool boundary by
        ``server/entities_gate.py``, not here.
        """
        scope = Scope(project_id=project_id, agent_id=agent_id, session_id=session_id)
        # The 'corr_' prefix is legibility, not a guard: a caller who passes it
        # to delete_episode sees why the NodeNotFoundError happened.
        correlation_uuid = str(uuid_mod.uuid4())
        episode_id = f'corr_{correlation_uuid}'

        # Parse source type name for storage
        try:
            source_name = EpisodeType[source.lower()].name
        except (KeyError, AttributeError):
            source_name = 'text'

        # Outside the journaled block, so an InputValidationError is not
        # absorbed as an enqueue failure.
        declaration = (
            Declaration() if declared_referents is None
            else parse_declaration(declared_referents, group_id=scope.graphiti_group_id)
        )
        resolution = resolve_referents(
            declared=None if declared_referents is None else declaration,
            metadata=None,
            content=content,
            group_id=scope.graphiti_group_id,
            known_project_ids=self._known_projects,
        )

        # `success` on this write_ops row means "the enqueue was ACCEPTED": a
        # raised or cancelled enqueue journals as failed.
        async with self._journaled_op(
            'add_episode', {'content': content[:200], 'source': source},
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            await self.durable_queue.enqueue(
                QueuedEpisodeWrite(
                    envelope=WriteEnvelope(
                        project_id=project_id,
                        group_id=scope.graphiti_group_id,
                        agent_id=agent_id,
                        session_id=session_id,
                        causation_id=causation_id,
                        write_op_id=op.write_op_id,
                    ),
                    # The raw uuid4, so the 'corr_' prefix never reaches graph names.
                    name=f'episode_{correlation_uuid[:8]}',
                    content=content,
                    correlation_id=episode_id,
                    source=source_name,
                    source_description=source_description,
                    temporal_context=temporal_context,
                    unverified_claim=unverified_claim,
                    reference_time=reference_time,
                    referents=DecodedReferents.from_resolution(resolution),
                    declared_links=declaration.task_links,
                ),
                callback=QueueCallback.DUAL_WRITE_EPISODE,
            )
            op.result_summary = {'episode_id': episode_id, 'status': 'queued'}

        await self._events.emit(ReconciliationEvent(
            id=str(uuid_mod.uuid4()),
            type=EventType.episode_added,
            source=EventSource.agent,
            project_id=project_id,
            timestamp=datetime.now(UTC),
            payload={'episode_id': episode_id, 'content_preview': content[:200]},
            agent_id=agent_id,
        ))

        return AddEpisodeResponse(
            episode_id=episode_id,
            status=EpisodeStatus.queued,
            message=(
                f'Episode queued for processing in project {project_id}. '
                f'episode_id is a correlation id for the queued write, not a '
                f'Graphiti episode uuid — the node does not exist until the '
                f'write executes.'
            ),
        )

    # ------------------------------------------------------------------
    # Write: add_memory
    # ------------------------------------------------------------------

    async def add_memory(
        self,
        content: str,
        category: str | MemoryCategory | None = None,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        metadata: dict | None = None,
        dual_write: bool = False,
        causation_id: str | None = None,
        unverified_claim: bool = False,
        _source: str = 'mcp_tool',
        declared_referents: list[dict] | None = None,
        defer_transient_mem0_failure: bool = True,
        write_op_id: str | None = None,
        related_note: RelatedNoteReference | None = None,
        intent_authority: IntentAuthorization | None = None,
    ) -> AddMemoryResponse:
        """Classified write: the Graphiti-primary leg enqueues a full Graphiti extraction, the Mem0-primary leg writes Mem0 directly.

        ``unverified_claim`` labels, never rejects. Only this parameter sets
        it (the same key in ``metadata`` is discarded); the Mem0 record omits
        it when untagged.

        ``declared_referents`` is tri-state, as at ``add_episode``, with the
        precedence ``declared > metadata['task_id'] > derived > none``. On a
        write that reaches Graphiti it is resolved onto the queued write, so
        the referent-declaration counters count Graphiti writes, not
        add_memory calls. On every write its task links, relation words and
        file links are stamped onto the note's metadata
        (``memory_metadata.stamp_declaration``, which also discards any
        caller-supplied value); a write that keeps no note reports its file
        links under ``file_links_not_recorded``. A malformed list raises
        ``InputValidationError`` before anything is written; a contradicting
        declaration is refused at the tool boundary, not here.

        ``defer_transient_mem0_failure=False`` is for callers that need the Mem0
        id synchronously because they act on it in the same call: a transient
        failure is then reported failed, not queued, and is safe to re-run
        (a transient failure proves nothing persisted, per
        ``mem0_write_retry.classify_transient_provider_failure``).

        ``write_op_id`` journals the write under a caller-chosen id instead of a
        fresh one, so the caller can read its durable receipt
        (``WriteJournal.mem0_receipt``); the triage observer shares one id
        between an attach and its fallback (task 14596).

        ``related_note`` is a server-only binding of the new standalone note to
        an earlier record (``memory_metadata.RELATED_NOTE``); only the
        write-triage live writer passes it. A caller's value in ``metadata``
        is always discarded. It needs a Mem0 standalone to ride on, so a write
        that keeps no Mem0 note, or whose metadata makes it a child, raises
        ``ValueError`` before anything is written.

        ``intent_authority`` gates the Mem0 intent (``WriteJournal.log_mem0_intent``):
        the write reaches Mem0 only once the intent committed with its
        authorization, else ``Mem0IntentNotCommitted`` propagates with nothing
        stored. Only a Mem0-only write may be gated, since a Graphiti leg is
        enqueued before the intent; a write with one raises ``ValueError``
        before anything is written.
        """
        scope = Scope(project_id=project_id, agent_id=agent_id, session_id=session_id)

        # Stage-1 flag-record write contract: flag_record_contract.py.
        meta = enforce_flag_record_write_contract(metadata, agent_id=agent_id)

        # Resolve category
        classification_fallback: ClassificationFallback | None = None
        category_source = CategorySource.auto if category is None else CategorySource.explicit
        if category is None:
            classification = await self.classifier.classify(content)
            resolved_category = classification.primary
            classification_fallback = classification.fallback
            await self._record_classification_fallback(classification_fallback, project_id)
        elif isinstance(category, str):
            resolved_category = MemoryCategory(category)
        else:
            resolved_category = category

        memory_ids: list[str] = []
        stores_written: list[SourceStore] = []
        stores_queued: list[SourceStore] = []
        stores_pending_retry: list[SourceStore] = []
        meta['category'] = resolved_category.value
        meta[CATEGORY_SOURCE_METADATA_KEY] = category_source.value
        stamp_unverified_claim(meta, unverified_claim)
        declaration = (
            Declaration() if declared_referents is None
            else parse_declaration(declared_referents, group_id=scope.graphiti_group_id)
        )
        stamp_declaration(meta, declaration, project_id=scope.project_id)
        stamp_related_note(meta, related_note)

        normalize_task_id_metadata(meta)
        apply_cycle_summary_metadata_tagging(
            meta, causation_id, project_id=project_id, agent_id=agent_id,
        )

        # Validation runs after the server-side tagging, so stamped keys are not
        # censused as unknown, and before any intent or backend call, so a
        # rejection leaves nothing half-written on either store.
        write_mem0 = routes_to_mem0(resolved_category, dual_write=dual_write)
        if related_note is not None:
            _require_standalone_mem0_note(meta, write_mem0=write_mem0)
        write_graphiti = routes_to_graphiti(resolved_category, dual_write=dual_write)
        if intent_authority is not None and (write_graphiti or not write_mem0):
            raise ValueError(
                'intent_authority gates a Mem0-only write: '
                f'reaches_mem0={write_mem0}, reaches_graphiti={write_graphiti}'
            )

        await apply_memory_metadata_validation(
            meta,
            project_id=project_id,
            agent_id=agent_id,
            config=self.config.memory_metadata,
            storm_detector=self._metadata_storm_detector,
            taskmaster=self.config.taskmaster,
            reaches_mem0=write_mem0,
            parent_lookup=self.get_memory_by_id,
            count_canonical=self.count_memories_by_metadata,
            find_canonical=self.get_memories_by_metadata,
        )

        file_links_not_recorded = [] if write_mem0 else list(declaration.file_paths)

        # Before the journaled block and outside the enqueue's try, so an
        # InputValidationError leaves no write_ops row and is never absorbed
        # as a dropped Graphiti write. Reads the normalized task_id.
        graphiti_referents = (
            DecodedReferents.from_resolution(
                resolve_referents(
                    declared=None if declared_referents is None else declaration,
                    metadata=meta,
                    content=content,
                    group_id=scope.graphiti_group_id,
                    known_project_ids=self._known_projects,
                )
            )
            if write_graphiti
            else None
        )

        store_errors: dict[SourceStore, str] = {}
        _mem0_pending = None

        async with self._journaled_op(
            'add_memory',
            {
                'content': content[:200],
                'category': resolved_category.value,
                CATEGORY_SOURCE_METADATA_KEY: category_source.value,
                **journal_params(classification_fallback),
            },
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, write_op_id=write_op_id,
        ) as op:
            # Graphiti: enqueue via durable queue (async, but durably persisted)
            if graphiti_referents is not None:
                try:
                    await self.durable_queue.enqueue(
                        QueuedGraphitiMemoryWrite(
                            envelope=WriteEnvelope(
                                project_id=scope.project_id,
                                group_id=scope.graphiti_group_id,
                                agent_id=scope.agent_id,
                                session_id=scope.session_id,
                                causation_id=causation_id,
                                write_op_id=op.write_op_id,
                            ),
                            name=f'memory_{resolved_category.value}',
                            content=content,
                            source='text',
                            source_description=f'add_memory:{resolved_category.value}',
                            memory_category=resolved_category.value,
                            referents=graphiti_referents,
                            declared_links=declaration.task_links,
                            unverified_claim=unverified_claim,
                        ),
                        callback=QueueCallback.REFRESH_ENTITY_SUMMARIES,
                    )
                    stores_queued.append(SourceStore.graphiti)
                except Exception as e:
                    logger.error(f'Graphiti enqueue failed: {e}')
                    store_errors[SourceStore.graphiti] = f'{type(e).__name__}: {e}'

            # Mem0 is written directly, not queued, so the caller gets its ids.
            if write_mem0:
                leg = await self._write_mem0_leg(
                    Mem0WriteMethod.ADD,
                    content=content,
                    project_id=project_id,
                    agent_id=agent_id,
                    session_id=session_id,
                    category=resolved_category.value,
                    metadata=meta,
                    write_op_id=op.write_op_id,
                    causation_id=causation_id,
                    defer_transient=defer_transient_mem0_failure,
                    authorize=intent_authority,
                )
                memory_ids.extend(leg.outcome.memory_ids)
                stores_written.extend(leg.outcome.stores_written)
                _mem0_pending = leg.pending_retry_reason
                if leg.pending_retry:
                    stores_pending_retry.append(SourceStore.mem0)
                if leg.failure is not None:
                    store_errors[SourceStore.mem0] = leg.failure
                if leg.error is not None:
                    logger.error(f'Mem0 write failed: {leg.error}')
                if leg.outcome.empty_result_error:
                    logger.warning(
                        'MemoryService.add_memory: mem0 add returned zero memory_ids '
                        '(silent empty-result drop; possible dedup/infer no-op)',
                        extra={
                            'project_id': project_id,
                            'category': resolved_category.value,
                            'causation_id': causation_id,
                            'kind': meta.get('kind'),
                        },
                    )
            op.result_summary = {
                'memory_ids': memory_ids,
                'stores': [s.value for s in stores_written],
                'stores_queued': [s.value for s in stores_queued],
                'stores_pending': [s.value for s in stores_pending_retry],
                'store_errors': {s.value: t for s, t in store_errors.items()},
            }
            failure = next((store_errors[s] for s in SourceStore if s in store_errors), None)
            if failure:
                op.fail(failure)

        await self._events.emit(ReconciliationEvent(
            id=str(uuid_mod.uuid4()),
            type=EventType.memory_added,
            source=EventSource.agent,
            project_id=project_id,
            timestamp=datetime.now(UTC),
            payload={
                'memory_ids': memory_ids,
                'category': resolved_category.value,
                'content_preview': content[:200],
            },
            agent_id=agent_id,
        ))

        return AddMemoryResponse(
            memory_ids=memory_ids,
            stores_written=stores_written,
            stores_queued=stores_queued,
            stores_pending_retry=stores_pending_retry,
            store_errors=store_errors,
            category=resolved_category,
            message=render_add_memory_message(
                stores_written=stores_written,
                stores_queued=stores_queued,
                stores_pending_retry=stores_pending_retry,
                store_errors=store_errors,
                mem0_pending_retry=_mem0_pending,
                classification_fallback=classification_fallback,
                file_links_not_recorded=file_links_not_recorded,
            ),
            classification_fallback=classification_fallback,
            file_links_not_recorded=file_links_not_recorded,
        )

    async def _write_mem0_leg(
        self,
        write_method: Mem0WriteMethod,
        *,
        content: str,
        project_id: str,
        agent_id: str | None,
        session_id: str | None,
        category: str,
        metadata: dict,
        write_op_id: str,
        causation_id: str | None,
        defer_transient: bool,
        authorize: IntentAuthorization | None = None,
    ) -> Mem0LegResult:
        """Write one Mem0 leg behind a write-ahead intent; defer a transient failure when asked.

        The intent (task 2710) is committed BEFORE the await, so a crash
        mid-write leaves a ``pending`` row that ``recover_mem0_intents``
        reconciles against the mem0 backend_op journaled under the same
        ``write_op_id``. It journals the caller's raw ``project_id``.
        """
        scope = Scope(project_id=project_id, agent_id=agent_id, session_id=session_id)
        intent_id = str(uuid_mod.uuid4())
        await self._write_journal.log_mem0_intent(
            intent_id=intent_id,
            write_op_id=write_op_id,
            causation_id=causation_id,
            project_id=project_id,
            agent_id=agent_id,
            session_id=session_id,
            category=category,
            content=content,
            metadata=metadata,
            payload_digest=self._mem0_payload_digest(
                content, project_id, agent_id, session_id, category, metadata
            ),
            write_method=write_method,
            authorize=authorize,
        )
        try:
            outcome = await self._call_mem0_write(
                write_method,
                content=content,
                scope=scope,
                metadata=metadata,
                write_op_id=write_op_id,
                causation_id=causation_id,
            )
        except Exception as e:
            reason = (
                await self._defer_mem0_write_for_retry(
                    e, intent_id=intent_id, write_op_id=write_op_id
                )
                if defer_transient
                else None
            )
            if reason is not None:
                return Mem0LegResult(RAISED_MEM0_ADD, pending_retry_reason=reason)
            # The add provably raised, so mem0 did NOT persist: the reconciler
            # treats a failed intent with a failed-only backend_op as safe to
            # re-issue.
            error_text = str(e) or type(e).__name__
            await self._write_journal.resolve_mem0_intent(
                intent_id, Mem0IntentStatus.FAILED, reason=error_text
            )
            return Mem0LegResult(RAISED_MEM0_ADD, error=error_text)
        if outcome.empty_result_error:
            await self._write_journal.resolve_mem0_intent(
                intent_id, Mem0IntentStatus.FAILED, reason=outcome.empty_result_error
            )
        else:
            await self._write_journal.resolve_mem0_intent(
                intent_id, Mem0IntentStatus.COMPLETED, memory_ids=outcome.memory_ids
            )
        return Mem0LegResult(outcome)

    async def _defer_mem0_write_for_retry(
        self, error: Exception, *, intent_id: str, write_op_id: str
    ) -> str | None:
        """Queue a transiently failed Mem0 leg for server-side retry; return why, or None.

        ``None`` means the write was NOT deferred: the error is not transient,
        or no durable ``retrying`` intent row could be made, so the caller
        reports the leg failed.
        """
        failure = classify_transient_provider_failure(error)
        if failure is None:
            return None
        reason = retry_reason(failure, error)
        deferred = await self._write_journal.schedule_mem0_retry(
            intent_id,
            reason=reason,
            retry_at=self._mem0_retry_policy.retry_at(attempts=1, now=datetime.now(UTC)),
        )
        if not deferred:
            return None
        logger.warning(
            'Mem0 write deferred for server-side retry '
            '(intent_id=%s, write_op_id=%s, failure=%s)',
            intent_id,
            write_op_id,
            failure.value,
        )
        if failure is TransientProviderFailure.BILLING_EXHAUSTED:
            exhaustion = classify_billing_exhaustion(error)
            if exhaustion is not None:
                await self._billing_alarm.record_exhausted(exhaustion, site='mem0_write')
        return reason

    async def reissue_mem0_intent(self, intent: Mapping[str, Any]) -> Mem0AddOutcome:
        """Re-issue a journaled Mem0 write intent under its original write_op_id."""
        content = intent.get('content') or ''
        scope = Scope(
            project_id=intent.get('project_id') or 'main',
            agent_id=intent.get('agent_id'),
            session_id=intent.get('session_id'),
        )
        return await self._call_mem0_write(
            decode_mem0_intent_write_method(intent),
            content=content,
            scope=scope,
            metadata=decode_mem0_intent_metadata(intent),
            write_op_id=intent['write_op_id'],
            causation_id=intent.get('causation_id'),
        )

    async def _call_mem0_write(
        self,
        write_method: Mem0WriteMethod,
        *,
        content: str,
        scope: Scope,
        metadata: dict,
        write_op_id: str,
        causation_id: str | None,
    ) -> Mem0AddOutcome:
        """Write through the ``Mem0Backend`` method ``write_method`` names and read its result.

        The one dispatch from method to backend call, shared by the original
        write and its re-issue so the two cannot diverge. The backend_op label
        is ``add`` for both methods: the mem0 primitive each one calls. A write
        that lands proves OpenAI credits are back, so it resolves an open
        billing page.
        """
        match write_method:
            case Mem0WriteMethod.ADD:
                coro = self._mem0.add(content=content, scope=scope, metadata=metadata)
                zero_ids_anomalous = _MEM0_ADD_INFER_PINNED_FALSE
            case Mem0WriteMethod.ADD_SYSTEM_RECORD:
                coro = self._mem0.add_system_record(
                    content=content, scope=scope, metadata=metadata
                )
                # Mem0Backend.add_system_record pins infer=False locally.
                zero_ids_anomalous = True
            case _:
                assert_never(write_method)
        raw = await journaled_backend_call(
            self._write_journal,
            write_op_id=write_op_id,
            causation_id=causation_id,
            backend='mem0',
            operation='add',
            payload={'content': content[:200]},
            coro=coro,
        )
        outcome = read_mem0_add_result(
            raw, operation=write_method.value, zero_ids_anomalous=zero_ids_anomalous
        )
        if outcome.landed:
            await self._billing_alarm.record_recovered(site='mem0_write')
        return outcome

    @property
    def mem0_retry_policy(self) -> Mem0RetryPolicy:
        return self._mem0_retry_policy

    async def retry_due_mem0_intents(
        self,
        *,
        now: datetime | None = None,
        on_landed: OnMem0Landed | None = None,
    ) -> Mem0RetryPassSummary:
        """Run one server-side retry pass."""
        return await mem0_write_retry.retry_due_mem0_intents(
            self._write_journal,
            self.reissue_mem0_intent,
            policy=self._mem0_retry_policy,
            now=now or datetime.now(UTC),
            on_landed=on_landed,
        )

    async def check_mem0_retry_backlog(self, *, now: datetime | None = None) -> list[str]:
        """Escalate each project whose Mem0 retry backlog is older than the policy allows; return the escalation ids."""
        return await mem0_retry_backlog_alarm.alarm_on_stale_mem0_retries(
            self._write_journal,
            now=now or datetime.now(UTC),
            max_age=timedelta(seconds=self._mem0_retry_policy.backlog_alarm_age_seconds),
            project_roots=self._known_projects,
            billing=self._billing_alarm.state(),
        )

    # ------------------------------------------------------------------
    # Recovery: reconcile crash-mid-write mem0 intents (task 2710)
    # ------------------------------------------------------------------

    async def recover_mem0_intents(
        self, *, on_landed: OnMem0Landed | None = None
    ) -> dict[str, int]:
        """Reconcile every crash-mid-write mem0 intent still ``pending``.

        Each is classified by the mem0 ``backend_op`` journaled under its
        ``write_op_id``:

        - a SUCCESS backend_op: the write landed, only the stamp was lost →
          ``completed``.
        - only FAILED backend_op(s): re-issued with ``reissue_mem0_intent`` →
          ``completed`` (and ``on_landed`` told), ``retrying`` on a transient
          provider error, ``dead`` otherwise. A failure raised after mem0
          committed can mint a duplicate here; that risk is accepted.
        - NO backend_op: the outcome is unknown and the add is not idempotent,
          so it is dead-lettered with a reason, never re-issued.

        Every outcome is a durable row plus a log line. Idempotent, so it is
        safe on every startup.
        """
        summary = {
            'scanned': 0,
            'reconciled': 0,
            'reissued': 0,
            'deferred': 0,
            'dead_lettered': 0,
        }
        pending = await self._write_journal.get_incomplete_mem0_intents()
        for intent in pending:
            summary['scanned'] += 1
            intent_id = intent['id']
            write_op_id = intent['write_op_id']
            payload_digest = intent.get('payload_digest')

            beops = await self._write_journal.get_backend_ops_for_write_op(
                write_op_id
            )
            mem0_beops = [b for b in beops if b.get('backend') == 'mem0']

            if mem0_write_op_landed(beops):
                # Write landed; only the completion stamp was lost.
                await self._write_journal.resolve_mem0_intent(
                    intent_id,
                    Mem0IntentStatus.COMPLETED,
                    reason='reconciled: mem0 backend_op confirms write landed',
                )
                summary['reconciled'] += 1
                logger.info(
                    'recover_mem0_intents: intent %s reconciled completed — '
                    'mem0 backend_op confirms write landed (write_op_id=%s)',
                    intent_id,
                    write_op_id,
                )
            elif mem0_beops:
                # add() raised: re-issue (see the docstring's duplicate risk).
                try:
                    landed = await self.reissue_mem0_intent(intent)
                    await self._write_journal.resolve_mem0_intent(
                        intent_id,
                        Mem0IntentStatus.COMPLETED,
                        reason='reconciled: re-issued after failed-only mem0 backend_op',
                        memory_ids=landed.memory_ids,
                    )
                    summary['reissued'] += 1
                    logger.warning(
                        'recover_mem0_intents: intent %s re-issued and completed — '
                        'prior mem0 add failed (write_op_id=%s)',
                        intent_id,
                        write_op_id,
                    )
                except Exception as e:
                    if await self._defer_mem0_write_for_retry(
                        e, intent_id=intent_id, write_op_id=write_op_id
                    ):
                        summary['deferred'] += 1
                    else:
                        reason = (
                            f're-issue failed: {type(e).__name__}: {e} '
                            f'(write_op_id={write_op_id}, payload_digest={payload_digest})'
                        )
                        await self._write_journal.resolve_mem0_intent(
                            intent_id, Mem0IntentStatus.DEAD, reason=reason
                        )
                        summary['dead_lettered'] += 1
                        logger.error(
                            'recover_mem0_intents: intent %s dead-lettered — re-issue '
                            'raised: %s',
                            intent_id,
                            e,
                        )
                else:
                    if on_landed is not None:
                        await mem0_write_retry.report_mem0_landing(on_landed, intent, landed)
            else:
                # No backend_op → UNKNOWN outcome → dead-letter (never silent).
                reason = (
                    'dead-lettered: no mem0 backend_op for '
                    f'write_op_id={write_op_id} — outcome UNKNOWN (killed '
                    'before/inside the mem0 await). '
                    f'payload_digest={payload_digest} '
                    f'project_id={intent.get("project_id")} '
                    f'agent_id={intent.get("agent_id")} '
                    f'session_id={intent.get("session_id")}. '
                    'Not auto-re-issued: infer=False add is non-idempotent and '
                    'would risk a duplicate twin; manual replay available.'
                )
                await self._write_journal.resolve_mem0_intent(
                    intent_id, Mem0IntentStatus.DEAD, reason=reason
                )
                summary['dead_lettered'] += 1
                logger.warning(
                    'recover_mem0_intents: intent %s dead-lettered — no mem0 '
                    'backend_op, outcome UNKNOWN (write_op_id=%s, payload_digest=%s)',
                    intent_id,
                    write_op_id,
                    payload_digest,
                )

        if summary['scanned']:
            logger.info('recover_mem0_intents complete: %s', summary)
        return summary

    async def add_system_record(
        self,
        content: str,
        *,
        project_id: str,
        agent_id: str | None,
        category: str | MemoryCategory,
        metadata: dict | None = None,
        causation_id: str | None = None,
        session_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> AddMemoryResponse:
        """Dedup-exempt, Mem0-only system write through ``Mem0Backend.add_system_record``.

        Never routes to Graphiti: ``category`` is a metadata tag here. Like
        :meth:`add_memory`'s Mem0 leg it writes ahead an intent, so a
        transient provider failure is acked ``stores_pending_retry`` and
        re-issued through the same method.
        """
        # Stage-1 flag-record write contract: flag_record_contract.py.
        meta = enforce_flag_record_write_contract(metadata, agent_id=agent_id)

        resolved_category = MemoryCategory(category) if isinstance(category, str) else category

        meta['category'] = resolved_category.value
        meta[CATEGORY_SOURCE_METADATA_KEY] = CategorySource.explicit.value
        # No completion-claim gate runs on this path, so it never tags.
        stamp_unverified_claim(meta, False)
        # A system record carries no declaration and no related note: a forged
        # link key or reference is dropped.
        stamp_declaration(meta, None, project_id=project_id)
        stamp_related_note(meta, None)

        # The same task_id, cycle_summary and vocabulary handling as add_memory.
        normalize_task_id_metadata(meta)
        apply_cycle_summary_metadata_tagging(
            meta, causation_id, project_id=project_id, agent_id=agent_id,
        )

        # reaches_mem0=True whatever the category: this path always stores in Mem0.
        await apply_memory_metadata_validation(
            meta,
            project_id=project_id,
            agent_id=agent_id,
            config=self.config.memory_metadata,
            storm_detector=self._metadata_storm_detector,
            taskmaster=self.config.taskmaster,
            reaches_mem0=True,
            parent_lookup=self.get_memory_by_id,
            count_canonical=self.count_memories_by_metadata,
            find_canonical=self.get_memories_by_metadata,
        )

        async with self._journaled_op(
            'add_system_record', {'content': content[:200], 'category': resolved_category.value},
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            leg = await self._write_mem0_leg(
                Mem0WriteMethod.ADD_SYSTEM_RECORD,
                content=content,
                project_id=project_id,
                agent_id=agent_id,
                session_id=session_id,
                category=resolved_category.value,
                metadata=meta,
                write_op_id=op.write_op_id,
                causation_id=causation_id,
                defer_transient=True,
            )
            mem0_outcome = leg.outcome
            if leg.error is not None:
                logger.error(f'Mem0 system-record write failed: {leg.error}')

            # add_system_record pins infer=False, so an empty result is a silent
            # drop and must journal as a failure.
            mem0_ids = list(mem0_outcome.memory_ids)
            stores_written = mem0_outcome.stores_written
            stores_pending_retry = [SourceStore.mem0] if leg.pending_retry else []
            store_errors = {SourceStore.mem0: leg.failure} if leg.failure is not None else {}
            if mem0_outcome.empty_result_error:
                logger.warning(
                    'MemoryService.add_system_record: mem0 add_system_record '
                    'returned zero memory_ids (silent empty-result drop on the '
                    'dedup-exempt system-write path)',
                    extra={
                        'project_id': project_id,
                        'category': resolved_category.value,
                        'causation_id': causation_id,
                        'kind': meta.get('kind'),
                    },
                )
            op.result_summary = {
                'memory_ids': mem0_ids,
                'stores': [s.value for s in stores_written],
                'stores_pending': [s.value for s in stores_pending_retry],
                'store_errors': {s.value: t for s, t in store_errors.items()},
            }
            # A write durably queued for retry was accepted, as on add_memory.
            if not (mem0_outcome.landed or leg.pending_retry):
                op.fail(leg.failure or 'mem0 add_system_record did not land')

        # Tagged on the event itself, so a consumer of memory_added alone can
        # tell a landed write from a drop or a queued retry.
        _event_payload = {
            'memory_ids': mem0_ids,
            'category': resolved_category.value,
            'content_preview': content[:200],
        }
        if leg.pending_retry:
            _event_payload['pending_retry'] = True
        elif not mem0_outcome.landed:
            _event_payload['empty_result'] = True
            if leg.error:
                _event_payload['error'] = leg.error

        await self._events.emit(ReconciliationEvent(
            id=str(uuid_mod.uuid4()),
            type=EventType.memory_added,
            source=EventSource.agent,
            project_id=project_id,
            timestamp=datetime.now(UTC),
            payload=_event_payload,
            agent_id=agent_id,
        ))

        return AddMemoryResponse(
            memory_ids=mem0_ids,
            stores_written=stores_written,
            stores_pending_retry=stores_pending_retry,
            store_errors=store_errors,
            category=resolved_category,
            message=render_add_memory_message(
                stores_written=stores_written,
                stores_pending_retry=stores_pending_retry,
                store_errors=store_errors,
                mem0_pending_retry=leg.pending_retry_reason,
            ),
        )

    # ------------------------------------------------------------------
    # Replay: re-ingest Mem0 memories into Graphiti
    # ------------------------------------------------------------------

    async def replay_from_store(
        self,
        source_project_id: str,
        target_project_id: str | None = None,
        limit: int | None = None,
    ) -> int:
        """Fetch memories from Mem0 and enqueue each for Graphiti write.

        Args:
            limit: Max memories to replay. None = all (up to 1000).

        Returns the count of items queued.
        """
        target = target_project_id or source_project_id
        scope = Scope(project_id=source_project_id)
        fetch_limit = limit if limit else 1000
        all_mems = await self._mem0.get_all(scope, limit=fetch_limit)
        memories = all_mems.get('results', [])
        if not memories:
            return 0

        batch: list[tuple[QueuedWrite, QueueCallback | None]] = []
        for mem in memories:
            content = mem.get('memory', '')
            if not content:
                continue
            if not isinstance(content, str):
                # One malformed record is skipped loudly rather than aborting
                # the whole batch.
                logger.warning(
                    'Skipping replay of a Mem0 record whose memory is not a '
                    'string (got %s): %s',
                    type(content).__name__, _safe_repr(content),
                )
                continue
            meta = mem.get('metadata', {}) or {}
            category = meta.get('category', 'observations_and_summaries')
            # Replayed rows resolve referents from their stored metadata and
            # content; nothing declares them.
            resolution = resolve_referents(
                declared=None, metadata=meta, content=content, group_id=target,
                known_project_ids=self._known_projects,
            )
            batch.append((
                QueuedGraphitiMemoryWrite(
                    envelope=WriteEnvelope(project_id=target, group_id=target),
                    name=f'replay_{category}',
                    content=content,
                    source='text',
                    source_description=f'replay_from_mem0:{category}',
                    referents=DecodedReferents.from_resolution(resolution),
                ),
                QueueCallback.REFRESH_ENTITY_SUMMARIES,
            ))

        if batch:
            await self.durable_queue.enqueue_batch(batch)
        return len(batch)

    # ------------------------------------------------------------------
    # Reads: answered by services/memory_reads.py::MemoryReads
    # ------------------------------------------------------------------

    async def _planned_uuids(self, group_id: str) -> set[str]:
        registry = self.planned_episode_registry
        if registry is None:
            return set()
        return await registry.get_planned_uuids(group_id)

    async def _declared_links(self, episode_uuids: Sequence[str]) -> Mapping[str, tuple[DeclaredLink, ...]]:
        registry = self.declared_link_registry
        if registry is None:
            raise DeclaredLinksNotOpen('declared link registry not open')
        return await registry.links_for_episodes(episode_uuids)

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
        return await self._reads.search(
            query=query, project_id=project_id, categories=categories, stores=stores,
            limit=limit, agent_id=agent_id, session_id=session_id, causation_id=causation_id,
            include_planned=include_planned, anchor_topics=anchor_topics,
        )

    async def get_entity(self, name: str, project_id: str = 'main', *, edge_limit: int = 10) -> dict:
        return await self._reads.get_entity(name=name, project_id=project_id, edge_limit=edge_limit)

    async def get_edge(self, edge_uuid: str, project_id: str) -> EdgeDetail:
        return await self._reads.get_edge(edge_uuid=edge_uuid, project_id=project_id)

    async def get_entity_by_uuid(self, entity_uuid: str, project_id: str) -> dict:
        return await self._reads.get_entity_by_uuid(entity_uuid=entity_uuid, project_id=project_id)

    async def get_memory(self, memory_id: str, store: str, project_id: str) -> dict:
        return await self._reads.get_memory(memory_id=memory_id, store=store, project_id=project_id)

    async def get_episodes(self, project_id: str = 'main', last_n: int = 10) -> list[dict]:
        return await self._reads.get_episodes(project_id=project_id, last_n=last_n)

    async def get_episode(self, episode_uuid: str, project_id: str) -> dict:
        return await self._reads.get_episode(episode_uuid=episode_uuid, project_id=project_id)

    async def get_episode_content(self, episode_uuid: str, project_id: str) -> str | None:
        return await self._reads.get_episode_content(episode_uuid=episode_uuid, project_id=project_id)

    async def count_memories_by_metadata(self, project_id: str, filters: dict) -> int:
        return await self._reads.count_memories_by_metadata(project_id=project_id, filters=filters)

    async def scan_memory_content(
        self,
        project_id: str,
        needles: list[str] | None = None,
        *,
        filters: dict | None = None,
        exhaustive: bool = False,
        limit: int | None = None,
    ) -> dict:
        return await self._reads.scan_memory_content(
            project_id=project_id, needles=needles, filters=filters, exhaustive=exhaustive, limit=limit,
        )

    async def scan_episode_toolcall_leaks(self, project_id: str) -> EpisodeToolcallLeakScan:
        return await self._reads.scan_episode_toolcall_leaks(project_id=project_id)

    async def get_memories_by_metadata(self, project_id: str, filters: dict, limit: int = 1000) -> list[dict]:
        return await self._reads.get_memories_by_metadata(project_id=project_id, filters=filters, limit=limit)

    async def get_memory_by_id(self, project_id: str, memory_id: str) -> dict | None:
        return await self._reads.get_memory_by_id(project_id=project_id, memory_id=memory_id)

    async def get_memories_by_ids(self, project_id: str, memory_ids: Sequence[str]) -> dict[str, dict]:
        return await self._reads.get_memories_by_ids(project_id=project_id, memory_ids=memory_ids)

    async def cosine_to_memories(
        self, *, query: str, memory_ids: Sequence[str], project_id: str,
    ) -> dict[str, float]:
        return await self._reads.cosine_to_memories(query=query, memory_ids=memory_ids, project_id=project_id)

    async def get_mem0_deletion_tombstone(self, project_id: str, memory_id: str) -> dict | None:
        return await self._reads.get_mem0_deletion_tombstone(project_id=project_id, memory_id=memory_id)

    async def find_mem0_deletion_tombstones(self, project_id: str, prefix: str) -> list[dict] | None:
        return await self._reads.find_mem0_deletion_tombstones(project_id=project_id, prefix=prefix)

    async def get_cycle_summary_presence(
        self, project_id: str, run_id: str, stage: str, now: datetime | None = None,
    ) -> dict[str, Any]:
        return await self._reads.get_cycle_summary_presence(
            project_id=project_id, run_id=run_id, stage=stage, now=now,
        )

    async def valid_edges_for_node(self, node_uuid: str, *, project_id: str) -> list[DatedEdgeDict]:
        return await self._reads.valid_edges_for_node(node_uuid=node_uuid, project_id=project_id)

    async def enumerate_valid_edges(self, *, project_id: str) -> tuple[dict[str, list[EdgeDict]], PagedRead]:
        return await self._reads.enumerate_valid_edges(project_id=project_id)

    async def enumerate_valid_edges_mentioning(
        self, needle: str, *, project_id: str,
    ) -> tuple[dict[str, list[EdgeDict]], PagedRead]:
        return await self._reads.enumerate_valid_edges_mentioning(needle=needle, project_id=project_id)

    async def find_duplicate_entity_nodes(self, name: str, *, project_id: str) -> list[dict]:
        return await self._reads.find_duplicate_entity_nodes(name=name, project_id=project_id)

    async def list_memories(self, *, project_id: str, limit: int) -> dict[str, Any]:
        return await self._reads.list_memories(project_id=project_id, limit=limit)

    async def list_graph_indices(self, *, project_id: str) -> list[dict]:
        return await self._reads.list_graph_indices(project_id=project_id)

    def id_resolver(self) -> IdResolver:
        return self._reads.id_resolver()

    async def list_graph_ids(self) -> tuple[str, ...]:
        return await self._reads.list_graph_ids()

    async def store_inventory(self, *, timeout_seconds: float | None = None) -> StoreInventory:
        return await self._reads.store_inventory(timeout_seconds=timeout_seconds)

    def earliest_unfinished_graphiti_write_start(self, project_id: str) -> datetime | None:
        """When the earliest Graphiti write still executing for *project_id* began.

        graphiti_core stamps an episode's created_at when add_episode BEGINS
        and persists the node only after extraction, so an episode created at
        or after this instant may not be readable yet. mem0 queue writes run on
        their own queue group and are never counted.
        """
        return self.durable_queue.earliest_executing_start(
            Scope(project_id=project_id).graphiti_group_id
        )

    # ------------------------------------------------------------------
    # Delete
    # ------------------------------------------------------------------

    async def list_descendant_ids(
        self, memory_id: str, *, project_id: str
    ) -> DescendantScan:
        return await self._memory_mutations.list_descendant_ids(memory_id, project_id=project_id)

    async def list_child_ids(
        self, memory_id: str, *, project_id: str
    ) -> DescendantScan:
        return await self._memory_mutations.list_child_ids(memory_id, project_id=project_id)

    async def refuse_if_children(self, memory_id: str, *, project_id: str) -> None:
        await self._memory_mutations.refuse_if_children(memory_id, project_id=project_id)

    async def refuse_if_curator_retained(
        self, memory_ids: Sequence[str], *, project_id: str, cascade: bool = False
    ) -> None:
        await self._memory_mutations.refuse_if_curator_retained(
            memory_ids, project_id=project_id, cascade=cascade,
        )

    async def memory_exists(
        self, memory_id: str, *, store: SourceStore, project_id: str
    ) -> bool:
        return await self._memory_mutations.memory_exists(
            memory_id, store=store, project_id=project_id,
        )

    async def delete_memory(
        self,
        memory_id: str,
        store: str,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        *,
        cascade: bool = False,
    ) -> dict:
        return await self._memory_mutations.delete_memory(
            memory_id=memory_id, store=store, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, _source=_source, cascade=cascade,
        )

    async def update_memory(
        self,
        memory_id: str,
        project_id: str = 'main',
        content: str | None = None,
        metadata_patch: dict | None = None,
        metadata_delete_keys: list[str] | None = None,
        metadata_mode: str = 'merge',
        reason: str | None = None,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        emit_event: bool = False,
        _source: str = 'mcp_tool',
        redaction: bool = False,
    ) -> dict:
        return await self._memory_mutations.update_memory(
            memory_id=memory_id, project_id=project_id, content=content,
            metadata_patch=metadata_patch, metadata_delete_keys=metadata_delete_keys,
            metadata_mode=metadata_mode, reason=reason, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, emit_event=emit_event,
            _source=_source, redaction=redaction,
        )

    async def update_edge(
        self,
        edge_uuid: str,
        fact: str | None = None,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        invalid_at: datetime | None = None,
        clear_invalid_at: bool = False,
    ) -> dict:
        return await self._graph_mutations.update_edge(
            edge_uuid=edge_uuid, fact=fact, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, _source=_source,
            invalid_at=invalid_at, clear_invalid_at=clear_invalid_at,
        )

    async def reassign_edge(
        self,
        edge_uuid: str,
        new_endpoint_uuid: str,
        which_end: str,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        *,
        expected_old_endpoint_uuid: str | None = None,
    ) -> dict:
        return await self._graph_mutations.reassign_edge(
            edge_uuid=edge_uuid, new_endpoint_uuid=new_endpoint_uuid, which_end=which_end,
            project_id=project_id, agent_id=agent_id, session_id=session_id,
            causation_id=causation_id, _source=_source,
            expected_old_endpoint_uuid=expected_old_endpoint_uuid,
        )

    async def split_entity(
        self,
        entity_uuid: str,
        new_name: str,
        edge_uuids: list[str],
        *,
        project_id: str,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        return await self._graph_mutations.split_entity(
            entity_uuid=entity_uuid, new_name=new_name, edge_uuids=edge_uuids,
            project_id=project_id, agent_id=agent_id, session_id=session_id,
            causation_id=causation_id, _source=_source,
        )

    async def ensure_entity_node(
        self,
        name: str,
        *,
        project_id: str,
        summary: str = '',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        return await self._graph_mutations.ensure_entity_node(
            name=name, project_id=project_id, summary=summary, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, _source=_source,
        )

    async def delete_episode(
        self,
        episode_id: str,
        project_id: str = 'main',
        cascade: bool = True,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        return await self._graph_mutations.delete_episode(
            episode_id=episode_id, project_id=project_id, cascade=cascade, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, _source=_source,
        )

    async def redact_episode_content(
        self,
        episode_uuid: str,
        new_content: str,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        return await self._graph_mutations.redact_episode_content(
            episode_uuid=episode_uuid, new_content=new_content, project_id=project_id,
            agent_id=agent_id, session_id=session_id, causation_id=causation_id, _source=_source,
        )

    async def refresh_entity_summary(
        self,
        entity_uuid: str | None = None,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        entity_name: str | None = None,
    ) -> dict:
        return await self._graph_mutations.refresh_entity_summary(
            entity_uuid=entity_uuid, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, _source=_source,
            entity_name=entity_name,
        )

    async def set_entity_summary(
        self,
        entity_uuid: str | None = None,
        summary: str | None = None,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        entity_name: str | None = None,
    ) -> dict:
        return await self._graph_mutations.set_entity_summary(
            entity_uuid=entity_uuid, summary=summary, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, _source=_source,
            entity_name=entity_name,
        )

    async def rename_entity(
        self,
        new_name: str | None = None,
        entity_uuid: str | None = None,
        entity_name: str | None = None,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        return await self._graph_mutations.rename_entity(
            new_name=new_name, entity_uuid=entity_uuid, entity_name=entity_name,
            project_id=project_id, agent_id=agent_id, session_id=session_id,
            causation_id=causation_id, _source=_source,
        )

    async def rebuild_entity_summaries(
        self,
        project_id: str = 'main',
        force: bool = False,
        dry_run: bool = False,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        entity_uuids: list[str] | None = None,
    ) -> dict:
        return await self._graph_mutations.rebuild_entity_summaries(
            project_id=project_id, force=force, dry_run=dry_run, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, _source=_source,
            entity_uuids=entity_uuids,
        )

    async def merge_entities(
        self,
        deprecated_uuid: str,
        surviving_uuid: str,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        return await self._graph_mutations.merge_entities(
            deprecated_uuid=deprecated_uuid, surviving_uuid=surviving_uuid, project_id=project_id,
            agent_id=agent_id, session_id=session_id, causation_id=causation_id, _source=_source,
        )

    async def delete_entity(
        self,
        entity_uuid: str,
        project_id: str = 'main',
        force: bool = False,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        return await self._graph_mutations.delete_entity(
            entity_uuid=entity_uuid, project_id=project_id, force=force, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, _source=_source,
        )

    async def remove_edges(
        self,
        uuids: Iterable[str],
        *,
        project_id: str,
        reason: str,
        _source: str = 'maintenance',
    ) -> RemoveEdgesResult:
        return await self._graph_mutations.remove_edges(
            uuids=uuids, project_id=project_id, reason=reason, _source=_source,
        )

    # ------------------------------------------------------------------
    # Management
    # ------------------------------------------------------------------

    async def get_status(self, project_id: str | None = None) -> dict:
        """Health check and per-project statistics for both backends."""
        status: dict[str, Any] = {}

        inventory = await self.store_inventory()

        graphiti_counts: dict[str, int] = {}
        graphiti_status: dict[str, Any]
        if inventory.graph_ids is None:
            graphiti_status = {'connected': False, 'error': inventory.graphiti_error}
        else:
            for graph_name in inventory.graph_ids:
                try:
                    graphiti_counts[graph_name] = await self._graphiti.node_count(graph_name)
                except Exception:
                    graphiti_counts[graph_name] = -1
            graphiti_status = {'connected': True}
        graphiti_status['server_settings'] = (await self._graphiti.read_server_settings()).to_status()
        status['graphiti'] = graphiti_status

        mem0_counts: dict[str, int] = {}
        if inventory.mem0_projects is None:
            status['mem0'] = {'connected': False, 'error': inventory.mem0_error}
        else:
            for pid, _collection_name in inventory.mem0_projects:
                try:
                    mem0_counts[pid] = await self._mem0.count(Scope(project_id=pid))
                except Exception:
                    mem0_counts[pid] = -1
            status['mem0'] = {'connected': True}

        # Merge into per-project dict
        all_project_ids = sorted(set(graphiti_counts) | set(mem0_counts))
        if project_id:
            all_project_ids = [p for p in all_project_ids if p == project_id]
        projects: dict[str, dict] = {}
        for pid in all_project_ids:
            projects[pid] = {
                'graphiti_nodes': graphiti_counts.get(pid, 0),
                'mem0_memories': mem0_counts.get(pid, 0),
            }
        status['projects'] = projects

        # Queue stats — scoped to project_id when given so dead-letter counts
        # reflect only this project's rows, not the global write_queue table.
        try:
            status['queue'] = await self.durable_queue.get_stats(group_id=project_id)
        except Exception as e:
            status['queue'] = {'error': str(e)}

        status['plan_route'] = await self._plan_route_status(status.get('queue'), project_id)

        # Server uptime fields (informational; dashboard reads uptime_seconds as primary)
        status['started_at'] = self._started_at.isoformat()
        status['uptime_seconds'] = int(time.monotonic() - self._start_monotonic)

        return status

    def get_consolidation_tools(self) -> dict:
        """Return the restricted tool set for the consolidation agent."""
        return {
            'search': self.search,
            'add_memory': self.add_memory,
            'delete_memory': self.delete_memory,
            'get_episodes': self.get_episodes,
            'get_status': self.get_status,
        }
