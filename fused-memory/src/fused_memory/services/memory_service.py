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
from fused_memory.services.durable_queue import (
    DeadLetterEvent,
    DurableWriteQueue,
    release_attempt_budget,
)
from fused_memory.services.episode_identity import (
    EpisodeIdentityReconciler,
    EpisodeWriteResult,
)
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
from fused_memory.services.memory_reads import MemoryReads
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
    Mem0IntentStatus,
    Mem0WriteMethod,
    decode_mem0_intent_metadata,
    decode_mem0_intent_write_method,
)
from fused_memory.utils.referent_resolution import (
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

# Per-sub-close timeout used by MemoryService._safe_close (task 2701). A healthy
# FalkorDB/Qdrant localhost driver teardown completes in well under 1s; 3s gives
# headroom under load while capping a hung network-driver close so no single
# backend can consume the whole shutdown budget or starve the durable-flush
# SQLite closes (_write_journal/the event buffer) that run after it. The paired
# outer step budget lives in server/main.py as _MEMORY_CLOSE_STEP_TIMEOUT and
# must dominate MemoryService.close_budget_secs() (guarded by TestShutdownBudgetArithmetic).
_SUBCLOSE_TIMEOUT = 3.0

# SDK connection-pool releases (classifier, router) only close local idle sockets: httpx opens its TLS streams with standard_compatible=False, so no close waits on the peer.
# They run after every durable-flush close and lose nothing if cut short.
_POOL_RELEASE_TIMEOUT = 0.5

# The overreach shadow's close cancels its judge jobs rather than draining them, but its sidecar's close still runs a best-effort WAL checkpoint.
# A cut at this budget abandons only that compaction; the connection still shuts (shared/src/shared/async_sqlite_base.py::AtomicConnection.close).
_SHADOW_CLOSE_TIMEOUT = 0.5

# The durable-queue group_id prefix that distinguishes a project's Mem0 writes
# from its Graphiti ones, whose group_id is the bare project_id
# (``Scope.graphiti_group_id``). Written by ``_dual_write_callback`` and read
# back by ``_project_id_from_queue_group_id``; one constant so the two can
# never drift apart.
_MEM0_GROUP_PREFIX = 'mem0_'


# Mem0Backend.add() (backends/mem0_client.py) currently pins infer=False
# unconditionally for every write, which guarantees a successful mem0.add()
# always returns exactly one result with an id — so an empty result is
# always anomalous (task 1974; see the empty-result WARNING below). Flip
# this to False in lockstep if that pin is ever lifted or made
# configurable, so the WARNING doesn't degenerate into a recurring,
# non-actionable per-write log line under a legitimate infer-driven
# dedup/no-op.
_MEM0_ADD_INFER_PINNED_FALSE = True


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
        )
        # Mem0 metadata unknown-key storm detector (task 3195, leaf β).
        # Constructed ONCE so warn counts survive across writes but never leak
        # between processes; a per-write detector would reset its window every
        # time and could never reach the threshold, leaving the escape hatch
        # as dead code that still looked wired up. This is also why the two
        # storm-tuning config leaves are restart-only rather than
        # hot-reloadable — see MemoryMetadataConfig's docstring.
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
        """The service's journal — a supported accessor for out-of-package readers.

        ``reconciliation/context_assembler.py`` journals its memory_hints
        executions (task 3212 item 3) and has no journal of its own: it receives
        only (memory_service, taskmaster, config, project_root), and adding a
        fifth constructor parameter would break six
        ``fake_assembler_factory(...)`` stubs in ``tests/test_harness.py``.
        This read-only property is the smallest honest alternative to reaching
        across the package boundary into ``_write_journal``.
        """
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
        """Open the backends, the planned registry, the overreach shadow, the billing alarm's restored state and the queue store's schema; start nothing."""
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

        Runs no Graphiti startup maintenance, starts no durable write queue and
        opens the planned registry read-only, unless one is already wired, which
        it keeps as initialize() does. It does NOT make the service
        write-proof: mem0 writes would still reach Qdrant.
        """
        await self._graphiti.initialize(skip_maintenance=True)

        if self.planned_episode_registry is None:
            self.planned_episode_registry = await self._open_planned_registry_read_only()

        logger.info('MemoryService initialized for reads')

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

    async def _safe_close(self, label: str, resource: Any, timeout: float) -> None:
        """Close one resource, time-boxed and logging any failure without re-raising.

        Each close is bounded by ``timeout`` so a hung network-driver teardown
        can neither consume the whole shutdown budget nor starve the
        durable-flush closes that run after it. The bound applies
        UNIFORMLY to every resource, including the durable-flush SQLite closes
        (durable_queue/write_journal/event_buffer), not just the graphiti/mem0
        network drivers — see the cancel-branch comment below for why hard-bounding
        (and, on overrun, cancelling) even a durable close drops no committed data.
        Both the timeout and the generic-failure paths swallow the error so close()
        continues through every resource.
        """
        start = time.monotonic()
        try:
            close_task = asyncio.ensure_future(resource.close())
        except Exception:
            # resource.close() raised synchronously, or returned a
            # non-awaitable (e.g. a bare Mock in tests, or a driver whose
            # close() is a plain function). Match the pre-time-boxing
            # `await resource.close()` behaviour: log and swallow so close()
            # continues through every remaining resource.
            logger.exception('MemoryService.close: %s.close failed', label)
            return
        # asyncio.wait signals a budget overrun structurally (via `pending`),
        # never by raising — so a TimeoutError the resource's own close() raises
        # stays a generic failure (ERROR) instead of being misread as an overrun.
        _, pending = await asyncio.wait({close_task}, timeout=timeout)
        if pending:
            # Budget expired: the close is still running. Cancel it and move on
            # so a hung backend can't starve the durable-flush closes that follow.
            # Cancelling is data-safe for EVERY resource this bounds, not only the
            # network drivers:
            #  * graphiti/mem0 closes only tear down sockets; their writes are
            #    already durable via durable_queue / synchronous commits, and the
            #    OS reclaims the sockets on process exit.
            #  * durable_queue/write_journal/event_buffer are aiosqlite (WAL mode,
            #    full-durability pragmas): every row commits synchronously during
            #    normal operation, so it is durable in the WAL BEFORE close() runs.
            #    Their close() only drains already-persisted in-flight work and runs
            #    a best-effort wal_checkpoint(TRUNCATE) + connection close — pure
            #    housekeeping. Cancelling abandons that compaction, never a committed
            #    row (SQLite replays the WAL on next open); and aiosqlite's
            #    per-connection worker thread finishes any in-flight statement rather
            #    than tearing it mid-write.
            # The WARNING names the label + budget so the restart journal identifies
            # the culprit.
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
        """Resolve a durable-queue ``group_id`` to the project it belongs to.

        The ORDER is the whole content of this method:

        1. An EXACT match against ``self._known_projects`` wins. A project
           literally named ``mem0_thing`` has a Graphiti group_id of
           ``mem0_thing``, which is indistinguishable by shape from the Mem0
           group of a project named ``thing``; the injected registry is the
           only evidence that settles it, so it outranks the prefix strip.
        2. Otherwise a ``mem0_`` prefix strips — the shape
           ``_dual_write_callback`` writes — WHETHER OR NOT the remainder is
           itself in the registry. The map may be empty or stale, and a prefix
           this codebase itself writes is better evidence than none, so there
           is deliberately no membership test on the stripped remainder.
        3. Otherwise the group_id is returned UNCHANGED, so the caller reaches
           its unresolvable-root WARNING rather than filing into a project it
           guessed.

        A pure function of injected data: no I/O, and deliberately no fallback
        to ``config.taskmaster.project_root``, which defaults to ``'.'`` — a
        fallback would file into the server's cwd where no operator watches,
        and report success while doing it.
        """
        if group_id in self._known_projects:
            return group_id
        if group_id.startswith(_MEM0_GROUP_PREFIX):
            return group_id[len(_MEM0_GROUP_PREFIX):]
        return group_id

    async def _report_queue_dead_letter(self, event: DeadLetterEvent) -> None:
        """Escalate a permanently-abandoned durable write to the operator queue.

        Passed to ``DurableWriteQueue(on_dead_letter=...)`` in ``__init__``.
        Because it lives at the queue seam, every enqueue site inherits the
        alarm — ``add_episode``, ``add_memory``'s Graphiti leg, and each derived
        ``mem0_classify_and_add`` alike — including ``replay_from_store`` and
        legacy rows enqueued without a ``_write_op_id``, which the
        terminal-outcome hook beside this one correctly skips.

        PROJECT ROOT resolution has NO FALLBACK, exactly as in
        ``services/graph_mutations.py::GraphMutations._record_entity_mint``. Falling back to
        ``config.taskmaster.project_root`` is forbidden: it defaults to ``'.'``,
        so the fallback would file into the server's cwd, where no operator
        watches, and report success while doing it — a silent misfile is
        strictly worse than a logged refusal, because it also destroys the
        evidence that the alarm ever fired.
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
            # to_thread is LOAD-BEARING, not stylistic: EscalationQueue.submit
            # is a synchronous fsync-flushed filesystem write and this hook runs
            # on the event loop inside the durable queue's worker, so calling it
            # directly would stall the pool that is draining every other group.
            # Same call-site discipline as
            # services/graph_mutations.py::GraphMutations._record_entity_mint.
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
            # The escalator is itself never-raise; this is the belt to its
            # braces. The item is already committed dead, and the queue worker
            # must keep draining whatever happens here.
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
        """Dispatch a queued write to the Graphiti backend.

        EPISODE-UUID CONTRACT (task 3561).  ``graphiti_core.Graphiti.add_episode``
        treats its ``uuid=`` argument as a LOAD instruction, not a
        create-with-this-id instruction (verified against the installed
        0.28.2)::

            episode = (await EpisodicNode.get_by_uuid(self.driver, uuid)
                       if uuid is not None
                       else EpisodicNode(...))

        So a *freshly minted* uuid is unconditionally ``NodeNotFoundError``,
        and only ``uuid=None`` reaches the CREATE branch.  Three consequences
        are load-bearing here, and each has a guard below:

        * The add_episode branch passes ``uuid=None`` unconditionally and is
          deliberately not parameterised — there is no value other than None a
          caller could legitimately supply at this seam.
        * A legacy ``'uuid'`` key is ignored and warned about when the row is
          decoded (``queued_writes``), so no value carries one. The durable
          queue outlives the deploy that stopped writing that key; without
          that, the defect would survive its own fix for as long as the
          backlog does.
        * Planning-episode registration keys on ``result.episode.uuid`` — the
          uuid graphiti_core actually minted, and the ONLY place it is
          observable.  Registering anything else is silently vacuous:
          ``services/memory_reads.py::MemoryReads._search_graphiti`` matches
          registered uuids against edge episode PROVENANCE, so a uuid naming
          no graph node makes the planned-episode
          filter permanently inert while ``is_planned()`` still answers True.

        ANTI-REGRESSION.  ``GraphitiBackend.add_episode`` still accepts a
        ``uuid=`` parameter, and task 3561 deliberately did not remove it —
        that layer is a faithful pass-through to graphiti_core, and the
        parameter is meaningful for its documented purpose (naming an episode
        that ALREADY exists).  It is not a create-time id, and no caller may
        pass it a freshly minted one.  This function is the only production
        caller; keep it that way, or re-derive this contract at the new one.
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
                # task 6137: the overreach shadow's class key.
                memory_category = overreach_guard.category_of(value.memory_category)
        # task 3670: the referent set resolved at the write boundary. `refs`
        # and `ambiguous` reach the identity reconciler's verification pass
        # below, INSIDE the identity-lock critical section, so no
        # wrongly-attached state is ever externally visible between the write
        # and its verification. The backend sees only
        # `entity_types_for(referents.refs)` (task 4876).
        referents = value.referents
        # INV-4 escape: EVERY Graphiti write attempt is counted before
        # add_episode, so the absent and degraded paths, and a write that
        # fails, are counted rather than silently falling through.
        self.identity.record_referent_source(referents.source)

        # Write-time identity gate (task 2202 / W6-β): add_episode and the
        # folded post-write reconcile run as ONE critical section under α's
        # (task 2198) per-group_id identity lock, so entity identity is a
        # write-time guarantee rather than a best-effort post-hoc race. This
        # is what obsoletes the recurring "duplicate Graphiti node -> manual
        # FalkorDB merge" operator runbook (tasks 2073/2081/2110/2118, the
        # /unblock Graphiti-dedup protocol). `_execute_durable_write` routes
        # both Graphiti value types here, so ALL Graphiti writes for a given
        # group_id fully serialize, not just add_episode (intended per B1;
        # distinct group_ids/projects still proceed concurrently).
        # Graphiti-only critical section — _execute_mem0_write never acquires
        # this lock (B3). This is the ONE unbounded holder (D8).
        async with self._graphiti.identity_lock(group_id, timeout=None):
            result = await journaled_backend_call(
                self._write_journal,
                write_op_id=envelope.write_op_id,
                causation_id=envelope.causation_id,
                backend='graphiti',
                operation='add_episode',
                # referent_source/referent_count (task 3670) are the DURABLE
                # half of the telemetry split, and come from the ONE decode
                # above — never re-derived, so the durable channel and the
                # in-process counter cannot disagree. The counter is the
                # unconditional INV-4 escape (it exists even when
                # `_write_journal` is None); this row gives the
                # referent-declaration rate per project, time-windowed, through
                # a journal row that already exists — no new schema, no new
                # table, no new write.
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
                    # UNCONDITIONALLY None, and deliberately NOT parameterised
                    # (task 3561). None is the only value graphiti_core's CREATE
                    # branch accepts: any other value selects the LOAD branch
                    # (EpisodicNode.get_by_uuid), which for a not-yet-existing
                    # episode is NodeNotFoundError.
                    uuid=None,
                    temporal_context=temporal_context,
                    reference_time=reference_time,
                    unverified_claim=value.unverified_claim,
                    extraction_category=memory_category,
                    entity_types=entity_types_for(referents.refs),
                ),
                # The only LLM-bearing graphiti path. Deletes and edge updates
                # spend no LLM, so they stay unprobed rather than journaling a
                # zero that reads like a measurement.
                token_probe=self._graphiti.token_probe,
                on_landed=release_attempt_budget,
            )
            reconcile_stats = await self.identity.run(
                result, group_id=group_id, referents=referents.refs,
                # THREE things zeta needs beyond the decoded set.
                # `ambiguous` is the producer's own ambiguity set, threaded off
                # the wire since task 5262, which is what lets zeta tell an
                # AMBIGUOUS endpoint from a genuine conflation without
                # re-deriving it. `None` means the row predates that key.
                # `content` is now only the LEGACY fallback's input, for exactly
                # that case -- still the FULL content, not the 200-char journal
                # excerpt above, since a truncated body would silently lose the
                # second half of an ambiguity pair.
                # `referent_source` is so an ambient `metadata['task_id']`
                # declaration is never mistaken for evidence about which node an
                # edge belongs on.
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

        # Register planning episodes so they can be filtered from search results.
        #
        # Keys on the uuid graphiti_core actually MINTED (result.episode.uuid)
        # (task 3561): no value carries an episode uuid, and the search filter
        # at services/memory_reads.py::MemoryReads._search_graphiti matches
        # these uuids against edge episode provenance, so any other key could
        # never match anything.
        #
        # Read through EpisodeWriteResult.from_graphiti because a None or
        # malformed result must not crash this path — see
        # test_execute_graphiti_write_none_result_no_crash.
        # The ONLY record tying the id returned at enqueue time to the node the
        # write actually created (task 3561). AddEpisodeResponse.episode_id is
        # a correlation id minted before the node exists, so without this line
        # the mapping is unrecoverable — nothing else in the system records it.
        # Tasks 3583/3584 key off this.
        real_uuid = EpisodeWriteResult.from_graphiti(result).episode_uuid
        # Episodes only: a memory write carries no correlation_id, so logging
        # it here would mislabel it in the one stream 3583/3584 mine.
        if isinstance(value, QueuedEpisodeWrite):
            logger.info(
                '%s write executed: correlation_id=%r -> episode_uuid=%r '
                '(group_id=%r, causation_id=%r)',
                value.operation.value, correlation_id, real_uuid,
                group_id, envelope.causation_id,
            )

        # INVARIANT (task 3561): every path below is either a register or a
        # loud warning — never an implicit fallthrough. A planning episode is
        # only ever OBSERVABLE via search results, so a missed registration
        # does not surface as an error; it surfaces, much later, as
        # aspirational PRD content leaking into default factual search. By
        # then nothing points back to the write that missed. That is why the
        # `if/elif`-with-no-else this replaced was a defect in its own right,
        # and why the miss must be diagnosable from logs alone.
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
        # Omitted entirely when untagged (task 3142) rather than set False, so
        # no existing record shape changes and a metadata filter for the key
        # matches only genuinely flagged facts.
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
        """Best-effort post-ingestion summary refresh for edge endpoints in *result*.

        Graphiti's ``add_episode`` LLM extraction pipeline invalidates/supersedes/
        dedups edges internally as a side effect of ingestion, without any
        fused-memory code observing which edges changed. This helper closes that
        gap: it reads the edges returned by the ingestion call (through
        ``EpisodeWriteResult.from_graphiti``), collects the deduplicated set
        of non-empty source/target node uuids, and calls
        ``refresh_entity_summary`` for each — so the entity nodes touched by
        this write get a freshly rebuilt summary.

        Args:
            result: The value returned by ``add_episode`` (or equivalent),
                    typically carrying an ``edges`` (or ``entity_edges``)
                    attribute. ``None`` and empty/missing edges are a no-op.
            group_id: Graphiti graph id to refresh within.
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
        """Post-process callback: extract facts and enqueue each for durable Mem0
        write, then trigger a best-effort post-ingestion entity-summary refresh.

        Instead of writing directly to Mem0 (fire-and-forget), we batch-enqueue
        each extracted fact as a ``mem0_classify_and_add`` queue item so it gets
        independent retry / dead-letter handling. After the Mem0 enqueue, we also
        refresh the summary of every entity node touched by an edge endpoint in
        this result — closing the ingestion-time staleness gap where graphiti_core
        invalidates/supersedes/dedups edges internally without any fused-memory
        code observing which nodes changed.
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
            # task 3142: each derived fact is its own queue row, so the
            # episode's unverified_claim tag is copied onto every one — those
            # facts ARE the artefacts the incident produced.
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
        """Refresh-only post-ingestion callback: no Mem0 enqueue.

        Used by ingestion paths that already handle Mem0 elsewhere —
        ``add_memory`` writes Mem0 directly and ``replay_from_store`` only
        re-ingests into Graphiti — so, unlike ``_dual_write_callback``, this
        callback must not also batch-enqueue a ``mem0_classify_and_add`` for
        each edge (that would double-write Mem0). It only triggers the
        best-effort post-ingestion entity-summary refresh.
        """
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
        """Full ingestion pipeline — durably enqueue episode, return immediately.

        ``unverified_claim`` (task 3142) marks an episode carrying a completion
        claim that could not be confirmed against its live authority. It is a
        LABEL, never a rejection: the episode is ingested either way, and the
        flag follows the same payload -> backend path as ``temporal_context``
        so both the Graphiti episodic node and every derived Mem0 fact carry
        it.

        THE ENQUEUE PAYLOAD MUST NEVER CARRY A ``'uuid'`` KEY (task 3561).
        ``_execute_graphiti_write`` forwards the payload to graphiti_core,
        where ``uuid=`` means "LOAD this existing episode" — so a uuid minted
        here, before any node exists, is unconditionally ``NodeNotFoundError``.
        That is precisely what commit 64cb2538fe ("fix: include uuid in
        add_episode enqueue payload") introduced: from it until task 3561
        every add_episode write failed this way (304 attempts, 0 successes,
        0 of 28 historical episode_ids resolving to a real node).  The
        correlation id below therefore rides a ``'correlation_id'`` key, which
        no code path can mistake for a load instruction.

        ``AddEpisodeResponse.episode_id`` is consequently a CORRELATION id,
        ``corr_``-prefixed, not an episode uuid: it is returned synchronously
        at enqueue time, and the real uuid does not exist until the queued
        write runs.  The two are tied together by an INFO log in
        ``_execute_graphiti_write``, which is the only record of the mapping.

        ``declared_referents`` (task 3669, PRD leaf delta) is the caller's
        EXPLICIT statement of which referents this episode is about — the
        strongest source in gamma's precedence chain. It arrives from the
        ``entities`` parameter on the ``add_episode`` MCP tool, verbatim and
        unparsed.

        TRI-STATE, and all three states are distinct on the wire:
        ``None`` = never considered (falls through to the derived scan);
        ``[]`` = considered and none apply, HONOURED as a declaration and
        stamped ``source='declared'`` with an empty set; ``[...]`` = declared.
        The ``[]``/``None`` distinction is the "the agent considered referents
        and none applied" versus "the agent never looked" signal the
        referent-declaration counters record, so nothing on this path may
        collapse one onto the other.

        The chain is SHORTER here than at ``add_memory``, and by construction:
        this method takes no ``metadata`` parameter at all, so the ladder is
        ``declared > derived > none`` with the metadata rung absent rather than
        merely unused. See the ``resolve_referents`` call below.

        Deliberately UNVALIDATED here, exactly as at ``add_memory``: gamma's
        ``_declared_referents`` owns the TOTAL ``InputValidationError``
        contract, and a direct service caller that passes a malformed list gets
        that raise — which is correct. A CONFLICTING declaration is likewise
        legal at this layer: this is mechanism, and
        ``server/entities_gate.py`` is the policy that refuses it at the tool
        boundary.
        """
        scope = Scope(project_id=project_id, agent_id=agent_id, session_id=session_id)
        # task 3561: this id is minted HERE, at enqueue time, before the queued
        # write executes and therefore before any Graphiti node exists. It is a
        # CORRELATION id for the queued write, never an episode uuid. The
        # 'corr_' prefix is a legibility aid, not a validated guard: nothing
        # rejects a 'corr_' id, but a caller who copies this value into e.g.
        # delete_episode sees it verbatim in the resulting NodeNotFoundError
        # (remove_episode loads by uuid first, so an unresolvable id — prefixed
        # or bare — always failed loudly) and can tell at a glance WHY it
        # failed. The bare uuid4 this used to return failed just as loudly
        # while looking exactly like a real node uuid. The real uuid is minted
        # by graphiti_core and read back off result.episode.uuid in
        # _execute_graphiti_write, which logs the two together so the mapping
        # is recoverable.
        correlation_uuid = str(uuid_mod.uuid4())
        episode_id = f'corr_{correlation_uuid}'

        # Parse source type name for storage
        try:
            source_name = EpisodeType[source.lower()].name
        except (KeyError, AttributeError):
            source_name = 'text'

        # Resolve WHICH referents this episode is about (task 3670, PRD leaf
        # epsilon) BEFORE the journaled block below, for the same loud-over-silent reason
        # add_memory's call sits outside its own try: gamma raises
        # InputValidationError on a structural wiring bug, and that must not be
        # absorbed by an enqueue-failure handler.
        #
        # metadata=None is not an oversight, and it is not a choice this method
        # could make differently: add_episode takes no `metadata` parameter at
        # all — the same fact that forced task 3142's `unverified_claim` onto
        # this payload channel — so the bridge has nothing to read. It stays
        # None now that leaf delta has landed: adding one "for symmetry with
        # add_memory" would hand this producer a rung whose value nothing
        # persists. tests/test_referent_queue_threading.py pins that absence on
        # the signature.
        #
        # The seam leaf delta (task 3669) fills: `declared_referents` is the
        # `entities` parameter on the add_episode MCP tool, forwarded verbatim.
        # Its `entities_gate` has already rejected any declaration the content
        # contradicts and any malformed entry, so neither can reach here FROM
        # THAT PATH — a direct service caller still gets gamma's raise, which
        # is the intended loud failure.
        resolution = resolve_referents(
            declared=declared_referents,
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
            # NO 'uuid' KEY — deliberately (task 3561). graphiti_core
            # (verified against the installed 0.28.2) does, in
            # Graphiti.add_episode:
            #     episode = (await EpisodicNode.get_by_uuid(self.driver, uuid)
            #                if uuid is not None
            #                else EpisodicNode(...))
            # so a caller-supplied uuid means "LOAD this EXISTING episode",
            # never "create the new episode under this uuid". Handing it a
            # freshly-minted uuid is therefore unconditionally
            # NodeNotFoundError — which is exactly what commit 64cb2538fe
            # ("fix: include uuid in add_episode enqueue payload") did when it
            # added this key, and every add_episode write failed from then
            # until task 3561. Let graphiti_core mint the uuid and read the
            # real one back off result.episode.uuid in
            # _execute_graphiti_write.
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
                    # Off the RAW uuid4, deliberately — NOT off the prefixed
                    # episode_id, so the correlation prefix never leaks into
                    # episode names stored in the graph (task 3561).
                    name=f'episode_{correlation_uuid[:8]}',
                    content=content,
                    # Not a uuid field, so it can never be forwarded to
                    # graphiti_core as a load instruction.
                    correlation_id=episode_id,
                    source=source_name,
                    source_description=source_description,
                    temporal_context=temporal_context,
                    unverified_claim=unverified_claim,
                    reference_time=reference_time,
                    referents=DecodedReferents.from_resolution(resolution),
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
    ) -> AddMemoryResponse:
        """Classified write: the Graphiti-primary leg enqueues a full Graphiti extraction, the Mem0-primary leg writes Mem0 directly.

        ``unverified_claim`` (task 4715) is a LABEL set by the tool-layer
        completion-claim gate, never a rejection: the write lands either way.
        On the Graphiti leg it rides the queue payload exactly as add_episode's
        does; on the Mem0 leg it is stamped into the record's metadata under
        the same key episode-derived facts carry, and omitted when untagged.
        Only this parameter sets it: the same key in ``metadata`` is discarded.

        ``declared_referents`` (task 3669, PRD leaf delta) is the caller's
        EXPLICIT statement of which referents this write is about — the
        strongest source in gamma's precedence chain, outranking the
        ``metadata['task_id']`` bridge, the derived content scan and ``none``.
        It arrives from the ``entities`` parameter on the ``add_memory`` MCP
        tool, verbatim and unparsed.

        TRI-STATE, and all three states are distinct on the wire:
        ``None`` = never considered (falls through to the tiers below);
        ``[]`` = considered and none apply, HONOURED as a declaration and
        stamped ``source='declared'`` with an empty set; ``[...]`` = declared.
        The ``[]``/``None`` distinction is the "the agent considered referents
        and none applied" versus "the agent never looked" signal the
        referent-declaration counters record, so nothing on this path may
        collapse one onto the other.

        SCOPED TO THE GRAPHITI LEG, and say it plainly because the three
        sentences above read as if it were universal: a declaration is
        RESOLVED, encoded and stamped only on a write that actually reaches
        Graphiti — a ``GRAPHITI_PRIMARY`` category, or ``dual_write=True``. On
        a Mem0-primary write (``procedural_knowledge``,
        ``preferences_and_norms``, ``observations_and_summaries``) the
        ``resolve_referents`` call below never runs, no referent set is
        encoded, and ``EpisodeIdentityReconciler.counts.referent_sources`` never increments. The
        declaration is accepted and then discarded.

        That is deliberate, not an oversight, and it follows from where the
        referent set LIVES: it is a field on the Graphiti queue payload, read
        by ``_execute_graphiti_write`` and verified against the resulting edges
        by leaf zeta. A Mem0-primary write produces no queue row and no edges,
        so there is nothing to stamp it onto and nothing for zeta to check.
        Resolving anyway would compute a set with no destination. The
        consequence: the referent-declaration rate's denominator is "every
        Graphiti write", NOT "every add_memory call", so the Mem0-primary share
        of traffic is outside the counter entirely rather than counted as
        undeclared. Widening that denominator needs a second counting site — it
        is not a thing this method can fix by moving one call.

        The tool-boundary ``entities_gate`` shape-checks every declaration but
        conflict-checks only one that will be RECORDED: an explicit
        Mem0-primary category without ``dual_write`` discards the declaration
        here, so a conflict verdict could only cost a false rejection (pinned
        by
        ``tests/server/test_entities_gate_ingestion.py::TestAddMemoryEntitiesGate::test_a_mem0_primary_write_is_never_conflict_rejected``).
        Both sides read :func:`~fused_memory.models.enums.routes_to_graphiti`,
        so they cannot disagree about which writes record it.

        Deliberately UNVALIDATED here: gamma's ``_declared_referents`` owns the
        TOTAL ``InputValidationError`` contract, and a direct service caller
        that passes a malformed list gets that raise — which is correct. The
        resolve sits OUTSIDE the enqueue ``try`` below precisely so a wiring
        bug stays loud rather than degrading to a silently dropped Graphiti
        write. A CONFLICTING declaration is likewise legal here: this layer is
        mechanism, and ``server/entities_gate.py`` is the policy that refuses
        it at the tool boundary.

        ``defer_transient_mem0_failure=False`` is for callers that need the Mem0
        id synchronously because they act on it in the same call: a transient
        failure is then reported failed, not queued, and is safe to re-run
        (an openai error proves nothing persisted, per
        ``mem0_write_retry.classify_transient_provider_failure``).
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

        # Normalize metadata.task_id to str at this shared write boundary
        # (task 2620, sibling of task 2454's flag_dedup-specific fix; shared
        # with add_system_record below per the task-2620 amendment review —
        # see normalize_task_id_metadata's docstring for the full
        # rationale).
        normalize_task_id_metadata(meta)

        # Server-side cycle_summary metadata tagging (recon_pool auto-tag
        # task 2077, run_id auto-backfill task 2109, missing-key warning
        # task 2094/2109) — factored into a shared helper (task 2222
        # amendment) so add_system_record gets the identical authoritative
        # treatment. See apply_cycle_summary_metadata_tagging's docstring.
        apply_cycle_summary_metadata_tagging(
            meta, causation_id, project_id=project_id, agent_id=agent_id,
        )

        # Mem0 metadata vocabulary validation (task 3195, leaf β). Placement is
        # load-bearing at BOTH ends:
        #   AFTER the two tagging helpers above, so category/recon_pool/run_id
        #   are already in `meta` and get classified as server-stamped rather
        #   than censused as unknown keys (the alternative is a second copy of
        #   the server-stamped key list — an INV-5 violation);
        #   BEFORE the write_graphiti/write_mem0 branching below, the
        #   write-ahead mem0 intent, and every backend call, so a rejection can
        #   never leave a pending intent for recover_mem0_intents to reconcile
        #   or a half-written Graphiti twin. Being before the branching is also
        #   what makes this cover Graphiti-primary writes, which never reach
        #   Mem0 at all — V1 covers the seam, not just the Mem0 branch.
        #
        # `write_mem0` is HOISTED above the call (task 3508) so ONE value
        # answers both "does this write go to Mem0" and the seam's
        # `reaches_mem0`.
        write_mem0 = routes_to_mem0(resolved_category, dual_write=dual_write)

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

        write_graphiti = routes_to_graphiti(resolved_category, dual_write=dual_write)
        # `write_mem0` is computed above, hoisted to feed the validation
        # seam's `reaches_mem0`. See the comment at that call site.

        # Resolve WHICH referents this write is about (task 3670, PRD leaf
        # epsilon), so leaf zeta can verify the resulting edges against it.
        #
        # Placement is load-bearing at every end:
        #   ONLY for a Graphiti-bound write — a Mem0-only write never reaches
        #   Graphiti, so it pays for no scan;
        #   BEFORE the journaled block, like add_episode's: gamma raises
        #   InputValidationError on structural inputs (a non-str content or
        #   group_id) precisely so a wiring bug is loud, and a rejected input
        #   is a pre-write gate that leaves no write_ops row;
        #   OUTSIDE the enqueue's `try:` below, which degrades to
        #   `_graphiti_error` and DROPS the Graphiti write, so resolving inside
        #   it would convert that loud signal into a silently skipped write.
        #
        # `meta` is read AFTER normalize_task_id_metadata has coerced
        # task_id to a scalar str, which is the contract gamma's metadata
        # bridge documents itself against.
        #
        # The seam leaf delta (task 3669) fills: `declared_referents` is
        # the `entities` parameter on the add_memory MCP tool, forwarded
        # verbatim. Its `entities_gate` has already rejected any declaration
        # the content contradicts and any malformed entry, so neither can
        # reach here FROM THAT PATH — a direct service caller still gets
        # gamma's raise, which is the intended loud failure.
        graphiti_referents = (
            DecodedReferents.from_resolution(
                resolve_referents(
                    declared=declared_referents,
                    metadata=meta,
                    content=content,
                    group_id=scope.graphiti_group_id,
                    known_project_ids=self._known_projects,
                )
            )
            if write_graphiti
            else None
        )

        _graphiti_error = None
        _mem0_error = None
        _mem0_pending = None
        _mem0_empty_result: str | None = None

        async with self._journaled_op(
            'add_memory',
            {
                'content': content[:200],
                'category': resolved_category.value,
                CATEGORY_SOURCE_METADATA_KEY: category_source.value,
                **journal_params(classification_fallback),
            },
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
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
                            unverified_claim=unverified_claim,
                        ),
                        callback=QueueCallback.REFRESH_ENTITY_SUMMARIES,
                    )
                    stores_queued.append(SourceStore.graphiti)
                except Exception as e:
                    logger.error(f'Graphiti enqueue failed: {e}')
                    _graphiti_error = f'{type(e).__name__}: {e}'

            # Mem0: direct synchronous call so memory_ids are returned to the caller.
            # The durable-queue path cannot return server-assigned IDs because Mem0
            # assigns IDs server-side and the queue worker has no path back to the caller.
            # Durability is retained via write_journal (log_backend_op captures every call).
            # QueueOperation.MEM0_ADD rows still decode and execute for backward
            # compat — any in-flight queue items from before this fix still drain correctly.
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
                )
                memory_ids.extend(leg.outcome.memory_ids)
                stores_written.extend(leg.outcome.stores_written)
                _mem0_empty_result = leg.outcome.empty_result_error
                _mem0_pending = leg.pending_retry_reason
                if leg.pending_retry:
                    stores_pending_retry.append(SourceStore.mem0)
                if leg.error is not None:
                    logger.error(f'Mem0 write failed: {leg.error}')
                    _mem0_error = leg.error
                if _mem0_empty_result:
                    # mem0.add() did not raise but returned no results — a silent
                    # dedup/infer no-op drop (task 1974). Under the pinned
                    # infer=False, a successful write always returns exactly one
                    # result with an id, so this is always anomalous.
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
            }
            failure = _graphiti_error or _mem0_error or _mem0_empty_result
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
            category=resolved_category,
            message=render_add_memory_message(
                stores_written=stores_written,
                stores_queued=stores_queued,
                stores_pending_retry=stores_pending_retry,
                graphiti_error=_graphiti_error,
                mem0_error=_mem0_error,
                mem0_empty_result=_mem0_empty_result,
                mem0_pending_retry=_mem0_pending,
                classification_fallback=classification_fallback,
            ),
            classification_fallback=classification_fallback,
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
            await self._write_journal.resolve_mem0_intent(
                intent_id, Mem0IntentStatus.FAILED, reason=str(e)
            )
            return Mem0LegResult(RAISED_MEM0_ADD, error=str(e))
        if outcome.empty_result_error:
            await self._write_journal.resolve_mem0_intent(
                intent_id, Mem0IntentStatus.FAILED, reason=outcome.empty_result_error
            )
        else:
            await self._write_journal.resolve_mem0_intent(
                intent_id, Mem0IntentStatus.COMPLETED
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

        A ``pending`` intent means the process died between the write-ahead
        intent (committed before the mem0 await) and its terminal stamp.
        Classify each by the existing per-call mem0 ``backend_op`` keyed on
        ``write_op_id`` — reusing durable evidence rather than a second
        bookkeeping channel:

        - a SUCCESS mem0 backend_op → the write provably landed (only the
          completion stamp was lost) → mark ``completed``; NOT an orphan, no
          re-issue.
        - only FAILED mem0 backend_op(s) → ``add()`` raised. In the common
          (clean, pre-persist) failure mem0 did not land, so re-issue is safe
          (0 prior writes + 1 = 1): ``reissue_mem0_intent``; ``completed`` on
          success, then ``on_landed`` is told what landed, as the retry pass
          tells it; ``retrying`` on a transient provider error (the periodic
          retry pass takes it over), ``dead`` on any other error. Crash
          after re-issue: ``fused-memory/tests/test_mem0_intent_recovery.py::TestRecoverMem0Intents::test_crash_after_successful_reissue_is_reconciled_not_reissued_again``.
          RESIDUAL DUPLICATE RISK (accepted, documented): a failure raised
          AFTER mem0 committed but at/near the response (e.g. a read-timeout
          on an otherwise-successful add) ALSO records a FAILED backend_op
          while the write actually landed — re-issuing then mints a duplicate
          twin, since the pinned ``infer=False`` add is non-idempotent. We
          accept this narrow post-send-failure risk to heal the far more
          common clean-failure case; the fully UNKNOWN no-beop case below is
          the one we refuse to auto-re-issue.
        - NO mem0 backend_op → outcome UNKNOWN (killed before/inside the
          await) → dead-letter with a structured reason. ``mem0.add`` pins
          ``infer=False`` and is non-idempotent, so a blind re-issue risks a
          duplicate twin; the goal is that a partial write is never SILENT,
          not automatic healing. Manual replay remains available.

        Every outcome is a durable row (readable via ``get_mem0_intents``)
        plus a loud log line. Idempotent — no pending intents ⇒ zeroed
        summary — so it is safe to run on every startup.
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
                # Only failed backend_op(s) → add() raised → re-issue. Heals the
                # common pre-persist failure; see the RESIDUAL DUPLICATE RISK
                # note in this method's docstring for the narrow
                # post-commit-failure case where this can mint a duplicate twin.
                try:
                    landed = await self.reissue_mem0_intent(intent)
                    await self._write_journal.resolve_mem0_intent(
                        intent_id,
                        Mem0IntentStatus.COMPLETED,
                        reason='reconciled: re-issued after failed-only mem0 backend_op',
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
        """Dedup-exempt, Mem0-only system write (task 2222 / W5-δ).

        Always writes through ``Mem0Backend.add_system_record`` — never the
        general ``add()`` — so the write is structurally exempt from Mem0's
        (future) dedup behaviour regardless of any change to the general
        add path. Never routes to Graphiti, regardless of ``category``:
        category is stamped into the metadata as a tag only, not used for
        store routing. Models the Mem0 branch of :meth:`add_memory` minus
        the Graphiti half and minus the general-add dedup-dependent path.
        It writes ahead a mem0 intent naming ``add_system_record``, so a
        transient provider failure is acked ``stores_pending_retry`` and
        re-issued through the same dedup-exempt method.
        """
        # Stage-1 flag-record write contract: flag_record_contract.py.
        meta = enforce_flag_record_write_contract(metadata, agent_id=agent_id)

        resolved_category = MemoryCategory(category) if isinstance(category, str) else category

        meta['category'] = resolved_category.value
        meta[CATEGORY_SOURCE_METADATA_KEY] = CategorySource.explicit.value
        # No completion-claim gate runs on this path, so it never tags.
        stamp_unverified_claim(meta, False)

        # Same task_id normalization add_memory applies (task 2620 amendment
        # review): this Mem0-only path shares add_memory's exact-match read
        # filters (count_memories_by_metadata/get_memories_by_metadata), so
        # a task_id-keyed marker written here needs the same str convention.
        # See normalize_task_id_metadata's docstring for the full rationale.
        normalize_task_id_metadata(meta)

        # Same authoritative cycle_summary tagging add_memory applies (task
        # 2222 amendment): the tool docstring names the cycle-summary Mem0
        # mirror as the intended caller, and recon_pool/run_id are the keys
        # the pool-cap trim and Path-2 triple-filter pre-check rely on — a
        # system-record cycle_summary must not go untagged just because it
        # bypassed add_memory.
        apply_cycle_summary_metadata_tagging(
            meta, causation_id, project_id=project_id, agent_id=agent_id,
        )

        # Same vocabulary validation add_memory applies (task 3195, leaf β).
        # PRD D8/§2 name add_system_record as the second unguarded write path
        # that a tools-layer validator would leak past, so it shares the very
        # same helper rather than getting a parallel implementation that could
        # drift. Placed after the tagging helpers and before the write-ahead
        # intent and backend call below, for the reasons spelled out at
        # add_memory's call site.
        #
        # `reaches_mem0=True` unconditionally (task 3508): this path never
        # routes to Graphiti (this method's docstring), and `category` is a
        # metadata TAG here, so a canonical marker is always stored. Copying
        # add_memory's category test would refuse valid records on a tag.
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
                # Without this the raise would leave no audit trail on the
                # guaranteed-persistence system-write path (task 2222 amendment).
                logger.error(f'Mem0 system-record write failed: {leg.error}')

            # Mem0Backend.add_system_record pins infer=False LOCALLY and
            # unconditionally (never inherited from the general add() pin — see
            # its docstring; MUST NEVER pass infer=True), so a successful write
            # always returns exactly one result with an id. An empty result is
            # therefore always a silent-drop anomaly (mirrors the add_memory
            # empty-result check, task 1974) — and silence is exactly what this
            # guaranteed-persistence system-write path exists to rule out, so it
            # must not be journaled as an unconditional success.
            mem0_ids = list(mem0_outcome.memory_ids)
            stores_written = mem0_outcome.stores_written
            stores_pending_retry = [SourceStore.mem0] if leg.pending_retry else []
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
            }
            # A write durably queued for retry was accepted, as on add_memory.
            if not (mem0_outcome.landed or leg.pending_retry):
                op.fail(
                    leg.error
                    or mem0_outcome.empty_result_error
                    or 'mem0 add_system_record did not land'
                )

        # A write that did not land is tagged on the event payload itself, not
        # just the Layer-1 journal, so a reconciliation consumer keying off
        # memory_added alone can tell a real write from a drop (task 2222
        # amendment) and from one queued for retry.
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
            category=resolved_category,
            message=render_add_memory_message(
                stores_written=stores_written,
                stores_pending_retry=stores_pending_retry,
                mem0_error=leg.error,
                mem0_empty_result=mem0_outcome.empty_result_error,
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
                # `resolve_referents` (task 3670) raises InputValidationError on
                # a truthy non-str content, deliberately — but this call sits in
                # a per-memory loop whose `enqueue_batch` only runs AFTER the
                # loop completes, so letting it propagate would abort the WHOLE
                # replay and enqueue nothing over ONE malformed Mem0 record.
                # Skipping the record keeps the blast radius at one row, which
                # is what it was before referents were threaded here. Loud
                # rather than silent, unlike the empty-content skip above: an
                # empty memory is ordinary, a non-str one is a Mem0 anomaly.
                logger.warning(
                    'Skipping replay of a Mem0 record whose memory is not a '
                    'string (got %s): %s',
                    type(content).__name__, _safe_repr(content),
                )
                continue
            meta = mem.get('metadata', {}) or {}
            category = meta.get('category', 'observations_and_summaries')
            # The THIRD and last producer of add_memory_graphiti rows (task
            # 3670, PRD leaf epsilon). Threaded even though the PRD named only
            # the two primary write-boundary sites: replayed rows carry real
            # prose whose referents the derived scanner can see, so leaving
            # them on the absent path would stamp them 'none' and inflate the
            # undeclared referent bucket with writes that were plainly derivable
            # — a false regression signal in the very counter this task exists
            # to make trustworthy. They also produce real graph edges leaf zeta
            # will want to verify.
            #
            # Unlike add_episode, this loop DOES hold a metadata dict (the Mem0
            # record's own), so the bridge is live here. declared=None STAYS
            # None now that leaf delta (task 3669) has landed: this producer
            # replays STORED Mem0 rows and has no caller to declare anything.
            # Its two siblings take `declared_referents` from the tool boundary;
            # there is no tool boundary here.
            #
            # add_system_record is deliberately NOT threaded — it is Mem0-only
            # and never routes to Graphiti.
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
    ) -> dict:
        return await self._memory_mutations.update_memory(
            memory_id=memory_id, project_id=project_id, content=content,
            metadata_patch=metadata_patch, metadata_delete_keys=metadata_delete_keys,
            metadata_mode=metadata_mode, reason=reason, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id, emit_event=emit_event,
            _source=_source,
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
    ) -> dict:
        return await self._graph_mutations.reassign_edge(
            edge_uuid=edge_uuid, new_endpoint_uuid=new_endpoint_uuid, which_end=which_end,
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
