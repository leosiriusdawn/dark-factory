"""The server's startup width sweep: C0 over the live stores, then the C2 guard's check of every in-scope container.

It runs in one background task, off the request path, and leaves a verdict in the shared guard for
each in-scope container, so the backends' first vector operations find them cached. Excluded and
unclassified containers are reported, never probed. A failed inventory read is ``unknown``, never a
mismatch, and is retried on the guard's own unknown backoff.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from fused_memory.backends.graph_access import GraphAccess
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.scope import EmbedderScope, ProjectRegistry, StoreInventory, in_scope
from fused_memory.embedder.width import ContainerFamily
from fused_memory.embedder.width_guard import DEFAULT_STREAK_THRESHOLD, EmbedderWidthGuard, Probe
from fused_memory.embedder.width_probes import (
    PROBE_SERVER_TIMEOUT_MS,
    FalkorQdrantInventory,
    ProbeOutcome,
    probe_collection_width,
    probe_graph_width,
)

if TYPE_CHECKING:
    from qdrant_client import AsyncQdrantClient

logger = logging.getLogger(__name__)

ProbeFactory = Callable[[ContainerFamily, str], Probe]


def store_probes(width: int, graph_access: GraphAccess, qdrant_client: AsyncQdrantClient) -> ProbeFactory:
    """The width probe of each container over FalkorDB and an async Qdrant client."""

    def probe_for(family: ContainerFamily, name: str) -> Probe:
        if family is ContainerFamily.GRAPH:
            return lambda: probe_graph_width(
                graph_access, name, width=width, server_timeout_ms=PROBE_SERVER_TIMEOUT_MS,
            )
        return lambda: probe_collection_width(qdrant_client, name, width=width)

    return probe_for


class SweepStatus(StrEnum):
    PENDING = 'pending'
    OK = 'ok'
    UNKNOWN = 'unknown'
    MISMATCH = 'mismatch'


class WidthSweep:
    def __init__(
        self,
        guard: EmbedderWidthGuard,
        config: FusedMemoryConfig,
        registry: ProjectRegistry,
        *,
        inventory: StoreInventory,
        probe_for: ProbeFactory,
        close: Callable[[], Awaitable[None]] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._guard = guard
        self._config = config
        self._registry = registry
        self._inventory = inventory
        self._probe_for = probe_for
        self._close = close
        self._sleep = sleep
        self._task: asyncio.Task[None] | None = None
        self._scope: EmbedderScope | None = None
        self._inventory_cause: dict[str, str] | None = None
        self._finished = False

    @classmethod
    def over_stores(
        cls,
        guard: EmbedderWidthGuard,
        config: FusedMemoryConfig,
        registry: ProjectRegistry,
        graph_access: GraphAccess,
        qdrant_client: AsyncQdrantClient,
    ) -> WidthSweep:
        """A sweep over FalkorDB and an async Qdrant client; the sweep owns, and closes, the client."""
        return cls(
            guard, config, registry,
            inventory=FalkorQdrantInventory(graph_access, qdrant_client),
            probe_for=store_probes(guard.configured_width, graph_access, qdrant_client),
            close=qdrant_client.close,
        )

    @property
    def registry(self) -> ProjectRegistry:
        return self._registry

    def start(self) -> None:
        """Schedule the sweep on the running loop without awaiting it; idempotent."""
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name='embedder-width-sweep')
            self._task.add_done_callback(_log_crash)

    async def wait(self) -> None:
        if self._task is None:
            raise RuntimeError('WidthSweep.wait() called before start()')
        await asyncio.wait({self._task})

    async def aclose(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            await asyncio.wait({self._task})
        if self._close is not None:
            await self._close()

    def status_block(self) -> dict[str, Any]:
        scope = self._scope.as_status() if self._scope is not None else {'excluded': [], 'unclassified': []}
        return {
            'status': str(self._status()),
            'registry': self._registry.as_status(),
            'containers': [verdict.as_status() for verdict in self._guard.cached_result()],
            'excluded': scope['excluded'],
            'unclassified': scope['unclassified'],
            'cause': self._inventory_cause,
        }

    def _status(self) -> SweepStatus:
        if self._inventory_cause is not None:
            return SweepStatus.UNKNOWN
        if not self._finished:
            return SweepStatus.PENDING
        outcomes = {verdict.outcome for verdict in self._guard.cached_result()}
        if ProbeOutcome.MISMATCH in outcomes:
            return SweepStatus.MISMATCH
        if ProbeOutcome.UNKNOWN in outcomes:
            return SweepStatus.UNKNOWN
        return SweepStatus.OK

    async def _run(self) -> None:
        scope = await self._read_scope()
        for family, name in scope.in_scope_containers():
            await self._guard.check(family, name, self._probe_for(family, name))
        self._finished = True
        logger.info('embedder width sweep finished: %s', self._status())

    async def _read_scope(self) -> EmbedderScope:
        failures = 0
        while True:
            try:
                self._scope = await in_scope(self._config, self._registry, self._inventory)
            except Exception as exc:  # a failed inventory read is unknown and retried
                failures += 1
                self._inventory_cause = {
                    'stage': 'inventory', 'error_type': type(exc).__name__, 'error': str(exc),
                }
                log = logger.error if failures == DEFAULT_STREAK_THRESHOLD else logger.warning
                log('embedder width sweep inventory read failed (%d running): %s', failures, self._inventory_cause)
                await self._sleep(self._guard.backoff.delay(failures))
                continue
            self._inventory_cause = None
            return self._scope


def _log_crash(task: asyncio.Task[None]) -> None:
    if not task.cancelled() and task.exception() is not None:
        logger.error('embedder width sweep crashed', exc_info=task.exception())
