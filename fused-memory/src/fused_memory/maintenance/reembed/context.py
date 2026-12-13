"""What one engine run reads from: its config, its resolved registry, and raw store clients.

The stores are opened raw, never through GraphitiBackend, Mem0Backend or MemoryService: the
embedder width guard binds at backend initialisation and would refuse the engine mid-cutover.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Protocol

from qdrant_client import AsyncQdrantClient

from fused_memory.backends.graph_access import FalkorGraphAccess, GraphAccess
from fused_memory.backends.graphiti_client import _MultiTenantFalkorDriver
from fused_memory.config.falkordb_endpoints import FalkorEndpoint
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.scope import EmbedderScope, ScopeRules, in_scope
from fused_memory.embedder.width_probes import FalkorQdrantInventory
from fused_memory.maintenance._utils import override_config_path
from fused_memory.maintenance.reembed.profiles import (
    FetchStatus,
    ReembedProfile,
    ResolvedRegistry,
    fetch_live_status,
    resolve_registry,
)


@dataclass(frozen=True)
class EngineStores:
    graph_access: GraphAccess
    qdrant: AsyncQdrantClient


@contextlib.asynccontextmanager
async def open_engine_stores(
    falkordb_uri: str, qdrant_url: str, *, config: FusedMemoryConfig,
) -> AsyncIterator[EngineStores]:
    """FalkorDB through budgeted graph access over a driver that provisions no index, and a raw Qdrant client."""
    endpoint = FalkorEndpoint.from_uri(falkordb_uri)
    falkordb = config.graphiti.falkordb
    driver = _MultiTenantFalkorDriver(
        host=endpoint.host, port=endpoint.port, password=falkordb.password or None,
        socket_timeout=falkordb.socket_timeout_seconds,
    )
    qdrant = AsyncQdrantClient(url=qdrant_url, timeout=30)
    try:
        yield EngineStores(
            graph_access=FalkorGraphAccess(
                driver,
                read_budget_s=config.queue.backend_read_timeout_seconds,
                write_budget_s=config.queue.backend_write_timeout_seconds,
            ),
            qdrant=qdrant,
        )
    finally:
        await qdrant.close()
        await driver.client.aclose()


class OpenStores(Protocol):
    def __call__(
        self, falkordb_uri: str, qdrant_url: str, *, config: FusedMemoryConfig,
    ) -> AbstractAsyncContextManager[EngineStores]: ...


@dataclass(frozen=True)
class RunContext:
    config: FusedMemoryConfig
    registry: ResolvedRegistry
    stores: EngineStores


async def read_scope(config: FusedMemoryConfig, registry: ResolvedRegistry, stores: EngineStores) -> EmbedderScope:
    """C0 over this run's config, registry and stores."""
    return await in_scope(
        ScopeRules.from_config(config, registry.registry),
        FalkorQdrantInventory(stores.graph_access, stores.qdrant),
    )


@contextlib.asynccontextmanager
async def open_run_context(
    profile: ReembedProfile | None,
    *,
    fetch_status: FetchStatus = fetch_live_status,
    open_stores: OpenStores = open_engine_stores,
) -> AsyncIterator[RunContext]:
    """The profile's config, registry and stores; with no profile, this process's environment and config."""
    with override_config_path(None if profile is None else str(profile.config_path)):
        config = FusedMemoryConfig()
    registry = await resolve_registry(profile, config=config, fetch_status=fetch_status)
    falkordb_uri = config.graphiti.falkordb.uri if profile is None else profile.falkordb_uri
    qdrant_url = config.mem0.qdrant_url if profile is None else profile.qdrant_url
    async with open_stores(falkordb_uri, qdrant_url, config=config) as stores:
        yield RunContext(config, registry, stores)
