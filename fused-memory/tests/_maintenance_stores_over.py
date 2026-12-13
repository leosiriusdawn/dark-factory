"""MaintenanceStores values for tests, built over doubles the test holds."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, NamedTuple
from unittest.mock import AsyncMock, MagicMock

from _injected_backends import injected_backends

from fused_memory.maintenance._utils import MaintenanceStores, ServiceOpen
from fused_memory.services.memory_service import MemoryService
from fused_memory.services.write_journal import WriteJournal


class StoresDoubles(NamedTuple):
    """A test asserts on the double it injected, never on one read back through the typed ``stores``."""

    stores: MaintenanceStores
    config: Any
    service: Any
    graphiti: Any
    mem0: Any
    write_journal: Any


def stores_over_doubles(
    *,
    config: Any = None,
    service: Any = None,
    graphiti: Any = None,
    mem0: Any = None,
    write_journal: Any = None,
) -> StoresDoubles:
    config = MagicMock() if config is None else config
    service = MagicMock(spec=MemoryService) if service is None else service
    graphiti = MagicMock() if graphiti is None else graphiti
    mem0 = MagicMock() if mem0 is None else mem0
    write_journal = AsyncMock(spec=WriteJournal) if write_journal is None else write_journal
    stores = MaintenanceStores(
        config=config, service=service, graphiti=graphiti, mem0=mem0,
        write_journal=write_journal,
    )
    return StoresDoubles(
        stores=stores, config=config, service=service, graphiti=graphiti, mem0=mem0,
        write_journal=write_journal,
    )


def maintenance_stores_over(config, service, write_journal) -> MaintenanceStores:
    backends = injected_backends(service)
    return stores_over_doubles(
        config=config, service=service, graphiti=backends.graphiti, mem0=backends.mem0,
        write_journal=write_journal,
    ).stores


class FakeMaintenanceStores:
    """A stand-in for ``maintenance_stores`` that yields ``stores`` however it is entered.

    ``opened_as`` records each entry's ``open_as``, which defaults as the real
    factory's does; ``closes`` counts the exits, a raising body's included.
    """

    def __init__(self, stores: MaintenanceStores) -> None:
        self.stores = stores
        self.opened_as: list[ServiceOpen] = []
        self.closes = 0

    @asynccontextmanager
    async def __call__(
        self,
        config_path: str | None = None,
        *,
        config: Any = None,
        open_as: ServiceOpen = ServiceOpen.FULL,
        recon_ledger: Any = None,
    ) -> AsyncIterator[MaintenanceStores]:
        self.opened_as.append(open_as)
        try:
            yield self.stores
        finally:
            self.closes += 1


def fake_maintenance_stores(
    config: Any,
    service: Any,
    *,
    graphiti: Any = None,
    mem0: Any = None,
    write_journal: Any = None,
) -> FakeMaintenanceStores:
    return FakeMaintenanceStores(stores_over_doubles(
        config=config, service=service, graphiti=graphiti, mem0=mem0,
        write_journal=write_journal,
    ).stores)
