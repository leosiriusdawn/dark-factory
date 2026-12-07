"""A MaintenanceStores over a service ``build_memory_service`` built, carrying the backends it injected."""

from __future__ import annotations

from _injected_backends import injected_backends

from fused_memory.maintenance._utils import MaintenanceStores


def maintenance_stores_over(config, service, write_journal) -> MaintenanceStores:
    backends = injected_backends(service)
    return MaintenanceStores(
        config=config, service=service, graphiti=backends.graphiti, mem0=backends.mem0,
        write_journal=write_journal,
    )
