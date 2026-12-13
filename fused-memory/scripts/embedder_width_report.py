#!/usr/bin/env python3
"""Report the embedder scope (C0) and the width of every in-scope container (C2), reading only.

Classifies every FalkorDB graph and Qdrant collection with
``fused_memory/embedder/scope.py::in_scope``, then probes each in-scope container
through ``EmbedderWidthGuard.check`` over ``fused_memory/embedder/width_probes.py``:
the same typed reads the server's startup sweep issues. Its only store calls are
GRAPH.LIST, GRAPH.RO_QUERY and Qdrant reads; it creates, writes and repairs nothing.

The registry is taken from ``--primary-root`` and ``--known-roots`` alone, never
from a unit file or this process's environment, so a report names the registry
it was asked about. ``--known-roots`` takes the ``DASHBOARD_KNOWN_PROJECT_ROOTS``
value format (comma-separated). The stores default to the loaded config's.

Prints one JSON document. Exit status:
  0  every in-scope verdict is ok and no container is unclassified
  1  a verdict is mismatch or unknown, or a container is unclassified
  2  bad arguments
  3  the report could not be finished (a store unreadable, a bad config, a bug);
     the JSON's error_type and error name the cause

Usage:
  embedder_width_report.py --primary-root /home/leo/src/dark-factory \\
      --known-roots "$DASHBOARD_KNOWN_PROJECT_ROOTS_FROM_THE_UNIT"
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import sys
import time
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from shared.cli_boundary import LoudArgumentParser, run_cli
from shared.project_layout import KNOWN_PROJECT_ROOTS_ENV, known_project_roots

from fused_memory.backends.graph_access import GraphAccess
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.scope import ProjectRegistry, ScopeRules, in_scope
from fused_memory.embedder.width import ContainerFamily
from fused_memory.embedder.width_guard import EmbedderWidthGuard
from fused_memory.embedder.width_probes import FalkorQdrantInventory, ProbeOutcome
from fused_memory.embedder.width_sweep import store_probes

if TYPE_CHECKING:
    from qdrant_client import AsyncQdrantClient

_DESCRIPTION = 'Report the embedder scope (C0) and the width of every in-scope container (C2), reading only.'

EXIT_CLEAN = 0
EXIT_NOT_CLEAN = 1
EXIT_REPORT_FAILED = 3


@dataclass(frozen=True)
class ReportStores:
    graph_access: GraphAccess
    qdrant: AsyncQdrantClient


StoreOpener = Callable[[str, str], AbstractAsyncContextManager[ReportStores]]


@contextlib.asynccontextmanager
async def open_live_stores(
    falkordb_uri: str, qdrant_url: str, *, config: FusedMemoryConfig,
) -> AsyncIterator[ReportStores]:
    """FalkorDB through the server's budgeted graph access (no index provisioning), and an async Qdrant client."""
    from qdrant_client import AsyncQdrantClient

    from fused_memory.backends.graph_access import FalkorGraphAccess
    from fused_memory.backends.graphiti_client import _MultiTenantFalkorDriver
    from fused_memory.config.falkordb_endpoints import FalkorEndpoint

    endpoint = FalkorEndpoint.from_uri(falkordb_uri)
    falkordb = config.graphiti.falkordb
    driver = _MultiTenantFalkorDriver(
        host=endpoint.host, port=endpoint.port, password=falkordb.password or None,
        socket_timeout=falkordb.socket_timeout_seconds,
    )
    qdrant = AsyncQdrantClient(url=qdrant_url, timeout=30)
    budget_s = config.queue.backend_read_timeout_seconds
    try:
        yield ReportStores(
            graph_access=FalkorGraphAccess(driver, read_budget_s=budget_s, write_budget_s=budget_s),
            qdrant=qdrant,
        )
    finally:
        await qdrant.close()
        await driver.client.aclose()


def _build_parser() -> LoudArgumentParser:
    parser = LoudArgumentParser(description=_DESCRIPTION)
    parser.add_argument('--primary-root', required=True, help="The registry's primary project root.")
    parser.add_argument(
        '--known-roots', default='',
        help=f'The extra project roots, comma-separated as in {KNOWN_PROJECT_ROOTS_ENV}.',
    )
    parser.add_argument('--falkordb-uri', default=None, help='Default: the loaded config.')
    parser.add_argument('--qdrant-url', default=None, help='Default: the loaded config.')
    return parser


def _registry(args: Any) -> ProjectRegistry:
    extra = known_project_roots({KNOWN_PROJECT_ROOTS_ENV: args.known_roots})
    return ProjectRegistry(primary_root=args.primary_root, extra_roots=tuple(str(root) for root in extra))


async def _report(config: FusedMemoryConfig, registry: ProjectRegistry, stores: ReportStores) -> dict[str, Any]:
    width = config.embedder.dimensions
    rules = ScopeRules.from_config(config, registry)
    guard = EmbedderWidthGuard(rules, configured_width=width)
    scope = await in_scope(rules, FalkorQdrantInventory(stores.graph_access, stores.qdrant))
    probe_for = store_probes(width, stores.graph_access, stores.qdrant)
    probe_seconds: dict[tuple[ContainerFamily, str], float] = {}
    for family, name in scope.in_scope_containers():
        started = time.monotonic()
        await guard.check(family, name, probe_for(family, name))
        probe_seconds[family, name] = round(time.monotonic() - started, 3)
    verdicts = guard.cached_result()
    return {
        'ok': not scope.unclassified and all(v.outcome is ProbeOutcome.OK for v in verdicts),
        'configured_width': width,
        'registry': registry.as_status(),
        'root_count': len(registry.projects()),
        'scope': scope.as_status(),
        'verdicts': [
            verdict.as_status() | {'probe_seconds': probe_seconds[verdict.family, verdict.container]}
            for verdict in verdicts
        ],
    }


def main(argv: list[str] | None = None, *, open_stores: StoreOpener | None = None) -> int:
    args = _build_parser().parse_args(argv)
    config = FusedMemoryConfig()
    opener = open_stores or functools.partial(open_live_stores, config=config)
    registry = _registry(args)

    async def run() -> dict[str, Any]:
        async with opener(args.falkordb_uri or config.graphiti.falkordb.uri,
                          args.qdrant_url or config.mem0.qdrant_url) as stores:
            return await _report(config, registry, stores)

    try:
        document = asyncio.run(run())
    except Exception as exc:  # any failure to finish is reported with its cause, never as a verdict
        print(json.dumps(
            {'ok': False, 'report_failed': True, 'error_type': type(exc).__name__, 'error': str(exc)}, indent=2,
        ))
        return EXIT_REPORT_FAILED
    print(json.dumps(document, indent=2))
    return EXIT_CLEAN if document['ok'] else EXIT_NOT_CLEAN


if __name__ == '__main__':
    sys.exit(run_cli(main))
