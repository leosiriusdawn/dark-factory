"""The service factory every operator entry point opens its store through.

:func:`maintenance_stores`, opened as a :class:`ServiceOpen` mode, constructs,
opens and closes the one MemoryService an operator run uses, and yields it
beside the backends and write journal it was built over
(:class:`MaintenanceStores`). :func:`maintenance_service` is the same factory
for callers that need only the config and the service, and
:func:`open_qdrant_client` opens the raw Qdrant transport a script writes
through where Mem0Backend has no write for it. Their callers are
the scripts under ``fused-memory/scripts/`` and the repo-root ``scripts/``,
which ``tests/test_operator_service_construction_guard.py`` holds to them, and
the maintenance CLIs beside this module. :func:`override_config_path` scopes the
CONFIG_PATH a config is built under.

The module name's leading underscore does not make this package-private:
callers outside the package import from here, so changing a signature here
changes every operator script.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from collections.abc import AsyncIterator, Generator
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, assert_never

from qdrant_client import AsyncQdrantClient

from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.config.checkout_anchor import resolve_data_dir
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.models.scope import configured_known_projects_map
from fused_memory.services import memory_service
from fused_memory.services.write_journal import WriteJournal

if TYPE_CHECKING:
    from fused_memory.recon_state.recon_ledger import ReconLedgerStore

logger = logging.getLogger(__name__)


class ServiceOpen(StrEnum):
    """How :func:`maintenance_stores` opens the service it yields.

    * ``FULL`` opens the write journal, then awaits ``initialize()``: every
      backend and the durable queue's store, which is opened but runs no
      worker. It writes nothing to the graph: graph startup maintenance is the
      server's (``MemoryService.run_startup_maintenance``). It refuses with
      :class:`QueueNotServed`, before the caller's body runs, a queue folder no
      server has ever started.
    * ``READS`` opens the write journal, then awaits ``initialize_for_reads()``:
      the stores a read-only run needs, and no queue store.
    * ``NONE`` opens nothing; only the backends that connect lazily on first
      use are ever reached. The write journal stays unopened, so a write still
      succeeds but its journal rows are dropped with a logged WARNING or ERROR
      (Layer-1 and backend-op drops are counted in ``journal_drop_stats``),
      and a journal read raises ``RuntimeError``.
    """

    FULL = 'full'
    READS = 'reads'
    NONE = 'none'


class QueueNotServed(RuntimeError):
    """A FULL opening found a queue folder no fused-memory server has ever served.

    *data_dir* is the folder's realpath, the form a served stamp records.
    """

    def __init__(self, data_dir: str) -> None:
        super().__init__(
            f'refusing a FULL opening over the queue folder {data_dir}: no fused-memory '
            f'server has ever served it (no served_by stamp in its queue_meta), so a '
            f'Graphiti leg this run queued there would never be drained. Run from the '
            f"environment of the checkout whose server serves this queue (normally the "
            f"main checkout's .venv), or open ServiceOpen.READS for a read-only run."
        )
        self.data_dir = data_dir


@contextlib.contextmanager
def override_config_path(config_path: str | None) -> Generator[None, None, None]:
    """Temporarily set CONFIG_PATH in the environment, then restore it.

    When *config_path* is ``None`` the environment is left completely
    untouched — the context manager is a no-op.

    When *config_path* is provided:
    - ``os.environ['CONFIG_PATH']`` is set to *config_path* on entry.
    - On exit (normal **or** exceptional) the original state is restored:
      if CONFIG_PATH was absent before entry it is popped; if it had a
      value that value is reinstated.

    .. warning:: **Not thread-safe.**  This context manager mutates
       ``os.environ`` without any locking.  Concurrent calls within the
       same process will race on the ``CONFIG_PATH`` key.  Use only from
       a single thread (or a single ``asyncio`` event loop with no
       concurrent tasks that also call this function).
    """
    if config_path is None:
        yield
        return

    old_value = os.environ.get('CONFIG_PATH')
    os.environ['CONFIG_PATH'] = config_path
    try:
        yield
    finally:
        if old_value is None:
            os.environ.pop('CONFIG_PATH', None)
        else:
            os.environ['CONFIG_PATH'] = old_value


async def _open(
    service: memory_service.MemoryService, journal: WriteJournal, open_as: ServiceOpen,
    *, config: FusedMemoryConfig,
) -> None:
    match open_as:
        case ServiceOpen.FULL:
            await journal.initialize()
            await service.initialize()
            if await service.durable_queue.served() is None:
                # The folder is read from the config only here, to name it in
                # the refusal; the other openings never touch config.queue.
                raise QueueNotServed(
                    await asyncio.to_thread(os.path.realpath, config.queue.data_dir))
        case ServiceOpen.READS:
            await journal.initialize()
            await service.initialize_for_reads()
        case ServiceOpen.NONE:
            pass
        case _:
            assert_never(open_as)


@dataclass(frozen=True)
class MaintenanceStores:
    """What one operator run holds: its config, the opened service, and the
    backends and write journal that service was built over.

    A maintenance module that must read a backend directly reads ``graphiti``
    or ``mem0`` here; it never reaches into the service for them. Its graph
    writes go through ``service``, or through ``journaled_op`` on
    ``write_journal``.
    """

    config: FusedMemoryConfig
    service: memory_service.MemoryService
    graphiti: GraphitiBackend
    mem0: Mem0Backend
    write_journal: WriteJournal


@contextlib.asynccontextmanager
async def maintenance_stores(
    config_path: str | None = None,
    *,
    config: FusedMemoryConfig | None = None,
    open_as: ServiceOpen = ServiceOpen.FULL,
    recon_ledger: ReconLedgerStore | None = None,
) -> AsyncIterator[MaintenanceStores]:
    """Construct, open and always close the one MemoryService an operator run uses.

    Every operator entry point builds its service here, so construction, opening
    and close are one policy rather than one per script.

    The config comes from exactly one source.  With *config_path* (or neither
    argument) a FusedMemoryConfig is built with CONFIG_PATH set to it; when
    *config_path* is ``None`` the environment is left untouched.  With
    *config* the given object is used as it is, for callers that read or
    rewrite their config before the service exists.  Passing both is a
    ValueError, raised before anything is constructed, as is an *open_as* that
    is not a :class:`ServiceOpen`.

    The service is built with the live collaborators (S26-4): a GraphitiBackend
    and a Mem0Backend built from the config, the write journal under the
    server's data dir (``resolve_data_dir``) and the project registry
    ``configured_known_projects_map`` derives, so a script journals and
    escalates where the server does.  *recon_ledger*, when given, is the
    already-opened ledger the service reads; its caller owns its close.  The
    service's own close() closes the journal and the backends.

    *open_as* picks the opening (see :class:`ServiceOpen`).  The service is
    closed on every exit once it exists, including after a failed opening, so
    a caller never holds a half-open service.  A close error is logged, never
    raised, so it cannot mask the caller's own exception or the opening's.

    The class is looked up on ``fused_memory.services.memory_service`` at call
    time, which is the seam tests replace it on.

    The service is never started.  A script's queued Graphiti leg lands when
    the server next starts workers for that group, and ``get_queue_stats``'
    ``oldest_pending_age_seconds`` reports the hold.  A FULL opening therefore
    requires a queue folder a server has served (its served stamp); over any
    other folder it raises :class:`QueueNotServed`, naming the folder, with
    the service already closed.  The check is made at opening, never at
    enqueue, so legs queued across a server restart window stay durable and a
    dual write is never split (plans/fm-cross-process-identity-exclusion-prd.md
    ζ has the rationale).

    A caller that turns a failed opening into its own error maps the entry
    alone, never the body. Enter the factory on a ``contextlib.AsyncExitStack``
    and wrap only ``stack.enter_async_context(...)`` in the ``try``, as the
    second example shows. A ``try`` around the whole ``async with`` would also
    map every error the run raises, attributing a body failure to the store
    (``shared/src/shared/cli_boundary.py::run_cli`` states the same rule at the
    process boundary).

    Yields:
        A :class:`MaintenanceStores`, its service already opened.

    Examples::

        async with maintenance_stores(config=config, open_as=ServiceOpen.READS) as stores:
            report = await run(stores.graphiti)

        async with contextlib.AsyncExitStack() as stack:
            try:
                stores = await stack.enter_async_context(maintenance_stores(config=config))
            except OSError as exc:
                raise StoreUnavailable(f'the memory store could not be opened: {exc}') from exc
            report = await run(stores.service)
    """
    open_as = ServiceOpen(open_as)
    if config_path is not None and config is not None:
        raise ValueError(
            f'maintenance_stores takes one config source: got config_path={config_path!r} '
            f'and a {type(config).__name__} config='
        )
    service: memory_service.MemoryService | None = None
    with override_config_path(config_path):
        try:
            if config is None:
                config = FusedMemoryConfig()
            journal = WriteJournal(resolve_data_dir(config))
            known_projects = await asyncio.to_thread(configured_known_projects_map, config.taskmaster)
            graphiti = GraphitiBackend(config)
            mem0 = Mem0Backend(config)
            service = memory_service.MemoryService(
                config,
                graphiti=graphiti,
                mem0=mem0,
                write_journal=journal,
                known_projects=known_projects,
                recon_ledger=recon_ledger,
            )
            await _open(service, journal, open_as, config=config)
            yield MaintenanceStores(
                config=config, service=service, graphiti=graphiti, mem0=mem0,
                write_journal=journal,
            )
        finally:
            if service is not None:
                try:
                    await service.close()
                except Exception:
                    logger.warning('Error closing service in maintenance_stores', exc_info=True)


@contextlib.asynccontextmanager
async def open_qdrant_client(config: FusedMemoryConfig) -> AsyncIterator[AsyncQdrantClient]:
    """Open, yield and always close the raw Qdrant client an operator write goes through.

    It is the transport for the writes Mem0Backend does not expose: a point
    delete, or an upsert or delete_collection on a legacy collection name.
    The caller journals each write with ``journaled_op`` on the run's write
    journal, and reads through the Mem0Backend that :func:`maintenance_stores`
    yields. The url and timeout are the ones Mem0Backend builds its own async
    client with. A close error is logged, never raised.
    """
    client = AsyncQdrantClient(
        url=config.mem0.qdrant_url,
        timeout=int(config.queue.backend_read_timeout_seconds),
    )
    try:
        yield client
    finally:
        try:
            await client.close()
        except Exception:
            logger.warning('Error closing the Qdrant client in open_qdrant_client', exc_info=True)


@contextlib.asynccontextmanager
async def maintenance_service(
    config_path: str | None = None,
    *,
    config: FusedMemoryConfig | None = None,
    open_as: ServiceOpen = ServiceOpen.FULL,
    recon_ledger: ReconLedgerStore | None = None,
) -> AsyncIterator[tuple[FusedMemoryConfig, memory_service.MemoryService]]:
    """:func:`maintenance_stores`, yielding only ``(config, service)``.

    Same arguments, construction, opening and close, and QueueNotServed as
    there; see that function.

    Examples::

        async with maintenance_service(config=config, open_as=ServiceOpen.READS) as (_, memory):
            report = await run(memory)
    """
    async with maintenance_stores(
        config_path, config=config, open_as=open_as, recon_ledger=recon_ledger,
    ) as stores:
        yield stores.config, stores.service
