"""Dark Factory dashboard — FastAPI application.

Serves a single-page React UI from ``static/redux/`` and exposes a JSON API
under ``/api/v2/dashboard/*`` that the React app polls every few seconds.
The aggregator layer in ``dashboard.data.*`` is shared by every endpoint.

This file owns app construction, the lifespan that opens and closes the
app's shared resources, the route table wiring every ``dashboard.api.*``
router, and the two shell routes: ``index`` (the SPA entry point) and
``/api/health``. Every other route lives in its own ``dashboard.api.*``
module; the ``/healthz`` probe apparatus is in ``dashboard.api.health`` and
the background samplers in ``dashboard.loops``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import Response

from dashboard.api import burndown as api_burndown_routes
from dashboard.api import costs as api_costs_routes
from dashboard.api import curator as api_curator_routes
from dashboard.api import escalations as api_escalations_routes
from dashboard.api import health as api_health_routes
from dashboard.api import invariants as api_invariants_routes
from dashboard.api import load as api_load_routes
from dashboard.api import memory as api_memory_routes
from dashboard.api import memory_evals as api_memory_evals_routes
from dashboard.api import memory_graphs as api_memory_graphs_routes
from dashboard.api import merge_queue as api_merge_queue_routes
from dashboard.api import orchestrators as api_orchestrators_routes
from dashboard.api import performance as api_performance_routes
from dashboard.api import prds as api_prds_routes
from dashboard.api import quality as api_quality_routes
from dashboard.api import recon as api_recon_routes
from dashboard.api import referent_sources as api_referent_sources_routes
from dashboard.api import scheduler as api_scheduler_routes
from dashboard.api import task_prose as api_task_prose_routes
from dashboard.api import tasks as api_tasks_routes
from dashboard.api import write_proxy as api_write_proxy_routes
from dashboard.api.clock import install_clock, live_clock
from dashboard.api.health import build_health_probe, install_health
from dashboard.asset_build import (
    AssetBuild,
    AssetBuildHeaders,
    app_asset_build,
    inject_page_build,
    install_asset_build,
)
from dashboard.background_loops import PRODUCTION_LOOPS, BackgroundLoops
from dashboard.config import DashboardConfig
from dashboard.data import mcp_client
from dashboard.data.db import DbPool
from dashboard.data.ttl_cache import CacheRegistry, install_caches, reap_detached_refreshes
from dashboard.loops import BurndownStore, MetricsStore, QualityStore
from dashboard.static_assets import RevalidatingStaticFiles, revalidating_page

_pkg_dir = Path(__file__).parent
_redux_dir = _pkg_dir / 'static' / 'redux'
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Lifespan
# ---------------------------------------------------------------------------


# ── shared httpx client pool bound (task 3871) ──────────────────────
#
# The dashboard shares ONE httpx.AsyncClient across every fan-out (merge_halt,
# task_runtime, live merge queue, the metrics samplers). Constructed with no
# `limits=` it inherited httpx's stock DEFAULT_LIMITS — max_connections=100,
# max_keepalive_connections=20, keepalive_expiry=5.0 (httpx/_config.py).
#
# THIS IS A GUARD, NOT A LEAK FIX. It bounds idle-socket retention, while
# letting the concurrency ceiling track the fleet (see the two-dimensions
# note below). It does NOT fix the CLOSE-WAIT accumulation — that is fixed in
# dashboard/src/dashboard/http_pool.py, which reclaims connections a cancelled
# request leaves in a state httpcore's own sweep cannot reach. Task 3857's
# refutation stands and is not reopened by it: 3857 measured IDLE connections,
# and the NEW/ACTIVE case http_pool.py handles is invisible to that
# measurement by construction. The mechanism is written down once, there.
#
# For reference, the two server-side keepalive settings the dashboard talks
# to:
#   * escalation MCP servers (one per orchestrator, and the target of most of
#     the fan-out) are served by uvicorn with NO timeout_keep_alive override
#     — orchestrator/src/orchestrator/harness.py — and uvicorn's default is 5s.
#   * fused-memory sets keepalive_timeout: 120 (fused-memory/config/config.yaml).
#
# VERIFIED MECHANISM (checked directly against the installed httpx 0.28.1 /
# httpcore 1.0.9 — re-check after an upgrade). keepalive_expiry is NOT a race
# against either server-side setting above, and cannot be one, because
# httpcore evaluates it lazily — only when the pool is next USED, never on a
# timer:
#   * has_expired()'s sole pool-side consumer is
#     httpcore/_async/connection_pool.py::AsyncConnectionPool._assign_requests_to_connections,
#     whose own docstring says it is "Called whenever a new request is added
#     or removed from the pool". Nothing in the pool module schedules a
#     Thread, create_task or call_later — there is no background reaper — so
#     an expired idle connection is never proactively closed, and this
#     setting cannot pre-empt a server-side close that happens while the pool
#     sits idle.
#   * httpcore/_async/http11.py::HTTP11Connection.has_expired separately
#     returns True on `server_disconnected` (state IDLE with the socket
#     already readable) as a term independent of the `now > self._expire_at`
#     age term this setting controls. The reap that actually matters —
#     noticing the server already closed — is not gated on keepalive_expiry
#     at all, which is why arming it at 4.0 vs 5.0 was measured to produce
#     IDENTICAL behaviour (task-3857 refutation work): on this install the
#     age term is empirically inert.
#
# What keepalive_expiry actually does: it bounds how stale a pooled
# connection is allowed to be at the moment it is next REUSED — nothing more.
# A value at or below the dashboard's own ~3s poll interval (merge_halt.py
# names a "3s polling loop") would defeat pooling outright, since every poll
# would find its connection already expired and pay a fresh handshake; 4.0
# stays above that.
#
# 4.0 is KEPT here rather than removed, even though no value was ever shown
# to beat any other: omitting the argument would leave httpx's own stock
# 5.0 (httpx 0.28.1), which the measurement two paragraphs above found
# behaviourally IDENTICAL to 4.0 on this install — the other value already
# shown not to matter, not a looser or unarmed configuration. The explicit
# 4.0 is retained NOT because any behavioural difference was demonstrated,
# but to keep the shipped number pinned and reviewable at this call site,
# and to keep this correction comment-only rather than moving a runtime
# value.
_HTTP_KEEPALIVE_EXPIRY_SECONDS = 4.0

# TWO DIMENSIONS, BOUNDED DIFFERENTLY — the distinction matters:
#
#   * CONCURRENCY (max_connections) SCALES UP with the fleet. The real peak is
#     (viewers x concurrent endpoint families x projects). Roughly three
#     families run concurrently per project — get_merge_halt_status and
#     fetch_live_merge_queues are gathered over every escalation URL, plus the
#     task_runtime fan-out — with the metrics samplers over fused_memory_urls
#     on top; _HTTP_CONNS_PER_ENDPOINT rounds that up for headroom.
#
#     The multiplier that is easy to miss is the VIEWER count: every open
#     browser tab drives its OWN 2s poll of all of the above, so in-flight
#     demand is per-tab, not per-install. _HTTP_ASSUMED_CONCURRENT_VIEWERS
#     names that assumption instead of leaving it implicit — raise it if the
#     dashboard is ever put in front of a larger audience.
#
#     _HTTP_MIN_CONNECTIONS is deliberately httpx's own stock max_connections:
#     the derived product (_HTTP_CONNS_PER_ENDPOINT * _HTTP_ASSUMED_CONCURRENT_VIEWERS
#     * endpoints, i.e. 12 * endpoints) only overtakes this floor at
#     endpoints >= 9 (12*8=96 < 100; 12*9=108 > 100). Below that threshold
#     _build_http_limits returns EXACTLY this stock number and the derived
#     term is inert — a small install gets a floor, not a fleet-scaled bound.
#     That is deliberate: this change must never make the pool TIGHTER than
#     what already shipped. Sizing below stock would convert ordinary queueing
#     into httpx.PoolTimeout — which, now that the per-call budget also bounds
#     pool acquisition, would render as an "offline" pill on a perfectly
#     healthy orchestrator. (When that does happen it is diagnosable:
#     mcp_fanout.describe_exc names the exception type, so 'PoolTimeout' in
#     the log distinguishes local saturation from a dead endpoint.)
#
#   * IDLE RETENTION (max_keepalive_connections) is held FLAT at httpx's stock
#     20, NOT scaled as a fraction of the total. A `max_connections // 2` rule
#     would hand a 40-project install 84 idle keepalive slots against httpx's
#     stock 20 — i.e. this "guard" would LOOSEN retention for exactly the
#     large fleets it is meant to bound, and retention is the dimension the
#     CLOSE-WAIT investigation (task 3857) cared about. The `// 2` term stays
#     only as a sanity clamp for tiny pools.
_HTTP_MIN_CONNECTIONS = 100
_HTTP_CONNS_PER_ENDPOINT = 4
_HTTP_ASSUMED_CONCURRENT_VIEWERS = 3
_HTTP_MAX_KEEPALIVE_CONNECTIONS = 20


def _build_http_limits(config: DashboardConfig) -> httpx.Limits:
    """Derive the shared client's connection-pool bound from *config*.

    The sizing constants, and the floor-vs-derived crossover they imply, are
    documented once where they are defined, directly above.

    Pure by design: ``httpx.AsyncClient`` exposes no public accessor for its
    limits, so a helper is the only way to test the sizing without asserting
    on private internals (``client._transport._pool._max_connections``), which
    are brittle across httpx versions.
    """
    endpoints = len(config.escalation_urls) + len(config.fused_memory_urls)
    max_connections = max(
        _HTTP_MIN_CONNECTIONS,
        _HTTP_CONNS_PER_ENDPOINT * _HTTP_ASSUMED_CONCURRENT_VIEWERS * endpoints,
    )
    return httpx.Limits(
        max_connections=max_connections,
        max_keepalive_connections=min(
            max_connections // 2, _HTTP_MAX_KEEPALIVE_CONNECTIONS,
        ),
        keepalive_expiry=_HTTP_KEEPALIVE_EXPIRY_SECONDS,
    )


async def _close_each(*closers: Callable[[], Awaitable[object]]) -> None:
    """Await every *closer* in turn, then re-raise the first failure.

    Independence is the entire point. These are the handles ``lifespan``
    opened, and one that refuses to close must not take its neighbours with
    it: the objects at stake are three writable WAL connections and a
    ``DbPool``, and a stranded one's finaliser queues work onto a by-then
    closed loop — the ``RuntimeError: Event loop is closed`` class
    :func:`lifespan` documents. ``AsyncSqliteBase.close`` awaits
    ``self._conn.close()``, so a raise here is that same incident class, not a
    hypothetical.

    Sequential rather than ``asyncio.gather``: nothing at shutdown needs the
    concurrency, and gathering would quietly discard the order these closes
    are written in.

    ``Exception``, never ``BaseException``, matching
    ``dashboard/src/dashboard/data/ttl_cache.py::reap_detached_refreshes``: a
    ``CancelledError`` here is the shutdown ITSELF being cancelled, and
    carrying on through it would make teardown unkillable. Every failure is
    logged and the first also propagates, for the reason ``lifespan`` lets a
    failing reap propagate — a close that fails is a real defect, and out of
    shutdown is its only route to an operator.
    """
    failures: list[Exception] = []
    for closer in closers:
        try:
            await closer()
        except Exception as exc:
            logger.exception('shutdown close failed')
            failures.append(exc)
    if failures:
        raise failures[0]


@asynccontextmanager
async def lifespan(app: FastAPI, *, loops: BackgroundLoops = PRODUCTION_LOOPS):
    """Manage shared resources: HTTP client, DB connection pool.

    ``loops`` is the seam for a test to observe or replace the background
    loops this starts; production takes ``PRODUCTION_LOOPS``.

    **Shutdown closes the objects THIS lifespan opened, held in locals — never
    whatever ``app.state`` happens to point at by then** (task 3466).
    ``app.state`` is a single mutable namespace on the ``FastAPI`` instance, so
    two overlapping lifespans over one ``app`` (which the dashboard test suite
    does routinely: ~15 module-scoped ``TestClient(app)`` fixtures coexist with
    the function-scoped ``client`` fixture in ``tests/conftest.py``, and
    starlette runs a full lifespan per ``TestClient`` context) leave the inner
    one's handles installed.  Reading them back at shutdown made the OUTER
    lifespan close the INNER's already-closed stores — a silent no-op — and
    strand its own two writable WAL connections plus its ``DbPool``.  Each
    stranded ``aiosqlite.Connection`` is later finalised by ``__del__``, whose
    ``stop()`` queues work onto a loop that has since closed, so
    ``RuntimeError: Event loop is closed`` escapes ``_connection_worker_thread``
    and pytest blames whichever unrelated test is running at that instant.
    ``app.state`` stays assigned for request handlers and for tests that swap
    ``app.state.config``; it is simply not the shutdown path's source of truth.

    **Startup binds to locals for the same reason (task 3771).** ``config``,
    ``pool`` and ``http_client`` are captured here and used directly, rather
    than read back off ``app.state`` further down. Read-back was not merely
    untidy: startup assigns ``app.state.config`` and then ``await``\\ s
    ``burndown_store.open()`` before the reads that consume it, and across that
    suspension point an interleaving lifespan can install its own config — so
    this lifespan would wire its stores and loops to a config it never built.
    ``app.state`` assignment is retained purely for request handlers (which
    read ``request.app.state.config``) and for the tests that swap it.
    ``dashboard/src/dashboard/loops.py::metrics_loop``'s docstring states the
    resulting invariant in full;
    ``dashboard/tests/test_lifespan_resource_binding.py`` pins it.

    **The caches are app-scoped**: startup builds a fresh
    ``CacheRegistry``, installs it (``ttl_cache.py::install_caches``) and
    parks it on ``app.state.caches``, every time and never restoring on exit,
    so of overlapping lifespans the one entered last is the one readers see.

    **Shutdown also reaps detached cache refreshes**, which are the one thing
    it ends that this lifespan did not open.  A bypass refresh its caller
    abandoned runs on as its own task, and is deliberately never cancelled
    while the process runs, because a late store still heals the key for
    whoever asks next.  No one asks next after shutdown, while the task still
    pins a connection on the ``http_client`` closed below, and nothing else
    ends it: it outlives this app into the next one.  The reap reaches every
    live cache through ``ttl_cache``'s enrolment, whichever registry built it,
    since the registry a bypass's cache belongs to may already have been
    replaced by a later lifespan.  See
    ``dashboard/src/dashboard/data/ttl_cache.py::TTLCache.cancel_live_bypasses``
    for why that reap is scoped to the running event loop.

    **Whatever else shutdown does, the resources this lifespan OPENED are
    closed on every exit path** — one where a teardown step above them raises,
    and equally one where an earlier CLOSE raises, which is why they go
    through :func:`_close_each` rather than standing as a flat sequence.  The
    objects at stake are the three writable WAL connections and the ``DbPool``
    above: strand one and its finaliser queues work onto a by-then-closed
    loop, the same ``RuntimeError`` this docstring already describes — so a
    failure anywhere in teardown must not be able to cause the very condition
    teardown exists to prevent.  Such a failure still propagates: a reap or a
    close that raises is a real defect, and out of shutdown is its only route
    to an operator.
    """
    # Config first: the shared client's pool bound is DERIVED from it (see
    # _build_http_limits above). DashboardConfig.from_env() has no dependency
    # on the client, so evaluating it first is safe.
    config = DashboardConfig.from_env()
    app.state.config = config
    install_clock(app, live_clock)
    install_asset_build(app, AssetBuild.at_start(_redux_dir))
    registry = CacheRegistry.build()
    install_caches(registry)
    app.state.caches = registry
    http_client = httpx.AsyncClient(
        follow_redirects=True,
        limits=_build_http_limits(config),
    )
    app.state.http_client = http_client
    pool = DbPool()
    app.state.db = pool
    health = build_health_probe(config, pool, http_client)
    install_health(app, health)

    # Burndown snapshot collector (writable WAL connection with full durability triad).
    burndown_path = config.burndown_db
    burndown_store = BurndownStore(burndown_path, busy_timeout_ms=5000)
    await burndown_store.open()
    app.state.burndown_store = burndown_store

    # Metrics snapshot collector (separate WAL writer with full durability triad).
    metrics_path = config.metrics_db
    metrics_store = MetricsStore(metrics_path, busy_timeout_ms=5000)
    await metrics_store.open()
    app.state.metrics_store = metrics_store
    app.state.metrics_db_path = metrics_path  # preserved for healthz / other callers

    # Quality sampler store (third WAL writer). Bound to the LOCAL config only:
    # its loop is its one user, so app.state gets no handle.
    quality_store = QualityStore(config.quality_db, busy_timeout_ms=5000)
    await quality_store.open()

    # Every background task is created here, LAST, with nothing awaited between
    # here and the yield. Startup has no try/except, so a task created above an
    # `await ...store.open()` is stranded — still ticking against a client
    # nobody will close — if that open raises. One site also makes them read as
    # the set the teardown below cancels as a set. The samplers' gate (task
    # 5826) reads the LOCAL config, never app.state.config, for the reason task
    # 3771 binds the loops themselves to it.
    #
    # The reaper reclaims pool connections a cancelled request orphaned, which
    # httpcore itself cannot: dashboard/src/dashboard/http_pool.py states the
    # mechanism. It takes the LOCAL http_client — never app.state.http_client —
    # for the reason dashboard/src/dashboard/loops.py::metrics_loop's docstring
    # gives in full (task 3771).
    samplers = (
        (
            asyncio.create_task(loops.burndown(burndown_store, config, http_client)),
            asyncio.create_task(
                loops.metrics(metrics_store, app, pool=pool, http_client=http_client)
            ),
            asyncio.create_task(loops.quality(quality_store, config)),
        )
        if config.samplers_enabled
        else ()
    )
    reaper_task = asyncio.create_task(loops.reaper(http_client))
    background = (*samplers, reaper_task)

    yield

    try:
        for task in background:
            task.cancel()
        for task in background:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        # While http_client and pool are still open, so a live fan-out probe
        # unwinds against them rather than against closed ones.
        await health.aclose()
        # After the loops above, so THIS app's background tasks cannot
        # enqueue a fresh refresh behind this reap; before http_client.aclose()
        # below, so a cancelled refresh unwinds into a pool that still
        # exists. One
        # pass over a snapshot, not a barrier: any other caller still in
        # flight can start a bypass behind it, which is the ordinary
        # abandon-don't-cancel leak this reap narrows rather than abolishes.
        await reap_detached_refreshes()
        # After that reap, which cancels callers but not the exchanges they
        # started (mcp_client.py::_post).
        await mcp_client.cancel_inflight_exchanges()
    finally:
        await _close_each(
            burndown_store.close,
            metrics_store.close,
            quality_store.close,
            pool.close_all,
            http_client.aclose,
        )


app = FastAPI(title='Dark Factory Dashboard', lifespan=lifespan)
app.add_middleware(AssetBuildHeaders)
app.mount('/static', RevalidatingStaticFiles(directory=str(_pkg_dir / 'static')), name='static')

# Route table for the handlers extracted out of this file (task 5586). Each
# module owns its own router and declares its own literal path, so a path
# and the handler serving it stay in one file. No request path matches two
# routes in this table, so the order of these calls decides nothing.
app.include_router(api_tasks_routes.router)
app.include_router(api_health_routes.router)
app.include_router(api_merge_queue_routes.router)
app.include_router(api_burndown_routes.router)
app.include_router(api_memory_routes.router)
app.include_router(api_referent_sources_routes.router)
app.include_router(api_orchestrators_routes.router)
app.include_router(api_escalations_routes.router)
app.include_router(api_task_prose_routes.router)
app.include_router(api_invariants_routes.router)
app.include_router(api_prds_routes.router)
app.include_router(api_quality_routes.router)
app.include_router(api_memory_graphs_routes.router)
app.include_router(api_recon_routes.router)
app.include_router(api_costs_routes.router)
app.include_router(api_performance_routes.router)
app.include_router(api_curator_routes.router)
app.include_router(api_scheduler_routes.router)
app.include_router(api_load_routes.router)
app.include_router(api_memory_evals_routes.router)
app.include_router(api_write_proxy_routes.router)


# ---------------------------------------------------------------------------
# Shell routes
# ---------------------------------------------------------------------------


@app.get('/')
async def index(request: Request) -> Response:
    """Serve the React SPA entry point, carrying the asset build it boots with."""
    build = app_asset_build(request.app)
    html = (_redux_dir / 'index.html').read_text(encoding='utf-8')
    return revalidating_page(inject_page_build(html, build.on_disk() if build else None), request.headers)


@app.get('/api/health')
async def health() -> dict:
    return {'status': 'ok'}


# Tests import these helpers directly.
__all__: Sequence[str] = (
    'app',
    'lifespan',
)
