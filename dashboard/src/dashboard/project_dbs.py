"""Resolve the per-project SQLite connections a consumer needs.

The dashboard reads the same store out of every project it knows about. These
helpers map ``DashboardConfig.all_project_roots`` to per-root paths through a
locator, a function of the root: ``shared.project_layout.runs_db`` for the run
ledger, ``dashboard.config.burndown_db_of`` for the dashboard's own
``burndown.db``, so a store's path has one home. ``_cost_sources`` adds the
fused-memory curator's own invocation ledger, which lives outside any project
tree, to the cost view's runs.db list.

This is its own module rather than part of ``app.py`` because its callers
land on both sides of the route/loop boundary:
``_project_scoped_dbs_labeled`` is called by ``loops.py::_metrics_loop``
*and* ``api/merge_queue.py::api_merge_queue``, and ``_project_scoped_dbs``
by ``_cost_dbs`` (whose callers stay in ``app.py``) *and* ``_burndown_dbs``
(whose caller moved to ``api/burndown.py``). Importing back into ``app.py``
for these would be a circular import.

A missing DB file is not an error here: ``DbPool.get`` yields ``None`` for
it, so a consumer fans out over whatever exists and a project that has not
produced a given DB yet simply contributes nothing. ``DbPool.get`` yields the
same ``None`` for a file it cannot open, so a consumer that must tell the two
apart asks ``roots_without_file`` which roots have no file at all.

These seven names are this module's entire interface: the ``StoreLocator``
type, five connection helpers and ``roots_without_file``. The connection helpers carry a leading underscore
from when they were private to ``app.py``. Read their underscore as
vestigial, not as a private-use signal — the move that created this module
was a pure extraction, with renaming outside its scope.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import aiosqlite
from shared.project_layout import runs_db

from dashboard.config import DashboardConfig, burndown_db_of
from dashboard.data.db import DbPool

StoreLocator = Callable[[Path], Path]
"""A store's path as a function of a project root, e.g. ``shared.project_layout.runs_db``."""


async def _project_scoped_dbs(
    config: DashboardConfig,
    pool: DbPool,
    locate: StoreLocator,
) -> list[aiosqlite.Connection | None]:
    """Return DB connections for the store *locate* finds, across all known roots."""
    return [await pool.get(locate(root)) for root in config.all_project_roots]


async def _project_scoped_dbs_labeled(
    config: DashboardConfig,
    pool: DbPool,
    locate: StoreLocator,
) -> list[tuple[str, aiosqlite.Connection | None]]:
    """Return labeled (str(root), connection|None) pairs for *locate*'s store across all known roots."""
    return [(str(root), await pool.get(locate(root))) for root in config.all_project_roots]


def roots_without_file(config: DashboardConfig, locate: StoreLocator) -> frozenset[str]:
    """The ``str(root)`` labels of every known project root with no file where *locate* points."""
    return frozenset(str(root) for root in config.all_project_roots if not locate(root).exists())


async def _cost_dbs(
    config: DashboardConfig,
    pool: DbPool,
) -> list[aiosqlite.Connection | None]:
    """Connections for all known project runs.db files (costs and performance)."""
    return await _project_scoped_dbs(config, pool, runs_db)


async def _cost_sources(
    config: DashboardConfig,
    pool: DbPool,
) -> list[aiosqlite.Connection | None]:
    """Every invocation ledger the cost view reads: each project's runs.db plus the fused-memory curator's."""
    return [*await _cost_dbs(config, pool), await pool.get(config.curator_events_db)]


async def _burndown_dbs(
    config: DashboardConfig,
    pool: DbPool,
) -> list[aiosqlite.Connection | None]:
    """Connections for all known project burndown.db files."""
    return await _project_scoped_dbs(config, pool, burndown_db_of)
