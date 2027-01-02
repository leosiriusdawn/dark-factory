"""Async aiosqlite-backed store for per-invocation cost records and account events.

Uses a persistent connection opened via open()/close() or the async context manager::

    async with CostStore(path) as store:
        await store.save_invocation(...)
        await store.save_account_event(...)
"""

from __future__ import annotations

import enum
import logging
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from shared.async_sqlite_base import AsyncSqliteBase
from shared.billing_mode import BillingMode
from shared.cgroup_placement import RESOURCE_COLUMNS, AttemptResources, resource_column_values
from shared.invocation_attempts import ATTEMPT_COLUMNS, returned_attempt_sql
from shared.sqlite_column_migration import add_column_if_missing

__all__ = ['CostStore']

logger = logging.getLogger(__name__)

# The `account_events.event_type` discriminator for server-side 5xx forensics
# (plans/server-side-api-error-handling-prd.md C4).  Single-sourced here so a
# writer, a reader and an operator's grep all agree on one spelling; importable
# by out-of-package readers (the dashboard strip) that build their own SQL.
# Deliberately NOT in __all__: shared/tests/test_public_api.py pins
# cost_store.__all__ to exactly {'CostStore'}, and this is a module-level
# constant, not part of the shared package's re-exported surface.
API_ERROR_EVENT_TYPE = 'api_error'


class CapReason(enum.StrEnum):
    """The ``invocations.capped_reason`` vocabulary: which ceiling ended a run.

    Single-sourced here beside the column it describes, and outside
    ``__all__`` for the same reason as :data:`API_ERROR_EVENT_TYPE`.
    ``BUDGET`` and ``TURNS`` are configured per-invocation ceilings
    (``shared.cli_invoke.classify_cap_kill``); ``ACCOUNT`` is an unattributed
    account usage cap (``shared.cli_invoke.invoke_with_cap_retry``).
    """

    BUDGET = 'budget'
    TURNS = 'turns'
    ACCOUNT = 'account'


@dataclass(frozen=True)
class TaskRoleUsage:
    """What one role has run and spent on one task; see :meth:`CostStore.task_role_usage`."""

    invocations: int
    cost_usd: float


# Schema without PRAGMA — pragmas are set once on the persistent connection.
_SCHEMA = """\
CREATE TABLE IF NOT EXISTS invocations (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id              TEXT NOT NULL,
    task_id             TEXT,
    project_id          TEXT NOT NULL,
    account_name        TEXT NOT NULL,
    model               TEXT NOT NULL,
    role                TEXT NOT NULL,
    cost_usd            REAL NOT NULL DEFAULT 0.0,
    input_tokens        INTEGER,
    output_tokens       INTEGER,
    cache_read_tokens   INTEGER,
    cache_create_tokens INTEGER,
    duration_ms         INTEGER NOT NULL DEFAULT 0,
    capped              INTEGER NOT NULL DEFAULT 0,
    started_at          TEXT NOT NULL,
    completed_at        TEXT NOT NULL,
    -- Added columns stay LAST, nullable or with a constant DEFAULT:
    -- see _ADDED_INVOCATION_COLUMNS.
    model_id            TEXT,
    capped_reason       TEXT,
    billing_mode        TEXT,
    resumed             INTEGER,
    session_id          TEXT,
    sysprompt_sha       TEXT,
    invocation_id       TEXT,
    attempt             INTEGER NOT NULL DEFAULT 1,
    returned            INTEGER NOT NULL DEFAULT 1,
    cgroup_capture         TEXT,
    cgroup_capture_reason  TEXT,
    cpu_usec               INTEGER,
    memory_peak_bytes      INTEGER,
    swap_peak_bytes        INTEGER,
    cpu_stall_some_usec    INTEGER,
    memory_stall_some_usec INTEGER,
    memory_stall_full_usec INTEGER,
    io_stall_some_usec     INTEGER,
    attempt_request_id     TEXT,
    cost_known             INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_inv_project
    ON invocations(project_id);

CREATE INDEX IF NOT EXISTS idx_inv_account
    ON invocations(account_name);

CREATE INDEX IF NOT EXISTS idx_inv_run
    ON invocations(run_id);

CREATE INDEX IF NOT EXISTS idx_inv_completed_at
    ON invocations(completed_at);

CREATE TABLE IF NOT EXISTS account_events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    account_name TEXT NOT NULL,
    event_type   TEXT NOT NULL,
    project_id   TEXT,
    run_id       TEXT,
    details      TEXT,
    created_at   TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_acct_evt_account
    ON account_events(account_name);

CREATE INDEX IF NOT EXISTS idx_acct_evt_type_created
    ON account_events(event_type, created_at);

CREATE INDEX IF NOT EXISTS idx_acct_evt_created
    ON account_events(created_at);
"""
# Two account_events indexes on purpose.  The composite one serves the
# type-scoped window read (`event_type='api_error'`), but SQLite's
# leading-column rule makes it unusable when event_type is omitted — and the
# type-less branch of account_events_in_window is the shared reader for the
# pre-existing cap_hit/switch/resume rows.  Without a bare created_at index
# that branch degrades to a full scan of an append-only table that grows for
# the life of the deployment.

# Columns added to `invocations` after the original 16-column schema shipped,
# in the order _migrate_invocations_columns adds them.  They must also be the
# LAST columns of _SCHEMA, in this order, so a fresh DB matches a migrated one
# (see orchestrator/src/orchestrator/run_store.py::_SCHEMA), and nullable or
# with a constant DEFAULT so ADD COLUMN never rewrites the table.
_ADDED_INVOCATION_COLUMNS: tuple[tuple[str, str], ...] = (
    ('model_id', 'TEXT'),
    ('capped_reason', 'TEXT'),
    ('billing_mode', 'TEXT'),
    ('resumed', 'INTEGER'),
    ('session_id', 'TEXT'),
    ('sysprompt_sha', 'TEXT'),
    *ATTEMPT_COLUMNS,
    *RESOURCE_COLUMNS,
    ('attempt_request_id', 'TEXT'),
    ('cost_known', 'INTEGER NOT NULL DEFAULT 1'),
)

# Applied after the column migration, not in _SCHEMA: the table of an existing
# DB lacks the column while _SCHEMA runs.
_ONE_ROW_PER_REMOTE_ATTEMPT_SQL = (
    'CREATE UNIQUE INDEX IF NOT EXISTS idx_inv_attempt_request '
    'ON invocations(attempt_request_id) WHERE attempt_request_id IS NOT NULL'
)

# The INSERT's column list: one tuple, so its placeholders cannot drift from it.
_INVOCATION_INSERT_COLUMNS: tuple[str, ...] = (
    'run_id', 'task_id', 'project_id', 'account_name', 'model', 'role',
    'cost_usd', 'input_tokens', 'output_tokens', 'cache_read_tokens',
    'cache_create_tokens', 'duration_ms', 'capped', 'started_at', 'completed_at',
    *(column for column, _ in _ADDED_INVOCATION_COLUMNS),
)
_INVOCATION_INSERT_SQL = (
    f'INSERT INTO invocations ({", ".join(_INVOCATION_INSERT_COLUMNS)}) '
    f'VALUES ({", ".join("?" * len(_INVOCATION_INSERT_COLUMNS))}) '
    'ON CONFLICT(attempt_request_id) WHERE attempt_request_id IS NOT NULL '
    'DO UPDATE SET returned = MAX(returned, excluded.returned)'
)


def _checked_cap_reason(*, capped: bool, capped_reason: str | None) -> CapReason | None:
    """Return *capped_reason* as a :class:`CapReason`, enforcing that it agrees
    with *capped*.

    The ``invocations`` row invariant is ``capped == (capped_reason IS NOT
    NULL)``.  A pair that breaks it, or a reason outside the vocabulary, raises
    ValueError instead of persisting a row that contradicts itself.  Callers
    that predate ``capped_reason`` pass ``capped=False`` alone, which agrees.
    """
    reason = None if capped_reason is None else CapReason(capped_reason)
    if capped != (reason is not None):
        raise ValueError(
            f'invocations row would contradict itself: capped={capped!r} but '
            f'capped_reason={capped_reason!r}; capped must equal '
            f'capped_reason is not None'
        )
    return reason


def _checked_attempt(*, invocation_id: str | None, attempt: int, returned: bool) -> None:
    """Refuse attempt fields that contradict each other.

    ``attempt`` is an int >= 1, ``returned`` is a bool and ``invocation_id``
    is None or non-empty.  ``returned`` must be a real bool because every
    reader keeps ``returned = 1``: a truthy 2 would pass as returned here and
    be stored as a row no reader counts.  A None id means an unlinked
    single-shot call, so it implies ``attempt == 1`` and ``returned``: a
    discarded or later attempt only exists inside an identified call.  A row
    that breaks this raises ValueError naming the values, instead of
    persisting.
    """
    if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 1:
        raise ValueError(
            f'invocations row would carry an invalid attempt: attempt={attempt!r}; '
            'attempt must be an int >= 1'
        )
    if not isinstance(returned, bool):
        raise ValueError(
            f'invocations row would carry an invalid flag: returned={returned!r}; '
            'returned must be a bool'
        )
    if invocation_id is not None and not (isinstance(invocation_id, str) and invocation_id):
        raise ValueError(
            f'invocations row would carry an invalid id: invocation_id={invocation_id!r}; '
            'invocation_id must be None or a non-empty str'
        )
    if invocation_id is None and (attempt != 1 or not returned):
        raise ValueError(
            'invocations row would contradict itself: invocation_id=None with '
            f'attempt={attempt!r}, returned={returned!r}; an attempt other than a '
            'returned first one needs an invocation_id linking it to its call'
        )


def _checked_charge(
    *, attempt_request_id: str | None, cost_known: bool, cost_usd: float,
) -> None:
    """Refuse a receipt that names no attempt, and an unknown cost that carries a value."""
    if attempt_request_id is not None and not attempt_request_id:
        raise ValueError(
            f'invocations row would carry an invalid receipt: attempt_request_id='
            f'{attempt_request_id!r}; it must be None or a non-empty str'
        )
    if not cost_known and cost_usd != 0.0:
        raise ValueError(
            f'invocations row would contradict itself: cost_known={cost_known!r} with '
            f'cost_usd={cost_usd!r}; an unknown cost is stored as 0.0'
        )


def _inclusive_end_bound(end_iso: str) -> str:
    """Widen a whole-second upper bound so it covers that entire second.

    ``created_at`` is compared as a STRING — SQLite ``BETWEEN`` over ISO-8601
    text — and ``datetime.isoformat()`` emits microseconds only when they are
    non-zero.  So a row stored at ``2026-07-31T23:59:59.500000+00:00`` sorts
    AFTER a bound of ``2026-07-31T23:59:59+00:00``: past the shared prefix,
    ``'.'`` (0x2E) beats ``'+'`` (0x2B).  A caller who floors their upper
    bound to the second therefore loses every sub-second row inside it, and on
    the forensics read path a dropped row is exactly the 5xx an operator went
    looking for.

    Widening a fraction-less bound to ``.999999`` makes "inclusive at both
    ends" true at the granularity the bound is actually spelled at.  A bound
    that already carries microseconds is returned untouched — it is exact and
    the caller meant it.

    The widen is applied only when ``end_iso`` round-trips through
    ``datetime.isoformat()`` unchanged, i.e. it is a canonical, fraction-less
    timestamp.  A date-only (``2026-07-31``) or ``Z``-suffixed bound is left
    alone rather than silently reinterpreted: those spellings do not compare
    correctly against stored ``isoformat()`` values in the first place, and
    inventing a different window would hide that from the caller.

    An unparseable bound is passed through verbatim AND logged at WARNING: a
    read path must not refuse the query over a bound it cannot normalise, but
    the caller's malformed input must not vanish silently either.
    """
    try:
        parsed = datetime.fromisoformat(end_iso)
    except ValueError:
        logger.warning(
            'account_events_in_window: upper bound %r is not ISO-8601 — using it verbatim; '
            'sub-second rows in the final second may be excluded',
            end_iso,
        )
        return end_iso
    if parsed.microsecond or parsed.isoformat() != end_iso:
        return end_iso
    return parsed.replace(microsecond=999999).isoformat()


class CostStore(AsyncSqliteBase):
    """Persistent-connection SQLite writer for cost records and account events.

    Lifecycle::

        store = CostStore(path)
        await store.open()
        try:
            await store.save_invocation(...)
        finally:
            await store.close()

    Or via async context manager::

        async with CostStore(path) as store:
            await store.save_invocation(...)

    The store shares runs.db with synchronous writers on the event-loop thread
    (``orchestrator/src/orchestrator/run_store.py::RunStore``), so no write may
    hold a transaction while waiting for the loop: the connection is
    autocommit and every write is one statement.  See
    ``shared/tests/test_cost_store.py::TestNoWriteTransactionOutlivesItsStatement``.
    """

    def __init__(self, db_path: Path) -> None:
        super().__init__(db_path, busy_timeout_ms=30000, autocommit=True)

    @property
    def _schema(self) -> str:
        return _SCHEMA

    # -- lifecycle ------------------------------------------------------------

    async def open(self) -> None:
        """Open, then bring an existing DB up to the current column set.

        :data:`_SCHEMA` is applied with ``CREATE TABLE IF NOT EXISTS``, so an
        ``invocations`` table created before task 4826 never gains ``model_id``
        or ``capped_reason`` from the DDL edit alone — and the widened INSERT
        in :meth:`save_invocation` would then fail on the first invocation
        after deploy.  Migrating here, before any caller can write, is what
        keeps a writer from ever meeting an un-migrated table.

        Closes the connection on failure so a half-open store is never left
        behind.  Safe because ``AsyncSqliteBase.open()`` releases
        ``_lifecycle_lock`` before returning and assigns ``_conn`` only on
        success, so ``close()`` here neither deadlocks nor races.
        """
        await super().open()
        try:
            await self._migrate_invocations_columns()
            await self._execute(_ONE_ROW_PER_REMOTE_ATTEMPT_SQL, ())
        except BaseException:
            await self.close()
            raise

    async def _migrate_invocations_columns(self) -> None:
        """Add any :data:`_ADDED_INVOCATION_COLUMNS` an existing table lacks.

        Additive only: one ``ALTER TABLE ... ADD COLUMN`` per missing column.
        Idempotent, and a no-op on a fresh DB.  Pre-existing rows read NULL for
        the new nullable columns, meaning "not recorded", and 1 for
        ``attempt`` and ``returned`` (each was its call's only attempt) and for
        ``cost_known``.  No ``PRAGMA user_version``
        ladder, per the rule in ``shared/src/shared/sqlite_column_migration.py``.
        Each ALTER commits itself on the autocommit connection.
        """
        conn = self._require_conn()
        for column, ddl in _ADDED_INVOCATION_COLUMNS:
            if await add_column_if_missing(conn, 'invocations', column, ddl):
                logger.info('CostStore: added invocations.%s (%s)', column, ddl)

    # -- internal helpers -----------------------------------------------------

    async def _execute(self, sql: str, params: tuple[Any, ...]) -> None:
        """Execute one statement, committed by the autocommit connection in the same worker-thread hop."""
        await self._require_conn().execute(sql, params)

    # -- public write API -----------------------------------------------------

    async def save_invocation(
        self,
        *,
        run_id: str,
        task_id: str | None,
        project_id: str,
        account_name: str,
        model: str,
        role: str,
        cost_usd: float,
        input_tokens: int | None,
        output_tokens: int | None,
        cache_read_tokens: int | None,
        cache_create_tokens: int | None,
        duration_ms: int,
        capped: bool,
        started_at: str,
        completed_at: str,
        model_id: str | None = None,
        capped_reason: CapReason | None = None,
        billing_mode: BillingMode | None = None,
        resumed: bool | None = None,
        session_id: str | None = None,
        sysprompt_sha: str | None = None,
        invocation_id: str | None = None,
        attempt: int = 1,
        returned: bool = True,
        resources: AttemptResources | None = None,
        attempt_request_id: str | None = None,
        cost_known: bool = True,
    ) -> None:
        """Insert one row into the invocations table: one attempt of one invocation.

        ``model`` is the caller's routing lineage ALIAS ('opus', 'sonnet') and
        stays that way, so existing ``GROUP BY model`` consumers are
        unaffected.  ``model_id`` is the exact version the CLI actually served
        ('claude-opus-5'), or None when it could not be determined — for a
        non-Claude backend, which writes no transcript to read it from, or for
        a run whose transcript was unavailable.

        ``capped`` means "ended by a ceiling" and ``capped_reason`` names which
        one, or is None when the run was not capped.  ``capped`` must equal
        ``capped_reason is not None``; see :func:`_checked_cap_reason`.

        ``billing_mode`` is the declared billing narrowed to pool when the
        claude child env carries no direct key
        (``shared/src/shared/billing_mode.py::invocation_billing_mode``), so a
        key-carrying env under a declared pool is recorded pool; None when the
        writer did not record it.  A value outside the vocabulary raises
        ValueError.

        ``resumed`` is whether the attempt was dispatched with ``--resume``;
        None when the writer did not record it.

        ``session_id`` is the session the CLI reported for the attempt; None
        (an empty id included) when none was reported or it was not recorded.

        ``sysprompt_sha`` is
        ``shared/src/shared/sysprompt_digest.py::sysprompt_sha`` of the
        system-prompt bytes the attempt sent, after any backend composition
        such as ``claude_md_in_system_prompt``; None when not recorded.

        ``invocation_id`` links the attempts of one call; None for an unlinked
        single-shot call.

        ``attempt`` numbers the attempt within its call, from 1.

        ``returned`` is whether the caller got this attempt's result; a
        discarded attempt was still spent.  Sum readers add every attempt and
        count readers count only returned rows
        (``shared/src/shared/invocation_attempts.py``).  The three must agree;
        see :func:`_checked_attempt`.

        ``resources`` is this attempt's C5 cgroup reading, stored in the nine
        resource columns (vocabulary: ``shared/src/shared/cgroup_placement.py``).
        None stores NULLs, meaning no placement was attempted (fused-memory's
        rows, for example).  A value that is not an ``AttemptResources``
        raises TypeError before anything is inserted.

        ``attempt_request_id`` is the request id of the journaled attempt on
        another machine that was spent, and the receipt of its charge; None
        for a run on this machine.  One row exists per request id: a later
        write of the same one only raises ``returned`` and keeps every other
        column, so the first writer's cost stands.

        ``cost_known`` is False when nobody can say what the attempt spent.
        ``cost_usd`` must then be 0.0, which alone would read as a measured
        zero.  See :func:`_checked_charge`.
        """
        reason = _checked_cap_reason(capped=capped, capped_reason=capped_reason)
        _checked_attempt(invocation_id=invocation_id, attempt=attempt, returned=returned)
        _checked_charge(
            attempt_request_id=attempt_request_id, cost_known=cost_known, cost_usd=cost_usd,
        )
        billing = None if billing_mode is None else BillingMode(billing_mode)
        resource_values = resource_column_values(resources)
        await self._execute(
            _INVOCATION_INSERT_SQL,
            (
                run_id,
                task_id,
                project_id,
                account_name,
                model,
                role,
                cost_usd,
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_create_tokens,
                duration_ms,
                int(capped),
                started_at,
                completed_at,
                model_id,
                reason,
                billing,
                None if resumed is None else int(resumed),
                session_id or None,
                sysprompt_sha,
                invocation_id,
                attempt,
                int(returned),
                *resource_values,
                attempt_request_id,
                int(cost_known),
            ),
        )

    async def mark_attempt_returned(self, *, invocation_id: str, attempt: int) -> None:
        """Mark an already-written attempt of *invocation_id* as the returned one.

        For a call whose last attempt was written ``returned=False``, because a
        retry was decided, and whose retry was then declined: the caller gets
        that attempt's result after all.  A missing row is left missing.
        """
        await self._execute(
            'UPDATE invocations SET returned = 1 WHERE invocation_id = ? AND attempt = ?',
            (invocation_id, attempt),
        )

    # -- public read API ------------------------------------------------------

    async def attempt_is_charged(self, attempt_request_id: str) -> bool:
        """Whether a cost row holds *attempt_request_id*, whoever wrote it."""
        rows = await self._require_conn().execute_fetchall(
            'SELECT 1 FROM invocations WHERE attempt_request_id = ?', (attempt_request_id,),
        )
        return bool(list(rows))

    async def cost_totals_in_window(
        self,
        start_iso: str,
        end_iso: str,
    ) -> tuple[float, float]:
        """Return ``(total_usd, watcher_usd)`` for invocations completed in ``[start_iso, end_iso]``.

        Uses a single SELECT with conditional aggregation so the invocations
        table is scanned exactly once.  The ``%watcher%`` LIKE pattern is
        hardcoded here — this method always returns the watcher split (total,
        watcher) rather than a generic aggregation.

        The window is **inclusive** at both ends (SQLite ``BETWEEN``).  For
        trailing-24h callers, pass ``end_iso = datetime.now(UTC).isoformat()``
        — any invocations whose ``completed_at`` is written after that snapshot
        are silently excluded, which is acceptable for a fail-open cost guard.

        Sub-second caveat: ``BETWEEN`` compares ISO-8601 STRINGS, so a
        fraction-less ``end_iso`` (``...T23:59:59+00:00``) excludes rows
        stamped inside that second (``...T23:59:59.5+00:00``) — ``'.'`` sorts
        after ``'+'``.  Bounds taken from ``datetime.now(UTC).isoformat()``
        carry microseconds and are unaffected; floor-to-the-second bounds are
        not.  This method deliberately does NOT normalise (unlike
        :meth:`account_events_in_window`): it feeds the cost guard, whose
        behaviour under load is not worth perturbing for a sub-second edge.

        Returns:
            (total_usd, watcher_usd): total cost across all roles, and the
            subset matching ``role LIKE '%watcher%'``.  Both values are 0.0
            when the window contains no rows.

        Raises:
            RuntimeError: if the store has not been opened (via ``_require_conn()``).
        """
        conn = self._require_conn()
        async with conn.execute(
            'SELECT '
            '  COALESCE(SUM(cost_usd), 0.0), '
            '  COALESCE(SUM(CASE WHEN role LIKE ? THEN cost_usd END), 0.0) '
            'FROM invocations '
            'WHERE completed_at BETWEEN ? AND ?',
            ('%watcher%', start_iso, end_iso),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return (0.0, 0.0)
        return (float(row[0]), float(row[1]))

    async def model_cost_in_window(
        self,
        model: str,
        start_iso: str,
        end_iso: str,
    ) -> float:
        """Return total ``cost_usd`` for ``model`` completed in ``[start_iso, end_iso]``.

        Uses a single SELECT so the invocations table is scanned exactly once.
        The window is **inclusive** at both ends (SQLite ``BETWEEN``), matching
        :meth:`cost_totals_in_window` — including its sub-second caveat: a
        fraction-less ``end_iso`` excludes rows stamped inside that second.

        Returns:
            Total cost for ``model`` in the window; 0.0 when no rows match.

        Raises:
            RuntimeError: if the store has not been opened (via ``_require_conn()``).
        """
        conn = self._require_conn()
        async with conn.execute(
            'SELECT COALESCE(SUM(cost_usd), 0.0) '
            'FROM invocations '
            'WHERE model = ? AND completed_at BETWEEN ? AND ?',
            (model, start_iso, end_iso),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return 0.0
        return float(row[0])

    async def cost_by_task_in_window(
        self,
        billing_mode: BillingMode,
        start_iso: str,
        end_iso: str,
    ) -> dict[str | None, float]:
        """Return ``{task_id: cost_usd}`` for *billing_mode* rows completed in ``[start_iso, end_iso]``.

        A task-less row sums under the ``None`` key.  Rows whose mode was not
        recorded (NULL) match no mode.  The window is **inclusive** at both
        ends, with the sub-second caveat of :meth:`cost_totals_in_window`.

        Raises:
            RuntimeError: if the store has not been opened (via ``_require_conn()``).
        """
        conn = self._require_conn()
        async with conn.execute(
            'SELECT task_id, SUM(cost_usd) '
            'FROM invocations '
            'WHERE billing_mode = ? AND completed_at BETWEEN ? AND ? '
            'GROUP BY task_id',
            (BillingMode(billing_mode).value, start_iso, end_iso),
        ) as cur:
            rows = await cur.fetchall()
        return {task_id: float(cost) for task_id, cost in rows}

    async def task_invocation_cost(
        self,
        project_id: str,
        task_id: str,
        *,
        since: datetime | None = None,
    ) -> float:
        """One task's production spend; see :meth:`tasks_invocation_cost`."""
        return await self.tasks_invocation_cost(project_id, (task_id,), since=since)

    async def tasks_invocation_cost(
        self,
        project_id: str,
        task_ids: Collection[str],
        *,
        since: datetime | None = None,
    ) -> float:
        """Summed production spend of *task_ids* in one query: the single reader of per-task cost.

        *since*, when given, is an inclusive aware lower bound on ``completed_at``
        (live-shadow PRD S1). Raises ``TypeError`` when *task_ids* is a bare
        ``str``, ``ValueError`` on a naive *since* and ``RuntimeError`` when the
        store is not open.
        """
        if isinstance(task_ids, str):
            raise TypeError(
                f'tasks_invocation_cost: task_ids must be a collection of ids, not a str '
                f'(got {task_ids!r})'
            )
        if since is not None and since.utcoffset() is None:
            raise ValueError(f'tasks_invocation_cost: since must be timezone-aware (got {since!r})')
        ids = tuple(task_ids)
        sql = (
            'SELECT COALESCE(SUM(cost_usd), 0.0) FROM invocations '
            f'WHERE project_id = ? AND task_id IN ({", ".join("?" for _ in ids)})'
        )
        params: tuple[Any, ...] = (project_id, *ids)
        if since is not None:
            sql += ' AND completed_at >= ?'
            params += (since.astimezone(UTC).isoformat(),)
        conn = self._require_conn()
        async with conn.execute(sql, params) as cur:
            row = await cur.fetchone()
        if row is None:
            return 0.0
        return float(row[0])

    async def task_role_usage(
        self,
        project_id: str,
        task_id: str,
        role: str,
        *,
        count_since: datetime,
        cost_since: datetime | None,
    ) -> TaskRoleUsage:
        """One role's usage on one task: its invocations since *count_since*, its spend since *cost_since*.

        An invocation counts once, by its returned attempt, and the spend sums
        every attempt (``shared/src/shared/invocation_attempts.py``). Both
        bounds are inclusive and aware; ``cost_since=None`` sums the task's
        lifetime. *cost_since* must not be later than *count_since*, because
        one row bound serves both figures. Raises ``ValueError`` on a naive or
        misordered bound and ``RuntimeError`` when the store is not open.
        """
        for name, bound in (('count_since', count_since), ('cost_since', cost_since)):
            if bound is not None and bound.utcoffset() is None:
                raise ValueError(f'task_role_usage: {name} must be timezone-aware (got {bound!r})')
        if cost_since is not None and cost_since > count_since:
            raise ValueError(
                f'task_role_usage: cost_since must not be later than count_since '
                f'(got {cost_since!r} > {count_since!r})'
            )
        conn = self._require_conn()
        returned = await returned_attempt_sql(conn)
        sql = (
            'SELECT '
            f'  COALESCE(SUM(CASE WHEN completed_at >= ? AND {returned} THEN 1 ELSE 0 END), 0), '
            '  COALESCE(SUM(cost_usd), 0.0) '
            'FROM invocations '
            'WHERE project_id = ? AND task_id = ? AND role = ?'
        )
        params: tuple[Any, ...] = (
            count_since.astimezone(UTC).isoformat(), project_id, task_id, role,
        )
        if cost_since is not None:
            sql += ' AND completed_at >= ?'
            params += (cost_since.astimezone(UTC).isoformat(),)
        async with conn.execute(sql, params) as cur:
            row = await cur.fetchone()
        if row is None:
            return TaskRoleUsage(invocations=0, cost_usd=0.0)
        return TaskRoleUsage(invocations=int(row[0]), cost_usd=float(row[1]))

    async def account_events_in_window(
        self,
        start_iso: str,
        end_iso: str,
        *,
        event_type: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return account_events created in ``[start_iso, end_iso]``, oldest first.

        The CostStore read path for ``api_error`` forensics
        (``plans/server-side-api-error-handling-prd.md`` C4): an outage is
        reconstructed from this row stream, so ordering is by ``created_at``
        ascending rather than insertion order.

        Note on consumers, so nobody reads a claim this layer cannot make:
        today's only callers are this package's tests and any future
        CostStore-holding reader.  The dashboard reads ``account_events``
        through its own aiosqlite connections and raw SQL
        (``dashboard/data/costs.py``, ``dashboard/data/cap_history.py``) and
        has NOT been repointed here — consolidating those onto this method is
        out of this task's lock scope and filed as follow-up work.

        The window is **inclusive** at both ends (SQLite ``BETWEEN``), matching
        :meth:`cost_totals_in_window` and :meth:`model_cost_in_window`.  Unlike
        those two, the upper bound is normalised by :func:`_inclusive_end_bound`
        first, so a whole-second ``end_iso`` also covers the sub-second rows
        inside that second — see that function for why string comparison
        otherwise drops them.

        Args:
            start_iso: Inclusive lower bound on ``created_at``.  NOT normalised:
                a fraction-less lower bound already sorts before every
                sub-second row in its second, so it is inclusive as spelled.
            end_iso: Inclusive upper bound on ``created_at``, widened to the end
                of its second when it carries no fractional part.
            event_type: When given, restrict to that one type (e.g.
                ``'api_error'``).  When None, every type in the window is
                returned — the pre-existing ``cap_hit``/``switch``/``resume``
                rows share this reader rather than needing a second method.

        Returns:
            One dict per row, keyed by column name (``account_name``,
            ``event_type``, ``project_id``, ``run_id``, ``details``,
            ``created_at``); ``[]`` when the window contains no rows.
            ``details`` is returned as the raw stored string — decoding the
            JSON is the caller's business.

        Raises:
            RuntimeError: if the store has not been opened (via ``_require_conn()``).
                A closed store must not read as a quiet empty window: that would
                render a healthy dashboard strip during an outage.
        """
        conn = self._require_conn()
        sql = (
            'SELECT account_name, event_type, project_id, run_id, details, created_at '
            'FROM account_events '
            'WHERE created_at BETWEEN ? AND ?'
        )
        params: tuple[Any, ...] = (start_iso, _inclusive_end_bound(end_iso))
        if event_type is not None:
            sql += ' AND event_type = ?'
            params += (event_type,)
        sql += ' ORDER BY created_at ASC'
        async with conn.execute(sql, params) as cur:
            rows = await cur.fetchall()
        return [
            {
                'account_name': row[0],
                'event_type': row[1],
                'project_id': row[2],
                'run_id': row[3],
                'details': row[4],
                'created_at': row[5],
            }
            for row in rows
        ]

    # -- public write API: account events --------------------------------------

    async def save_account_event(
        self,
        *,
        account_name: str,
        event_type: str,
        project_id: str | None,
        run_id: str | None,
        details: str | None,
        created_at: str,
    ) -> None:
        """Insert one row into the account_events table."""
        await self._execute(
            'INSERT INTO account_events '
            '(account_name, event_type, project_id, run_id, details, created_at) '
            'VALUES (?, ?, ?, ?, ?, ?)',
            (account_name, event_type, project_id, run_id, details, created_at),
        )

    async def save_api_error_event(
        self,
        *,
        account_name: str,
        project_id: str | None,
        run_id: str | None,
        details: str | None,
        created_at: str,
    ) -> None:
        """Insert one ``api_error`` account event (server-side 5xx forensics).

        Typed wrapper over :meth:`save_account_event` for
        ``plans/server-side-api-error-handling-prd.md`` contract C4 (task mu):
        ``ApiHealthGate`` emits one row per ServerError report so a trip is
        reconstructable from the row stream alone.

        The event_type is the module-level :data:`API_ERROR_EVENT_TYPE`
        constant — the single source for the discriminator the gate writes,
        the dashboard provider-health strip queries, and operators grep for.
        The constant (not this wrapper) is what out-of-package readers building
        their own SQL should import; the wrapper additionally spares gate-side
        callers from passing ``event_type`` at all, so a typo cannot fork the
        row stream into two silently-disjoint types.

        The sibling types (``cap_hit``/``switch``/``resume``) are still written
        as inline literals by ``UsageGate._write_cost_event``; giving them the
        same treatment means editing ``orchestrator/`` and is out of this
        task's lock scope.

        ``details`` is a JSON blob (HTTP status, task_id, role, post-report
        state and window stats); it is opaque to this layer.
        """
        await self.save_account_event(
            account_name=account_name,
            event_type=API_ERROR_EVENT_TYPE,
            project_id=project_id,
            run_id=run_id,
            details=details,
            created_at=created_at,
        )
