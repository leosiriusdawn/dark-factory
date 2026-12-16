"""Which runs.db ``invocations`` row stands for an invocation: the attempt it returned.

Since S20 ζ the table holds one row per attempt. ``invocation_id`` links the
attempts of one call, ``attempt`` numbers them from 1, and ``returned`` marks
the one whose result the caller got. A reader that SUMS cost adds every row,
because a discarded attempt was still spent. A reader that COUNTS invocations,
or treats a row as "the invocation", keeps only ``returned = 1``.

Readers get that filter here, never spelled inline. The dashboard, the scripts
and quality_series open stores they cannot migrate, and a bare
``returned = 1`` against a table older than the column raises "no such
column". Such a table holds only returned attempts, so there the predicate is
the always-true literal ``1``. The ``DEFAULT 1`` in :data:`ATTEMPT_COLUMNS`
makes a migrated legacy row read the same way. Rationale:
``plans/review-all-s20-cli-invocation-and-usage-gate-prd.md`` D6 and C7.

The rows of one invocation share :func:`invocation_key_expression`'s key.
A row with no ``invocation_id`` is its own one-attempt invocation. A reader
that reports an invocation's cost sums over the key, for example
``SUM(cost_usd) OVER (PARTITION BY <key>)``, then keeps the returned row.

Stdlib-only at module level: ``shared.quality_series.rows`` is a pure-stdlib
leaf and imports this.
"""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Collection
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import aiosqlite

__all__ = [
    'ATTEMPT_COLUMNS',
    'invocation_key_expression',
    'invocation_key_sql',
    'invocation_key_sql_sync',
    'returned_attempt_predicate',
    'returned_attempt_sql',
    'returned_attempt_sql_sync',
]

#: The three per-attempt columns, in table order, with their ADD COLUMN tails.
ATTEMPT_COLUMNS: tuple[tuple[str, str], ...] = (
    ('invocation_id', 'TEXT'),
    ('attempt', 'INTEGER NOT NULL DEFAULT 1'),
    ('returned', 'INTEGER NOT NULL DEFAULT 1'),
)

_IDENTIFIER = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')

_COLUMNS_SQL = "SELECT name FROM pragma_table_info('invocations')"

# The predicate on a table with no ``returned`` column: every row is its
# invocation's only, returned attempt.
_EVERY_ROW = '1'


def _checked_alias(alias: str | None) -> str:
    """Return the column prefix for *alias*: ``'alias.'``, or ``''`` for None.

    *alias* must be a bare SQL identifier, because it is interpolated.
    """
    if alias is None:
        return ''
    if not _IDENTIFIER.fullmatch(alias):
        raise ValueError(
            f'alias {alias!r} is not a bare SQL identifier ({_IDENTIFIER.pattern}); '
            'it is interpolated into invocation_attempts SQL'
        )
    return f'{alias}.'


def returned_attempt_predicate(columns: Collection[str], *, alias: str | None = None) -> str:
    """Return the SQL boolean that keeps an invocation's returned attempt.

    ``columns`` are the ``invocations`` table's column names. The result is
    ``'[alias.]returned = 1'``, or ``'1'`` when ``returned`` is not among
    them. It is usable in WHERE, in CASE WHEN and as a SELECT expression.
    ``alias`` must be a bare SQL identifier, because it is interpolated.
    """
    prefix = _checked_alias(alias)
    if 'returned' not in columns:
        return _EVERY_ROW
    return f'{prefix}returned = 1'


def invocation_key_expression(columns: Collection[str], *, alias: str | None = None) -> str:
    """Return the SQL expression that is equal across one invocation's attempts.

    ``columns`` are the ``invocations`` table's column names. With an
    ``invocation_id`` column the key is ``'inv:' || invocation_id``, or
    ``'row:' || id`` where that is NULL; without one it is ``'row:' || id``,
    every row its own invocation. The two prefixes keep a row id from ever
    equalling an invocation id. ``alias`` must be a bare SQL identifier.
    """
    prefix = _checked_alias(alias)
    row_key = f"'row:' || {prefix}id"
    if 'invocation_id' not in columns:
        return row_key
    return (
        f'CASE WHEN {prefix}invocation_id IS NULL THEN {row_key} '
        f"ELSE 'inv:' || {prefix}invocation_id END"
    )


def returned_attempt_sql_sync(conn: sqlite3.Connection, *, alias: str | None = None) -> str:
    """Probe ``conn``'s ``invocations`` table and return its returned-attempt predicate."""
    columns = {row[0] for row in conn.execute(_COLUMNS_SQL).fetchall()}
    return returned_attempt_predicate(columns, alias=alias)


def invocation_key_sql_sync(conn: sqlite3.Connection, *, alias: str | None = None) -> str:
    """Probe ``conn``'s ``invocations`` table and return its invocation key."""
    columns = {row[0] for row in conn.execute(_COLUMNS_SQL).fetchall()}
    return invocation_key_expression(columns, alias=alias)


async def returned_attempt_sql(db: aiosqlite.Connection, *, alias: str | None = None) -> str:
    """Async twin of :func:`returned_attempt_sql_sync`; same contract."""
    columns = {row[0] for row in await db.execute_fetchall(_COLUMNS_SQL)}
    return returned_attempt_predicate(columns, alias=alias)


async def invocation_key_sql(db: aiosqlite.Connection, *, alias: str | None = None) -> str:
    """Async twin of :func:`invocation_key_sql_sync`; same contract."""
    columns = {row[0] for row in await db.execute_fetchall(_COLUMNS_SQL)}
    return invocation_key_expression(columns, alias=alias)
