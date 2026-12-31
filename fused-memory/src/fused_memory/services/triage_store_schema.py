"""The schema of ``write_triage.db``: its tables, its version, and how an older file reaches it.

``services/triage_store.py`` calls :func:`ensure_schema` once, inside the write
unit that opens the file. The upgrade steps only add tables and columns, so an
upgraded file keeps every record it held.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from datetime import UTC, datetime

import aiosqlite

SCHEMA_VERSION = 5

#: What version 5 adds: ids, counts and durations, never note text (task 15666).
_V5_STATEMENTS: tuple[str, ...] = (
    # Checked once against the live stores after a separation settled; the first check stands.
    """CREATE TABLE separation_checks (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        duplicate INTEGER NOT NULL,
        readable INTEGER,
        checked_at TEXT NOT NULL,
        PRIMARY KEY (write_key, lifetime)
    )""",
    """CREATE TABLE latency_samples (
        kind TEXT NOT NULL,
        at TEXT NOT NULL,
        ms REAL NOT NULL
    )""",
    'CREATE INDEX latency_samples_by_kind ON latency_samples (kind, at)',
    # The largest overdue-repair count sampled on each UTC day of an epoch.
    """CREATE TABLE overdue_repair_days (
        epoch_id TEXT NOT NULL,
        day TEXT NOT NULL,
        overdue INTEGER NOT NULL,
        sampled_at TEXT NOT NULL,
        PRIMARY KEY (epoch_id, day)
    )""",
)

#: The current schema, one statement each, so creating it runs inside one transaction.
_DDL: tuple[str, ...] = (
    # A consumed release never re-arms: kept apart from everything purge or erase touches.
    """CREATE TABLE consumed_releases (
        release_id TEXT PRIMARY KEY,
        epoch_id TEXT NOT NULL,
        consumed_at TEXT NOT NULL
    )""",
    """CREATE TABLE epochs (
        seq INTEGER PRIMARY KEY,
        epoch_id TEXT NOT NULL UNIQUE,
        phase TEXT NOT NULL,
        version INTEGER NOT NULL,
        routing_salt TEXT NOT NULL,
        policy_digest TEXT NOT NULL,
        release_id TEXT NOT NULL,
        phase_started_at TEXT NOT NULL,
        armed_at TEXT NOT NULL,
        live INTEGER NOT NULL
    )""",
    # At most one epoch is live, whatever a code path forgets to check.
    'CREATE UNIQUE INDEX epochs_one_live ON epochs (live) WHERE live = 1',
    """CREATE TABLE transitions (
        epoch_id TEXT NOT NULL,
        version INTEGER NOT NULL,
        from_phase TEXT NOT NULL,
        to_phase TEXT NOT NULL,
        cause TEXT NOT NULL,
        at TEXT NOT NULL,
        report_id TEXT,
        PRIMARY KEY (epoch_id, version)
    )""",
    """CREATE TABLE reports (
        report_id TEXT PRIMARY KEY,
        epoch_id TEXT NOT NULL,
        version INTEGER NOT NULL,
        metrics_json TEXT NOT NULL,
        frozen_at TEXT NOT NULL
    )""",
    """CREATE TABLE watermarks (
        epoch_id TEXT NOT NULL,
        source TEXT NOT NULL,
        position INTEGER NOT NULL,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (epoch_id, source)
    )""",
    """CREATE TABLE gaps (
        epoch_id TEXT NOT NULL,
        reason TEXT NOT NULL,
        count INTEGER NOT NULL,
        PRIMARY KEY (epoch_id, reason)
    )""",
    """CREATE TABLE trials (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        epoch_id TEXT NOT NULL,
        phase_version INTEGER NOT NULL,
        write_op_id TEXT NOT NULL UNIQUE,
        project_id TEXT NOT NULL,
        bucket INTEGER NOT NULL,
        priority TEXT NOT NULL,
        state TEXT NOT NULL,
        work TEXT NOT NULL,
        offered_at TEXT NOT NULL,
        settled_at TEXT,
        stored_id TEXT,
        parent_id TEXT,
        parent_sha256 TEXT,
        child_sha256 TEXT,
        linked_parent_id TEXT,
        related_earlier_id TEXT,
        PRIMARY KEY (write_key, lifetime)
    )""",
    'CREATE INDEX trials_by_work ON trials (work, priority, offered_at)',
    'CREATE INDEX trials_by_state ON trials (state, offered_at)',
    'CREATE INDEX trials_by_stored_id ON trials (stored_id)',
    # What the shadow measured at offer, and the candidate's verdict at finish:
    # ids, digests, enum values and numbers as validated JSON, never note text.
    """CREATE TABLE trial_measures (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        measures_json TEXT NOT NULL,
        PRIMARY KEY (write_key, lifetime)
    )""",
    """CREATE TABLE trial_verdicts (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        verdict_json TEXT NOT NULL,
        PRIMARY KEY (write_key, lifetime)
    )""",
    """CREATE TABLE tallies (
        epoch_id TEXT NOT NULL,
        tally TEXT NOT NULL,
        count INTEGER NOT NULL,
        PRIMARY KEY (epoch_id, tally)
    )""",
    # The only table holding note text; secure_delete zeroes it when a row goes.
    """CREATE TABLE trial_pairs (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        parent_id TEXT NOT NULL,
        child_id TEXT,
        parent_text TEXT NOT NULL,
        child_text TEXT NOT NULL,
        captured_at TEXT NOT NULL,
        PRIMARY KEY (write_key, lifetime)
    )""",
    'CREATE INDEX trial_pairs_by_parent ON trial_pairs (parent_id)',
    'CREATE INDEX trial_pairs_by_child ON trial_pairs (child_id)',
    'CREATE INDEX trial_pairs_by_captured ON trial_pairs (captured_at)',
    # An erased memory id, remembered so a later offer or receipt naming it keeps no text.
    """CREATE TABLE erased_ids (
        memory_id TEXT PRIMARY KEY,
        erased_at TEXT NOT NULL
    )""",
    'CREATE INDEX erased_ids_by_time ON erased_ids (erased_at)',
    # Text-free: a trial whose pair text an erasure dropped or withheld, kept as long as the trial,
    # so an audit tells an erasure from a purge after the erased_ids tombstone is forgotten.
    """CREATE TABLE erased_pairs (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        PRIMARY KEY (write_key, lifetime)
    )""",
    # Text-free: a write that never became a trial (dropped, refused, or never offered at all),
    # so it is counted once, under its own reason.
    """CREATE TABLE unenrolled_offers (
        write_op_id TEXT PRIMARY KEY,
        epoch_id TEXT NOT NULL,
        reason TEXT NOT NULL,
        at TEXT NOT NULL
    )""",
    *_V5_STATEMENTS,
)

#: The statements that take a file from each version to the next. Versions 1 and 2 have no path.
_MIGRATIONS: dict[int, tuple[str, ...]] = {
    3: ('ALTER TABLE trials ADD COLUMN related_earlier_id TEXT',),
    4: _V5_STATEMENTS,
}


def _created_tables(statements: Iterable[str]) -> frozenset[str]:
    return frozenset(
        match.group(1)
        for statement in statements
        if (match := re.match(r'CREATE TABLE (\w+)', statement)) is not None
    )


REQUIRED_TABLES: frozenset[str] = _created_tables(_DDL)


def utc_stamp(at: datetime) -> str:
    """How an instant is stored: fixed-width UTC, so stored instants compare and sort as text."""
    if at.tzinfo is None:
        raise ValueError('the triage store keeps aware instants only')
    return at.astimezone(UTC).isoformat(timespec='microseconds')


class SchemaMismatch(Exception):
    """The file holds a schema this code can neither use nor upgrade."""


def _steps_from(version: int, tables: frozenset[str]) -> tuple[str, ...]:
    """The statements that bring a file at *version* holding *tables* to the current schema."""
    if version == 0 and not tables:
        return _DDL
    if version != SCHEMA_VERSION and version not in _MIGRATIONS:
        raise SchemaMismatch
    return tuple(
        statement for at in range(version, SCHEMA_VERSION) for statement in _MIGRATIONS[at]
    )


async def ensure_schema(unit: aiosqlite.Connection) -> None:
    """Create the schema in an empty file or upgrade an older one; raise :class:`SchemaMismatch` for anything else.

    It all runs in *unit*'s one transaction, and a file is refused before any
    statement changes it.
    """
    await unit.execute('BEGIN IMMEDIATE')
    version = next(iter(await unit.execute_fetchall('PRAGMA user_version')))[0]
    tables = frozenset(
        row[0] for row in await unit.execute_fetchall(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        )
    )
    steps = _steps_from(version, tables)
    if not tables | _created_tables(steps) >= REQUIRED_TABLES:
        raise SchemaMismatch
    for statement in steps:
        await unit.execute(statement)
    if steps:
        await unit.execute(f'PRAGMA user_version = {SCHEMA_VERSION}')
