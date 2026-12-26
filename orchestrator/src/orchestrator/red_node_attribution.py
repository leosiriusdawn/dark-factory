"""Attribute each merge-gate red node to what the task-role verify before it selected, and to its cause.

One table in the project's ``runs.db``, ``red_node_attribution``, holds one row
per ``flake_occurrence`` row it attributes, keyed on that row's id. It appears on
first write via ``CREATE TABLE IF NOT EXISTS``, as the flake ledger's tables do,
and only this module writes or reads it. Recording upserts, so a main-health
verdict that lands after the first attribution re-attributes in place. Opening a
table that predates a column adds it (``_ADDED_COLUMNS``), keeping every row.

No public entry point raises: like ``flake_ledger.py`` (its B12 contract), each
logs with ``exc_info`` and returns ``None`` or ``[]``.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

from orchestrator.flake_ledger import FlakeOccurrenceRow, FlakeVerdict
from orchestrator.verify_selection import SelectionReason, TaskSelectionRecord, node_selection_of

logger = logging.getLogger(__name__)

_SCHEMA = """\
CREATE TABLE IF NOT EXISTS red_node_attribution (
    occurrence_id             INTEGER PRIMARY KEY,  -- flake_occurrence.id
    task_id                   TEXT,
    merge_sha                 TEXT,
    observed_at               TEXT NOT NULL,        -- flake_occurrence.observed_at, canonical UTC
    test_file                 TEXT,                 -- repo-relative; NULL when unresolved
    prev_role_plan_id         INTEGER,              -- the task-role workflow_verify event id
    skipped_at_prev_role      INTEGER,              -- NULL when unknown
    skip_reason_at_prev_role  TEXT,                 -- a SelectionReason
    diff_caused               TEXT,                 -- a DiffCause; NULL for unconfirmable
    attributed_at             TEXT NOT NULL,
    would_skip_at_prev_role   INTEGER,              -- NULL when unknown or the selector was off
    would_reason_at_prev_role TEXT                  -- a SelectionReason
);
CREATE INDEX IF NOT EXISTS idx_red_node_attribution_observed ON red_node_attribution(observed_at);
"""

_COLUMNS = (
    'occurrence_id', 'task_id', 'merge_sha', 'observed_at', 'test_file', 'prev_role_plan_id',
    'skipped_at_prev_role', 'skip_reason_at_prev_role', 'diff_caused',
    'would_skip_at_prev_role', 'would_reason_at_prev_role',
)

#: Columns added after the table first shipped, with their declarations, oldest first.
_ADDED_COLUMNS = (
    ('would_skip_at_prev_role', 'INTEGER'),
    ('would_reason_at_prev_role', 'TEXT'),
)


class DiffCause(StrEnum):
    DET = 'det'
    FLAKY = 'flaky'
    MAIN_SIDE = 'main_side'
    RUNNER = 'runner'


def diff_cause(verdict: str, *, main_side: bool, runner_fault: bool) -> DiffCause | None:
    """What caused a red node: a runner fault, then a red main, then its isolation verdict.

    None for an unconfirmable verdict, which never enters a window, and for a
    verdict this module does not know.
    """
    try:
        parsed = FlakeVerdict(verdict)
    except ValueError:
        logger.warning('red_node_attribution: unknown flake verdict %r; leaving the red unattributed', verdict)
        return None
    if parsed is FlakeVerdict.unconfirmable:
        return None
    if runner_fault:
        return DiffCause.RUNNER
    if main_side:
        return DiffCause.MAIN_SIDE
    return DiffCause.DET if parsed is FlakeVerdict.fails_in_isolation else DiffCause.FLAKY


@dataclass(frozen=True)
class PrevRoleSelection:
    """The task-role verify before a merge: its workflow_verify event id and selection record."""

    event_id: int
    record: TaskSelectionRecord


@dataclass(frozen=True)
class RedNodeAttribution:
    """One red node; ``skipped_at_prev_role`` is None when there was no prior task
    verify or the red's test file is unresolved, and the ``would_*`` pair, what that
    verify's selector would have done, is None then and when its selector was off."""

    occurrence_id: int
    task_id: str | None
    merge_sha: str | None
    observed_at: str
    test_file: str | None
    prev_role_plan_id: int | None
    skipped_at_prev_role: bool | None
    skip_reason_at_prev_role: SelectionReason | None
    diff_caused: DiffCause | None
    would_skip_at_prev_role: bool | None = None
    would_reason_at_prev_role: SelectionReason | None = None


def attribute_red_node(
    occurrence: FlakeOccurrenceRow,
    *,
    test_file: str | None,
    prev: PrevRoleSelection | None,
    main_side: bool,
    runner_fault: bool,
) -> RedNodeAttribution:
    """*occurrence* attributed to how *prev* treated its test, found in *test_file*,
    its repo-relative test file: a red test a partly-run file did not run was skipped."""
    selection = None if prev is None or test_file is None else node_selection_of(
        prev.record, _repo_node_id(occurrence.test_id, test_file),
    )
    return RedNodeAttribution(
        occurrence_id=occurrence.id,
        task_id=occurrence.task_id,
        merge_sha=occurrence.merge_sha,
        observed_at=occurrence.observed_at,
        test_file=test_file,
        prev_role_plan_id=None if prev is None else prev.event_id,
        skipped_at_prev_role=None if selection is None else not selection.selected,
        skip_reason_at_prev_role=None if selection is None else selection.reason,
        diff_caused=diff_cause(occurrence.verdict, main_side=main_side, runner_fault=runner_fault),
        would_skip_at_prev_role=None if selection is None else selection.would_skip,
        would_reason_at_prev_role=None if selection is None else selection.would_reason,
    )


def resolve_test_file(test_id: str, prefixes: Sequence[str], exists: Callable[[str], bool]) -> str | None:
    """The one existing repo file *test_id* names, as given or under a verify module prefix; None unless exactly one."""
    file = test_id.partition('::')[0]
    candidates = dict.fromkeys((file, *(f'{prefix}/{file}' for prefix in prefixes if prefix)))
    found = [candidate for candidate in candidates if exists(candidate)]
    return found[0] if len(found) == 1 else None


def _repo_node_id(test_id: str, test_file: str) -> str:
    """*test_id*, module-relative, renamed onto its resolved repo-relative *test_file*."""
    _, separator, name = test_id.partition('::')
    return f'{test_file}{separator}{name}'


def record_attributions(db_path: Path, rows: Iterable[RedNodeAttribution]) -> int | None:
    """Upsert *rows* by occurrence id; the number written, or None when the write failed."""
    try:
        attributed_at = datetime.now(UTC).isoformat()
        values = [(*_row_values(row), attributed_at) for row in rows]
        updates = ', '.join(f'{column} = excluded.{column}' for column in (*_COLUMNS[1:], 'attributed_at'))
        conn = _open(db_path)
        try:
            with conn:
                conn.executemany(
                    f'INSERT INTO red_node_attribution ({", ".join(_COLUMNS)}, attributed_at) '
                    f'VALUES ({", ".join("?" * (len(_COLUMNS) + 1))}) '
                    f'ON CONFLICT(occurrence_id) DO UPDATE SET {updates}',
                    values,
                )
        finally:
            conn.close()
        return len(values)
    except Exception:
        logger.warning('red_node_attribution: failed to record attributions into %s', db_path, exc_info=True)
        return None


def read_attributions(db_path: Path, *, since: str | None = None) -> list[RedNodeAttribution]:
    """Recorded attributions observed at or after *since* (any ISO-8601 spelling), oldest first."""
    try:
        clause, params = ('', ()) if since is None else (' WHERE observed_at >= ?', (_canonical_utc(since),))
        conn = _open(db_path)
        try:
            rows = conn.execute(
                f'SELECT {", ".join(_COLUMNS)} FROM red_node_attribution{clause} ORDER BY observed_at, occurrence_id',
                params,
            ).fetchall()
        finally:
            conn.close()
        return [_from_row(row) for row in rows]
    except Exception:
        logger.warning('red_node_attribution: failed to read attributions from %s', db_path, exc_info=True)
        return []


def _row_values(row: RedNodeAttribution) -> tuple[object, ...]:
    return (
        row.occurrence_id, row.task_id, row.merge_sha, row.observed_at, row.test_file, row.prev_role_plan_id,
        None if row.skipped_at_prev_role is None else int(row.skipped_at_prev_role),
        None if row.skip_reason_at_prev_role is None else str(row.skip_reason_at_prev_role),
        None if row.diff_caused is None else str(row.diff_caused),
        None if row.would_skip_at_prev_role is None else int(row.would_skip_at_prev_role),
        None if row.would_reason_at_prev_role is None else str(row.would_reason_at_prev_role),
    )


def _from_row(row: tuple) -> RedNodeAttribution:
    occurrence_id, task_id, merge_sha, observed_at, test_file, plan_id, skipped, reason, cause, would_skip, would_reason = row
    return RedNodeAttribution(
        occurrence_id=occurrence_id,
        task_id=task_id,
        merge_sha=merge_sha,
        observed_at=observed_at,
        test_file=test_file,
        prev_role_plan_id=plan_id,
        skipped_at_prev_role=None if skipped is None else bool(skipped),
        skip_reason_at_prev_role=None if reason is None else SelectionReason(reason),
        diff_caused=None if cause is None else DiffCause(cause),
        would_skip_at_prev_role=None if would_skip is None else bool(would_skip),
        would_reason_at_prev_role=None if would_reason is None else SelectionReason(would_reason),
    )


def _canonical_utc(stamp: str) -> str:
    """*stamp* in flake_occurrence.observed_at's spelling, so a window bound compares as text."""
    parsed = datetime.fromisoformat(stamp)
    return (parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)).astimezone(UTC).isoformat()


def _open(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    try:
        apply_full_durability_pragmas_sync(conn, busy_timeout_ms=5000)
        conn.executescript(_SCHEMA)
        _add_missing_columns(conn)
    except BaseException:
        conn.close()
        raise
    return conn


def _add_missing_columns(conn: sqlite3.Connection) -> None:
    """Add each of ``_ADDED_COLUMNS`` the table lacks; a concurrent opener that added it first is no error."""
    for name, declaration in _ADDED_COLUMNS:
        if name in _table_columns(conn):
            continue
        try:
            conn.execute(f'ALTER TABLE red_node_attribution ADD COLUMN {name} {declaration}')
        except sqlite3.OperationalError:
            if name not in _table_columns(conn):
                raise


def _table_columns(conn: sqlite3.Connection) -> set[str]:
    return {row[1] for row in conn.execute('PRAGMA table_info(red_node_attribution)')}
