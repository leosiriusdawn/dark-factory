"""The task selector's governor: a demotion caps a configured `on` selector at log until an operator resumes it.

One table in the project's ``runs.db``, ``task_selector_demotion``, holds every
demotion; at most one is active (``cleared_at`` NULL), which a unique partial index
enforces. It appears on first use via ``CREATE TABLE IF NOT EXISTS``, and only
this module touches it. No public entry point raises on a store failure: like
red_node_attribution.py, each logs with ``exc_info`` and degrades.
Rollout and stop rule: docs/task-role-pytest-floor.md.
"""
from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType

from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

from orchestrator.verify_selection import SelectorMode

logger = logging.getLogger(__name__)

_SCHEMA = """\
CREATE TABLE IF NOT EXISTS task_selector_demotion (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    demoted_at    TEXT NOT NULL,   -- canonical UTC
    reason        TEXT NOT NULL,
    metrics_json  TEXT NOT NULL,
    cleared_at    TEXT             -- canonical UTC; NULL while the demotion is active
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_task_selector_demotion_one_active
    ON task_selector_demotion((cleared_at IS NULL)) WHERE cleared_at IS NULL;
"""


@dataclass(frozen=True)
class Demotion:
    """The active demotion: when the governor demoted the selector, which stop condition, and its evidence."""

    demoted_at: datetime
    reason: str
    metrics: Mapping[str, object] = field(hash=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'metrics', MappingProxyType(dict(self.metrics)))


@dataclass(frozen=True)
class ResumeRefused:
    """A resume asked for before the demotion is old enough."""

    demoted_at: datetime
    earliest_resume: datetime

    def __str__(self) -> str:
        return (
            f'the task selector was demoted at {self.demoted_at.isoformat()}; '
            f'resume is accepted from {self.earliest_resume.isoformat()}'
        )


def effective_mode(configured: SelectorMode, demotion: Demotion | None) -> SelectorMode:
    """The mode the selector runs in: a configured `on` runs as log while a demotion is active."""
    if configured is SelectorMode.ON and demotion is not None:
        return SelectorMode.LOG
    return configured


@dataclass(frozen=True)
class DemotionStore:
    """The demotion table of one runs.db."""

    db_path: Path

    def active(self) -> Demotion | None:
        """The active demotion; None when there is none or the store cannot be read."""
        try:
            with _connection(self.db_path) as conn:
                row = conn.execute(
                    'SELECT demoted_at, reason, metrics_json FROM task_selector_demotion WHERE cleared_at IS NULL',
                ).fetchone()
        except Exception:
            logger.warning('task selector governor: cannot read the demotion in %s', self.db_path, exc_info=True)
            return None
        if row is None:
            return None
        demoted_at, reason, metrics_json = row
        return Demotion(datetime.fromisoformat(demoted_at), reason, json.loads(metrics_json))

    def demote(self, reason: str, metrics: Mapping[str, object], now: datetime) -> bool:
        """Write a demotion unless one is active; True iff this call wrote it."""
        stamp = _canonical(now)
        try:
            with _connection(self.db_path) as conn, conn:
                written = conn.execute(
                    'INSERT INTO task_selector_demotion (demoted_at, reason, metrics_json) SELECT ?, ?, ? '
                    'WHERE NOT EXISTS (SELECT 1 FROM task_selector_demotion WHERE cleared_at IS NULL)',
                    (stamp, reason, json.dumps(dict(metrics), sort_keys=True)),
                ).rowcount
        except Exception:
            logger.warning('task selector governor: cannot write a demotion to %s', self.db_path, exc_info=True)
            return False
        return written == 1

    def resume(self, now: datetime, min_days: int) -> bool | ResumeRefused:
        """Clear the active demotion once it is *min_days* old: True when none is active after the call,
        a refusal when it is younger, False when the store failed."""
        stamp = _canonical(now)
        demotion = self.active()
        if demotion is not None:
            earliest = demotion.demoted_at + timedelta(days=min_days)
            if now < earliest:
                return ResumeRefused(demotion.demoted_at, earliest)
        try:
            with _connection(self.db_path) as conn, conn:
                conn.execute('UPDATE task_selector_demotion SET cleared_at = ? WHERE cleared_at IS NULL', (stamp,))
        except Exception:
            logger.warning('task selector governor: cannot clear the demotion in %s', self.db_path, exc_info=True)
            return False
        return True


def _canonical(moment: datetime) -> str:
    if moment.tzinfo is None:
        raise ValueError(f'a governor time carries a timezone: {moment!r}')
    return moment.astimezone(UTC).isoformat()


@contextmanager
def _connection(db_path: Path) -> Iterator[sqlite3.Connection]:
    """A full-durability connection to *db_path* with the schema applied, closed on exit."""
    conn = sqlite3.connect(str(db_path))
    try:
        apply_full_durability_pragmas_sync(conn, busy_timeout_ms=5000)
        conn.executescript(_SCHEMA)
        yield conn
    finally:
        conn.close()
