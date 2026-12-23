"""The one reader of the per-write referent source that ``_execute_graphiti_write`` journals into ``backend_ops.payload``."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any

from shared.async_sqlite_base import connect_daemon

from fused_memory.utils.referent_resolution import REFERENT_SOURCES
from fused_memory.utils.validation import InputValidationError

DEFAULT_WINDOW_HOURS = 168
MAX_WINDOW_HOURS = 744

#: Distinct writes per (group_id, referent_source) in a window. The table and
#: its ``idx_bo_created`` index are owned by
#: ``services/write_journal.py::SCHEMA_SQL``; the payload keys are written by
#: ``services/memory_service.py::MemoryService._execute_graphiti_write``.
#: ``INDEXED BY`` makes a missing index an error rather than a silent full scan.
_COUNTS_SQL = """
SELECT json_extract(payload, '$.group_id'),
       json_extract(payload, '$.referent_source'),
       COUNT(DISTINCT COALESCE(write_op_id, id))
FROM backend_ops INDEXED BY idx_bo_created
WHERE created_at >= :since AND created_at < :until
  AND backend = 'graphiti' AND operation = 'add_episode'
  AND json_extract(payload, '$.group_id') IS NOT NULL
  {project_clause}
GROUP BY 1, 2
"""

_PROJECT_CLAUSE = "AND json_extract(payload, '$.group_id') = :project"


def _fraction(numerator: int, denominator: int) -> float | None:
    return numerator / denominator if denominator else None


@dataclass(frozen=True)
class ProjectSourceCounts:
    project_id: str
    writes: Mapping[str, int]
    unrecorded: int

    def __post_init__(self) -> None:
        keys = set(self.writes)
        expected = set(REFERENT_SOURCES)
        if keys != expected:
            raise ValueError(
                f'referent source buckets mismatch for {self.project_id!r}: '
                f'missing {sorted(expected - keys)}, extra {sorted(keys - expected)}'
            )
        negative = {k: v for k, v in self.writes.items() if v < 0}
        if negative or self.unrecorded < 0:
            raise ValueError(
                f'negative referent source counts for {self.project_id!r}: '
                f'{negative}, unrecorded={self.unrecorded}'
            )
        object.__setattr__(self, 'writes', MappingProxyType(dict(self.writes)))

    @property
    def recorded(self) -> int:
        return sum(self.writes.values())

    @property
    def undeclared_fraction(self) -> float | None:
        return _fraction(self.recorded - self.writes['declared'], self.recorded)

    @property
    def none_fraction(self) -> float | None:
        return _fraction(self.writes['none'], self.recorded)

    def to_wire(self) -> dict[str, Any]:
        return {
            'project_id': self.project_id,
            'writes': {source: self.writes[source] for source in REFERENT_SOURCES},
            'unrecorded': self.unrecorded,
            'recorded': self.recorded,
            'undeclared_fraction': self.undeclared_fraction,
            'none_fraction': self.none_fraction,
        }


@dataclass(frozen=True)
class ReferentSourceWindow:
    since: datetime
    until: datetime
    projects: tuple[ProjectSourceCounts, ...]

    def to_wire(self) -> dict[str, Any]:
        return {
            'since': self.since.isoformat(),
            'until': self.until.isoformat(),
            'unit': 'writes',
            'sources': list(REFERENT_SOURCES),
            'projects': [project.to_wire() for project in self.projects],
        }


def _validate_window(until: datetime, hours: int) -> None:
    if isinstance(hours, bool) or not isinstance(hours, int) or not 1 <= hours <= MAX_WINDOW_HOURS:
        raise InputValidationError(
            f'hours must be an integer in 1..{MAX_WINDOW_HOURS}, got {hours!r}'
        )
    if until.tzinfo is None or until.utcoffset() is None:
        raise InputValidationError(
            f'until must be timezone-aware, got naive {until.isoformat()}'
        )


def _fold(
    rows: Iterable[tuple[str, str | None, int]], project_id: str | None,
) -> tuple[ProjectSourceCounts, ...]:
    writes: dict[str, dict[str, int]] = {}
    unrecorded: dict[str, int] = {}
    if project_id is not None:
        writes[project_id] = dict.fromkeys(REFERENT_SOURCES, 0)
        unrecorded[project_id] = 0
    for group_id, source, count in rows:
        buckets = writes.setdefault(group_id, dict.fromkeys(REFERENT_SOURCES, 0))
        unrecorded.setdefault(group_id, 0)
        if source in buckets:
            buckets[source] += count
        else:
            unrecorded[group_id] += count
    return tuple(
        ProjectSourceCounts(project, writes[project], unrecorded[project])
        for project in sorted(writes)
    )


async def read_referent_source_window(
    db_path: Path,
    *,
    until: datetime,
    hours: int = DEFAULT_WINDOW_HOURS,
    project_id: str | None = None,
) -> ReferentSourceWindow:
    """Count distinct Graphiti writes per project and referent source in ``[until - hours, until)``.

    Reads through its own short-lived read-only connection, so the aggregate
    never queues behind the journal's shared write connection.
    """
    _validate_window(until, hours)
    since = until - timedelta(hours=hours)
    sql = _COUNTS_SQL.format(project_clause=_PROJECT_CLAUSE if project_id is not None else '')
    params: dict[str, str] = {
        'since': since.astimezone(UTC).isoformat(),
        'until': until.astimezone(UTC).isoformat(),
    }
    if project_id is not None:
        params['project'] = project_id
    resolved = await asyncio.to_thread(Path(db_path).resolve)
    conn = await connect_daemon(f'{resolved.as_uri()}?mode=ro', uri=True)
    try:
        rows = await conn.execute_fetchall(sql, params)
    finally:
        await conn.close()
    return ReferentSourceWindow(
        since=since,
        until=until,
        projects=_fold(((row[0], row[1], row[2]) for row in rows), project_id),
    )
