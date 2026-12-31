"""Append-only SQLite event store for orchestrator observability.

Captures structured events throughout execution — agent invocations, phase
transitions, escalations, waste, and infrastructure events.  ``emit`` is
fire-and-forget: failures are logged but never propagate to callers.
``emit_idempotent`` is the checked writer for projections: it raises.

Modeled on fused-memory's WriteJournal pattern.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum, StrEnum, unique
from pathlib import Path
from typing import Any

from shared.run_events import IDEMPOTENT_EVENT_TYPES, EventType, IdempotentEvent
from shared.sqlite_sync_base import CheckpointResult, apply_full_durability_pragmas_sync
from shared.train_merged import TrainLandingKind, TrainMerged

logger = logging.getLogger(__name__)

_SCHEMA = """\
CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   TEXT    NOT NULL,
    run_id      TEXT    NOT NULL,
    task_id     TEXT,
    event_type  TEXT    NOT NULL,
    phase       TEXT,
    role        TEXT,
    data        TEXT    DEFAULT '{}',
    cost_usd    REAL,
    duration_ms INTEGER
);

CREATE INDEX IF NOT EXISTS idx_events_run  ON events(run_id);
CREATE INDEX IF NOT EXISTS idx_events_task ON events(run_id, task_id);
CREATE INDEX IF NOT EXISTS idx_events_type ON events(event_type);
CREATE INDEX IF NOT EXISTS idx_events_ts   ON events(timestamp);
"""


def cli_resume_failed_data(
    *,
    armed_session_id: str | None,
    role: str,
    fallbacks: int,
    dropped_session_ids: Sequence[str],
) -> dict[str, Any] | None:
    """The ``session_resume_failed`` stage='cli' payload, or None unless the
    caller's own armed resume was rejected (see the
    ``EventType.session_resume_failed`` taxonomy note)."""
    if not (fallbacks and armed_session_id):
        return None
    ids = [str(s) for s in dropped_session_ids]
    return {
        'stage': 'cli',
        'session_id': ids[0] if ids else armed_session_id,
        'session_ids': ids,
        'role': role,
        'fallbacks': fallbacks,
    }


@unique
class ShadowSkipReason(StrEnum):
    """The closed vocabulary of why a shadow trigger opened no cell (INV-11).

    CREDITS_EXHAUSTED is also the reason that settles a running Coding Plan cell
    cap_excluded (PRD decision 16).
    """

    SAMPLED_OUT = 'sampled_out'
    NO_CREDENTIALS = 'no_credentials'
    ISOLATION_UNAVAILABLE = 'isolation_unavailable'
    BUDGET_EXHAUSTED = 'budget_exhausted'
    CREDITS_EXHAUSTED = 'credits_exhausted'
    HOST_SATURATED = 'host_saturated'
    SHAPE_DISABLED = 'shape_disabled'
    ALREADY_OPEN = 'already_open'
    PAUSED = 'paused'
    UNKNOWN_CANDIDATE = 'unknown_candidate'
    NO_BASE_SHA = 'no_base_sha'
    ROLE_NOT_ADMITTED = 'role_not_admitted'


_MERGE_FINALIZED_ROWS = f"event_type = '{EventType.merge_finalized.value}'"


@dataclass(frozen=True)
class _Lookup:
    """A partial index serves a read only if the read's WHERE implies it: reads repeat ``scope``."""

    indexed: str
    match: str
    narrowing: str | None = None

    @property
    def scope(self) -> str:
        if self.narrowing is None:
            return _MERGE_FINALIZED_ROWS
        return f'{_MERGE_FINALIZED_ROWS} AND {self.narrowing}'

    @classmethod
    def equality(cls, indexed: str) -> _Lookup:
        return cls(indexed, f'{indexed} = ?')


class MergeFinalizedKey(Enum):
    """The field a merge_finalized read matches on, with the partial index that serves it."""

    request_id = _Lookup.equality("json_extract(data, '$.request_id')")
    branch = _Lookup.equality("json_extract(data, '$.branch')")
    task_id = _Lookup.equality('task_id')
    superseded_by = _Lookup.equality("json_extract(data, '$.superseded_by')")
    absorbs = _Lookup(
        indexed='event_type',
        narrowing="json_array_length(data, '$.absorbed_request_ids') > 0",
        match=(
            "EXISTS (SELECT 1 FROM json_each(events.data, '$.absorbed_request_ids') "
            'WHERE json_each.value = ?)'
        ),
    )

    @property
    def index_ddl(self) -> str:
        return (
            f'CREATE INDEX IF NOT EXISTS idx_mf_{self.name} '
            f'ON events({self.value.indexed}) WHERE {self.value.scope};'
        )

    def select(
        self, value: str, *, run_id: str | None, latest_only: bool,
    ) -> tuple[str, tuple[str, ...]]:
        """The read's statement and parameters; ``run_id=None`` reads every run."""
        lookup: _Lookup = self.value
        if run_id is None:
            where, params = (lookup.scope, lookup.match), (value,)
        else:
            where, params = (lookup.scope, 'run_id = ?', lookup.match), (run_id, value)
        order = 'id DESC LIMIT 1' if latest_only else 'id'
        return (
            'SELECT run_id, task_id, data, timestamp FROM events '
            f'WHERE {" AND ".join(where)} ORDER BY {order}',
            params,
        )


_MERGE_FINALIZED_INDEXES = '\n'.join(key.index_ddl for key in MergeFinalizedKey)

_IDEMPOTENT_TYPE_LIST = ', '.join(f"'{t.value}'" for t in sorted(IDEMPOTENT_EVENT_TYPES))

# The dedup key of every projected row: replaying an already-written event is
# a no-op.  Rows without a mutation_id (legacy) index NULL, and NULLs never
# conflict.
_MUTATION_ID_INDEX = (
    'CREATE UNIQUE INDEX IF NOT EXISTS idx_events_pin_mutation_id '
    "ON events(json_extract(data, '$.mutation_id')) "
    f'WHERE event_type IN ({_IDEMPOTENT_TYPE_LIST});'
)



def _event_row_dict(row: tuple) -> dict:
    """One ``events`` row selected as the fetch readers select it, ``data`` parsed."""
    (row_id, timestamp, run_id, task_id, evt_type, phase,
     role, raw_data, cost_usd, duration_ms) = row
    return {
        'id': row_id,
        'timestamp': timestamp,
        'run_id': run_id,
        'task_id': task_id,
        'event_type': evt_type,
        'phase': phase,
        'role': role,
        'data': json.loads(raw_data) if raw_data else {},
        'cost_usd': cost_usd,
        'duration_ms': duration_ms,
    }


@dataclass(frozen=True)
class TrainLanding:
    """A task's landing recorded only as ``train_merged``: a train member's union merge, or a solo passer's own."""

    task_id: str
    train_id: str
    merge_sha: str
    members: tuple[str, ...]
    landed_at: datetime
    run_id: str

    def __post_init__(self) -> None:
        if not self.merge_sha:
            raise ValueError(f'TrainLanding for task {self.task_id!r} has a blank merge_sha')
        if self.landed_at.tzinfo is None:
            raise ValueError(f'TrainLanding landed_at {self.landed_at!r} is naive')
        if self.task_id not in self.members:
            raise ValueError(f'TrainLanding members {self.members!r} omit task {self.task_id!r}')

    @property
    def spans_other_tasks(self) -> bool:
        """Whether the merge carries other tasks' changes too: true for every train member, tip included."""
        return any(member != self.task_id for member in self.members)


_TRAIN_LANDING_SELECT = (
    f"SELECT run_id, data, timestamp FROM events WHERE event_type = '{EventType.train_merged.value}' {{run_scope}}"
    "AND ((json_extract(data, '$.verdict') = 'attributed' AND task_id = ?) "
    "OR EXISTS (SELECT 1 FROM json_each(events.data, '$.member_task_ids') "
    "WHERE CAST(json_each.value AS TEXT) = ?)) "
    'ORDER BY id DESC LIMIT 1'
)


def _train_landing(task_id: str, run_id: str, raw_data: str, timestamp: str) -> TrainLanding:
    landing = TrainMerged.from_event_data(json.loads(raw_data), task_id=task_id)
    return TrainLanding(
        task_id=task_id,
        train_id=landing.train_id,
        merge_sha=landing.merge_commit_sha,
        members=landing.member_task_ids,
        landed_at=datetime.fromisoformat(timestamp),
        run_id=run_id,
    )


class EventStore:
    """Append-only SQLite event store.

    One instance per orchestrator run, created in the harness and propagated
    to workflows, merge worker, steward, and scheduler.  Every ``emit()``
    call is fire-and-forget — failures log a warning but never raise.
    :meth:`emit_idempotent` is the checked writer for projections: it
    deduplicates by ``data.mutation_id`` and raises on failure.
    """

    def __init__(self, db_path: Path, run_id: str):
        self.db_path = db_path
        self.run_id = run_id
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._ensure_schema()

    def _connect(self) -> sqlite3.Connection:
        """Open a connection to the store's DB with the full durability pragma triad applied."""
        conn = sqlite3.connect(str(self.db_path))
        apply_full_durability_pragmas_sync(conn, busy_timeout_ms=5000)
        return conn

    def checkpoint(self) -> CheckpointResult:
        """Run ``PRAGMA wal_checkpoint(TRUNCATE)`` and return the result.

        Returns:
            A :class:`CheckpointResult` named-tuple ``(busy, log, checkpointed)``.
        """
        conn = self._connect()
        try:
            row = conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
        finally:
            conn.close()
        if row is None:
            raise RuntimeError('PRAGMA wal_checkpoint returned no rows')
        return CheckpointResult(int(row[0]), int(row[1]), int(row[2]))

    def _ensure_schema(self) -> None:
        try:
            conn = self._connect()
            try:
                conn.executescript(_SCHEMA + _MERGE_FINALIZED_INDEXES + _MUTATION_ID_INDEX)
            finally:
                conn.close()
        except Exception:
            logger.warning('event_store: schema init failed', exc_info=True)

    def emit(
        self,
        event_type: EventType,
        *,
        task_id: str | None = None,
        phase: str | None = None,
        role: str | None = None,
        data: dict | None = None,
        cost_usd: float | None = None,
        duration_ms: int | None = None,
    ) -> int | None:
        """Write a single event row.  Never raises.

        Returns the inserted row's id, or None when the write failed.  A type
        in IDEMPOTENT_EVENT_TYPES is refused and logged: it is written only by
        :meth:`emit_idempotent`, whose mutation_id makes a replay a no-op.
        """
        if event_type in IDEMPOTENT_EVENT_TYPES:
            logger.error(
                'event_store.emit refused %s: write it with emit_idempotent', event_type.value,
            )
            return None
        try:
            conn = self._connect()
            try:
                cursor = conn.execute(
                    'INSERT INTO events '
                    '(timestamp, run_id, task_id, event_type, phase, role, '
                    ' data, cost_usd, duration_ms) '
                    'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    (
                        datetime.now(UTC).isoformat(),
                        self.run_id,
                        task_id,
                        event_type.value,
                        phase,
                        role,
                        json.dumps(data) if data else '{}',
                        cost_usd,
                        duration_ms,
                    ),
                )
                conn.commit()
                return cursor.lastrowid
            finally:
                conn.close()
        except Exception:
            logger.warning('event_store.emit failed', exc_info=True)
            return None

    def emit_idempotent(self, events: Sequence[IdempotentEvent]) -> int:
        """Write *events* in one transaction, skipping any whose mutation_id is already written.

        Each row is stamped with its event's own timestamp.  Returns the
        number of rows newly written; a failure raises, so a caller can tell
        an already-projected replay (0) from a write that did not happen.
        """
        for event in events:
            if event.event_type not in IDEMPOTENT_EVENT_TYPES:
                raise ValueError(
                    f'emit_idempotent: event type {event.event_type!r} is not one '
                    f'of IDEMPOTENT_EVENT_TYPES'
                )
        conn = self._connect()
        try:
            before = conn.total_changes
            with conn:
                conn.executemany(
                    'INSERT INTO events (timestamp, run_id, task_id, event_type, data) '
                    'VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING',
                    [
                        (
                            event.timestamp.astimezone(UTC).isoformat(),
                            self.run_id,
                            event.task_id,
                            event.event_type.value,
                            json.dumps(dict(event.data)),
                        )
                        for event in events
                    ],
                )
            return conn.total_changes - before
        finally:
            conn.close()

    def emit_checked(
        self,
        event_type: EventType,
        *,
        task_id: str | None = None,
        phase: str | None = None,
        role: str | None = None,
        data: dict | None = None,
        cost_usd: float | None = None,
        duration_ms: int | None = None,
    ) -> bool:
        """:meth:`emit`, answering whether the row was written.  Never raises."""
        return self.emit(
            event_type, task_id=task_id, phase=phase, role=role, data=data,
            cost_usd=cost_usd, duration_ms=duration_ms,
        ) is not None

    def fetch_events_after(
        self, event_types: Collection[EventType], after_id: int, limit: int,
    ) -> list[dict]:
        """Return at most *limit* rows of *event_types* with an id above *after_id*, across ALL runs, oldest first.

        Rows are shaped as :meth:`fetch_recent_events_by_type` returns them.  A failed read RAISES:
        a caller rebuilding state from these rows must tell a failure from no rows.
        """
        types = [t.value for t in event_types]
        placeholders = ', '.join('?' for _ in types)
        conn = self._connect()
        try:
            rows = conn.execute(
                'SELECT id, timestamp, run_id, task_id, event_type, phase, role, '
                '       data, cost_usd, duration_ms '
                'FROM events '
                f'WHERE event_type IN ({placeholders}) AND id > ? '
                'ORDER BY id LIMIT ?',
                (*types, after_id, limit),
            ).fetchall()
        finally:
            conn.close()
        return [_event_row_dict(row) for row in rows]

    def fetch_newest(self, event_type: EventType) -> dict | None:
        """Return the newest row of *event_type* across ALL runs, or None when there is none.

        Shaped as :meth:`fetch_events_after`'s rows; a failed read RAISES.
        """
        conn = self._connect()
        try:
            row = conn.execute(
                'SELECT id, timestamp, run_id, task_id, event_type, phase, role, '
                '       data, cost_usd, duration_ms '
                'FROM events '
                'WHERE event_type = ? '
                'ORDER BY id DESC LIMIT 1',
                (event_type.value,),
            ).fetchone()
        finally:
            conn.close()
        return _event_row_dict(row) if row is not None else None

    def latest_merge_finalized(
        self,
        request_id: str | None = None,
        branch: str | None = None,
        task_id: str | None = None,
        *,
        cross_run: bool = False,
        fire_safe: bool = True,
    ) -> dict | None:
        """Return the most-recent merge_finalized row matching the given key.

        Lookup precedence: request_id > branch > task_id.  When no key is
        provided, returns None immediately.

        Run-scoped by default: only rows this run (``self.run_id``) wrote are
        considered, because branches and task_ids are reused across runs and a
        prior run's terminal state must never read as this run's outcome.
        ``cross_run=True`` is the explicit opt-in for history.  Every row
        carries ``run_id`` and ``is_current_run``, so history is always
        labelled as such (plans/merge-status-durable-non-landed-prd.md D2).

        The returned dict has keys request_id, task_id, branch, state,
        snapshot_tip, merge_sha, superseded_by, reason, finished_at (the
        events-table timestamp), run_id, is_current_run and
        absorbed_request_ids (None on rows written before that key existed).

        Returns None on miss.  Fire-safe by default: an error is logged and
        reads as a miss.  ``fire_safe=False`` re-raises it instead, so a caller
        can tell a failed read from a miss.
        """
        if request_id is not None:
            key, value = MergeFinalizedKey.request_id, request_id
        elif branch is not None:
            key, value = MergeFinalizedKey.branch, branch
        elif task_id is not None:
            key, value = MergeFinalizedKey.task_id, task_id
        else:
            return None
        rows = self._select_merge_finalized(
            'latest_merge_finalized',
            key,
            value,
            cross_run=cross_run,
            latest_only=True,
            fire_safe=fire_safe,
        )
        return rows[0] if rows else None

    def merge_finalized_superseded_by(
        self, superseded_by: str, *, cross_run: bool = False, fire_safe: bool = True,
    ) -> list[dict]:
        """Return the member rows a coalesce-* train id superseded.

        Oldest first, in latest_merge_finalized's projection and run scope
        (plans/merge-status-durable-non-landed-prd.md D7).  Same read-failure
        policy as latest_merge_finalized; a fire-safe miss is [].
        """
        if not superseded_by:
            return []
        return self._select_merge_finalized(
            'merge_finalized_superseded_by',
            MergeFinalizedKey.superseded_by,
            superseded_by,
            cross_run=cross_run,
            latest_only=False,
            fire_safe=fire_safe,
        )

    def merge_finalized_absorbing(
        self, request_id: str, *, cross_run: bool = False, fire_safe: bool = True,
    ) -> dict | None:
        """Return the newest primary row whose absorbed_request_ids lists *request_id*.

        Resolves an attach or door-coalesced loser, which never gets a row of
        its own, to the primary's outcome: the durable, restart-surviving
        alias lookup (plans/merge-status-durable-non-landed-prd.md D6/D7).
        Kept apart from latest_merge_finalized so a caller can tell an alias
        hit from a direct one.  Whole-id match; same projection, run scope and read-failure
        policy as latest_merge_finalized.
        """
        if not request_id:
            return None
        rows = self._select_merge_finalized(
            'merge_finalized_absorbing',
            MergeFinalizedKey.absorbs,
            request_id,
            cross_run=cross_run,
            latest_only=True,
            fire_safe=fire_safe,
        )
        return rows[0] if rows else None

    def _select_merge_finalized(
        self,
        reader: str,
        key: MergeFinalizedKey,
        value: str,
        *,
        cross_run: bool,
        latest_only: bool,
        fire_safe: bool,
    ) -> list[dict]:
        """Every merge_finalized read: runs *key*'s statement in this run's scope and projects it.

        *reader* names the public method in the warning a fire-safe read logs
        when it swallows an error; a strict read re-raises and logs nothing.
        """
        sql, params = key.select(
            value, run_id=None if cross_run else self.run_id, latest_only=latest_only,
        )
        try:
            conn = self._connect()
            try:
                rows = conn.execute(sql, params).fetchall()
            finally:
                conn.close()
            return [self._merge_finalized_row(*row) for row in rows]
        except Exception:
            if not fire_safe:
                raise
            logger.warning('event_store.%s failed', reader, exc_info=True)
            return []

    def _merge_finalized_row(
        self, run_id: str, task_id: str | None, raw_data: str | None, timestamp: str,
    ) -> dict:
        data = json.loads(raw_data) if raw_data else {}
        return {
            'request_id': data.get('request_id'),
            'task_id': task_id,
            'branch': data.get('branch'),
            'state': data.get('state'),
            'snapshot_tip': data.get('snapshot_tip'),
            'merge_sha': data.get('merge_sha'),
            'superseded_by': data.get('superseded_by'),
            'reason': data.get('reason'),
            'finished_at': timestamp,
            'run_id': run_id,
            'is_current_run': run_id == self.run_id,
            'absorbed_request_ids': data.get('absorbed_request_ids'),
        }

    def latest_train_landing(
        self, task_id: str, *, cross_run: bool = False, fire_safe: bool = True,
    ) -> TrainLanding | None:
        """Return the newest ``train_merged`` row that landed *task_id*, or None.

        Both writers, the union merge
        (orchestrator/src/orchestrator/merge_lane/worker.py::_do_train_merge)
        and the attributed solo passer
        (orchestrator/src/orchestrator/workflow.py::TaskWorkflow._attribute_train_failure),
        go through :func:`emit_train_merged`; the shapes read here are
        shared/src/shared/train_merged.py::TrainMerged's.
        Run scope and read-failure policy are latest_merge_finalized's.
        """
        run_scope = '' if cross_run else 'AND run_id = ? '
        params = (task_id, task_id) if cross_run else (self.run_id, task_id, task_id)
        try:
            conn = self._connect()
            try:
                row = conn.execute(
                    _TRAIN_LANDING_SELECT.format(run_scope=run_scope), params,
                ).fetchone()
            finally:
                conn.close()
            return None if row is None else _train_landing(task_id, *row)
        except Exception:
            if not fire_safe:
                raise
            logger.warning('event_store.latest_train_landing failed', exc_info=True)
            return None

    def fetch_events_by_type(self, event_type: str | EventType) -> list[dict]:
        """Return all events of *event_type* emitted in the current run, ordered by id.

        The ``data`` column of every returned row is parsed from JSON back to a
        dict.  Returns an empty list when no rows match.  Errors are logged and
        return [] (read path is fire-safe).
        """
        try:
            type_str = event_type.value if isinstance(event_type, EventType) else str(event_type)
            conn = self._connect()
            try:
                rows = conn.execute(
                    'SELECT id, timestamp, run_id, task_id, event_type, phase, role, '
                    '       data, cost_usd, duration_ms '
                    'FROM events '
                    'WHERE event_type = ? AND run_id = ? '
                    'ORDER BY id',
                    (type_str, self.run_id),
                ).fetchall()
            finally:
                conn.close()
            result = []
            for row in rows:
                (row_id, timestamp, run_id, task_id, evt_type, phase,
                 role, raw_data, cost_usd, duration_ms) = row
                result.append({
                    'id': row_id,
                    'timestamp': timestamp,
                    'run_id': run_id,
                    'task_id': task_id,
                    'event_type': evt_type,
                    'phase': phase,
                    'role': role,
                    'data': json.loads(raw_data) if raw_data else {},
                    'cost_usd': cost_usd,
                    'duration_ms': duration_ms,
                })
            return result
        except Exception:
            logger.warning('event_store.fetch_events_by_type failed', exc_info=True)
            return []

    def fetch_recent_events_by_type(self, event_type: str | EventType, *, limit: int) -> list[dict]:
        """Return the newest *limit* events of *event_type* across ALL runs, oldest first.

        Rows are shaped as :meth:`fetch_events_by_type_all_runs` returns them.
        Errors are logged and return [] (read path is fire-safe).
        """
        try:
            type_str = event_type.value if isinstance(event_type, EventType) else str(event_type)
            conn = self._connect()
            try:
                rows = conn.execute(
                    'SELECT id, timestamp, run_id, task_id, event_type, phase, role, '
                    '       data, cost_usd, duration_ms '
                    'FROM events '
                    'WHERE event_type = ? '
                    'ORDER BY id DESC LIMIT ?',
                    (type_str, limit),
                ).fetchall()
            finally:
                conn.close()
            return [_event_row_dict(row) for row in reversed(rows)]
        except Exception:
            logger.warning('event_store.fetch_recent_events_by_type failed', exc_info=True)
            return []

    def fetch_events_since(
        self,
        event_type: EventType,
        since: datetime,
        *,
        exclude_task_id: str | None = None,
        fire_safe: bool = True,
    ) -> list[dict]:
        """Return every *event_type* row timestamped at or after *since*, across ALL runs, oldest first.

        Rows are shaped as :meth:`fetch_events_by_type_all_runs` returns them.
        *since* is compared in UTC, the zone every row's timestamp is written
        in.  *exclude_task_id* drops that task's rows in SQL, before any row's
        data is parsed; rows with no task are kept.  Fire-safe: any failure, a
        store whose ``__init__`` never ran included, logs a WARNING and returns
        [].  ``fire_safe=False`` re-raises instead, so a caller can tell a
        failed read from no rows.
        """
        try:
            conn = self._connect()
            try:
                rows = conn.execute(
                    'SELECT id, timestamp, run_id, task_id, event_type, phase, role, '
                    '       data, cost_usd, duration_ms '
                    'FROM events '
                    'WHERE event_type = ? AND timestamp >= ? '
                    '  AND (? IS NULL OR task_id IS NULL OR task_id != ?) '
                    'ORDER BY id',
                    (event_type.value, since.astimezone(UTC).isoformat(), exclude_task_id, exclude_task_id),
                ).fetchall()
            finally:
                conn.close()
            return [_event_row_dict(row) for row in rows]
        except Exception:
            if not fire_safe:
                raise
            logger.warning('event_store.fetch_events_since failed', exc_info=True)
            return []

    def fetch_events_by_type_all_runs(
        self,
        event_type: str | EventType,
        *,
        task_id: str | None = None,
        after_id: int = 0,
        fire_safe: bool = True,
    ) -> list[dict]:
        """Return all events of *event_type* across ALL runs, ordered by id.

        The restart-durable (run-agnostic) counterpart to
        ``fetch_events_by_type``: it drops the ``run_id`` scoping so a row
        emitted in a PRIOR orchestrator run (e.g. before a fleet redeploy) is
        still visible.  This is what the durable verified-green checkpoint
        (task 2752) relies on — the run-scoped ``fetch_events_by_type`` cannot
        see a prior run's ``workflow_verify`` green.

        When *task_id* is given, an additional ``task_id = ?`` predicate bounds
        the result set to that one task's rows (a handful, not the whole
        cross-run history).  *after_id* keeps only rows whose events-table id
        is greater than it, so a caller holding a durable watermark reads just
        what came after.  The ``data`` column of every returned row is
        parsed from JSON back to a dict.  Returns an empty list when no rows
        match.  Errors are logged and return [] (read path is fire-safe);
        ``fire_safe=False`` re-raises instead, so a caller can tell a failed
        read from no rows.
        """
        try:
            type_str = event_type.value if isinstance(event_type, EventType) else str(event_type)
            sql = (
                'SELECT id, timestamp, run_id, task_id, event_type, phase, role, '
                '       data, cost_usd, duration_ms '
                'FROM events '
                'WHERE event_type = ?'
            )
            params: list = [type_str]
            if task_id is not None:
                sql += ' AND task_id = ?'
                params.append(task_id)
            if after_id:
                sql += ' AND id > ?'
                params.append(after_id)
            sql += ' ORDER BY id'
            conn = self._connect()
            try:
                rows = conn.execute(sql, tuple(params)).fetchall()
            finally:
                conn.close()
            return [_event_row_dict(row) for row in rows]
        except Exception:
            if not fire_safe:
                raise
            logger.warning(
                'event_store.fetch_events_by_type_all_runs failed', exc_info=True
            )
            return []


def emit_train_merged(
    events: EventStore | None,
    *,
    task_id: str,
    train_id: str,
    member_task_ids: Sequence[str],
    merge_commit_sha: str,
    kind: TrainLandingKind,
    base_sha: str | None = None,
) -> int | None:
    """Write one shared/src/shared/train_merged.py::TrainMerged row and return its id.

    Never raises, since its callers run after main has advanced: an invalid landing is logged and not written.
    """
    if events is None:
        return None
    try:
        landing = TrainMerged(train_id, tuple(member_task_ids), merge_commit_sha, kind, base_sha)
    except ValueError as exc:
        logger.error(
            'event_store.emit_train_merged refused the landing of task %s in train %s: %s',
            task_id, train_id, exc,
        )
        return None
    return events.emit(
        EventType.train_merged, task_id=task_id, phase='merge', data=landing.to_event_data(),
    )
