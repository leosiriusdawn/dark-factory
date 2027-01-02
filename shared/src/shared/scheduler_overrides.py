"""The scheduler-override and park-eviction stores: the one home of both SQLite files.

Overrides (Boost / Pin / Reserve-Now) let operators force a task to dispatch
ahead of scored candidates.  Park-eviction requests let an operator ask the
scheduler to clear a stranded module-lock owner.  The orchestrator scheduler
reads and writes both stores in-process; fused-memory's MCP tools write them
through this same module (via ``asyncio.to_thread``), so every reader and
writer shares one schema, one connection setup and one transaction
implementation.  No other module issues SQL on these files.

Why separate SQLite files?
--------------------------
Task metadata (priority, files, status) lives in the task store, which is
periodically rewritten by reconciliation cycles and ``set_task_status``
calls.  If override rows lived alongside task state they would be silently
dropped every time the reconciler ran a full reify.  A dedicated file makes
"an override survives task-status churn" *structural* rather than something
the application layer has to actively defend.  Park-eviction requests have a
file of their own so a change to either schema cannot reach the other.

Connections and transactions
----------------------------
Every connection is opened one way: autocommit (``isolation_level=None``),
a 30 s busy wait, and the full durability pragmas.  Every writer runs inside
one ``BEGIN IMMEDIATE`` / ``COMMIT`` transaction, rolled back on any
exception, so a read-then-write (pin-order allocation, the reorder
set-equality check) is serialised against concurrent writers from either
process.  Each store method raises :class:`OverrideValidationError` for a bad
argument before it opens a connection.  Constructing a store, though, creates
the file and its schema, so a caller that must touch nothing on rejected input
(the fused-memory tools) runs the public ``validate_*`` checks first; the store
methods call the same checks, so there is one definition of each rule.

The pin journal
---------------
Every override writer runs through one journaled write
(:meth:`OverrideStore._journaled_write`): inside the same ``BEGIN IMMEDIATE``
it snapshots the project's rows before and after the body, inserts the
``pin_transitions`` rows :func:`shared.pin_vocab.transition_rows` derives from
the two snapshots, and bumps ``pin_queue_meta.pin_revision`` (a pin facet
changed) or ``override_revision`` (boost, reserve-now or TTL changed).  A pin
change therefore never commits without its journal row.  :class:`PinJournal`
is the projector's read and sync-marker API over the same file
(orchestrator/src/orchestrator/pin_journal.py::PinJournalProjector).
"""

from __future__ import annotations

import contextlib
import sqlite3
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NamedTuple

from shared.pin_vocab import (
    PIN_TRANSITION_COLUMNS,
    PIN_TRANSITION_INSERT_SQL,
    PIN_TRANSITIONS_DDL,
    DispatchCohort,
    JournalEntry,
    OverrideSource,
    PinActor,
    PinCheckpoint,
    PinMember,
    PinState,
    PinTransitionReason,
    read_source,
    transition_from_row,
    transition_rows,
)
from shared.sqlite_sync_base import CheckpointResult, apply_full_durability_pragmas_sync
from shared.task_priorities import PRIORITY_TIERS, pinned_storage_refusal

__all__ = [
    'VALID_CLEAR_FIELDS',
    'JournalBatch',
    'JournalSyncState',
    'OverrideRow',
    'OverrideStore',
    'OverrideValidationError',
    'ParkEvictionRequestStore',
    'PinJournal',
    'PinOrderCollision',
    'PinRevisions',
    'PruneCounts',
    'normalize_reorder_ids',
    'validate_clear_field',
    'validate_set_override_args',
]

# One lock-wait policy, spelled once: the driver-level connect timeout and the
# busy_timeout pragma must agree, or the wait differs before and after the
# pragma is applied.
_CONNECT_TIMEOUT_S = 30
_BUSY_TIMEOUT_MS = _CONNECT_TIMEOUT_S * 1000


def _connect(db_path: Path) -> sqlite3.Connection:
    """Open the one kind of connection both stores use."""
    conn = sqlite3.connect(
        str(db_path), timeout=_CONNECT_TIMEOUT_S, isolation_level=None
    )
    apply_full_durability_pragmas_sync(conn, busy_timeout_ms=_BUSY_TIMEOUT_MS)
    return conn


def _utc_now() -> datetime:
    return datetime.now(UTC)


@contextlib.contextmanager
def _read_snapshot(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Run the body's reads inside one deferred transaction, so they see one snapshot."""
    conn.execute('BEGIN')
    try:
        yield conn
    finally:
        conn.execute('COMMIT')


@contextlib.contextmanager
def _write_transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Run the body inside ``BEGIN IMMEDIATE``; COMMIT on success, ROLLBACK on any exception.

    IMMEDIATE takes the write lock up front, so a read inside the body and the
    writes that depend on it cannot interleave with another writer's.
    """
    conn.execute('BEGIN IMMEDIATE')
    try:
        yield conn
    except BaseException:
        with contextlib.suppress(sqlite3.Error):
            conn.execute('ROLLBACK')
        raise
    conn.execute('COMMIT')


class _JournaledWrite(NamedTuple):
    """A journaled write's connection and the clock reading taken under its write lock."""

    conn: sqlite3.Connection
    at: datetime


# ---------------------------------------------------------------------------
# Scheduler overrides
# ---------------------------------------------------------------------------

_SCHEMA = """\
CREATE TABLE IF NOT EXISTS overrides (
    project_root  TEXT NOT NULL,
    task_id       TEXT NOT NULL,
    boost_tier    TEXT,
    pinned        INTEGER NOT NULL DEFAULT 0,
    pin_order     INTEGER,
    reserve_now   INTEGER NOT NULL DEFAULT 0,
    ttl_until     TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    source        TEXT NOT NULL DEFAULT 'operator',
    PRIMARY KEY (project_root, task_id)
);

CREATE INDEX IF NOT EXISTS idx_overrides_pinned
    ON overrides(project_root, pinned, pin_order);
"""


_ADD_SOURCE_COLUMN = (
    "ALTER TABLE overrides ADD COLUMN source TEXT NOT NULL DEFAULT 'operator'"
)

VALID_CLEAR_FIELDS: frozenset[str] = frozenset(
    {'boost_tier', 'pinned', 'reserve_now', 'ttl'}
)
"""The field names :meth:`OverrideStore.clear_override` accepts besides None."""


class OverrideValidationError(ValueError):
    """An argument the store refuses; raised before any connection is opened.

    The message is the user-facing text: the fused-memory tools return it
    verbatim as ``{'error': str(exc), 'error_type': 'ValidationError'}``.
    """


class PinOrderCollision(Exception):
    """Raised when two tasks would share the same ``pin_order`` value.

    Carries ``task_id`` (the task being pinned), ``pin_order`` and
    ``conflicting_task_id`` (the task already holding that order) so callers
    can build a structured error without parsing the message.
    """

    def __init__(
        self, *, task_id: str, pin_order: int, conflicting_task_id: str,
    ) -> None:
        self.task_id = task_id
        self.pin_order = pin_order
        self.conflicting_task_id = conflicting_task_id
        super().__init__(
            f'pin_order={pin_order} already in use by task '
            f'{conflicting_task_id}; cannot pin task {task_id}'
        )


def _migrate_add_source_column(conn: sqlite3.Connection) -> None:
    """Add ``source`` to a pre-ownership overrides table, idempotently.

    Two processes may open the same file at once, so losing the race to a
    concurrent ALTER ('duplicate column name') is success, not failure.
    """
    columns = {row[1] for row in conn.execute('PRAGMA table_info(overrides)')}
    if 'source' in columns:
        return
    try:
        conn.execute(_ADD_SOURCE_COLUMN)
    except sqlite3.OperationalError as exc:
        if 'duplicate column name' not in str(exc):
            raise


def _require_aware_ttl(ttl_until: datetime | None) -> None:
    if ttl_until is not None and ttl_until.tzinfo is None:
        raise OverrideValidationError(
            'ttl_until must be timezone-aware; got a naive datetime'
        )


def validate_set_override_args(
    *,
    boost_tier: str | None = None,
    pinned: bool | None = None,
    pin_order: int | None = None,
    ttl_until: datetime | None = None,
) -> None:
    """Refuse the arguments :meth:`OverrideStore.set_override` refuses, touching nothing.

    Raises :class:`OverrideValidationError`.  ``set_override`` calls this
    itself; a caller runs it first only to avoid constructing a store (which
    creates the file) for input that will be rejected.
    """
    refusal = pinned_storage_refusal('boost_tier', boost_tier)
    if refusal is not None:
        raise OverrideValidationError(refusal)
    if boost_tier is not None and boost_tier not in PRIORITY_TIERS:
        raise OverrideValidationError(
            f'boost_tier must be one of {list(PRIORITY_TIERS)}; '
            f'got {boost_tier!r}'
        )

    # pin_order without pinned=True is an invariant violation.  The
    # collision check and auto-assignment only consider pinned=1 rows, so
    # a pin_order on a pinned=0 row is a dangling value the collision
    # check would later ignore, allowing duplicate pin_order values.
    if pin_order is not None and pinned is not True:
        raise OverrideValidationError(
            'pin_order may only be supplied together with pinned=True; '
            f'got pin_order={pin_order!r} with pinned={pinned!r}'
        )

    _require_aware_ttl(ttl_until)


def validate_clear_field(field: str | None) -> None:
    """Refuse a ``field`` :meth:`OverrideStore.clear_override` refuses, touching nothing."""
    if field is not None and field not in VALID_CLEAR_FIELDS:
        raise OverrideValidationError(
            f'field must be one of {sorted(VALID_CLEAR_FIELDS)} or None; '
            f'got {field!r}'
        )


def normalize_reorder_ids(ordered_task_ids: list[str] | str) -> list[str]:
    """Normalise reorder input and refuse duplicates, touching nothing.

    A comma-separated string is split, stripped, and its blank entries are
    dropped.  The duplicate check runs before the set-equality check, since
    ``['A', 'A', 'B']`` against a pin set of ``{A, B}`` would otherwise pass
    that check and rewrite A twice.
    """
    if isinstance(ordered_task_ids, str):
        ordered_task_ids = [
            t.strip() for t in ordered_task_ids.split(',') if t.strip()
        ]
    if len(ordered_task_ids) != len(set(ordered_task_ids)):
        seen: set[str] = set()
        dups: set[str] = set()
        for tid in ordered_task_ids:
            if tid in seen:
                dups.add(tid)
            seen.add(tid)
        raise OverrideValidationError(
            f'reorder_pin_queue: duplicate task ids in input: '
            f'{ordered_task_ids!r} (duplicates: {sorted(dups)!r})'
        )
    return list(ordered_task_ids)


@dataclass(frozen=True)
class OverrideRow:
    """Read-side projection of a single overrides row.

    Omits storage-only columns (``created_at`` / ``updated_at``) so consumers
    don't accidentally depend on bookkeeping internals.
    """

    boost_tier: str | None
    pinned: bool
    pin_order: int | None
    reserve_now: bool
    ttl_until: datetime | None
    source: OverrideSource


_ROW_COLUMNS = 'boost_tier, pinned, pin_order, reserve_now, ttl_until, source'


def _row_to_override(row: Any) -> OverrideRow:
    """Convert a sqlite3 row selected as ``_ROW_COLUMNS`` to an OverrideRow."""
    boost_tier, pinned, pin_order, reserve_now, ttl_until, source = row
    return OverrideRow(
        boost_tier=boost_tier,
        pinned=bool(pinned),
        pin_order=pin_order,
        reserve_now=bool(reserve_now),
        ttl_until=datetime.fromisoformat(ttl_until) if ttl_until else None,
        source=OverrideSource(source),
    )


# Stored TTLs are UTC-normalised (set_override guarantees it), so comparing
# the ISO strings of a UTC ``now`` orders instants correctly.
_EXPIRED_WHERE = 'project_root=? AND ttl_until IS NOT NULL AND ttl_until < ?'


def _expired_params(project_root: str, now: datetime) -> tuple[str, str]:
    """Bind ``_EXPIRED_WHERE`` for *now*."""
    if now.tzinfo is None:
        raise OverrideValidationError(
            'now must be timezone-aware; got a naive datetime'
        )
    return project_root, now.astimezone(UTC).isoformat()


def _read_rows(conn: sqlite3.Connection, project_root: str) -> dict[str, OverrideRow]:
    rows = conn.execute(
        f'SELECT task_id, {_ROW_COLUMNS} FROM overrides WHERE project_root=?',
        (project_root,),
    ).fetchall()
    return {row[0]: _row_to_override(row[1:]) for row in rows}


def _pin_states(rows: Mapping[str, OverrideRow]) -> dict[str, PinState]:
    return {
        tid: PinState(source=row.source, pinned=row.pinned, pin_order=row.pin_order)
        for tid, row in rows.items()
    }


def _override_facet(row: OverrideRow | None) -> tuple[object, ...]:
    """The non-pin columns whose change moves ``override_revision``."""
    if row is None:
        return (None, False, None)
    return (row.boost_tier, row.reserve_now, row.ttl_until)


def _override_changed(
    before: Mapping[str, OverrideRow], after: Mapping[str, OverrideRow],
) -> bool:
    return any(
        _override_facet(before.get(tid)) != _override_facet(after.get(tid))
        for tid in before.keys() | after.keys()
    )


_BUMP_REVISIONS_SQL = """
    INSERT INTO pin_queue_meta
        (project_root, pin_revision, override_revision, updated_at)
    VALUES (?, ?, ?, ?)
    ON CONFLICT(project_root) DO UPDATE SET
        pin_revision      = pin_revision + excluded.pin_revision,
        override_revision = override_revision + excluded.override_revision,
        updated_at        = excluded.updated_at
"""


def _journal_diff(
    conn: sqlite3.Connection,
    project_root: str,
    before: Mapping[str, OverrideRow],
    after: Mapping[str, OverrideRow],
    *,
    reason: PinTransitionReason,
    actor: PinActor,
    effective_at: datetime,
    terminal_statuses: Mapping[str, str | None] | None,
) -> None:
    """Insert the transitions between two snapshots and bump the revisions they move."""
    rows = transition_rows(
        _pin_states(before), _pin_states(after),
        project_root=project_root, reason=reason, actor=actor,
        effective_at=effective_at, terminal_statuses=terminal_statuses,
    )
    conn.executemany(PIN_TRANSITION_INSERT_SQL, [row.insert_params() for row in rows])
    pin_bump = int(bool(rows))
    override_bump = int(_override_changed(before, after))
    if pin_bump or override_bump:
        conn.execute(
            _BUMP_REVISIONS_SQL,
            (project_root, pin_bump, override_bump, effective_at.isoformat()),
        )


def _write_main_health_fix_pin(
    conn: sqlite3.Connection, project_root: str, task_id: str, now_iso: str,
) -> int | None:
    """The writes of :meth:`OverrideStore.pin_main_health_fix`, inside its transaction."""
    existing = conn.execute(
        'SELECT pinned, pin_order, source FROM overrides '
        'WHERE project_root=? AND task_id=?',
        (project_root, task_id),
    ).fetchone()
    if existing is not None:
        pinned, pin_order, source = existing
        match source:
            case OverrideSource.OPERATOR:
                return None
            case OverrideSource.MAIN_HEALTH_FIX:
                if not pinned:
                    return None
                conn.execute(
                    'UPDATE overrides SET reserve_now=1, updated_at=? '
                    'WHERE project_root=? AND task_id=?',
                    (now_iso, project_root, task_id),
                )
                return pin_order
            case OverrideSource.STARVATION_WATCHDOG:
                pass
            case _:
                raise ValueError(
                    f'pin_main_health_fix has no ownership rule for a row of '
                    f'source {source!r} (task {task_id})'
                )
    (head,) = conn.execute(
        'SELECT MIN(1, COALESCE(MIN(pin_order), 1)) FROM overrides '
        'WHERE project_root=? AND pinned=1 AND pin_order IS NOT NULL '
        'AND task_id != ?',
        (project_root, task_id),
    ).fetchone()
    conn.execute(
        'UPDATE overrides SET pin_order = pin_order + 1, updated_at=? '
        'WHERE project_root=? AND pinned=1 AND pin_order IS NOT NULL '
        'AND pin_order >= ? AND task_id != ?',
        (now_iso, project_root, head, task_id),
    )
    conn.execute(
        """
        INSERT INTO overrides
            (project_root, task_id, pinned, pin_order, reserve_now,
             ttl_until, created_at, updated_at, source)
        VALUES (?, ?, 1, ?, 1, NULL, ?, ?, ?)
        ON CONFLICT(project_root, task_id) DO UPDATE SET
            pinned      = 1,
            pin_order   = excluded.pin_order,
            reserve_now = 1,
            ttl_until   = NULL,
            updated_at  = excluded.updated_at,
            source      = excluded.source
        """,
        (
            project_root, task_id, head,
            now_iso, now_iso, OverrideSource.MAIN_HEALTH_FIX,
        ),
    )
    return head


_CLEAR_FIELD_SQL: dict[str, str] = {
    'boost_tier': (
        'UPDATE overrides SET boost_tier=NULL, updated_at=? '
        'WHERE project_root=? AND task_id=?'
    ),
    # Clearing pinned also clears pin_order: pinned=0 implies pin_order IS NULL.
    'pinned': (
        'UPDATE overrides SET pinned=0, pin_order=NULL, updated_at=? '
        'WHERE project_root=? AND task_id=?'
    ),
    'reserve_now': (
        'UPDATE overrides SET reserve_now=0, updated_at=? '
        'WHERE project_root=? AND task_id=?'
    ),
    'ttl': (
        'UPDATE overrides SET ttl_until=NULL, updated_at=? '
        'WHERE project_root=? AND task_id=?'
    ),
}


class OverrideStore:
    """Synchronous SQLite reader/writer for scheduler priority overrides.

    Connect-per-call, WAL journal mode, ``mkdir(parents=True)`` on init.  Safe
    to call from several threads and processes at once: every writer
    serialises under ``BEGIN IMMEDIATE``.
    """

    def __init__(
        self, db_path: Path, *, clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._clock = clock
        # Test hook: called inside set_override's write transaction, between
        # the MAX(pin_order) SELECT and the UPSERT, so a test can probe that
        # the write lock is held across the read-then-write.  It must not
        # wait: a sleep here would trip the timing-dependence gate.
        self._after_max_select: Callable[[], None] | None = None
        self._ensure_schema()
        self.journal = PinJournal(db_path, clock=clock)

    @classmethod
    def if_exists(cls, db_path: Path) -> OverrideStore | None:
        """Open the store at *db_path* only if that file already exists.

        Returns None, creating neither the file nor its directory, when it is
        absent: a reader or checkpointer must not create an empty database
        for a project that never set an override.
        """
        if not db_path.exists():
            return None
        return cls(db_path)

    def _connect(self) -> sqlite3.Connection:
        """Open an autocommit connection with the 30 s busy wait and full pragmas."""
        return _connect(self.db_path)

    def _ensure_schema(self) -> None:
        with closing(self._connect()) as conn:
            conn.executescript(_SCHEMA + PIN_TRANSITIONS_DDL)
            _migrate_add_source_column(conn)

    def _now(self) -> datetime:
        return self._clock().astimezone(UTC)

    @contextlib.contextmanager
    def _journaled_write(
        self,
        project_root: str,
        *,
        reason: PinTransitionReason,
        actor: PinActor,
        terminal_statuses: Mapping[str, str | None] | None = None,
    ) -> Iterator[_JournaledWrite]:
        """One ``BEGIN IMMEDIATE`` write whose pin transitions are journaled with it.

        The clock is read once the write lock is held, so journal seq order
        (commit order) and ``effective_at`` order agree; the body stamps its
        rows with the same reading.  The project's rows are read before and
        after the body; a body that raises journals nothing and rolls back,
        and one that returns early journals what it actually changed.
        """
        with closing(self._connect()) as conn, _write_transaction(conn):
            at = self._now()
            before = _read_rows(conn, project_root)
            yield _JournaledWrite(conn, at)
            _journal_diff(
                conn, project_root, before, _read_rows(conn, project_root),
                reason=reason, actor=actor, effective_at=at,
                terminal_statuses=terminal_statuses,
            )

    def checkpoint(self) -> CheckpointResult:
        """Run ``PRAGMA wal_checkpoint(TRUNCATE)`` and return the result.

        Best-effort: callers (e.g. harness shutdown) should wrap this in
        ``try/except`` so a failure cannot block clean shutdown.
        """
        with closing(self._connect()) as conn:
            busy, log, checkpointed = conn.execute(
                'PRAGMA wal_checkpoint(TRUNCATE)'
            ).fetchone()
            return CheckpointResult(busy=busy, log=log, checkpointed=checkpointed)

    # ------------------------------------------------------------------
    # Write API
    # ------------------------------------------------------------------

    def set_override(
        self,
        project_root: str,
        task_id: str,
        *,
        boost_tier: str | None = None,
        pinned: bool | None = None,
        pin_order: int | None = None,
        reserve_now: bool | None = None,
        ttl_until: datetime | None = None,
        actor: PinActor = PinActor.UNATTRIBUTED,
    ) -> None:
        """Upsert an override row for ``(project_root, task_id)``.

        Only supplied (non-None) keyword arguments are written; unsupplied
        fields preserve existing values via ``COALESCE`` in the UPSERT.

        **Asymmetry note:** ``boost_tier=None`` and ``ttl_until=None`` both
        mean "unchanged" (not supplied), NOT "clear this field".  To null out
        ``boost_tier`` or ``ttl_until`` use :meth:`clear_override` with
        ``field='boost_tier'`` or ``field='ttl'`` respectively.  Passing
        ``pinned=False`` is an explicit write that zeroes ``pinned`` and
        ``pin_order``; by contrast ``pinned=None`` (omitted) means unchanged.
        Use :meth:`clear_override` as the canonical way to clear any field to
        avoid this asymmetry.

        **Ownership:** every call stamps ``source='operator'``, on insert and
        on update alike, so an operator touching a watchdog pin takes it over
        and :meth:`release_watchdog_pin` will no longer delete it.

        Raises :class:`OverrideValidationError` for a bad argument and
        :class:`PinOrderCollision` when the resolved ``pin_order`` is held by
        another pinned task; neither writes anything.
        """
        validate_set_override_args(
            boost_tier=boost_tier,
            pinned=pinned,
            pin_order=pin_order,
            ttl_until=ttl_until,
        )

        with self._journaled_write(
            project_root, reason=PinTransitionReason.OPERATOR_SET, actor=actor,
        ) as (conn, at):
            now_iso = at.isoformat()
            # Resolve auto-assigned pin_order when pinning without an explicit order.
            if pinned is True and pin_order is None:
                # An already-pinned task keeps its pin_order, so re-pinning
                # (e.g. set_override(pinned=True, boost_tier='high')) does not
                # move it: MAX+1 would include the task's own row and shift
                # it to the back.
                already_pinned = conn.execute(
                    'SELECT pin_order FROM overrides '
                    'WHERE project_root=? AND task_id=? AND pinned=1',
                    (project_root, task_id),
                ).fetchone()
                if already_pinned is not None:
                    pin_order = already_pinned[0]
                else:
                    (pin_order,) = conn.execute(
                        'SELECT COALESCE(MAX(pin_order), 0) + 1 '
                        'FROM overrides WHERE project_root=? AND pinned=1',
                        (project_root,),
                    ).fetchone()
                    if self._after_max_select is not None:
                        self._after_max_select()

            # Collision check for explicit or auto-assigned pin_order.
            if pin_order is not None:
                existing = conn.execute(
                    'SELECT task_id FROM overrides '
                    'WHERE project_root=? AND pinned=1 AND pin_order=? AND task_id != ?',
                    (project_root, pin_order, task_id),
                ).fetchone()
                if existing:
                    raise PinOrderCollision(
                        task_id=task_id,
                        pin_order=pin_order,
                        conflicting_task_id=existing[0],
                    )

            pinned_int = int(pinned) if pinned is not None else None
            reserve_now_int = int(reserve_now) if reserve_now is not None else None
            ttl_iso = ttl_until.astimezone(UTC).isoformat() if ttl_until is not None else None

            # pin_order = CASE WHEN new_pinned=0 THEN NULL ELSE COALESCE(...)
            # keeps the invariant pinned=0 -> pin_order IS NULL in one write.
            conn.execute(
                """
                INSERT INTO overrides
                    (project_root, task_id, boost_tier, pinned, pin_order,
                     reserve_now, ttl_until, created_at, updated_at, source)
                VALUES (?, ?, ?, COALESCE(?, 0), ?, COALESCE(?, 0), ?, ?, ?, ?)
                ON CONFLICT(project_root, task_id) DO UPDATE SET
                    boost_tier  = COALESCE(?, boost_tier),
                    pinned      = COALESCE(?, pinned),
                    pin_order   = CASE WHEN ?=0 THEN NULL
                                       ELSE COALESCE(?, pin_order) END,
                    reserve_now = COALESCE(?, reserve_now),
                    ttl_until   = COALESCE(?, ttl_until),
                    updated_at  = ?,
                    source      = ?
                """,
                (
                    # INSERT values
                    project_root, task_id,
                    boost_tier, pinned_int, pin_order,
                    reserve_now_int, ttl_iso,
                    now_iso, now_iso, OverrideSource.OPERATOR,
                    # UPDATE SET values
                    boost_tier, pinned_int,
                    pinned_int, pin_order,
                    reserve_now_int, ttl_iso,
                    now_iso, OverrideSource.OPERATOR,
                ),
            )

    def clear_override(
        self,
        project_root: str,
        task_id: str,
        field: str | None = None,
        *,
        actor: PinActor = PinActor.UNATTRIBUTED,
    ) -> bool:
        """Clear an override row or a single field within it.

        When ``field`` is None, the entire row is deleted.  Otherwise one
        field, named in :data:`VALID_CLEAR_FIELDS`, is nulled/zeroed.
        Clearing ``'pinned'`` also sets ``pin_order=NULL``.

        Returns True iff a row existed (and was modified).
        """
        validate_clear_field(field)
        with self._journaled_write(
            project_root, reason=PinTransitionReason.OPERATOR_CLEAR, actor=actor,
        ) as (conn, at):
            if field is None:
                cur = conn.execute(
                    'DELETE FROM overrides WHERE project_root=? AND task_id=?',
                    (project_root, task_id),
                )
            else:
                cur = conn.execute(
                    _CLEAR_FIELD_SQL[field], (at.isoformat(), project_root, task_id),
                )
            return cur.rowcount > 0

    def reorder_pin_queue(
        self,
        project_root: str,
        ordered_task_ids: list[str] | str,
        *,
        actor: PinActor = PinActor.UNATTRIBUTED,
    ) -> None:
        """Rewrite ``pin_order`` values to match the supplied ordering.

        ``ordered_task_ids`` may be a list or a comma-separated string (blank
        entries ignored).  The supplied set must exactly match the current
        pinned-task set, checked inside the write transaction so a concurrent
        pin cannot land between the check and the rewrite; duplicates, extra
        or missing ids raise :class:`OverrideValidationError` and write
        nothing.
        """
        ordered = normalize_reorder_ids(ordered_task_ids)
        with self._journaled_write(
            project_root, reason=PinTransitionReason.OPERATOR_REORDER, actor=actor,
        ) as (conn, at):
            now_iso = at.isoformat()
            current_ids = {
                r[0] for r in conn.execute(
                    'SELECT task_id FROM overrides WHERE project_root=? AND pinned=1',
                    (project_root,),
                )
            }
            supplied_ids = set(ordered)
            if supplied_ids != current_ids:
                raise OverrideValidationError(
                    f'reorder_pin_queue: ids do not match current pin queue. '
                    f'supplied={sorted(supplied_ids)!r}, '
                    f'expected={sorted(current_ids)!r}'
                )
            for idx, tid in enumerate(ordered, start=1):
                conn.execute(
                    'UPDATE overrides SET pin_order=?, updated_at=? '
                    'WHERE project_root=? AND task_id=?',
                    (idx, now_iso, project_root, tid),
                )

    # ------------------------------------------------------------------
    # Starvation-watchdog pins
    # ------------------------------------------------------------------

    def create_watchdog_pin(
        self,
        project_root: str,
        task_id: str,
        *,
        ttl_until: datetime,
    ) -> int | None:
        """Pin *task_id* at the tail of the queue on the watchdog's behalf.

        Inserts only when the task has no overrides row at all, and returns
        the assigned ``pin_order``.  Returns None, writing nothing, when any
        row exists: an operator's override is never modified, and a TTL on an
        operator row would later let :meth:`clear_expired` delete it.
        """
        _require_aware_ttl(ttl_until)
        with self._journaled_write(
            project_root, reason=PinTransitionReason.WATCHDOG_PIN,
            actor=PinActor.ORCHESTRATOR,
        ) as (conn, at):
            now_iso = at.isoformat()
            existing = conn.execute(
                'SELECT 1 FROM overrides WHERE project_root=? AND task_id=?',
                (project_root, task_id),
            ).fetchone()
            if existing is not None:
                return None
            (pin_order,) = conn.execute(
                'SELECT COALESCE(MAX(pin_order), 0) + 1 '
                'FROM overrides WHERE project_root=? AND pinned=1',
                (project_root,),
            ).fetchone()
            conn.execute(
                'INSERT INTO overrides (project_root, task_id, pinned, '
                'pin_order, ttl_until, created_at, updated_at, source) '
                'VALUES (?, ?, 1, ?, ?, ?, ?, ?)',
                (
                    project_root, task_id, pin_order,
                    ttl_until.astimezone(UTC).isoformat(),
                    now_iso, now_iso, OverrideSource.STARVATION_WATCHDOG,
                ),
            )
            return pin_order

    def release_watchdog_pin(self, project_root: str, task_id: str) -> bool:
        """Delete *task_id*'s row only while the watchdog still owns it.

        The ``source`` predicate inside the single DELETE is the ownership
        check, so a concurrent operator write can never be lost to a
        read-then-delete race.  Returns True iff a row was deleted.
        """
        with self._journaled_write(
            project_root, reason=PinTransitionReason.WATCHDOG_RELEASE,
            actor=PinActor.ORCHESTRATOR,
        ) as (conn, _):
            cur = conn.execute(
                'DELETE FROM overrides '
                'WHERE project_root=? AND task_id=? AND source=?',
                (project_root, task_id, OverrideSource.STARVATION_WATCHDOG),
            )
            return cur.rowcount > 0

    # ------------------------------------------------------------------
    # Main-health fix pins
    # ------------------------------------------------------------------

    def pin_main_health_fix(self, project_root: str, task_id: str) -> int | None:
        """Pin *task_id* at the head of the queue with ``reserve_now`` armed.

        Returns the fix's ``pin_order``, or None when nothing was written.  An
        operator row is never written, and a row this owner holds that is no
        longer pinned means an operator unpinned it, so that unpin stands.
        Only a ``field='pinned'`` clear leaves such a row: a whole-row clear
        leaves none, so the next grant pins the fix again.  A fix this owner
        already pins keeps its place and re-arms ``reserve_now``, even one an
        operator cleared.  Otherwise the fix takes order ``min(1, lowest other
        order)``, every other pin at or after it moves back one place, and a
        watchdog row is taken over with its TTL dropped.  A row of any other
        source raises ``ValueError`` and writes nothing, so a new owner must
        be given its rule here.  Rationale:
        docs/main-health-fix-run-slot-reserve.md (task 10399).
        """
        with self._journaled_write(
            project_root, reason=PinTransitionReason.MAIN_HEALTH_FIX_GRANT,
            actor=PinActor.ORCHESTRATOR,
        ) as (conn, at):
            return _write_main_health_fix_pin(conn, project_root, task_id, at.isoformat())

    # ------------------------------------------------------------------
    # Dispatch
    # ------------------------------------------------------------------

    def settle_dispatch(
        self,
        project_root: str,
        task_id: str,
        *,
        dispatched_at: datetime,
        actor: PinActor = PinActor.ORCHESTRATOR,
    ) -> bool:
        """Record the pin *task_id* held at dispatch, and end what the dispatch fulfils.

        A pinned task gets a ``dispatch_pin_cohorts`` row carrying its source
        and order at *dispatched_at*.  In the same transaction a row the
        watchdog owns is deleted, as :meth:`release_watchdog_pin` would, and
        any other row's armed ``reserve_now`` is cleared, leaving the rest of
        the row as it was.  Returns True iff a row was deleted.
        """
        if dispatched_at.tzinfo is None:
            raise OverrideValidationError(
                'dispatched_at must be timezone-aware; got a naive datetime'
            )
        with self._journaled_write(
            project_root, reason=PinTransitionReason.DISPATCH_RELEASE, actor=actor,
        ) as (conn, at):
            row = conn.execute(
                'SELECT source, pinned, pin_order, reserve_now FROM overrides '
                'WHERE project_root=? AND task_id=?',
                (project_root, task_id),
            ).fetchone()
            if row is None:
                return False
            source, pinned, pin_order, reserve_now = row
            if pinned:
                conn.execute(
                    'INSERT OR IGNORE INTO dispatch_pin_cohorts '
                    '(project_root, task_id, dispatched_at, source, pin_order) '
                    'VALUES (?, ?, ?, ?, ?)',
                    (
                        project_root, task_id,
                        dispatched_at.astimezone(UTC).isoformat(), source, pin_order,
                    ),
                )
            if source != OverrideSource.STARVATION_WATCHDOG:
                if reserve_now:
                    conn.execute(
                        _CLEAR_FIELD_SQL['reserve_now'], (at.isoformat(), project_root, task_id),
                    )
                return False
            conn.execute(
                'DELETE FROM overrides WHERE project_root=? AND task_id=? AND source=?',
                (project_root, task_id, OverrideSource.STARVATION_WATCHDOG),
            )
            return True

    def count_pins(self, project_root: str, source: OverrideSource) -> int:
        """Count pinned rows owned by *source*."""
        with closing(self._connect()) as conn:
            (count,) = conn.execute(
                'SELECT COUNT(*) FROM overrides '
                'WHERE project_root=? AND pinned=1 AND source=?',
                (project_root, source),
            ).fetchone()
            return count

    # ------------------------------------------------------------------
    # GC sweeps
    # ------------------------------------------------------------------

    def clear_terminal(
        self,
        project_root: str,
        terminal_statuses: Mapping[str, str | None],
    ) -> list[str]:
        """Delete override rows for terminal (done/cancelled/etc.) or missing tasks.

        *terminal_statuses* maps each task id to its status (None when the task
        is missing), which each journal row of the deletion carries.  Returns
        the sorted list of task IDs that were deleted.
        """
        if not terminal_statuses:
            return []

        placeholders = ','.join('?' * len(terminal_statuses))
        with self._journaled_write(
            project_root, reason=PinTransitionReason.TERMINAL_GC,
            actor=PinActor.ORCHESTRATOR, terminal_statuses=terminal_statuses,
        ) as (conn, _):
            rows = conn.execute(
                f'DELETE FROM overrides '
                f'WHERE project_root=? AND task_id IN ({placeholders}) '
                f'RETURNING task_id',
                (project_root, *sorted(terminal_statuses)),
            ).fetchall()
            return sorted(r[0] for r in rows)

    def clear_expired(
        self,
        project_root: str,
        now: datetime | None = None,
    ) -> list[str]:
        """Delete override rows whose TTL has expired.

        ``now`` defaults to the store clock's time.  Returns the sorted list of
        deleted task IDs.
        """
        with self._journaled_write(
            project_root, reason=PinTransitionReason.TTL_EXPIRED,
            actor=PinActor.ORCHESTRATOR,
        ) as (conn, at):
            params = _expired_params(project_root, at if now is None else now)
            rows = conn.execute(
                f'DELETE FROM overrides WHERE {_EXPIRED_WHERE} RETURNING task_id',
                params,
            ).fetchall()
            return sorted(r[0] for r in rows)

    def expired_ids(
        self,
        project_root: str,
        now: datetime | None = None,
    ) -> list[str]:
        """The sorted ids :meth:`clear_expired` would delete at *now*, deleting nothing."""
        params = _expired_params(project_root, self._now() if now is None else now)
        with closing(self._connect()) as conn:
            rows = conn.execute(
                f'SELECT task_id FROM overrides WHERE {_EXPIRED_WHERE}',
                params,
            ).fetchall()
            return sorted(r[0] for r in rows)

    # ------------------------------------------------------------------
    # Read API
    # ------------------------------------------------------------------

    def get_overrides(self, project_root: str) -> dict[str, OverrideRow]:
        """Return all override rows for *project_root*, pinned or not, keyed by task_id."""
        with closing(self._connect()) as conn:
            return _read_rows(conn, project_root)

    def revisions(self, project_root: str) -> PinRevisions:
        """The project's pin and override revisions; both 0 before its first change."""
        with closing(self._connect()) as conn:
            row = conn.execute(
                'SELECT pin_revision, override_revision FROM pin_queue_meta '
                'WHERE project_root=?',
                (project_root,),
            ).fetchone()
        return PinRevisions(0, 0) if row is None else PinRevisions(*row)

    def get_pin_queue(
        self,
        project_root: str,
    ) -> list[tuple[str, OverrideRow]]:
        """Return pinned tasks in ascending ``pin_order``.

        Returns a list of ``(task_id, OverrideRow)`` tuples filtered to
        ``pinned=1`` and ordered by ``pin_order ASC``.
        """
        with closing(self._connect()) as conn:
            rows = conn.execute(
                f'SELECT task_id, {_ROW_COLUMNS} '
                'FROM overrides '
                'WHERE project_root=? AND pinned=1 '
                'ORDER BY pin_order ASC',
                (project_root,),
            ).fetchall()
            return [(row[0], _row_to_override(row[1:])) for row in rows]


class PinRevisions(NamedTuple):
    """``pin_queue_meta``'s two counters for one project."""

    pin_revision: int
    override_revision: int


# ---------------------------------------------------------------------------
# The pin journal's projector API
# ---------------------------------------------------------------------------


class JournalSyncState(NamedTuple):
    """How far the projector has synced a project's journal, and how far it goes."""

    synced_seq: int
    max_seq: int


class JournalBatch(NamedTuple):
    """Journal rows above a seq, and dispatch cohorts not yet synced."""

    entries: tuple[JournalEntry, ...]
    cohorts: tuple[DispatchCohort, ...]


class PruneCounts(NamedTuple):
    """Rows :meth:`PinJournal.prune` deleted, per table."""

    transitions: int
    cohorts: int
    command_results: int


_SYNC_STATE_SQL = """
    SELECT
        COALESCE((SELECT synced_seq FROM pin_queue_meta WHERE project_root=?), 0),
        COALESCE((SELECT MAX(seq) FROM pin_transitions WHERE project_root=?), 0)
"""

_SET_SYNCED_SEQ_SQL = """
    INSERT INTO pin_queue_meta (project_root, synced_seq, updated_at)
    VALUES (?, ?, ?)
    ON CONFLICT(project_root) DO UPDATE SET
        synced_seq = excluded.synced_seq,
        updated_at = excluded.updated_at
"""


def _sync_state(conn: sqlite3.Connection, project_root: str) -> JournalSyncState:
    return JournalSyncState(*conn.execute(_SYNC_STATE_SQL, (project_root, project_root)).fetchone())


class PinJournal:
    """The projector's reads and sync markers over scheduler_overrides.db's journal.

    Reached as :attr:`OverrideStore.journal`; it shares the store's file,
    connection setup and transaction implementation.
    """

    def __init__(self, db_path: Path, *, clock: Callable[[], datetime]) -> None:
        self.db_path = db_path
        self._clock = clock

    def sync_state(self, project_root: str) -> JournalSyncState:
        with closing(_connect(self.db_path)) as conn:
            return _sync_state(conn, project_root)

    def pending(self, project_root: str, *, after_seq: int, limit: int) -> JournalBatch:
        """Up to *limit* journal rows above *after_seq*, ascending, and up to *limit* unsynced cohorts."""
        with closing(_connect(self.db_path)) as conn, _read_snapshot(conn):
            entries = conn.execute(
                f'SELECT {PIN_TRANSITION_COLUMNS} FROM pin_transitions '
                'WHERE project_root=? AND seq>? ORDER BY seq LIMIT ?',
                (project_root, after_seq, limit),
            ).fetchall()
            cohorts = conn.execute(
                'SELECT task_id, dispatched_at, source, pin_order '
                'FROM dispatch_pin_cohorts '
                'WHERE project_root=? AND synced_at IS NULL '
                'ORDER BY dispatched_at, task_id LIMIT ?',
                (project_root, limit),
            ).fetchall()
        return JournalBatch(
            entries=tuple(transition_from_row(row) for row in entries),
            cohorts=tuple(
                DispatchCohort(
                    project_root=project_root, task_id=task_id,
                    dispatched_at=datetime.fromisoformat(dispatched_at),
                    source=read_source(source), pin_order=pin_order,
                )
                for task_id, dispatched_at, source, pin_order in cohorts
            ),
        )

    def checkpoint(self, project_root: str, *, at: datetime) -> PinCheckpoint:
        """The live pin membership, read with the journal's max seq in one snapshot."""
        with closing(_connect(self.db_path)) as conn, _read_snapshot(conn):
            members = conn.execute(
                'SELECT task_id, source, pin_order FROM overrides '
                'WHERE project_root=? AND pinned=1 ORDER BY pin_order',
                (project_root,),
            ).fetchall()
            state = _sync_state(conn, project_root)
        return PinCheckpoint(
            project_root=project_root,
            synced_seq=state.max_seq,
            effective_at=at,
            members=tuple(
                PinMember(task_id=tid, source=read_source(source), pin_order=order)
                for tid, source, order in members
            ),
        )

    def mark_synced(
        self,
        project_root: str,
        *,
        through_seq: int,
        cohorts: Sequence[DispatchCohort],
        synced_at: datetime,
    ) -> None:
        """Set synced_seq to *through_seq* and stamp synced_at on exactly *cohorts*."""
        synced_iso = synced_at.astimezone(UTC).isoformat()
        with closing(_connect(self.db_path)) as conn, _write_transaction(conn):
            conn.execute(_SET_SYNCED_SEQ_SQL, (project_root, through_seq, synced_iso))
            conn.executemany(
                'UPDATE dispatch_pin_cohorts SET synced_at=? '
                'WHERE project_root=? AND task_id=? AND dispatched_at=?',
                [
                    (synced_iso, project_root, c.task_id,
                     c.dispatched_at.astimezone(UTC).isoformat())
                    for c in cohorts
                ],
            )

    def reset_sync(self, project_root: str) -> None:
        """Set synced_seq back to 0, so every journal row is projected again."""
        now_iso = self._clock().astimezone(UTC).isoformat()
        with closing(_connect(self.db_path)) as conn, _write_transaction(conn):
            conn.execute(_SET_SYNCED_SEQ_SQL, (project_root, 0, now_iso))

    def prune(self, project_root: str, *, before: datetime) -> PruneCounts:
        """Delete synced journal rows, synced cohorts and command results older than *before*.

        The journal row at synced_seq is always kept, and an unsynced row is
        never deleted.
        """
        cutoff = before.astimezone(UTC).isoformat()
        with closing(_connect(self.db_path)) as conn, _write_transaction(conn):
            transitions = conn.execute(
                'DELETE FROM pin_transitions WHERE project_root=? AND effective_at<? '
                'AND seq < (SELECT synced_seq FROM pin_queue_meta WHERE project_root=?)',
                (project_root, cutoff, project_root),
            ).rowcount
            cohorts = conn.execute(
                'DELETE FROM dispatch_pin_cohorts WHERE project_root=? '
                'AND synced_at IS NOT NULL AND dispatched_at<?',
                (project_root, cutoff),
            ).rowcount
            command_results = conn.execute(
                'DELETE FROM pin_command_results WHERE project_root=? AND created_at<?',
                (project_root, cutoff),
            ).rowcount
        return PruneCounts(transitions, cohorts, command_results)


# ---------------------------------------------------------------------------
# Park-eviction requests
# ---------------------------------------------------------------------------

_PARK_EVICTION_SCHEMA = """\
CREATE TABLE IF NOT EXISTS park_eviction_requests (
    task_id       TEXT NOT NULL,
    project_root  TEXT NOT NULL,
    requested_at  TEXT NOT NULL
);
"""


def _canonical_root(project_root: str) -> str:
    """Return the canonical (resolved, absolute) form of *project_root*.

    Applied on both the enqueue and the drain path, so any spelling of the
    same directory (relative, trailing slash, ``..`` segment, symlink) is
    stored and matched as one stable string by ``WHERE project_root=?``.
    """
    return str(Path(project_root).resolve())


class ParkEvictionRequestStore:
    """Synchronous SQLite store for operator park-eviction requests.

    Operators enqueue a request for a stranded owner via the dashboard or
    MCP; each scheduler tick drains the table atomically and applies the
    live-owner guard before calling ``ModuleLockTable.force_clear``.

    Usage pattern (drain → act → already deleted)::

        task_ids = store.drain(project_root)
        for task_id in task_ids:
            ...  # apply guard and force_clear; row already gone from the DB
    """

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._ensure_schema()

    def _connect(self) -> sqlite3.Connection:
        """Open an autocommit connection with the 30 s busy wait and full pragmas."""
        return _connect(self.db_path)

    def _ensure_schema(self) -> None:
        with closing(self._connect()) as conn:
            conn.executescript(_PARK_EVICTION_SCHEMA)

    def enqueue(
        self,
        task_id: str,
        project_root: str,
        requested_at: str | None = None,
    ) -> None:
        """Insert one park-eviction request row.

        *requested_at* defaults to ``datetime.now(UTC).isoformat()``.
        *project_root* is stored in canonical form (see :func:`_canonical_root`).
        Append-only: two calls for one task store two rows.
        """
        if requested_at is None:
            requested_at = datetime.now(UTC).isoformat()
        with closing(self._connect()) as conn, _write_transaction(conn):
            conn.execute(
                'INSERT INTO park_eviction_requests (task_id, project_root, requested_at) '
                'VALUES (?, ?, ?)',
                (task_id, _canonical_root(project_root), requested_at),
            )

    def drain(self, project_root: str) -> list[str]:
        """Atomically DELETE all rows for *project_root* and return their task_ids.

        One-shot: a second call returns [].  *project_root* is matched in
        canonical form, the same form :meth:`enqueue` stored.
        """
        with closing(self._connect()) as conn, _write_transaction(conn):
            rows = conn.execute(
                'DELETE FROM park_eviction_requests WHERE project_root=? RETURNING task_id',
                (_canonical_root(project_root),),
            ).fetchall()
            return [r[0] for r in rows]
