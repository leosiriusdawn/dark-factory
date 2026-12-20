"""The related-note index: which standalone notes name an earlier record, and the incidents of a vanished warning.

``WriteJournal`` stores and reads these rows (PRD ``plans/write-triage-shadow-prd.md``
§3, leaf δ). A row is written in the same transaction that resolves a source
note's Mem0 intent COMPLETED under exactly one stored id, so it is keyed on the
actual standalone id. ``server/related_notes.py`` reads it and validates every
row against the live records at read time.

This module holds the vocabulary, the DDL, the SQL, the row codecs and
:class:`RelatedNoteIndexStore`, the reads and writes over the journal's
connection, and imports nothing from ``write_journal`` (the
``services/rejected_writes.py`` partition). ``WriteJournal`` builds the store and
hands it out through ``related_note_index_store()``.

``memory_metadata`` is imported lazily, so the journal's import closure, which
the offline scripts load, stays free of mem0 and qdrant.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import aiosqlite
    from shared.async_sqlite_base import AtomicConnection

    from fused_memory.memory_metadata import RelatedNoteReference

logger = logging.getLogger(__name__)


class RelatedNoteStaleness(StrEnum):
    """Why a reference was not shown: the stale-count and incident vocabulary."""

    MISSING = 'missing'
    EDITED = 'edited'
    REPARENTED = 'reparented'
    UNAUTHORIZED = 'unauthorized'


@dataclass(frozen=True, slots=True)
class IndexedRelatedNote:
    """One ``related_note_refs`` row: *source_id* names ``reference.earlier_id``."""

    rowid: int
    source_id: str
    project_id: str
    reference: RelatedNoteReference
    indexed_at: str


@dataclass(frozen=True, slots=True)
class RelatedNoteIncident:
    """A required warning that vanished while its earlier record stayed accessible."""

    source_id: str
    project_id: str
    earlier_id: str
    reason: RelatedNoteStaleness


#: The most earlier ids one lookup may name: the search tool's result clamp.
RELATED_NOTE_LOOKUP_CAP = 1000

RELATED_NOTE_INDEX_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS related_note_refs (
    source_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL,
    earlier_id TEXT NOT NULL,
    earlier_digest TEXT NOT NULL,
    source_digest TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    intent_id TEXT NOT NULL,
    indexed_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rnr_earlier
    ON related_note_refs(project_id, earlier_id, indexed_at);
CREATE TABLE IF NOT EXISTS related_note_incidents (
    source_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL,
    earlier_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    opened_at TEXT NOT NULL
);
"""

INSERT_RELATED_NOTE_SQL = (
    'INSERT OR IGNORE INTO related_note_refs '
    '(source_id, project_id, earlier_id, earlier_digest, source_digest, policy_version, '
    'intent_id, indexed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)'
)

INSERT_INCIDENT_SQL = (
    'INSERT OR IGNORE INTO related_note_incidents '
    '(source_id, project_id, earlier_id, reason, opened_at) VALUES (?, ?, ?, ?, ?)'
)

_ROW_COLUMNS = (
    'rowid, source_id, project_id, earlier_id, earlier_digest, source_digest, '
    'policy_version, indexed_at'
)


#: What stamps a row's ``indexed_at`` or an incident's ``opened_at``; :class:`RelatedNoteIndexStore` takes one.
IndexClock = Callable[[], datetime]


def index_clock() -> datetime:
    """The default :data:`IndexClock`: now, in UTC."""
    return datetime.now(UTC)


def _timestamp(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec='microseconds')


def encode_related_note(
    *, source_id: str, project_id: str, reference: RelatedNoteReference, intent_id: str,
    indexed_at: datetime,
) -> tuple[Any, ...]:
    """The ``INSERT_RELATED_NOTE_SQL`` parameters; the reference's scope is *project_id*."""
    return (
        source_id,
        project_id,
        reference.earlier_id,
        reference.earlier_digest,
        reference.source_digest,
        reference.policy_version,
        intent_id,
        _timestamp(indexed_at),
    )


def decode_related_note(row: sqlite3.Row) -> IndexedRelatedNote:
    """One ``related_note_refs`` row (selected with its rowid): the one decoder of that table."""
    from fused_memory.memory_metadata import RelatedNoteReference  # see the module docstring

    return IndexedRelatedNote(
        rowid=row['rowid'],
        source_id=row['source_id'],
        project_id=row['project_id'],
        reference=RelatedNoteReference(
            earlier_id=row['earlier_id'],
            scope=row['project_id'],
            source_digest=row['source_digest'],
            earlier_digest=row['earlier_digest'],
            policy_version=row['policy_version'],
        ),
        indexed_at=row['indexed_at'],
    )


def encode_incident(incident: RelatedNoteIncident, *, opened_at: datetime) -> tuple[Any, ...]:
    return (
        incident.source_id,
        incident.project_id,
        incident.earlier_id,
        incident.reason.value,
        _timestamp(opened_at),
    )


def decode_incident(row: sqlite3.Row) -> RelatedNoteIncident:
    return RelatedNoteIncident(
        source_id=row['source_id'],
        project_id=row['project_id'],
        earlier_id=row['earlier_id'],
        reason=RelatedNoteStaleness(row['reason']),
    )


def related_note_sources_query(
    project_id: str, earlier_ids: Sequence[str], *, per_earlier: int,
) -> tuple[str, tuple[Any, ...]]:
    """SQL and parameters for at most *per_earlier* rows per earlier id, newest first.

    Raises ``ValueError`` when *earlier_ids* exceeds :data:`RELATED_NOTE_LOOKUP_CAP`
    or *per_earlier* is not positive.
    """
    if len(earlier_ids) > RELATED_NOTE_LOOKUP_CAP:
        raise ValueError(
            f'related-note lookup names {len(earlier_ids)} earlier ids; '
            f'RELATED_NOTE_LOOKUP_CAP is {RELATED_NOTE_LOOKUP_CAP}'
        )
    if per_earlier < 1:
        raise ValueError(f'per_earlier must be positive: {per_earlier!r}')
    placeholders = ', '.join('?' for _ in earlier_ids)
    sql = (
        f'SELECT {_ROW_COLUMNS} FROM ('
        f'SELECT rowid, *, ROW_NUMBER() OVER ('
        'PARTITION BY earlier_id ORDER BY indexed_at DESC, source_id) AS rank '
        f'FROM related_note_refs WHERE project_id = ? AND earlier_id IN ({placeholders})'
        ') WHERE rank <= ? ORDER BY earlier_id, rank'
    )
    return sql, (project_id, *earlier_ids, per_earlier)


def _require_positive_limit(limit: int) -> None:
    """SQLite reads a negative LIMIT as no limit, which would unbound a bounded read."""
    if limit < 1:
        raise ValueError(f'limit must be positive: {limit!r}')


def index_page_query(*, after: int, limit: int) -> tuple[str, tuple[int, int]]:
    """SQL and parameters for the rows past rowid *after*, in rowid order; ``ValueError`` when *limit* < 1."""
    _require_positive_limit(limit)
    return (
        f'SELECT {_ROW_COLUMNS} FROM related_note_refs WHERE rowid > ? ORDER BY rowid LIMIT ?',
        (after, limit),
    )


def erase_related_notes_query(source_ids: Sequence[str]) -> tuple[str, tuple[str, ...]]:
    placeholders = ', '.join('?' for _ in source_ids)
    return (
        f'DELETE FROM related_note_refs WHERE source_id IN ({placeholders})',
        tuple(source_ids),
    )


def incidents_query(*, limit: int) -> tuple[str, tuple[int]]:
    """SQL and parameters for the oldest open incidents; ``ValueError`` when *limit* < 1."""
    _require_positive_limit(limit)
    return (
        'SELECT * FROM related_note_incidents ORDER BY opened_at, rowid LIMIT ?',
        (limit,),
    )


class RelatedNoteIndexStore:
    """The related-note index's reads and writes over the journal's connection.

    Satisfies ``server/related_notes.py::RelatedNoteIndex``. *access* is
    resolved on every call, so a store taken before the journal initializes, or
    across a close and reopen, fails or recovers exactly as the journal does.
    *clock* stamps every index row and incident.
    """

    def __init__(
        self, access: Callable[[], AtomicConnection], *, clock: IndexClock = index_clock,
    ) -> None:
        self._access = access
        self._clock = clock

    async def index_reference(
        self,
        db: aiosqlite.Connection,
        metadata: Mapping[str, Any],
        *,
        intent_id: str,
        source_id: str,
        project_id: str,
    ) -> None:
        """Index the reference in a completed intent's *metadata*, inside the caller's transaction *db*.

        Nothing is written when *metadata* carries no reference. A malformed one, or
        one scoped to another project than the intent's, is logged and not indexed.
        """
        from fused_memory.memory_metadata import (  # see the module docstring
            RELATED_NOTE,
            related_note_reference,
        )

        if RELATED_NOTE not in metadata:
            return
        reference = related_note_reference(metadata, on_malformed=lambda _problem: None)
        if reference is None or reference.scope != project_id:
            logger.warning(
                'related-note reference not indexed (malformed or out of scope): '
                'intent=%s source=%s', intent_id, source_id,
            )
            return
        await db.execute(INSERT_RELATED_NOTE_SQL, encode_related_note(
            source_id=source_id, project_id=project_id, reference=reference,
            intent_id=intent_id, indexed_at=self._clock(),
        ))

    async def related_note_sources(
        self, project_id: str, earlier_ids: Sequence[str], *, per_earlier: int,
    ) -> Mapping[str, tuple[IndexedRelatedNote, ...]]:
        """At most *per_earlier* indexed sources per earlier id in *project_id*, newest first.

        Only earlier ids with rows appear. Raises on failure, and ``ValueError`` as
        :func:`related_note_sources_query` does.
        """
        if not earlier_ids:
            return {}
        sql, params = related_note_sources_query(project_id, earlier_ids, per_earlier=per_earlier)
        found: dict[str, list[IndexedRelatedNote]] = {}
        for row in await self._access().read_all(sql, params):
            note = decode_related_note(row)
            found.setdefault(note.reference.earlier_id, []).append(note)
        return {earlier_id: tuple(notes) for earlier_id, notes in found.items()}

    async def related_note_index_page(
        self, *, after: int, limit: int,
    ) -> tuple[IndexedRelatedNote, ...]:
        """The index rows past rowid *after*, at most *limit*, in rowid order; raises on failure."""
        sql, params = index_page_query(after=after, limit=limit)
        return tuple(decode_related_note(row) for row in await self._access().read_all(sql, params))

    async def erase_related_notes(self, source_ids: Sequence[str]) -> int:
        """Erase the index rows of *source_ids*; returns the rows erased."""
        if not source_ids:
            return 0
        sql, params = erase_related_notes_query(source_ids)
        async with self._access().write() as db:
            cursor = await db.execute(sql, params)
            return cursor.rowcount

    async def open_related_note_incidents(self, incidents: Sequence[RelatedNoteIncident]) -> int:
        """Open each incident not already open for its source; returns the incidents opened."""
        opened_at = self._clock()
        opened = 0
        async with self._access().write() as db:
            for incident in incidents:
                cursor = await db.execute(INSERT_INCIDENT_SQL, encode_incident(incident, opened_at=opened_at))
                opened += cursor.rowcount
        return opened

    async def related_note_incidents(self, *, limit: int) -> tuple[RelatedNoteIncident, ...]:
        """The open incidents, oldest first, at most *limit*; raises on failure."""
        sql, params = incidents_query(limit=limit)
        return tuple(decode_incident(row) for row in await self._access().read_all(sql, params))
