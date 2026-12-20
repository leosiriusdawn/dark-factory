"""The related-note index: which standalone notes name an earlier record, and the incidents of a vanished warning.

``WriteJournal`` stores and reads these rows (PRD ``plans/write-triage-shadow-prd.md``
§3, leaf δ). A row is written in the same transaction that resolves a source
note's Mem0 intent COMPLETED under exactly one stored id, so it is keyed on the
actual standalone id. ``server/related_notes.py`` reads it and validates every
row against the live records at read time.

This module holds the vocabulary, the DDL, the SQL and the row codecs, and
imports nothing from ``write_journal`` (the ``services/rejected_writes.py``
partition).
"""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from fused_memory.memory_metadata import RelatedNoteReference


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


def index_clock() -> datetime:
    """The instant a row is indexed or an incident opened."""
    return datetime.now(UTC)


def _timestamp(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec='microseconds')


def encode_related_note(
    *, source_id: str, project_id: str, reference: RelatedNoteReference, intent_id: str,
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
        _timestamp(index_clock()),
    )


def decode_related_note(row: sqlite3.Row) -> IndexedRelatedNote:
    """One ``related_note_refs`` row (selected with its rowid): the one decoder of that table."""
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


def encode_incident(incident: RelatedNoteIncident) -> tuple[Any, ...]:
    return (
        incident.source_id,
        incident.project_id,
        incident.earlier_id,
        incident.reason.value,
        _timestamp(index_clock()),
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


def index_page_query(*, after: int, limit: int) -> tuple[str, tuple[int, int]]:
    """SQL and parameters for the rows past rowid *after*, in rowid order."""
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
    return (
        'SELECT * FROM related_note_incidents ORDER BY opened_at, rowid LIMIT ?',
        (limit,),
    )
