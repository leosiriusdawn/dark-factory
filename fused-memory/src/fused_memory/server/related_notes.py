"""Related notes: a standalone warning shown beside the earlier record it qualifies.

PRD ``plans/write-triage-shadow-prd.md`` §3, leaf δ. When write triage keeps a
new note STANDALONE but both its passes said it extends an earlier record, the
new note (the *source*) carries a server-only ``memory_metadata.RELATED_NOTE``
reference naming that earlier record. A read that returns the earlier record
without the source then shows the source beside it, in a labelled
``related_notes`` field, so the warning cannot be missed. The source is never
grouped under the earlier record: when the source is itself in the reply it
stays its own hit at its own rank and no preview is added.

:func:`project_related_notes` is the pure renderer. The live reads call it
after their own ranking and grouping, and the shadow (leaf ε) calls it on
scratch replies, so both show the same thing for the same notes.
"""

from __future__ import annotations

import logging
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Protocol

from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.memory_metadata import child_parent_id, related_note_reference
from fused_memory.models.enums import SourceStore
from fused_memory.server.grouped_read import (
    amendment_clip,
    nested_entry_metadata,
    represented_child_ids,
    require_positive_text_cap,
)
from fused_memory.services.related_note_index import (
    RELATED_NOTE_LOOKUP_CAP,
    IndexedRelatedNote,
    RelatedNoteIncident,
    RelatedNoteStaleness,
)
from fused_memory.utils.clip_disclosure import truncation_fields
from fused_memory.utils.mem0_content_keys import mem0_payload_text

logger = logging.getLogger(__name__)

#: The entry field that carries the previews.
RELATED_NOTES_KEY = 'related_notes'

#: The reply field a contained decoration fault sets: ``{'error_type': <class name>}``.
RELATED_NOTES_UNAVAILABLE_KEY = 'related_notes_unavailable'

#: Every preview's label: the reader is told it is a separate record, not an amendment.
RELATED_NOTE_LABEL = 'Related note (separate record)'

#: The newest notes shown beside one earlier record.
PER_EARLIER_LIMIT = 2

#: The previews one reply carries at most, filled in the reply's rank order.
PER_REPLY_LIMIT = 4


class ReadSurface(StrEnum):
    """The three read replies a related note can decorate."""

    SEARCH = 'search'
    EXACT = 'exact'
    METADATA = 'metadata'


@dataclass(frozen=True, slots=True)
class _SurfaceShape:
    """Where one surface's entries keep their id, and which nested blocks they show."""

    id_key: str
    #: Paths to grouped blocks inside an entry. A block's own ``id`` and every
    #: child it represents (``grouped_read.represented_child_ids``) are visible.
    block_paths: tuple[tuple[str, ...], ...]
    #: True where a reply mixes stores: only an entry marked as a Mem0 hit can
    #: be an earlier record. The other surfaces answer Mem0 records only.
    mixed_stores: bool = False


#: One table, so the three surfaces cost one mechanism.
_SURFACE_SHAPES: Mapping[ReadSurface, _SurfaceShape] = {
    ReadSurface.SEARCH: _SurfaceShape('id', (('grouped',),), mixed_stores=True),
    ReadSurface.EXACT: _SurfaceShape('memory_id', (('grouped',), ('grouped', 'parent'))),
    ReadSurface.METADATA: _SurfaceShape('id', ()),
}


@dataclass(frozen=True, slots=True)
class RelatedNote:
    """One authorized source note, ready to render beside *earlier_id*.

    *origin* is the source's projected origin tags and marks (``grouped_read.nested_entry_metadata``),
    so a consumer can filter a foreign-origin preview as it filters a nested amendment.
    """

    source_id: str
    earlier_id: str
    text: str
    created_at: str | None
    origin: Mapping[str, str | list[str]]

    @classmethod
    def from_record(cls, earlier_id: str, record: Mapping[str, Any]) -> RelatedNote:
        """The note for a source *record* shaped like ``get_memory_by_id``'s ``{'id', 'content', 'metadata'}``."""
        payload = record.get('metadata') or {}
        created_at = payload.get('created_at')
        return cls(
            source_id=str(record.get('id') or ''),
            earlier_id=earlier_id,
            text=mem0_payload_text(payload) or str(record.get('content') or ''),
            created_at=created_at if isinstance(created_at, str) else None,
            origin=nested_entry_metadata(payload),
        )


@dataclass(frozen=True, slots=True)
class Projection:
    """A rendered reply: new *entries*, and how many valid notes the display limits left out."""

    entries: list[dict[str, Any]]
    capacity_suppressed: int


def entry_id(entry: Mapping[str, Any], surface: ReadSurface) -> str | None:
    """The record id *entry* answers with on *surface*, or ``None`` when it has none."""
    value = entry.get(_SURFACE_SHAPES[surface].id_key)
    return value if isinstance(value, str) and value else None


def _block_at(entry: Mapping[str, Any], path: tuple[str, ...]) -> Mapping[str, Any] | None:
    node: Any = entry
    for key in path:
        if not isinstance(node, Mapping):
            return None
        node = node.get(key)
    return node if isinstance(node, Mapping) else None


def visible_ids(entries: Sequence[Mapping[str, Any]], surface: ReadSurface) -> set[str]:
    """Every record id the reply already shows: its entries and the children their blocks represent."""
    shape = _SURFACE_SHAPES[surface]
    ids: set[str] = set()
    for entry in entries:
        if (own := entry_id(entry, surface)) is not None:
            ids.add(own)
        for path in shape.block_paths:
            block = _block_at(entry, path)
            if block is None:
                continue
            block_id = block.get('id')
            if isinstance(block_id, str) and block_id:
                ids.add(block_id)
            ids |= represented_child_ids(block)
    return ids


def _newest_first(notes: Sequence[RelatedNote]) -> list[RelatedNote]:
    """Newest ``created_at`` first; equal times in ascending source-id order."""
    by_id = sorted(notes, key=lambda note: note.source_id)
    return sorted(by_id, key=lambda note: note.created_at or '', reverse=True)


def _preview(note: RelatedNote, text_cap: int) -> dict[str, Any]:
    clip = amendment_clip(note.text, text_cap)
    preview: dict[str, Any] = {
        'label': RELATED_NOTE_LABEL,
        'id': note.source_id,
        'content': clip.text,
        'created_at': note.created_at,
    }
    # Omitted (never ``{}``) when the source carries no origin tag, as on a nested amendment.
    if note.origin:
        preview['metadata'] = dict(note.origin)
    preview.update(truncation_fields(clip.fact))
    return preview


def project_related_notes(
    entries: Sequence[Mapping[str, Any]],
    notes: Sequence[RelatedNote],
    *,
    surface: ReadSurface,
    text_cap: int,
) -> Projection:
    """Render *notes* beside the earlier records in *entries*; pure, and the ε shadow's renderer.

    *notes* must already be authorized: this function decides only WHERE a note
    shows, never WHETHER it may. It never mutates its input and returns a new
    list whose decorated entries are new dicts.

    * A note whose source the reply already shows (an entry, or a child its
      grouped block represents) is not shown: the source stays itself.
    * Each earlier entry shows at most :data:`PER_EARLIER_LIMIT` notes, newest
      first, and the reply at most :data:`PER_REPLY_LIMIT`, filled in the
      reply's rank order. The notes those limits leave out are counted in
      ``capacity_suppressed``.
    * One hop: a preview never carries previews of its own.
    * A preview's text is ``grouped_read.amendment_clip`` at *text_cap*, the
      same cut an amendment gets, with its truncation fact when cut.
    """
    require_positive_text_cap(text_cap)
    shown_ids = visible_ids(entries, surface)
    by_earlier: dict[str, dict[str, RelatedNote]] = {}
    for note in notes:
        if note.source_id in shown_ids:
            continue
        by_earlier.setdefault(note.earlier_id, {}).setdefault(note.source_id, note)

    rendered: list[dict[str, Any]] = []
    shown = 0
    suppressed = 0
    for entry in entries:
        own = entry_id(entry, surface)
        candidates = by_earlier.pop(own, None) if own is not None else None
        if not candidates:
            rendered.append(dict(entry))
            continue
        ranked = _newest_first(list(candidates.values()))
        room = max(0, min(PER_EARLIER_LIMIT, PER_REPLY_LIMIT - shown))
        chosen = ranked[:room]
        suppressed += len(ranked) - len(chosen)
        if not chosen:
            rendered.append(dict(entry))
            continue
        shown += len(chosen)
        rendered.append({**entry, RELATED_NOTES_KEY: [_preview(note, text_cap) for note in chosen]})
    return Projection(entries=rendered, capacity_suppressed=suppressed)


# ---------------------------------------------------------------------------
# Live decoration: one index lookup, one batched hydration, a flat validation.
# ---------------------------------------------------------------------------

class RelatedNoteIndex(Protocol):
    """The index calls this module makes; ``services/related_note_index.py::RelatedNoteIndexStore`` answers them."""

    async def related_note_sources(
        self, project_id: str, earlier_ids: Sequence[str], *, per_earlier: int,
    ) -> Mapping[str, tuple[IndexedRelatedNote, ...]]: ...

    async def open_related_note_incidents(self, incidents: Sequence[RelatedNoteIncident]) -> int: ...

    async def related_note_index_page(
        self, *, after: int, limit: int,
    ) -> tuple[IndexedRelatedNote, ...]: ...

    async def erase_related_notes(self, source_ids: Sequence[str]) -> int: ...


class RelatedNoteStore(Protocol):
    """The record read this module makes; ``services/memory_service.py::MemoryService`` answers it."""

    async def get_memories_by_ids(
        self, project_id: str, memory_ids: Sequence[str],
    ) -> dict[str, dict]: ...


#: The most record ids (sources plus their earlier records) one reply hydrates.
#: Candidate rows past it are counted as ``hydration_overflow`` and never read.
HYDRATION_CAP = 32

#: The index rows considered per earlier record: deliberately more than
#: :data:`PER_EARLIER_LIMIT`. Read-time validation drops stale rows (an edited,
#: reparented or unauthorized source keeps its index row; only the orphan sweep
#: erases rows, and only those whose source or earlier record is gone), so a
#: lookup that took only the display limit would let those rows take every slot.
#: The display limits are applied after validation, by the hydrated
#: ``created_at``, in :func:`project_related_notes`. Past this many rows on one
#: earlier record, an older valid note can still be hidden by newer rows (stale
#: rows, or visible sources such as amendments repair reparented onto it): the
#: lookup asks for one row more, and an earlier record that has it is counted
#: as ``window_exhausted``, so that loss is visible.
CANDIDATES_PER_EARLIER = 8


def earlier_candidates(entries: Sequence[Mapping[str, Any]], surface: ReadSurface) -> list[str]:
    """The ids of *entries* that may be earlier records, in rank order, at most the lookup cap."""
    shape = _SURFACE_SHAPES[surface]
    ids: dict[str, None] = {}
    for entry in entries:
        if shape.mixed_stores and entry.get('source_store') != SourceStore.mem0:
            continue
        if (own := entry_id(entry, surface)) is not None:
            ids[own] = None
    return list(ids)[:RELATED_NOTE_LOOKUP_CAP]


@dataclass(frozen=True, slots=True)
class Verdict:
    """What read-time validation found for one index row.

    *stale* is ``None`` for a note that may be shown. *earlier_valid* says the
    earlier record is present with its bound text, i.e. its advice is still
    accessible, which is what makes a vanished warning an incident.
    """

    stale: RelatedNoteStaleness | None
    earlier_valid: bool


def validate(
    row: IndexedRelatedNote, records: Mapping[str, Mapping[str, Any]], *, project_id: str,
) -> Verdict:
    """Validate one index *row* against the hydrated *records*, as one flat sequence of checks."""
    reference = row.reference
    earlier = records.get(reference.earlier_id)
    if earlier is None:
        return Verdict(RelatedNoteStaleness.MISSING, earlier_valid=False)
    if text_sha256(str(earlier.get('content') or '')) != reference.earlier_digest:
        return Verdict(RelatedNoteStaleness.EDITED, earlier_valid=False)
    source = records.get(row.source_id)
    if source is None:
        return Verdict(RelatedNoteStaleness.MISSING, earlier_valid=True)
    payload = source.get('metadata') or {}
    if reference.scope != project_id or related_note_reference(payload) != reference:
        return Verdict(RelatedNoteStaleness.UNAUTHORIZED, earlier_valid=True)
    if child_parent_id(payload) is not None:
        return Verdict(RelatedNoteStaleness.REPARENTED, earlier_valid=True)
    if text_sha256(str(source.get('content') or '')) != reference.source_digest:
        return Verdict(RelatedNoteStaleness.EDITED, earlier_valid=True)
    return Verdict(None, earlier_valid=True)


def incident_for(
    row: IndexedRelatedNote, verdict: Verdict, source: Mapping[str, Any] | None,
) -> RelatedNoteIncident | None:
    """The incident a stale *row* opens, or ``None``: the one incident rule.

    A required warning that vanished while its earlier advice stays accessible
    is an incident. A changed or missing earlier record no longer carries the
    advice the warning qualified. A source reparented onto that earlier record
    is not an incident either: the grouped surfaces (search and the exact read)
    show it beside the earlier record as its amendment, unless the amendment
    list is truncated. The raw metadata read groups nothing, so there it is
    shown only if the read's filters match it.
    """
    if verdict.stale is None or not verdict.earlier_valid:
        return None
    reparented_onto_earlier = (
        verdict.stale is RelatedNoteStaleness.REPARENTED
        and source is not None
        and child_parent_id(source.get('metadata')) == row.reference.earlier_id
    )
    if reparented_onto_earlier:
        return None
    return RelatedNoteIncident(
        source_id=row.source_id,
        project_id=row.project_id,
        earlier_id=row.reference.earlier_id,
        reason=verdict.stale,
    )


@dataclass(frozen=True, slots=True)
class Decoration:
    """One decorated reply: its new *entries* and what validation and the limits left out.

    *capacity_suppressed* counts only valid notes the display limits left out,
    as :class:`Projection` does. *hydration_overflow* counts the candidate rows
    past :data:`HYDRATION_CAP`, never hydrated and so never validated.
    *window_exhausted* counts the earlier records with more than
    :data:`CANDIDATES_PER_EARLIER` index rows, whose oldest rows were not considered.
    *hydrated* counts the candidate rows that were hydrated and validated.
    """

    entries: list[dict[str, Any]]
    stale: Mapping[RelatedNoteStaleness, int]
    capacity_suppressed: int
    incidents: tuple[RelatedNoteIncident, ...]
    window_exhausted: int = 0
    hydration_overflow: int = 0
    hydrated: int = 0


async def decorate_related_notes(
    entries: Sequence[Mapping[str, Any]],
    *,
    surface: ReadSurface,
    project_id: str,
    index: RelatedNoteIndex,
    store: RelatedNoteStore,
    text_cap: int,
) -> Decoration:
    """Decorate *entries* with their authorized related notes; the stateless core.

    One index lookup for the reply's earlier ids, considering at most
    :data:`CANDIDATES_PER_EARLIER` rows each, newest first; when it finds no
    row, nothing else is read. Otherwise one batched hydration of the candidate
    sources and their earlier records, at most :data:`HYDRATION_CAP` ids (rows
    past it are counted in ``hydration_overflow``), a flat validation of each
    row (:func:`validate`), and :func:`project_related_notes` over the valid
    notes, which alone applies the display limits. So a stale row takes a valid
    note's slot only when one earlier record has more than
    :data:`CANDIDATES_PER_EARLIER` rows, and such a record is counted in
    ``window_exhausted``. Any fault propagates: :class:`RelatedNotes` contains it.
    """
    earlier_ids = earlier_candidates(entries, surface)
    rows_by_earlier = (
        await index.related_note_sources(
            project_id, earlier_ids, per_earlier=CANDIDATES_PER_EARLIER + 1,
        )
        if earlier_ids else {}
    )
    window_exhausted = sum(
        1 for found in rows_by_earlier.values() if len(found) > CANDIDATES_PER_EARLIER
    )
    shown_ids = visible_ids(entries, surface)
    rows = [
        row
        for earlier_id in earlier_ids
        for row in rows_by_earlier.get(earlier_id, ())[:CANDIDATES_PER_EARLIER]
        if row.source_id not in shown_ids
    ]
    if not rows:
        return Decoration(
            entries=[dict(entry) for entry in entries],
            stale={},
            capacity_suppressed=0,
            incidents=(),
            window_exhausted=window_exhausted,
            hydration_overflow=0,
        )

    candidates: list[IndexedRelatedNote] = []
    wanted: dict[str, None] = {}
    overflow = 0
    for row in rows:
        ids = {row.source_id: None, row.reference.earlier_id: None}
        if len(wanted | ids) > HYDRATION_CAP:
            overflow += 1
            continue
        wanted |= ids
        candidates.append(row)
    records = await store.get_memories_by_ids(project_id, list(wanted))

    stale: dict[RelatedNoteStaleness, int] = {}
    incidents: list[RelatedNoteIncident] = []
    notes: list[RelatedNote] = []
    for row in candidates:
        verdict = validate(row, records, project_id=project_id)
        source = records.get(row.source_id)
        if verdict.stale is None and source is not None:
            notes.append(RelatedNote.from_record(row.reference.earlier_id, source))
            continue
        if verdict.stale is not None:
            stale[verdict.stale] = stale.get(verdict.stale, 0) + 1
        if (incident := incident_for(row, verdict, source)) is not None:
            incidents.append(incident)

    projection = project_related_notes(entries, notes, surface=surface, text_cap=text_cap)
    return Decoration(
        entries=projection.entries,
        stale=stale,
        capacity_suppressed=projection.capacity_suppressed,
        incidents=tuple(incidents),
        window_exhausted=window_exhausted,
        hydration_overflow=overflow,
        hydrated=len(candidates),
    )


#: The index rows searched for one note beside its earlier record.
_NOTE_LOOKUP_ROWS = 1000


async def note_may_be_shown(
    project_id: str, source_id: str, earlier_id: str, *, index: RelatedNoteIndex, store: RelatedNoteStore,
) -> bool:
    """Whether a read of *earlier_id* may show *source_id* beside it, by the live reads' own :func:`validate`.

    A note that newer ones crowd out of a reply still may be shown: the display
    limits say how many notes fit, not which are readable. Any fault propagates.
    """
    rows = await index.related_note_sources(project_id, [earlier_id], per_earlier=_NOTE_LOOKUP_ROWS)
    row = next((row for row in rows.get(earlier_id, ()) if row.source_id == source_id), None)
    if row is None:
        return False
    records = await store.get_memories_by_ids(project_id, [source_id, earlier_id])
    return validate(row, records, project_id=project_id).stale is None


@dataclass(frozen=True, slots=True)
class DecoratedReply:
    """What a read tool returns: *entries*, and ``{'error_type'}`` when a fault omitted the previews."""

    entries: list[dict[str, Any]]
    unavailable: dict[str, str] | None = None


@dataclass(frozen=True, slots=True)
class RelatedNoteStatus:
    """This process's related-note counters since start."""

    stale: Mapping[RelatedNoteStaleness, int] = field(default_factory=dict)
    capacity_suppressed: int = 0
    hydration_overflow: int = 0
    window_exhausted: int = 0
    previews_shown: int = 0
    faults: int = 0
    incidents_opened: int = 0
    incident_faults: int = 0
    suppressed_reads: int = 0
    orphans_erased: int = 0


@dataclass(frozen=True, slots=True)
class SweepReport:
    """One orphan-sweep pass: rows examined, erased, incidents opened, and the next cursor."""

    scanned: int
    erased: int
    incidents_opened: int
    next_after: int


def _never_suppressed() -> bool:
    return False


#: The most sources :class:`RelatedNotes` remembers as having an open incident.
#: Incidents are never closed or pruned (``services/journal_retention.py`` keeps
#: them whole), so a remembered source never needs its write again; past the cap
#: the oldest is forgotten and costs at most one more no-op write.
KNOWN_OPEN_INCIDENTS_CAP = 4096


class ReadTimer(Protocol):
    """What times the decoration of a served reply; ``server/triage_latency.py::LatencyLog`` answers it."""

    def now(self) -> float: ...

    def note_read(self, since: float, *, noted: bool) -> None: ...


class RelatedNotes:
    """The live decoration: the read switch, fault containment, durable incidents and counters.

    *index* is the journal's ``WriteJournal.related_note_index_store()`` and
    *store* the ``MemoryService``.
    *reads_suppressed* is the emergency read switch: while it answers True no
    lookup runs and replies are left as they are. A fault anywhere in the
    decoration leaves the reply's entries unchanged and is reported as
    ``RELATED_NOTES_UNAVAILABLE_KEY``; it never fails the read. *timer* is
    told how long each decoration took, and whether it had a note to consider
    or failed; a suppressed read is not timed.

    A read opens an incident only for a source not yet known to have one, so
    repeated reads of the same stale row do not each take the journal's write
    lock (:data:`KNOWN_OPEN_INCIDENTS_CAP`).
    """

    def __init__(
        self,
        index: RelatedNoteIndex,
        store: RelatedNoteStore,
        *,
        reads_suppressed: Callable[[], bool] = _never_suppressed,
        timer: ReadTimer | None = None,
    ) -> None:
        self._index = index
        self._store = store
        self._reads_suppressed = reads_suppressed
        self._timer = timer
        self._known_open: OrderedDict[str, None] = OrderedDict()
        self._stale: dict[RelatedNoteStaleness, int] = dict.fromkeys(RelatedNoteStaleness, 0)
        self._capacity_suppressed = 0
        self._hydration_overflow = 0
        self._window_exhausted = 0
        self._previews_shown = 0
        self._faults = 0
        self._incidents_opened = 0
        self._incident_faults = 0
        self._suppressed_reads = 0
        self._orphans_erased = 0

    def status(self) -> RelatedNoteStatus:
        return RelatedNoteStatus(
            stale=dict(self._stale),
            capacity_suppressed=self._capacity_suppressed,
            hydration_overflow=self._hydration_overflow,
            window_exhausted=self._window_exhausted,
            previews_shown=self._previews_shown,
            faults=self._faults,
            incidents_opened=self._incidents_opened,
            incident_faults=self._incident_faults,
            suppressed_reads=self._suppressed_reads,
            orphans_erased=self._orphans_erased,
        )

    async def decorate(
        self,
        entries: Sequence[Mapping[str, Any]],
        *,
        surface: ReadSurface,
        project_id: str,
        text_cap: int,
    ) -> DecoratedReply:
        """*entries* with their related notes, or unchanged with ``unavailable`` on a fault."""
        started = self._start_timing()
        reply, noted = await self._decorate(
            entries, surface=surface, project_id=project_id, text_cap=text_cap,
        )
        if noted is not None:
            self._finish_timing(started, noted=noted)
        return reply

    def showing(self) -> bool:
        """Whether reads show related notes now: the emergency switch is off."""
        return not self._reads_suppressed()

    def _start_timing(self) -> float | None:
        if self._timer is None:
            return None
        try:
            return self._timer.now()
        except Exception as exc:  # timing must never cost the read
            logger.warning('related notes: the read timer failed (%s)', type(exc).__name__)
            return None

    def _finish_timing(self, started: float | None, *, noted: bool) -> None:
        if self._timer is None or started is None:
            return
        try:
            self._timer.note_read(started, noted=noted)
        except Exception as exc:  # timing must never cost the read
            logger.warning('related notes: a read was not timed (%s)', type(exc).__name__)

    async def _decorate(
        self,
        entries: Sequence[Mapping[str, Any]],
        *,
        surface: ReadSurface,
        project_id: str,
        text_cap: int,
    ) -> tuple[DecoratedReply, bool | None]:
        """The reply, and whether it had a note to consider or failed; ``None`` when reads are suppressed."""
        try:
            if self._reads_suppressed():
                self._suppressed_reads += 1
                return DecoratedReply([dict(entry) for entry in entries]), None
            decoration = await decorate_related_notes(
                entries, surface=surface, project_id=project_id,
                index=self._index, store=self._store, text_cap=text_cap,
            )
        except Exception as exc:
            # Class name and project only: a message could carry record text.
            logger.warning(
                'related notes: decoration FAILED (%s) for project=%s; replying without previews',
                type(exc).__name__, project_id,
            )
            self._faults += 1
            return DecoratedReply(
                [dict(entry) for entry in entries], {'error_type': type(exc).__name__},
            ), True
        for reason, count in decoration.stale.items():
            self._stale[reason] += count
        self._capacity_suppressed += decoration.capacity_suppressed
        self._hydration_overflow += decoration.hydration_overflow
        self._window_exhausted += decoration.window_exhausted
        self._previews_shown += sum(
            len(entry.get(RELATED_NOTES_KEY) or ()) for entry in decoration.entries
        )
        await self._open_incidents(decoration.incidents)
        return DecoratedReply(decoration.entries), decoration.hydrated > 0

    async def _open_incidents(self, incidents: Sequence[RelatedNoteIncident]) -> None:
        """Open the *incidents* not known open, durably; a failure is counted, never raised into a read."""
        unknown = [incident for incident in incidents if incident.source_id not in self._known_open]
        if not unknown:
            return
        try:
            opened = await self._index.open_related_note_incidents(unknown)
        except Exception as exc:
            logger.warning(
                'related notes: opening %d incident(s) FAILED (%s)', len(unknown), type(exc).__name__,
            )
            self._incident_faults += 1
            return
        self._incidents_opened += opened
        self._remember_open(unknown)

    def _remember_open(self, incidents: Sequence[RelatedNoteIncident]) -> None:
        """Remember *incidents* as durably open: opened now, or already open (INSERT OR IGNORE)."""
        for incident in incidents:
            self._known_open[incident.source_id] = None
            self._known_open.move_to_end(incident.source_id)
        while len(self._known_open) > KNOWN_OPEN_INCIDENTS_CAP:
            self._known_open.popitem(last=False)

    async def sweep_orphans(self, *, after: int, limit: int) -> SweepReport:
        """Erase the index rows past rowid *after* (at most *limit*) whose source or earlier record is gone.

        Bounded maintenance, scheduled by no one here. One index page, one
        batched hydration per project, then the incident each orphan earns
        under :func:`incident_for` (the rule the reads use) is opened BEFORE
        any row is erased, so a warning never vanishes silently: an incident
        that fails to open raises, and nothing is erased. Faults propagate to
        the caller.
        """
        rows = await self._index.related_note_index_page(after=after, limit=limit)
        by_project: dict[str, list[IndexedRelatedNote]] = {}
        for row in rows:
            by_project.setdefault(row.project_id, []).append(row)
        orphans: list[str] = []
        incidents: list[RelatedNoteIncident] = []
        for project_id, project_rows in by_project.items():
            ids = dict.fromkeys(
                memory_id for row in project_rows for memory_id in (row.source_id, row.reference.earlier_id)
            )
            records = await self._store.get_memories_by_ids(project_id, list(ids))
            for row in project_rows:
                if row.source_id in records and row.reference.earlier_id in records:
                    continue
                orphans.append(row.source_id)
                verdict = validate(row, records, project_id=project_id)
                if (incident := incident_for(row, verdict, records.get(row.source_id))) is not None:
                    incidents.append(incident)
        opened = await self._index.open_related_note_incidents(incidents) if incidents else 0
        self._incidents_opened += opened
        self._remember_open(incidents)
        erased = await self._index.erase_related_notes(orphans) if orphans else 0
        self._orphans_erased += erased
        return SweepReport(
            scanned=len(rows),
            erased=erased,
            incidents_opened=opened,
            next_after=rows[-1].rowid if rows else after,
        )
