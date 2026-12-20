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

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from fused_memory.server.grouped_read import (
    amendment_clip,
    nested_entry_metadata,
    represented_child_ids,
)
from fused_memory.utils.clip_disclosure import truncation_fields
from fused_memory.utils.mem0_content_keys import mem0_payload_text

#: The entry field that carries the previews.
RELATED_NOTES_KEY = 'related_notes'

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


#: One table, so the three surfaces cost one mechanism.
_SURFACE_SHAPES: Mapping[ReadSurface, _SurfaceShape] = {
    ReadSurface.SEARCH: _SurfaceShape('id', (('grouped',),)),
    ReadSurface.EXACT: _SurfaceShape('memory_id', (('grouped',), ('grouped', 'parent'))),
    ReadSurface.METADATA: _SurfaceShape('id', ()),
}


@dataclass(frozen=True, slots=True)
class RelatedNote:
    """One authorized source note, ready to render beside *earlier_id*.

    *origin* is the source's projected origin tags (``grouped_read.nested_entry_metadata``),
    so a consumer can filter a foreign-origin preview as it filters a nested amendment.
    """

    source_id: str
    earlier_id: str
    text: str
    created_at: str | None
    origin: Mapping[str, str]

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
    if not isinstance(text_cap, int) or isinstance(text_cap, bool) or text_cap <= 0:
        raise ValueError(f'text_cap must be a positive int, got {text_cap!r}')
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
