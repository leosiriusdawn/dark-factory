"""Read fused-memory's related-note previews out of a search reply and place each one in the briefing.

PRD ``plans/write-triage-shadow-prd.md`` §3, leaf δ2. fused-memory shows a
separate standalone warning beside the earlier record it qualifies, in a
labelled ``related_notes`` field on that record's result
(``fused-memory/src/fused_memory/server/related_notes.py::project_related_notes``).
The wire names here are copies, because the orchestrator has no runtime
dependency on fused-memory; the recorded replies under
``orchestrator/tests/fixtures/related_notes/`` pin them (see their ``PROVENANCE.md``).

:func:`reply_previews` reads one reply's previews into typed values, dropping
any that are not the server's; :func:`weave_related_notes` places them across
a whole briefing, so each warning shows once, beside the first appearance of
its earlier record, and never when its source is itself shown.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

RELATED_NOTES_KEY = 'related_notes'
"""The result field that carries a record's previews."""

RELATED_NOTES_UNAVAILABLE_KEY = 'related_notes_unavailable'
"""The reply field a failed decoration sets: ``{'error_type': <class name>}``."""

RELATED_NOTE_LABEL = 'Related note (separate record)'
"""Every server preview's label, and the tag its bullet opens with."""

PER_EARLIER_LIMIT = 2
"""The most previews shown beside one earlier record."""

PER_REPLY_LIMIT = 4
"""The most previews one reply contributes, taken in rank order.

The server applies both limits; applying them again here keeps a reply that
breaks them inside the context budget.
"""

RENDERER_VERSION = 1
"""The related-note rendering this code performs.

Bump it with any change to what a dispatched agent reads of a preview. The
running orchestrator reports it in its heartbeat
(``orchestrator/src/orchestrator/fleet_heartbeat.py::build_heartbeat_payload``),
so a consumer that predates or lags this rendering is visible.
"""


def renderer_witness() -> dict[str, int]:
    """The renderer versions this process loaded, keyed by what each renders."""
    return {RELATED_NOTES_KEY: RENDERER_VERSION}


@dataclass(frozen=True)
class RelatedNotePreview:
    """One warning to show beside *earlier_id*, carrying only what its bullet shows."""

    earlier_id: str
    source_id: str
    text: str
    created_at: str | None

    def bullet(self, depth: int) -> str:
        """``- [Related note (separate record) · <source id> · <date>] text``, indented to *depth*."""
        indent = '  ' * depth
        tag = f'{RELATED_NOTE_LABEL} · {self.source_id}'
        if self.created_at is not None and len(self.created_at) >= 10:
            tag = f'{tag} · {self.created_at[:10]}'
        body = self.text.strip().replace('\n', '\n' + indent + '  ')
        return f'{indent}- [{tag}] {body}'


@dataclass(frozen=True)
class ReplyPreviews:
    """What one reply carried: the previews to place, and how many were dropped and why."""

    previews: tuple[RelatedNotePreview, ...] = ()
    malformed: int = 0
    over_limit: int = 0


def _preview(earlier_id: str, value: Any) -> RelatedNotePreview | None:
    """*value* as a preview of *earlier_id*, or None when it is not a server preview.

    Not one when its label is not the server's, its id or text is blank, or it
    names its own earlier record.
    """
    if not isinstance(value, Mapping) or value.get('label') != RELATED_NOTE_LABEL:
        return None
    source_id = value.get('id')
    text = value.get('content')
    created_at = value.get('created_at')
    if not isinstance(source_id, str) or not source_id.strip() or source_id == earlier_id:
        return None
    if not isinstance(text, str) or not text.strip():
        return None
    return RelatedNotePreview(
        earlier_id, source_id, text, created_at if isinstance(created_at, str) else None,
    )


def reply_previews(entries: Sequence[Any]) -> ReplyPreviews:
    """The previews a reply's top-level *entries* carry, within :data:`PER_EARLIER_LIMIT` and :data:`PER_REPLY_LIMIT`.

    Only a result's own :data:`RELATED_NOTES_KEY` is read: one in its
    metadata, in a grouped child or in a preview is not the server's and is
    never read. A malformed preview, or a field that is not a list on a
    result with an id, counts as malformed.
    """
    previews: list[RelatedNotePreview] = []
    malformed = 0
    over_limit = 0
    for entry in entries:
        values = entry.get(RELATED_NOTES_KEY) if isinstance(entry, Mapping) else None
        if values is None:
            continue
        earlier_id = entry.get('id')
        if not isinstance(values, list) or not isinstance(earlier_id, str) or not earlier_id:
            malformed += len(values) if isinstance(values, list) else 1
            continue
        parsed = [preview for value in values if (preview := _preview(earlier_id, value)) is not None]
        malformed += len(values) - len(parsed)
        room = max(0, min(PER_EARLIER_LIMIT, PER_REPLY_LIMIT - len(previews)))
        previews.extend(parsed[:room])
        over_limit += max(0, len(parsed) - room)
    return ReplyPreviews(tuple(previews), malformed, over_limit)


def reported_unavailable(payload: Mapping[str, Any]) -> str | None:
    """The error type of a reply whose related-note read failed, ``'unknown'`` when unnamed; None when it did not fail."""
    fault = payload.get(RELATED_NOTES_UNAVAILABLE_KEY)
    if fault is None:
        return None
    error_type = fault.get('error_type') if isinstance(fault, Mapping) else None
    return error_type if isinstance(error_type, str) and error_type else 'unknown'


@dataclass(frozen=True)
class BulletLine:
    """One rendered bullet, the id of the record it shows (None if unusable) and its depth (0 for a result)."""

    text: str
    record_id: str | None
    depth: int


@dataclass(frozen=True)
class WovenReplies:
    """Each reply's text with its related notes placed, and how many warnings could not be placed.

    ``unplaced`` counts distinct source records that some preview offered,
    that no bullet shows directly, and that were placed nowhere: their earlier
    record rendered no bullet, or every place beside it was already taken
    (:data:`PER_EARLIER_LIMIT`). Each is a warning the reader never sees.
    """

    texts: tuple[str, ...]
    unplaced: int = 0


def weave_related_notes(
    replies: Sequence[Sequence[BulletLine]], previews: Sequence[RelatedNotePreview],
) -> WovenReplies:
    """Each reply's bullets as text, with every preview placed at most once across all *replies*.

    *replies* are a whole briefing's laid-out replies in reading order, and
    *previews* everything they carried. A preview is placed beside the FIRST
    bullet showing its earlier record: after that result's child bullets when
    the bullet is a result, directly beneath it when it is nested. A preview
    whose source any bullet shows directly is not placed, wherever that bullet
    is, and neither is one whose source was already placed. At most
    :data:`PER_EARLIER_LIMIT` are placed beside one record; what could not be
    placed is counted, not shown.
    """
    direct = {line.record_id for lines in replies for line in lines if line.record_id is not None}
    pending: dict[str, list[RelatedNotePreview]] = {}
    for preview in previews:
        if preview.source_id not in direct:
            pending.setdefault(preview.earlier_id, []).append(preview)
    offered = {preview.source_id for waiting in pending.values() for preview in waiting}
    placed: set[str] = set()
    texts: list[str] = []
    for lines in replies:
        out: list[str] = []
        owed_to_result: list[str] = []
        for line in lines:
            if line.depth == 0:
                out.extend(owed_to_result)
            out.append(line.text)
            owed = _take(pending, placed, line)
            if line.depth == 0:
                owed_to_result = owed
            else:
                out.extend(owed)
        out.extend(owed_to_result)
        texts.append('\n'.join(out))
    return WovenReplies(tuple(texts), len(offered - placed))


def _take(
    pending: dict[str, list[RelatedNotePreview]], placed: set[str], line: BulletLine,
) -> list[str]:
    """The bullets of the previews owed to *line*'s record, moved from *pending* into *placed*."""
    if line.record_id is None:
        return []
    bullets: list[str] = []
    for preview in pending.pop(line.record_id, []):
        if preview.source_id in placed or len(bullets) == PER_EARLIER_LIMIT:
            continue
        placed.add(preview.source_id)
        bullets.append(preview.bullet(line.depth + 1))
    return bullets
