"""A related note's read side: the pure renderer and the live decoration of reads.

PRD ``plans/write-triage-shadow-prd.md`` §3, leaf δ (task 14597). A standalone
note that a write-triage separation bound to an earlier record is shown beside
that earlier record, in a labelled ``related_notes`` field, without grouping
the standalone hit under it.
"""

from __future__ import annotations

import copy
from typing import Any

import pytest
from _related_note_fixtures import PROJECT, new_id

from fused_memory.server.grouped_read import (
    DEFAULT_AMENDMENT_TEXT_CHARS,
    MATCHED_CHILDREN_KEY,
    amendment_text,
)
from fused_memory.server.related_notes import (
    PER_EARLIER_LIMIT,
    PER_REPLY_LIMIT,
    RELATED_NOTE_LABEL,
    RELATED_NOTES_KEY,
    Projection,
    ReadSurface,
    RelatedNote,
    project_related_notes,
)
from fused_memory.utils.clip_disclosure import TRUNCATION_FACTS_KEY

CAP = DEFAULT_AMENDMENT_TEXT_CHARS


def _hit(memory_id: str, text: str = 'earlier advice', **extra: Any) -> dict[str, Any]:
    """A search-reply-shaped Mem0 entry."""
    return {
        'id': memory_id,
        'content': text,
        'source_store': 'mem0',
        'metadata': {'category': 'observations_and_summaries'},
        'relevance_score': 0.5,
        **extra,
    }


def _note(
    earlier_id: str,
    *,
    source_id: str | None = None,
    text: str = 'a separate warning about the same advice',
    created_at: str = '2026-12-01T00:00:00+00:00',
    origin: dict[str, str] | None = None,
) -> RelatedNote:
    return RelatedNote(
        source_id=source_id or new_id(),
        earlier_id=earlier_id,
        text=text,
        created_at=created_at,
        origin=origin or {},
    )


def _project(entries: list[dict[str, Any]], notes: list[RelatedNote], *,
             surface: ReadSurface = ReadSurface.SEARCH, text_cap: int = CAP) -> Projection:
    return project_related_notes(entries, notes, surface=surface, text_cap=text_cap)


def _previews(entry: dict[str, Any]) -> list[dict[str, Any]]:
    return entry.get(RELATED_NOTES_KEY, [])


def _filler(length: int) -> str:
    """*length* chars of single-spaced words: no whitespace run, so a raw position is a normalized one."""
    return ('lorem ' * (length // 6 + 1))[:length]


def _text_with_spans(ends: list[int], length: int) -> tuple[str, list[str]]:
    """A text of *length* chars whose quoted safety spans end at each of *ends*."""
    parts: list[str] = []
    spans: list[str] = []
    position = 0
    for index, end in enumerate(ends):
        span = f'"warning {index}: never run the migration twice"'
        parts.append(_filler(end - len(span) - position))
        parts.append(span)
        spans.append(span)
        position = end
    parts.append(_filler(length - position))
    text = ''.join(parts)
    assert len(text) == length
    for span, end in zip(spans, ends, strict=True):
        assert text.index(span) + len(span) == end
    return text, spans


class TestProjection:
    def test_an_earlier_alone_gains_one_labelled_preview_and_the_input_is_untouched(self) -> None:
        earlier = new_id()
        entries = [_hit(earlier)]
        before = copy.deepcopy(entries)
        note = RelatedNote.from_record(earlier, {
            'id': new_id(),
            'content': 'a separate warning',
            'metadata': {
                'data': 'a separate warning',
                'created_at': '2026-12-02T00:00:00+00:00',
                'src_project': 'reify',
                'hash': 'abc123',
                'user_id': PROJECT,
                'category': 'observations_and_summaries',
            },
        })

        projection = _project(entries, [note])

        assert entries == before
        assert projection.entries is not entries
        [entry] = projection.entries
        assert {key: value for key, value in entry.items() if key != RELATED_NOTES_KEY} == before[0]
        assert _previews(entry) == [{
            'label': RELATED_NOTE_LABEL,
            'id': note.source_id,
            'content': amendment_text('a separate warning', CAP),
            'created_at': '2026-12-02T00:00:00+00:00',
            'metadata': {'src_project': 'reify'},
        }]
        assert RELATED_NOTE_LABEL == 'Related note (separate record)'
        assert projection.capacity_suppressed == 0

    def test_a_source_with_no_origin_tags_carries_no_metadata_key(self) -> None:
        earlier = new_id()
        [entry] = _project([_hit(earlier)], [_note(earlier)]).entries
        [preview] = _previews(entry)
        assert 'metadata' not in preview
        assert TRUNCATION_FACTS_KEY not in preview

    @pytest.mark.parametrize('source_first', [True, False])
    def test_a_visible_source_suppresses_the_preview_in_either_hit_order(self, source_first: bool) -> None:
        earlier, source = new_id(), new_id()
        hits = [_hit(source, 'the warning'), _hit(earlier)]
        entries = hits if source_first else list(reversed(hits))
        before = copy.deepcopy(entries)

        projection = _project(entries, [_note(earlier, source_id=source)])

        assert projection.entries == before
        assert projection.capacity_suppressed == 0

    @pytest.mark.parametrize('block_key', ['amendments', MATCHED_CHILDREN_KEY])
    def test_a_source_inside_the_earliers_grouped_block_suppresses_the_preview(self, block_key: str) -> None:
        earlier, source = new_id(), new_id()
        entries = [_hit(earlier, grouped={block_key: [{'id': source, 'content': 'the warning'}]})]
        before = copy.deepcopy(entries)

        assert _project(entries, [_note(earlier, source_id=source)]).entries == before

    def test_two_newest_per_earlier_with_a_source_id_tie_break(self) -> None:
        earlier = new_id()
        ids = sorted(new_id() for _ in range(3))
        notes = [
            _note(earlier, source_id=ids[2], created_at='2026-12-03T00:00:00+00:00'),
            _note(earlier, source_id=ids[1], created_at='2026-12-03T00:00:00+00:00'),
            _note(earlier, source_id=ids[0], created_at='2026-12-01T00:00:00+00:00'),
        ]

        projection = _project([_hit(earlier)], notes)

        assert [preview['id'] for preview in _previews(projection.entries[0])] == [ids[1], ids[2]]
        assert PER_EARLIER_LIMIT == 2
        assert projection.capacity_suppressed == 1

    def test_four_previews_per_reply_filled_in_rank_order(self) -> None:
        earliers = [new_id() for _ in range(3)]
        notes = [
            _note(earlier, created_at=f'2026-12-0{day}T00:00:00+00:00')
            for earlier in reversed(earliers)
            for day in (1, 2)
        ]

        projection = _project([_hit(earlier) for earlier in earliers], notes)

        assert [len(_previews(entry)) for entry in projection.entries] == [2, 2, 0]
        assert RELATED_NOTES_KEY not in projection.entries[2]
        assert PER_REPLY_LIMIT == 4
        assert projection.capacity_suppressed == 2

    def test_one_hop_only(self) -> None:
        earlier, first, second = new_id(), new_id(), new_id()
        notes = [
            _note(earlier, source_id=first, text='first warning'),
            _note(first, source_id=second, text='second warning'),
        ]

        [entry] = _project([_hit(earlier)], notes).entries

        [preview] = _previews(entry)
        assert preview['id'] == first
        assert RELATED_NOTES_KEY not in preview
        assert 'second warning' not in repr(entry)

    def test_a_long_warning_shows_every_span_within_the_cap_verbatim(self) -> None:
        earlier = new_id()
        text, spans = _text_with_spans([324, 665, 924, 3990], CAP)

        [entry] = _project([_hit(earlier)], [_note(earlier, text=text)]).entries

        [preview] = _previews(entry)
        assert preview['content'] == text
        for span in spans:
            assert span in preview['content']
        assert TRUNCATION_FACTS_KEY not in preview

    def test_a_warning_longer_than_the_cap_is_cut_and_says_so(self) -> None:
        earlier = new_id()
        text, spans = _text_with_spans([324, 665, 924, 3990, CAP + 400], CAP + 500)

        [entry] = _project([_hit(earlier)], [_note(earlier, text=text)]).entries

        [preview] = _previews(entry)
        assert preview['content'] == amendment_text(text, CAP)
        assert preview['content'] != text
        for span in spans[:4]:
            assert span in preview['content']
        assert spans[4] not in preview['content']
        assert preview[TRUNCATION_FACTS_KEY] == [{'field': 'content', 'cap': CAP, 'elided': 500}]

    def test_exact_surface_reads_memory_id_and_treats_the_parent_group_as_visible(self) -> None:
        earlier, parent, sibling, matched, unrelated = (new_id() for _ in range(5))
        reply = {
            'found': True,
            'memory_id': earlier,
            'project_id': PROJECT,
            'content': 'earlier advice',
            'metadata': {'parent_id': parent, 'kind': 'amendment'},
            'grouped': {'parent': {
                'id': parent,
                'amendments': [{'id': sibling, 'content': 'sibling'}],
                MATCHED_CHILDREN_KEY: [{'id': matched, 'content': 'matched'}],
            }},
        }
        notes = [
            _note(earlier, source_id=parent),
            _note(earlier, source_id=sibling),
            _note(earlier, source_id=matched),
            _note(earlier, source_id=unrelated),
        ]

        [entry] = _project([reply], notes, surface=ReadSurface.EXACT).entries

        assert [preview['id'] for preview in _previews(entry)] == [unrelated]
        assert entry['grouped'] == reply['grouped']

    def test_exact_surface_ignores_an_id_key(self) -> None:
        earlier = new_id()
        [entry] = _project([_hit(earlier)], [_note(earlier)], surface=ReadSurface.EXACT).entries
        assert RELATED_NOTES_KEY not in entry

    def test_metadata_surface_reads_raw_records_by_id(self) -> None:
        earlier, source, other = new_id(), new_id(), new_id()
        records = [
            {'id': earlier, 'content': 'earlier advice', 'metadata': {'data': 'earlier advice'}},
            {'id': other, 'content': 'other', 'metadata': {'data': 'other'}},
        ]
        projection = _project(records, [_note(earlier, source_id=source)], surface=ReadSurface.METADATA)

        assert [preview['id'] for preview in _previews(projection.entries[0])] == [source]
        assert RELATED_NOTES_KEY not in projection.entries[1]

        visible = [*records, {'id': source, 'content': 'w', 'metadata': {}}]
        assert _project(visible, [_note(earlier, source_id=source)],
                        surface=ReadSurface.METADATA).entries == visible
