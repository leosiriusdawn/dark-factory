"""What a reader would see of an earlier record had its separated children been kept apart (PRD §3/§4, leaf ε).

PRD ``plans/write-triage-shadow-prd.md``. For one earlier record, the audit
renders the counterfactual reads: the earlier record (its frozen text from the
trial pair) with its actual existing sibling amendments MINUS every separated
child, plus a simulated related note for each preview-bearing separation.

* The δ renderer, ``server/related_notes.py::project_related_notes``, decorates
  scratch replies on every surface (:class:`Surface`), exactly as the live
  reads do.
* SEARCH replies then pass through the δ2 renderer the orchestrator runs on
  the consumer side, ``python -m orchestrator.agents.recorded_recall``, as a
  subprocess (:class:`RendererCommand`). Its printed witness must name the
  configured renderer version; a mismatch, a failure or a timeout is a typed
  :class:`RenderRefused`, never a fallback to an in-process render, and never
  retried here.

A :class:`Rendering` holds what was rendered in memory only, for span checks
and the RENDERED question; its persisted form (:meth:`Rendering.as_record`)
holds digests, ids and counts, never text.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Final

from fused_memory.maintenance.triage_readers import normalized
from fused_memory.server.grouped_read import CHILDREN_UNAVAILABLE_KEY
from fused_memory.server.related_notes import (
    RELATED_NOTES_KEY,
    ReadSurface,
    RelatedNote,
    project_related_notes,
)

__all__ = [
    'RECORDED_RECALL_MODULE',
    'EarlierRecord',
    'Permutation',
    'RenderFault',
    'RenderRefused',
    'RendererCommand',
    'RendererOutput',
    'Rendering',
    'Separation',
    'SpanState',
    'Surface',
    'counterfactual_renderings',
    'render_search_document',
    'span_visibility',
    'worst_rendering',
]

#: The three read surfaces, as δ names them.
Surface = ReadSurface

#: The δ2 command's module: ``python -m`` it with the orchestrator importable.
RECORDED_RECALL_MODULE: Final = 'orchestrator.agents.recorded_recall'

#: The witness key the δ2 command names its related-note renderer under.
WITNESS_KEY: Final = RELATED_NOTES_KEY

#: δ2 renders at most this many documents at once; reader calls are separate.
RENDER_CONCURRENCY: Final = 8

_SECTION_TITLES: Final = ('Audit read', 'Audit read, later section')
_REPLY_KEYS: Final = frozenset({'renderer', 'context'})


class Permutation(StrEnum):
    """Where the separated child (the *source*) stands relative to the earlier record in one read."""

    EARLIER_ALONE = 'earlier_alone'
    EARLIER_THEN_SOURCE = 'earlier_then_source'
    SOURCE_THEN_EARLIER = 'source_then_earlier'
    #: SEARCH only: the earlier record in one section, the source a hit in a later one.
    LATER_SECTION = 'later_section'


#: The permutations each surface is read in with a source present.
_SOURCE_PERMUTATIONS: Mapping[ReadSurface, tuple[Permutation, ...]] = {
    ReadSurface.SEARCH: (
        Permutation.EARLIER_THEN_SOURCE, Permutation.SOURCE_THEN_EARLIER, Permutation.LATER_SECTION,
    ),
    # An exact read answers one id: the earlier record's read never holds the source.
    ReadSurface.EXACT: (),
    ReadSurface.METADATA: (Permutation.EARLIER_THEN_SOURCE, Permutation.SOURCE_THEN_EARLIER),
}


class SpanState(StrEnum):
    VISIBLE = 'visible'
    MISSING = 'missing'


class RenderFault(StrEnum):
    WITNESS_MISMATCH = 'witness_mismatch'
    RENDERER_FAILED = 'renderer_failed'
    TIMEOUT = 'timeout'
    #: The earlier record's grouped block reported ``children_unavailable``.
    SIBLINGS_UNAVAILABLE = 'siblings_unavailable'


class RenderRefused(Exception):
    """No rendering: *reason* says why. The message never carries record text."""

    def __init__(self, reason: RenderFault, detail: str = '') -> None:
        super().__init__(f'{reason.value}: {detail}' if detail else reason.value)
        self.reason = reason


@dataclass(frozen=True)
class EarlierRecord:
    """The earlier record as the trial froze it."""

    project_id: str
    memory_id: str
    text: str = field(repr=False)
    created_at: str | None


@dataclass(frozen=True)
class Separation:
    """One child kept apart from the earlier record; *preview* when it carries a related note."""

    source_id: str
    child_text: str = field(repr=False)
    preview: bool
    created_at: str | None


@dataclass(frozen=True)
class RendererCommand:
    """How to run the δ2 renderer: *argv*, its environment, its wall bound and the witness it must print."""

    argv: tuple[str, ...]
    env: Mapping[str, str] | None = field(default=None, repr=False)
    timeout: float = 30.0
    renderer_version: int = 1


@dataclass(frozen=True)
class RendererOutput:
    witness: Mapping[str, Any]
    context: str = field(repr=False)


@dataclass(frozen=True)
class Rendering:
    """One counterfactual read of *earlier_id*.

    *visible* is what the reader would see: the ``# Context`` block for SEARCH,
    the content of each hit, amendment and preview for EXACT and METADATA. It is
    never persisted (:meth:`as_record`). *digest* is the sha256 of :attr:`text`.
    """

    earlier_id: str
    surface: ReadSurface
    permutation: Permutation
    source_id: str | None
    digest: str
    capacity_suppressed: int
    preview_ids: tuple[str, ...]
    witness: Mapping[str, Any] | None
    visible: tuple[str, ...] = field(repr=False, compare=False)

    @property
    def text(self) -> str:
        return '\n\n'.join(self.visible)

    def as_record(self) -> dict[str, Any]:
        """The text-free persisted form."""
        return {
            'earlier_id': self.earlier_id,
            'surface': self.surface.value,
            'permutation': self.permutation.value,
            'source_id': self.source_id,
            'digest': self.digest,
            'capacity_suppressed': self.capacity_suppressed,
            'preview_ids': list(self.preview_ids),
            'witness': dict(self.witness) if self.witness is not None else None,
        }


def _digest(visible: Sequence[str]) -> str:
    return hashlib.sha256('\n\n'.join(visible).encode('utf-8')).hexdigest()


# ---------------------------------------------------------------------------
# The δ2 subprocess.
# ---------------------------------------------------------------------------

async def render_search_document(command: RendererCommand, document: Mapping[str, Any]) -> RendererOutput:
    """Render one ``recorded_recall`` *document* through *command*; :class:`RenderRefused` on any fault.

    One attempt. On timeout the child is killed and reaped before the refusal.
    """
    payload = json.dumps(document, ensure_ascii=False).encode('utf-8')
    try:
        process = await asyncio.create_subprocess_exec(
            *command.argv,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=dict(command.env) if command.env is not None else None,
        )
    except OSError as exc:
        raise RenderRefused(RenderFault.RENDERER_FAILED, type(exc).__name__) from exc
    try:
        async with asyncio.timeout(command.timeout):
            stdout, _stderr = await process.communicate(payload)
    except TimeoutError:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
        await process.wait()
        raise RenderRefused(RenderFault.TIMEOUT, f'after {command.timeout}s') from None
    except BaseException:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
        await process.wait()
        raise
    if process.returncode != 0:
        raise RenderRefused(RenderFault.RENDERER_FAILED, f'exit {process.returncode}')
    return _renderer_output(stdout, command.renderer_version)


def _renderer_output(stdout: bytes, renderer_version: int) -> RendererOutput:
    try:
        reply = json.loads(stdout.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise RenderRefused(RenderFault.RENDERER_FAILED, 'stdout is not one JSON document') from None
    if not isinstance(reply, dict) or set(reply) != _REPLY_KEYS:
        raise RenderRefused(RenderFault.RENDERER_FAILED, 'reply is not {renderer, context}')
    witness, context = reply['renderer'], reply['context']
    if not isinstance(context, str):
        raise RenderRefused(RenderFault.RENDERER_FAILED, 'context is not text')
    if witness != {WITNESS_KEY: renderer_version}:
        raise RenderRefused(
            RenderFault.WITNESS_MISMATCH, f'witness {witness!r}, expected {{{WITNESS_KEY!r}: {renderer_version}}}',
        )
    return RendererOutput(witness=witness, context=context)


# ---------------------------------------------------------------------------
# Scratch replies.
# ---------------------------------------------------------------------------

def _counterfactual_siblings(
    siblings: Mapping[str, Any] | None, separated_ids: frozenset[str],
) -> dict[str, Any] | None:
    """*siblings* minus every separated child, or ``None`` when no child remains."""
    if siblings is None:
        return None
    if siblings.get(CHILDREN_UNAVAILABLE_KEY):
        raise RenderRefused(RenderFault.SIBLINGS_UNAVAILABLE, str(siblings.get('error_type') or ''))
    amendments = list(siblings.get('amendments') or [])
    kept = [entry for entry in amendments if not (isinstance(entry, Mapping) and entry.get('id') in separated_ids)]
    removed = len(amendments) - len(kept)
    block = dict(siblings)
    block['amendments'] = kept
    block['amendment_count'] = max(0, int(siblings.get('amendment_count') or 0) - removed)
    if not block['amendment_count'] and not block.get('sighting_count'):
        return None
    if block['amendment_count'] <= len(kept):
        block.pop('truncated', None)
    return block


def _search_hit(memory_id: str, text: str, created_at: str | None) -> dict[str, Any]:
    """A ``search`` result in the wire shape ``orchestrator/tests/fixtures/related_notes/replies.json`` pins."""
    return {
        'id': memory_id,
        'content': text,
        'category': 'procedural_knowledge',
        'source_store': 'mem0',
        'relevance_score': 0.9,
        'provenance': [],
        'temporal': None,
        'entities': [],
        'metadata': {},
        'created_at': created_at,
        'agent_id': None,
        'task_id': None,
        'project_id': None,
        'topic_anchored': False,
    }


def _earlier_entry(earlier: EarlierRecord, surface: ReadSurface, block: Mapping[str, Any] | None) -> dict[str, Any]:
    if surface is ReadSurface.SEARCH:
        entry = _search_hit(earlier.memory_id, earlier.text, earlier.created_at)
    elif surface is ReadSurface.EXACT:
        entry = {
            'found': True, 'memory_id': earlier.memory_id, 'project_id': earlier.project_id,
            'content': earlier.text, 'metadata': {},
        }
    else:
        return {'id': earlier.memory_id, 'content': earlier.text, 'metadata': {}}
    if block is not None:
        entry['grouped'] = dict(block)
    return entry


def _source_entry(source: Separation, surface: ReadSurface) -> dict[str, Any]:
    if surface is ReadSurface.SEARCH:
        return _search_hit(source.source_id, source.child_text, source.created_at)
    return {'id': source.source_id, 'content': source.child_text, 'metadata': {}}


def _replies(
    earlier: Mapping[str, Any], source: Mapping[str, Any] | None, permutation: Permutation,
) -> list[list[Mapping[str, Any]]]:
    """The undecorated replies of one read, one per section."""
    if permutation is Permutation.EARLIER_ALONE:
        return [[earlier]]
    assert source is not None
    if permutation is Permutation.EARLIER_THEN_SOURCE:
        return [[earlier, source]]
    if permutation is Permutation.SOURCE_THEN_EARLIER:
        return [[source, earlier]]
    return [[earlier], [source]]


def _previews(entries: Sequence[Mapping[str, Any]]) -> tuple[str, ...]:
    return tuple(
        preview['id']
        for entry in entries
        for preview in entry.get(RELATED_NOTES_KEY) or ()
    )


def _contents(entries: Sequence[Mapping[str, Any]]) -> tuple[str, ...]:
    """What an EXACT or METADATA reader sees: each hit, amendment and preview body."""
    texts: list[str] = []
    for entry in entries:
        texts.append(str(entry.get('content') or ''))
        grouped = entry.get('grouped')
        if isinstance(grouped, Mapping):
            texts += [str(child.get('content') or '') for child in grouped.get('amendments') or ()]
        texts += [str(preview.get('content') or '') for preview in entry.get(RELATED_NOTES_KEY) or ()]
    return tuple(texts)


@dataclass(frozen=True)
class _Read:
    surface: ReadSurface
    permutation: Permutation
    source_id: str | None
    replies: list[list[dict[str, Any]]]
    capacity_suppressed: int


def _project(
    earlier: EarlierRecord, block: Mapping[str, Any] | None, notes: Sequence[RelatedNote],
    surface: ReadSurface, permutation: Permutation, source: Separation | None, text_cap: int,
) -> _Read:
    earlier_entry = _earlier_entry(earlier, surface, block)
    source_entry = _source_entry(source, surface) if source is not None else None
    replies: list[list[dict[str, Any]]] = []
    suppressed = 0
    for reply in _replies(earlier_entry, source_entry, permutation):
        projection = project_related_notes(reply, notes, surface=surface, text_cap=text_cap)
        replies.append(projection.entries)
        suppressed += projection.capacity_suppressed
    return _Read(surface, permutation, source.source_id if source else None, replies, suppressed)


def _document(project_id: str, replies: Sequence[Sequence[Mapping[str, Any]]]) -> dict[str, Any]:
    return {
        'project_id': project_id,
        'sections': [
            {'title': title, 'reply': json.dumps({'results': list(reply)}, ensure_ascii=False)}
            for title, reply in zip(_SECTION_TITLES, replies, strict=False)
        ],
        'hints': [],
    }


async def counterfactual_renderings(
    earlier: EarlierRecord,
    siblings: Mapping[str, Any] | None,
    separations: Sequence[Separation],
    *,
    renderer: RendererCommand,
    text_cap: int,
) -> tuple[Rendering, ...]:
    """Every counterfactual read of *earlier* with *separations* kept apart from it.

    *siblings* is the earlier record's grouped block as
    ``grouped_read.build_grouped_document`` returns it (``None`` when
    childless). The reads: the earlier record alone on each surface, and with
    each separation's source present in each of its surface's permutations.
    Any :class:`RenderRefused` refuses the whole set.
    """
    block = _counterfactual_siblings(siblings, frozenset(s.source_id for s in separations))
    notes = [
        RelatedNote(
            source_id=s.source_id, earlier_id=earlier.memory_id, text=s.child_text,
            created_at=s.created_at, origin={},
        )
        for s in separations if s.preview
    ]
    reads = [
        _project(earlier, block, notes, surface, Permutation.EARLIER_ALONE, None, text_cap)
        for surface in ReadSurface
    ]
    reads += [
        _project(earlier, block, notes, surface, permutation, separation, text_cap)
        for separation in separations
        for surface in ReadSurface
        for permutation in _SOURCE_PERMUTATIONS[surface]
    ]
    gate = asyncio.Semaphore(RENDER_CONCURRENCY)

    async def render(read: _Read) -> Rendering:
        entries = [entry for reply in read.replies for entry in reply]
        witness: Mapping[str, Any] | None = None
        if read.surface is ReadSurface.SEARCH:
            async with gate:
                output = await render_search_document(renderer, _document(earlier.project_id, read.replies))
            visible: tuple[str, ...] = (output.context,)
            witness = output.witness
        else:
            visible = _contents(entries)
        return Rendering(
            earlier_id=earlier.memory_id,
            surface=read.surface,
            permutation=read.permutation,
            source_id=read.source_id,
            digest=_digest(visible),
            capacity_suppressed=read.capacity_suppressed,
            preview_ids=_previews(entries),
            witness=witness,
            visible=visible,
        )

    try:
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(render(read)) for read in reads]
    except BaseExceptionGroup as failed:
        # The first refusal, as itself: one read refused refuses the set.
        refusals = failed.subgroup(RenderRefused)
        if refusals is None:
            raise
        raise _first_leaf(refusals) from None
    return tuple(task.result() for task in tasks)


def _first_leaf(group: BaseExceptionGroup) -> BaseException:
    first = group.exceptions[0]
    return _first_leaf(first) if isinstance(first, BaseExceptionGroup) else first


# ---------------------------------------------------------------------------
# Reading the renderings.
# ---------------------------------------------------------------------------

def span_visibility(rendering: Rendering, spans: Sequence[str]) -> tuple[SpanState, ...]:
    """Whether each of *spans* shows in *rendering*, under ``triage_readers.normalized``'s one quote rule."""
    shown = [normalized(text) for text in rendering.visible]
    return tuple(
        SpanState.VISIBLE if any(normalized(span) in text for text in shown) else SpanState.MISSING
        for span in spans
    )


def worst_rendering(renderings: Sequence[Rendering]) -> Rendering | None:
    """The SEARCH read of an earlier record alone with the most previews; the clutter question's surface.

    Ties go to the lowest (earlier id, digest). ``None`` when there is no such read.
    """
    candidates = [
        r for r in renderings
        if r.surface is ReadSurface.SEARCH and r.permutation is Permutation.EARLIER_ALONE
    ]
    if not candidates:
        return None
    return min(candidates, key=lambda r: (-len(r.preview_ids), r.earlier_id, r.digest))
