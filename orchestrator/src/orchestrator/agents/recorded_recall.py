"""Render serialized fused-memory search replies into the final ``# Context`` block, outside any dispatch.

The consumer-side command for an out-of-process audit (PRD
``plans/write-triage-shadow-prd.md`` §3, leaf ε). It passes real serialized
replies through the renderer a dispatch uses,
:func:`orchestrator.agents.memory_recall.compose_recall`, and names the
renderer version that did so. It imports nothing from fused-memory::

    python -m orchestrator.agents.recorded_recall < document.json

The document is one JSON object: ``project_id`` (a string), an optional
``task_id`` (a string), ``sections`` (a list of ``{"title", "reply"}`` with an
optional ``"query"``) and ``hints`` (a list of ``{"query", "reply"}``). Each
``reply`` is the ``search`` tool's reply text exactly as it came over the wire.
The output is one JSON object, ``{"renderer": <witness>, "context": <block>}``.
A malformed document, including one with a key not named here, exits 2 with
the reason on stderr and nothing on stdout.

A document carries the search channel only. A dispatch's block also holds the
graph channel's task-entity block under a section, and a notice when a fetch
fails; neither can be recorded here, so the output equals a dispatch's block
only when that channel rendered nothing and every fetch was answered.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, TextIO

from orchestrator.agents.memory_recall import (
    HintReply,
    SectionReply,
    compose_recall,
    render_context_block,
)
from orchestrator.agents.related_notes import renderer_witness


class DocumentError(ValueError):
    """The input is not the document this command reads; the message says where."""


@dataclass(frozen=True)
class RecordedRecall:
    """One dispatch's replies as recorded: what to render and for whom."""

    project_id: str
    task_id: str | None
    sections: tuple[SectionReply, ...]
    hints: tuple[HintReply, ...]


_DOCUMENT_KEYS = frozenset({'project_id', 'task_id', 'sections', 'hints'})
_SECTION_KEYS = frozenset({'title', 'query', 'reply'})
_HINT_KEYS = frozenset({'query', 'reply'})


def _known_keys(value: Mapping[str, Any], known: frozenset[str], where: str) -> None:
    if unknown := sorted(set(value) - known):
        raise DocumentError(f'{where} has unknown key(s) {", ".join(map(repr, unknown))}')


def _string(value: Mapping[str, Any], key: str, where: str) -> str:
    text = value.get(key)
    if not isinstance(text, str):
        raise DocumentError(f'{where} needs a string {key!r}, got {type(text).__name__}')
    return text


def _items(document: Mapping[str, Any], key: str) -> list[Mapping[str, Any]]:
    items = document.get(key, [])
    if not isinstance(items, list) or not all(isinstance(item, Mapping) for item in items):
        raise DocumentError(f'{key!r} must be a list of objects')
    return items


def _section(item: Mapping[str, Any], index: int) -> SectionReply:
    where = f'section {index}'
    _known_keys(item, _SECTION_KEYS, where)
    title = _string(item, 'title', where)
    query = _string(item, 'query', where) if 'query' in item else title
    return SectionReply(title=title, query=query, search=_string(item, 'reply', where))


def _hint(item: Mapping[str, Any], index: int) -> HintReply:
    where = f'hint {index}'
    _known_keys(item, _HINT_KEYS, where)
    return HintReply(_string(item, 'query', where), _string(item, 'reply', where))


def parse_document(raw: Any) -> RecordedRecall:
    """The recorded recall *raw* describes; :class:`DocumentError` when it is not that shape."""
    if not isinstance(raw, Mapping):
        raise DocumentError('the document is not a JSON object')
    _known_keys(raw, _DOCUMENT_KEYS, 'the document')
    task_id = raw.get('task_id')
    if task_id is not None and not isinstance(task_id, str):
        raise DocumentError(f"'task_id' must be a string or absent, got {type(task_id).__name__}")
    sections = tuple(_section(item, index) for index, item in enumerate(_items(raw, 'sections')))
    hints = tuple(_hint(item, index) for index, item in enumerate(_items(raw, 'hints')))
    return RecordedRecall(_string(raw, 'project_id', 'the document'), task_id, sections, hints)


def render_recorded_recall(recall: RecordedRecall) -> str:
    """The ``# Context`` block a dispatch would get from *recall*'s replies."""
    tally = compose_recall(recall.sections, recall.hints, recall.project_id)
    return render_context_block(tally, recall.project_id, recall.task_id)


def main(
    argv: Sequence[str] | None = None,
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Read a document from *stdin*, write the rendering to *stdout*; 0, or 2 for a malformed document."""
    argparse.ArgumentParser(
        prog='python -m orchestrator.agents.recorded_recall',
        description='Render serialized search replies into the # Context block a dispatch gets.',
    ).parse_args(argv)
    source = sys.stdin if stdin is None else stdin
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    try:
        recall = parse_document(json.loads(source.read()))
    except (json.JSONDecodeError, DocumentError) as exc:
        print(f'recorded_recall: {exc}', file=err)
        return 2
    json.dump({'renderer': renderer_witness(), 'context': render_recorded_recall(recall)}, out, ensure_ascii=False)
    out.write('\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
