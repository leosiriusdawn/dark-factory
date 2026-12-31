"""Shared wire-shape builders for the briefing test files.

One home (SPOT) for what ``test_briefing.py``, ``test_briefing_project_scope.py``
and ``test_memory_recall.py`` share: the ``search`` and ``get_entity`` reply
shapes to answer a briefing assembler with, and the read-back of what it
asked. Hand-copies of these between files had already diverged before they
were gathered here. The assembler itself is ``conftest.py::briefing``.

A module rather than ``conftest.py`` for the same reason ``_orch_helpers.py``
is: a uniquely-named sibling can be imported by name from a test file
without colliding with a sibling subproject's conftest under
``sys.modules['conftest']``. The names keep their original leading
underscore so the importing files read unchanged at every call site; the
``_build_harness`` export of ``_workflow_helpers`` is the house precedent.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from pathlib import Path
from unittest.mock import AsyncMock, patch

from shared.briefing_queries import BriefingScope, queries_for

from orchestrator.agents.memory_recall import MemoryRecall

MEMORY_TRANSPORT = 'orchestrator.agents.memory_recall.mcp_call'
"""The one patch target for answering every fused-memory call a briefing makes in a test.

It is the network boundary for memory recall and for the briefing's
task-store reads (``get_task_facts``, ``search_tasks``,
``find_tasks_by_landed_files``) alike, so patching it lets the real recall,
parse, filter, render and compose pipeline run.
"""


def memory_transport(mock):
    """Answer every fused-memory call the briefing makes with *mock*."""
    return patch(MEMORY_TRANSPORT, new=mock)


def answering_by_tool(
    replies: Mapping[str, dict | str | BaseException],
    default: dict | str | BaseException | None = None,
) -> AsyncMock:
    """A transport answering each ``tools/call`` by its tool name.

    A dict value is the tool's payload, put on the wire as its text block; a
    str value is put on the wire verbatim as the text block, for a reply that
    is not JSON; an exception value is raised. Any tool *replies* does not name gets *default*,
    an empty ``search`` reply when none is given. Answering by name rather than
    by call order keeps a reply from being consumed by the wrong tool when a
    briefing makes task-store reads alongside its memory calls.
    """
    fallback = {'results': []} if default is None else default

    async def answer(url, method, params, **kwargs):
        return _answer(replies.get(params.get('name'), fallback))

    return AsyncMock(side_effect=answer)


def answering_by_query(
    searches: Mapping[str, dict | str | BaseException],
    default: dict | str | BaseException | None = None,
) -> AsyncMock:
    """A transport answering each ``search`` by its ``arguments['query']`` text.

    A dict value is the search payload, put on the wire as its text block; a
    str value is put on the wire verbatim as the text block, for a reply that
    is not JSON; an exception value is raised. A query *searches* does not name gets
    *default*, an empty ``search`` reply when none is given. Every other tool
    gets the benign empty reply :func:`answering_by_tool` gives by default, so
    the briefing's task-store reads and ``get_entity`` still succeed even when
    *default* is an exception. Answering by query text rather than call order
    pins each reply to the question it answers, whichever order the briefing
    asks in.
    """
    search_fallback = {'results': []} if default is None else default
    other_tools = answering_by_tool({})

    async def answer(url, method, params, **kwargs):
        if params.get('name') != 'search':
            return await other_tools(url, method, params, **kwargs)
        return _answer(searches.get(params['arguments'].get('query'), search_fallback))

    return AsyncMock(side_effect=answer)


def _answer(reply: dict | str | BaseException) -> dict:
    if isinstance(reply, BaseException):
        raise reply
    if isinstance(reply, str):
        return _text_block_envelope(reply)
    return _tool_text_envelope(reply, None)


def _result(
    id_: str,
    content: str,
    metadata: dict | None = None,
    source_store: str = 'graphiti',
) -> dict:
    """Build a dict matching the wire shape of ``fused_memory.models.memory.MemoryResult``.

    Mirrors the real result schema (id/content/category/source_store/
    relevance_score/provenance/temporal/entities/metadata/created_at) so the
    filter is exercised against the actual payload shape, not an invented one.
    """
    return {
        'id': id_,
        'content': content,
        'category': None,
        'source_store': source_store,
        'relevance_score': 0.9,
        'provenance': [],
        'temporal': None,
        'entities': [],
        'metadata': {} if metadata is None else metadata,
        'created_at': None,
    }


def _mcp_search_envelope(results: list[dict], task_facts: dict | None = None) -> dict:
    """Build the real ``tools/call`` response envelope memory recall reads.

    FastMCP returns ``{'result': {'content': [{'type': 'text', 'text': ...}]}}``
    where ``text`` is the JSON-serialised ``search`` tool payload. Handed to
    :func:`memory_transport` so the real ``orchestrator.agents.memory_recall``
    pipeline runs end to end. The payload carries a ``task_facts`` field only
    when one is given, as a server predating that field sends none.
    """
    return _tool_text_envelope({'results': results}, task_facts)


def _tool_text_envelope(payload: dict, task_facts: dict | None) -> dict:
    if task_facts is not None:
        payload = {**payload, 'task_facts': task_facts}
    return _text_block_envelope(json.dumps(payload))


def _text_block_envelope(text: str) -> dict:
    """A ``tools/call`` reply carrying *text*, byte for byte, as its one text block."""
    return {'result': {'content': [{'type': 'text', 'text': text}]}}


CONTESTING_CHILD_FIXTURES = Path(__file__).parent / 'fixtures' / 'grouped_search_contesting_child'
SUPERSEDED_CHILD_FIXTURES = Path(__file__).parent / 'fixtures' / 'grouped_search_superseded_child'
DISPUTED_RECORD_FIXTURES = Path(__file__).parent / 'fixtures' / 'grouped_search_disputed_record'
AMENDMENT_BODY_FIXTURES = Path(__file__).parent / 'fixtures' / 'grouped_search_amendment_bodies'
RELATED_NOTE_REPLIES = Path(__file__).parent / 'fixtures' / 'related_notes' / 'replies.json'


def recorded_related_reply(name: str) -> dict:
    """The recorded related-note ``search`` reply for scenario *name*; see that directory's PROVENANCE.md."""
    return json.loads(RELATED_NOTE_REPLIES.read_text(encoding='utf-8'))[name]


# The related-note dispatch both ``test_related_note_briefing.py`` and
# ``test_recorded_recall.py`` render: two templated sections and two hints.
RELATED_NOTE_PROJECT = 'dark_factory'
RELATED_NOTE_LABEL = 'Related note (separate record)'
"""The wire label, spelled here rather than imported, so the tests pin it."""
RELATED_WARNING_ID = '33333333-3333-4333-8333-333333333331'
"""The source id of the warning the ``earlier-with-warning`` reply carries."""
RELATED_NOTE_HINTS = ('related note hint one', 'related note hint two')
RELATED_NOTE_SCOPE = BriefingScope(
    task_id='14598',
    title='Render related notes in dispatched context',
    files=('orchestrator/src/orchestrator/agents/memory_recall.py',),
    hint_queries=RELATED_NOTE_HINTS,
)
RELATED_NOTE_SECTIONS = queries_for(RELATED_NOTE_SCOPE)
RELATED_NOTE_QUERIES = tuple(query for _spec, query in RELATED_NOTE_SECTIONS)

_WARNING_SPAN = re.compile(r'"warning \d: [^"]*"')


def related_warning(name: str = 'earlier-with-warning') -> dict:
    """The one preview the recorded reply *name* carries."""
    [entry] = recorded_related_reply(name)['results']
    [preview] = entry['related_notes']
    return preview


def warning_spans(text: str) -> list[tuple[str, int]]:
    """Each quoted safety span in *text*, with the character position it ends at."""
    return [(match.group(), match.end()) for match in _WARNING_SPAN.finditer(text)]


async def related_note_context(
    searches: Mapping[str, dict | str], scope: BriefingScope = RELATED_NOTE_SCOPE,
) -> str:
    """The ``# Context`` block one dispatch about *scope* gets when each query is answered from *searches*."""
    recall = MemoryRecall('http://memory.test', RELATED_NOTE_PROJECT)
    with memory_transport(answering_by_query(searches)):
        return await recall.context_block(scope, 'claude-task-14598-test')


def related_note_lines(context: str) -> list[str]:
    """The lines of *context* that open a related-note bullet."""
    return [line for line in context.splitlines() if f'[{RELATED_NOTE_LABEL} · ' in line]


def related_note_chars(rendered: str) -> int:
    """The characters *rendered* spends on related-note bullets with single-line bodies, each with its newline."""
    return sum(len(line) + 1 for line in related_note_lines(rendered))


WORST_CASE_AMENDMENT_LIST_CHARS = 41_000
"""The most one parent's amendment bullets may add to a briefing, about 10k tokens.

Ten listed amendments (``grouped_read.py::AMENDMENT_LIST_CAP``), each cut at
``write_triage.judge_field_chars`` (4,000) plus its counted elision marker
(~25) and bullet tag (~45): 10 x (4,000 + ~25 + ~45), about 40.7k chars.
It bounds those bullets only. The parent's own body and its
``matched_children`` bodies are uncapped and come on top, so this is not a
ceiling on what one grouped result adds. Moving the cap, the list cap or the
render must move this number in view.
"""

WORST_CASE_RELATED_NOTE_CHARS = 16_500
"""The most one search reply's related-note bullets may add to a briefing, about 4k tokens.

``related_notes.py::PER_REPLY_LIMIT`` (4) previews, each body cut at
``write_triage.judge_field_chars`` (4,000) plus its counted elision marker
(~25), behind a tag of label, 36-character source id and date (~85) and an
indent of at most four: 4 x ~4,115, about 16.5k chars. A briefing places at
most that per search it fires, so (searches fired) x this bounds them all. It
counts single-line bodies; each newline in a body adds its indent. Moving the
cap, the per-reply limit or the bullet must move this number in view.
"""

AMENDMENT_BULLET = '  - [amendment · '
"""How a listed amendment's line opens in a rendered ``# Context`` block."""


def amendment_list_chars(rendered: str) -> int:
    """The characters *rendered* spends on amendment bullets, each with its newline."""
    return sum(
        len(line) + 1 for line in rendered.splitlines() if line.startswith(AMENDMENT_BULLET)
    )


def recorded_search_text(name: str, *, fixtures: Path = CONTESTING_CHILD_FIXTURES) -> str:
    """The recorded ``search`` reply *name*, verbatim; see that directory's PROVENANCE.md."""
    return (fixtures / f'{name}.json').read_text(encoding='utf-8')


def recorded_search_envelope(name: str) -> dict:
    """The recorded reply *name* put on the wire byte for byte; see PROVENANCE.md."""
    return _text_block_envelope(recorded_search_text(name))


def _search_arguments(mcp_call_mock) -> list[dict]:
    """The ``arguments`` of every ``search`` tools/call the assembler made.

    Filters by tool name rather than counting awaits: a task-scoped dispatch
    also calls ``get_entity`` on the same transport, and the query-table
    assertions are about searches.
    """
    return [
        call.args[2]['arguments']
        for call in mcp_call_mock.await_args_list
        if call.args[2].get('name') == 'search'
    ]


def _grouped_parent(id_: str = 'p1', *, grouped: dict | None = None) -> dict:
    """A NATIVE canonical hit carrying a ``grouped`` block, as the server nests it.

    Mirrors what ``fused_memory.server.grouped_read.group_search_results``
    emits: the block is hung on a KEPT parent entry at ``entry['grouped']``,
    with amendment entries, their text capped, under ``amendments`` and full
    swallowed bodies under ``matched_children``.
    """
    entry = _result('x', 'placeholder', metadata=None, source_store='mem0')
    entry['id'] = id_
    entry['content'] = 'Native canonical.'
    entry['metadata'] = {'project_id': 'dark_factory'}
    entry['grouped'] = _grouped_block() if grouped is None else grouped
    return entry


def _grouped_block() -> dict:
    return {
        'amendments': [
            {'id': 'a1', 'content': 'FOREIGN AMENDMENT BODY', 'created_at': None,
             'kind': 'amendment', 'metadata': {'src_project': 'reify'}},
            {'id': 'a2', 'content': 'NATIVE AMENDMENT BODY', 'created_at': None,
             'kind': 'amendment', 'metadata': {'project_id': 'dark_factory'}},
            {'id': 'a3', 'content': 'UNTAGGED AMENDMENT BODY', 'created_at': None,
             'kind': 'amendment'},
        ],
        'matched_children': [
            {'id': 's1', 'content': 'FOREIGN SIGHTING BODY', 'created_at': None,
             'kind': 'sighting', 'matched': True, 'metadata': {'src_project': 'reify'}},
        ],
        'amendment_count': 3,
        'sighting_count': 1,
    }


def _entity_envelope(nodes: list[dict], edges: list[dict], task_facts: dict | None = None) -> dict:
    """The ``get_entity`` reply envelope, in the shape the server sends it.

    Mirrors fused-memory's ``services/store_records.py::node_to_dict`` /
    ``edge_to_dict``: nodes carry ``{uuid, name, summary, labels}`` and edges
    ``{uuid, fact, temporal}``, where ``temporal`` is a
    ``{valid_at, invalid_at}`` dict on the exact-match and the fuzzy path
    alike, and ``None`` only for an edge with neither date. A ``task_facts``
    field is carried only when one is given.
    """
    return _tool_text_envelope({'nodes': nodes, 'edges': edges}, task_facts)


def _node(name: str, summary: str = 'A task node.') -> dict:
    return {'uuid': 'n1', 'name': name, 'summary': summary, 'labels': ['Entity']}


def _edge(fact: str, valid_at: str | None = None) -> dict:
    return {
        'uuid': 'e1',
        'fact': fact,
        'temporal': None if valid_at is None else {'valid_at': valid_at, 'invalid_at': None},
    }
