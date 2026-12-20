"""Related-note previews in the dispatched ``# Context`` block and its task hints (PRD write-triage-shadow §3, δ2).

fused-memory shows a separate warning beside the earlier record it qualifies,
in a labelled ``related_notes`` field. Every test here answers the memory
service at its one transport seam with replies recorded from the real producer
(``fixtures/related_notes/PROVENANCE.md``), or a mutation of one, and reads the
final text a dispatched agent receives.
"""

from __future__ import annotations

import copy
import importlib.util
import io
import json
import re
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

import pytest
from _briefing_helpers import (
    answering_by_query,
    answering_by_tool,
    memory_transport,
    recorded_related_reply,
)
from shared.briefing_queries import TASK_HINT, BriefingScope, queries_for

from orchestrator.agents import recorded_recall, related_notes
from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.agents.memory_recall import (
    MEMORY_HINT_RELATED_NOTES_UNAVAILABLE_NOTICE,
    MEMORY_RELATED_NOTES_UNAVAILABLE_NOTICE,
    MemoryRecall,
)

# Medium: one test runs the command as a module, in a subprocess (docs/test-cost-classes.md).
pytestmark = pytest.mark.medium

PROJECT = 'dark_factory'
LABEL = 'Related note (separate record)'
EARLIER_ID = '11111111-1111-4111-8111-111111111111'
CONTESTING_ID = '22222222-2222-4222-8222-222222222222'
WARNING_ID = '33333333-3333-4333-8333-333333333331'
LONG_WARNING_ID = '33333333-3333-4333-8333-333333333332'
FOREIGN_WARNING_ID = '33333333-3333-4333-8333-333333333333'

HINTS = ('related note hint one', 'related note hint two')
SCOPE = BriefingScope(
    task_id='14598',
    title='Render related notes in dispatched context',
    files=('orchestrator/src/orchestrator/agents/memory_recall.py',),
    hint_queries=HINTS,
)
SECTIONS = queries_for(SCOPE)
QUERIES = tuple(query for _spec, query in SECTIONS)
ALL_QUERIES = (*QUERIES, *HINTS)

_SPAN = re.compile(r'"warning \d: [^"]*"')


def _warning(name: str = 'earlier-with-warning') -> dict:
    """The one preview the recorded reply *name* carries."""
    [entry] = recorded_related_reply(name)['results']
    [preview] = entry['related_notes']
    return preview


def _spans(text: str) -> list[tuple[str, int]]:
    """Each quoted safety span in *text*, with the character position it ends at."""
    return [(match.group(), match.end()) for match in _SPAN.finditer(text)]


async def _context(searches: Mapping[str, dict | str], scope: BriefingScope = SCOPE) -> str:
    """The ``# Context`` block one dispatch about *scope* gets when each query is answered from *searches*."""
    recall = MemoryRecall('http://memory.test', PROJECT)
    with memory_transport(answering_by_query(searches)):
        return await recall.context_block(scope, 'claude-task-14598-test')


def _preview_lines(context: str) -> list[str]:
    return [line for line in context.splitlines() if f'[{LABEL} · ' in line]


def test_the_scope_fires_two_sections_and_two_hints():
    assert len(QUERIES) == 2 and len(set(ALL_QUERIES)) == 4


@pytest.mark.asyncio
class TestTheWarningInTheContextBlock:
    async def test_related_note_context(self):
        """The labelled warning follows the earlier record's children, contesting child first."""
        context = await _context({QUERIES[0]: recorded_related_reply('earlier-with-warning')})

        lines = context.splitlines()
        [earlier] = [i for i, line in enumerate(lines) if line.startswith('- [') and 'Run the schema' in line]
        [contesting] = [i for i, line in enumerate(lines) if 'contests its parent' in line]
        [ordinary] = [i for i, line in enumerate(lines) if 'merge lane runs it after' in line]
        [warning] = [i for i, line in enumerate(lines) if line.startswith(f'  - [{LABEL} · {WARNING_ID}')]
        assert earlier < contesting < ordinary < warning
        assert _warning()['content'][:60] in lines[warning]
        assert context.count(LABEL) == 1

    async def test_every_necessary_span_survives_whole(self):
        spans = _spans(_warning()['content'])
        assert [end for _span, end in spans] == [324, 665, 924]
        assert all(end > 400 for _span, end in spans[1:]), 'PREMISE: a 400-char prefix loses two spans'

        context = await _context({QUERIES[0]: recorded_related_reply('earlier-with-warning')})

        for span, _end in spans:
            assert context.count(span) == 1, span

    async def test_a_warning_over_the_cap_says_it_was_cut(self):
        preview = _warning('warning-over-the-cap')
        inside = '"warning 0: never run the migration twice"'
        assert _spans(preview['content']) == [(inside, 3990)]
        assert preview['truncation_facts'] == [{'field': 'content', 'cap': 4000, 'elided': 600}]

        context = await _context({QUERIES[0]: recorded_related_reply('warning-over-the-cap')})

        [line] = _preview_lines(context)
        assert LONG_WARNING_ID in line
        assert context.count(inside) == 1
        assert '"warning 1:' not in context
        assert context.count('…[+600 chars elided]') == 1

    async def test_the_warning_renders_once_across_sections_and_hints(self):
        reply = recorded_related_reply('earlier-with-warning')

        context = await _context(dict.fromkeys(ALL_QUERIES, reply))

        assert len(_preview_lines(context)) == 1
        for span, _end in _spans(_warning()['content']):
            assert context.count(span) == 1

    @pytest.mark.parametrize('late_query', [QUERIES[1], HINTS[0], HINTS[1]])
    async def test_a_later_direct_hit_wins_over_the_preview(self, late_query: str):
        context = await _context({
            QUERIES[0]: recorded_related_reply('earlier-with-warning'),
            late_query: recorded_related_reply('source-alone'),
        })

        assert _preview_lines(context) == []
        [direct] = [line for line in context.splitlines() if line.startswith('- [') and '"warning 0' in line]
        assert LABEL not in direct
        for span, _end in _spans(_warning()['content']):
            assert context.count(span) == 1

    async def test_an_earlier_direct_hit_wins_too(self):
        context = await _context({
            QUERIES[0]: recorded_related_reply('source-alone'),
            HINTS[0]: recorded_related_reply('earlier-with-warning'),
        })

        assert _preview_lines(context) == []
        assert context.count(_spans(_warning()['content'])[0][0]) == 1

    async def test_a_warning_first_seen_in_a_hint_renders_in_the_hint(self):
        context = await _context({HINTS[1]: recorded_related_reply('earlier-with-warning')})

        hints = context.split('## Task Hints', 1)[1]
        assert f'**Hint:** {HINTS[1]}' in hints
        assert len(_preview_lines(hints)) == 1
        assert len(_preview_lines(context)) == 1

    async def test_a_foreign_origin_warning_never_renders(self):
        preview = _warning('foreign-warning')
        assert preview['metadata'] == {'src_project': 'reify', 'project_id': PROJECT}

        context = await _context({QUERIES[0]: recorded_related_reply('foreign-warning')})

        assert _preview_lines(context) == []
        assert preview['content'] not in context
        assert FOREIGN_WARNING_ID not in context
        assert '1 nested memory record(s)' in context

    async def test_a_failed_decoration_says_so_in_its_section(self):
        context = await _context({QUERIES[0]: recorded_related_reply('decoration-failed')})

        notice = MEMORY_RELATED_NOTES_UNAVAILABLE_NOTICE.format(
            section=SECTIONS[0][0].section_title, error_type='RuntimeError',
        )
        assert context.count(notice) == 1
        assert 'Run the schema migration' in context

    async def test_a_failed_decoration_in_a_hint_names_the_hint(self):
        context = await _context({
            QUERIES[0]: recorded_related_reply('source-alone'),
            HINTS[0]: recorded_related_reply('decoration-failed'),
        })

        notice = MEMORY_HINT_RELATED_NOTES_UNAVAILABLE_NOTICE.format(
            section=TASK_HINT.section_title, query=HINTS[0], error_type='RuntimeError',
        )
        assert context.count(notice) == 1


def _earlier_entry(reply: dict) -> dict:
    [entry] = reply['results']
    return entry


def _relabelled(reply: dict) -> None:
    _earlier_entry(reply)['related_notes'][0]['label'] = 'Amendment'


def _without_id(reply: dict) -> None:
    del _earlier_entry(reply)['related_notes'][0]['id']


def _blank_id(reply: dict) -> None:
    _earlier_entry(reply)['related_notes'][0]['id'] = '  '


def _blank_content(reply: dict) -> None:
    _earlier_entry(reply)['related_notes'][0]['content'] = ' \n '


def _self_reference(reply: dict) -> None:
    _earlier_entry(reply)['related_notes'][0]['id'] = EARLIER_ID


def _not_a_list(reply: dict) -> None:
    entry = _earlier_entry(reply)
    entry['related_notes'] = entry['related_notes'][0]


def _in_metadata(reply: dict) -> None:
    entry = _earlier_entry(reply)
    entry['metadata']['related_notes'] = entry.pop('related_notes')


def _under_a_child(reply: dict) -> None:
    entry = _earlier_entry(reply)
    entry['grouped']['amendments'][0]['related_notes'] = entry.pop('related_notes')


def _two_hops(reply: dict) -> None:
    entry = _earlier_entry(reply)
    [warning] = entry['related_notes']
    outer = {**copy.deepcopy(warning), 'id': '44444444-4444-4444-8444-444444444441',
             'content': 'A valid sibling warning.', 'related_notes': [warning]}
    entry['related_notes'] = [outer]


@pytest.mark.asyncio
class TestSpoofedAndMalformedPreviews:
    @pytest.mark.parametrize('mutate', [
        _relabelled, _without_id, _blank_id, _blank_content, _self_reference,
        _not_a_list, _in_metadata, _under_a_child, _two_hops,
    ])
    async def test_never_renders_and_never_displaces_the_record(self, mutate):
        reply = recorded_related_reply('earlier-with-warning')
        mutate(reply)

        context = await _context({QUERIES[0]: reply})

        assert _spans(_warning()['content'])[0][0] not in context
        assert 'Run the schema migration' in context
        assert 'contests its parent' in context
        assert len(_preview_lines(context)) == (1 if mutate is _two_hops else 0)

    async def test_a_valid_sibling_of_a_malformed_preview_still_renders(self):
        reply = recorded_related_reply('earlier-with-warning')
        entry = _earlier_entry(reply)
        broken = {**copy.deepcopy(entry['related_notes'][0]), 'label': 'Amendment',
                  'id': '44444444-4444-4444-8444-444444444441'}
        entry['related_notes'].insert(0, broken)

        context = await _context({QUERIES[0]: reply})

        [line] = _preview_lines(context)
        assert WARNING_ID in line


def _sibling(warning: dict, n: int) -> dict:
    return {**copy.deepcopy(warning), 'id': f'55555555-5555-4555-8555-55555555555{n}',
            'content': f'Sibling warning number {n}.'}


@pytest.mark.asyncio
class TestTheContextBudget:
    async def test_at_most_two_previews_per_record(self):
        reply = recorded_related_reply('earlier-with-warning')
        warning = _earlier_entry(reply)['related_notes'][0]
        _earlier_entry(reply)['related_notes'] = [_sibling(warning, n) for n in range(3)]

        context = await _context({QUERIES[0]: reply})

        assert [line.split(' · ')[1] for line in _preview_lines(context)] == [
            '55555555-5555-4555-8555-555555555550', '55555555-5555-4555-8555-555555555551',
        ]

    async def test_at_most_four_previews_per_reply_and_every_hit_still_renders(self):
        reply = recorded_related_reply('earlier-with-warning')
        template = _earlier_entry(reply)
        warning = template['related_notes'][0]
        hits = []
        for n in range(3):
            hit = {**copy.deepcopy(template), 'id': f'66666666-6666-4666-8666-66666666666{n}',
                   'content': f'Earlier record number {n}.'}
            del hit['grouped']
            hit['related_notes'] = [_sibling(warning, 2 * n), _sibling(warning, 2 * n + 1)]
            hits.append(hit)
        reply['results'] = hits

        context = await _context({QUERIES[0]: reply})

        assert len(_preview_lines(context)) == 4
        for n in range(3):
            assert f'Earlier record number {n}.' in context
        assert 'Sibling warning number 4.' not in context

    async def test_a_contesting_hit_keeps_its_own_warning_beneath_it(self):
        reply = recorded_related_reply('earlier-with-warning')
        earlier = _earlier_entry(reply)
        [contested] = [child for child in earlier['grouped']['amendments'] if child.get('contested')]
        contesting_hit = {
            **copy.deepcopy(earlier), 'id': CONTESTING_ID, 'content': contested['content'],
            'related_notes': earlier.pop('related_notes'),
        }
        del contesting_hit['grouped']
        reply['results'] = [earlier, contesting_hit]

        context = await _context({QUERIES[0]: reply})

        lines = context.splitlines()
        [contesting] = [i for i, line in enumerate(lines) if 'contests its parent' in line]
        assert lines[contesting + 1].startswith(f'    - [{LABEL} · {WARNING_ID}')
        assert context.count(contested['content']) == 1


@pytest.mark.asyncio
async def test_the_final_dispatch_prompt_carries_the_warning_once(briefing: BriefingAssembler):
    plan = {'task_id': '14598', 'title': SCOPE.title, 'files': list(SCOPE.files), 'steps': []}

    with memory_transport(answering_by_tool({'search': recorded_related_reply('earlier-with-warning')})):
        prompt = await briefing.build_implementer_prompt(plan)

    assert len(_preview_lines(prompt)) == 1
    for span, _end in _spans(_warning()['content']):
        assert prompt.count(span) == 1


class TestTheWireNamesMatchTheProducer:
    """The consumer's copies of fused-memory's related-note names and limits stay equal to the producer's.

    Loaded by path from this worktree, as ``test_memory_recall.py::TestOriginTagKeyDriftGuard``
    loads ``grouped_read``: a raised producer limit would otherwise drop a warning here silently.
    """

    def test_the_copies_equal_the_producer(self, monkeypatch: pytest.MonkeyPatch):
        producer_file = (
            Path(__file__).resolve().parents[2]
            / 'fused-memory' / 'src' / 'fused_memory' / 'server' / 'related_notes.py'
        )
        spec = importlib.util.spec_from_file_location('_fm_related_notes', producer_file)
        assert spec is not None and spec.loader is not None
        producer = importlib.util.module_from_spec(spec)
        # Its dataclasses resolve their module through sys.modules, for this test only.
        monkeypatch.setitem(sys.modules, spec.name, producer)
        try:
            spec.loader.exec_module(producer)
        except ImportError as exc:
            pytest.skip(f'fused-memory not importable in this environment: {exc}')

        names = ('RELATED_NOTES_KEY', 'RELATED_NOTES_UNAVAILABLE_KEY', 'RELATED_NOTE_LABEL',
                 'PER_EARLIER_LIMIT', 'PER_REPLY_LIMIT')
        assert {name: getattr(related_notes, name) for name in names} == {
            name: getattr(producer, name) for name in names
        }


def _document(searches: Mapping[str, dict]) -> dict:
    """The command's input for a dispatch about SCOPE whose queries *searches* answers, as serialized replies."""
    empty = json.dumps({'results': []})
    return {
        'project_id': PROJECT,
        'task_id': SCOPE.task_id,
        'sections': [
            {'title': spec.section_title, 'query': query,
             'reply': json.dumps(searches[query]) if query in searches else empty}
            for spec, query in SECTIONS
        ],
        'hints': [
            {'query': query, 'reply': json.dumps(searches[query]) if query in searches else empty}
            for query in HINTS
        ],
    }


def _run(document: object) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    code = recorded_recall.main([], stdin=io.StringIO(json.dumps(document)), stdout=stdout, stderr=stderr)
    return code, stdout.getvalue(), stderr.getvalue()


@pytest.mark.asyncio
class TestTheRecordedRecallCommand:
    """ε passes real serialized replies through the dispatch renderer, without importing fused-memory."""

    async def test_it_renders_what_a_dispatch_renders_and_names_the_renderer(self):
        searches = {
            QUERIES[0]: recorded_related_reply('earlier-with-warning'),
            HINTS[1]: recorded_related_reply('source-alone'),
        }
        live = await _context(searches)

        code, out, err = _run(_document(searches))

        assert (code, err) == (0, '')
        rendered = json.loads(out)
        assert rendered == {'renderer': {'related_notes': related_notes.RENDERER_VERSION}, 'context': live}

    async def test_the_warning_reaches_the_final_text_once_with_its_source_id(self):
        searches = dict.fromkeys(ALL_QUERIES, recorded_related_reply('earlier-with-warning'))

        code, out, _err = _run(_document(searches))

        context = json.loads(out)['context']
        assert code == 0
        [line] = _preview_lines(context)
        assert WARNING_ID in line
        for span, _end in _spans(_warning()['content']):
            assert context.count(span) == 1

    @pytest.mark.parametrize('document', [
        [],
        {'sections': []},
        {'project_id': PROJECT, 'sections': [{'title': 'Conventions'}]},
        {'project_id': PROJECT, 'sections': [{'title': 'Conventions', 'reply': {'results': []}}]},
        {'project_id': PROJECT, 'hints': [{'reply': '{"results": []}'}]},
    ])
    async def test_a_malformed_document_is_refused(self, document):
        code, out, err = _run(document)

        assert code == 2
        assert out == ''
        assert err

    async def test_it_runs_as_a_module(self):
        document = _document({QUERIES[0]: recorded_related_reply('earlier-with-warning')})

        completed = subprocess.run(
            [sys.executable, '-m', 'orchestrator.agents.recorded_recall'],
            input=json.dumps(document), capture_output=True, text=True, check=False,
        )

        assert completed.returncode == 0, completed.stderr
        assert len(_preview_lines(json.loads(completed.stdout)['context'])) == 1
