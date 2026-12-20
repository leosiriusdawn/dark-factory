"""Related-note previews in the dispatched ``# Context`` block and its task hints (PRD write-triage-shadow §3, δ2).

fused-memory shows a separate warning beside the earlier record it qualifies,
in a labelled ``related_notes`` field. Every test here answers the memory
service at its one transport seam with replies recorded from the real producer
(``fixtures/related_notes/PROVENANCE.md``), or a mutation of one, and reads the
final text a dispatched agent receives. The recorded-recall command has its own
file, ``test_recorded_recall.py``.
"""

from __future__ import annotations

import copy
import importlib.util
import logging
import sys
from pathlib import Path

import pytest
from _briefing_helpers import (
    RELATED_NOTE_HINTS,
    RELATED_NOTE_LABEL,
    RELATED_NOTE_PROJECT,
    RELATED_NOTE_QUERIES,
    RELATED_NOTE_SCOPE,
    RELATED_NOTE_SECTIONS,
    RELATED_WARNING_ID,
    WORST_CASE_RELATED_NOTE_CHARS,
    _search_arguments,
    answering_by_query,
    answering_by_tool,
    memory_transport,
    recorded_related_reply,
    related_note_chars,
    related_note_context,
    related_note_lines,
    related_warning,
    warning_spans,
)
from shared.briefing_queries import TASK_HINT, BriefingScope
from shared.memory_hints import HINT_QUERIES_EXECUTED

from orchestrator.agents import memory_recall, related_notes
from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.agents.memory_recall import (
    MEMORY_HINT_RELATED_NOTES_UNAVAILABLE_NOTICE,
    MEMORY_OUTAGE_NOTICE,
    MEMORY_RELATED_NOTES_UNAVAILABLE_NOTICE,
    MemoryRecall,
)

PROJECT = RELATED_NOTE_PROJECT
LABEL = RELATED_NOTE_LABEL
WARNING_ID = RELATED_WARNING_ID
SCOPE = RELATED_NOTE_SCOPE
SECTIONS = RELATED_NOTE_SECTIONS
QUERIES = RELATED_NOTE_QUERIES
HINTS = RELATED_NOTE_HINTS
EARLIER_ID = '11111111-1111-4111-8111-111111111111'
CONTESTING_ID = '22222222-2222-4222-8222-222222222222'
LONG_WARNING_ID = '33333333-3333-4333-8333-333333333332'
FOREIGN_WARNING_ID = '33333333-3333-4333-8333-333333333333'
ALL_QUERIES = (*QUERIES, *HINTS)


def test_the_scope_fires_two_sections_and_two_hints():
    assert len(QUERIES) == 2 and len(set(ALL_QUERIES)) == 4


@pytest.mark.asyncio
class TestTheWarningInTheContextBlock:
    async def test_related_note_context(self):
        """The labelled warning follows the earlier record's children, contesting child first."""
        context = await related_note_context({QUERIES[0]: recorded_related_reply('earlier-with-warning')})

        lines = context.splitlines()
        [earlier] = [i for i, line in enumerate(lines) if line.startswith('- [') and 'Run the schema' in line]
        [contesting] = [i for i, line in enumerate(lines) if 'contests its parent' in line]
        [ordinary] = [i for i, line in enumerate(lines) if 'merge lane runs it after' in line]
        [warning] = [i for i, line in enumerate(lines) if line.startswith(f'  - [{LABEL} · {WARNING_ID}')]
        assert earlier < contesting < ordinary < warning
        assert related_warning()['content'][:60] in lines[warning]
        assert context.count(LABEL) == 1

    async def test_every_necessary_span_survives_whole(self):
        spans = warning_spans(related_warning()['content'])
        assert [end for _span, end in spans] == [324, 665, 924]
        assert all(end > 400 for _span, end in spans[1:]), 'PREMISE: a 400-char prefix loses two spans'

        context = await related_note_context({QUERIES[0]: recorded_related_reply('earlier-with-warning')})

        for span, _end in spans:
            assert context.count(span) == 1, span

    async def test_a_warning_over_the_cap_says_it_was_cut(self):
        preview = related_warning('warning-over-the-cap')
        inside = '"warning 0: never run the migration twice"'
        assert warning_spans(preview['content']) == [(inside, 3990)]
        assert preview['truncation_facts'] == [{'field': 'content', 'cap': 4000, 'elided': 600}]

        context = await related_note_context({QUERIES[0]: recorded_related_reply('warning-over-the-cap')})

        [line] = related_note_lines(context)
        assert LONG_WARNING_ID in line
        assert context.count(inside) == 1
        assert '"warning 1:' not in context
        assert context.count('…[+600 chars elided]') == 1

    async def test_the_warning_renders_once_across_sections_and_hints(self):
        reply = recorded_related_reply('earlier-with-warning')

        context = await related_note_context(dict.fromkeys(ALL_QUERIES, reply))

        assert len(related_note_lines(context)) == 1
        for span, _end in warning_spans(related_warning()['content']):
            assert context.count(span) == 1

    @pytest.mark.parametrize('late_query', [QUERIES[1], HINTS[0], HINTS[1]])
    async def test_a_later_direct_hit_wins_over_the_preview(self, late_query: str):
        context = await related_note_context({
            QUERIES[0]: recorded_related_reply('earlier-with-warning'),
            late_query: recorded_related_reply('source-alone'),
        })

        assert related_note_lines(context) == []
        [direct] = [line for line in context.splitlines() if line.startswith('- [') and '"warning 0' in line]
        assert LABEL not in direct
        for span, _end in warning_spans(related_warning()['content']):
            assert context.count(span) == 1

    async def test_an_earlier_direct_hit_wins_too(self):
        context = await related_note_context({
            QUERIES[0]: recorded_related_reply('source-alone'),
            HINTS[0]: recorded_related_reply('earlier-with-warning'),
        })

        assert related_note_lines(context) == []
        assert context.count(warning_spans(related_warning()['content'])[0][0]) == 1

    async def test_a_warning_first_seen_in_a_hint_renders_in_the_hint(self):
        context = await related_note_context({HINTS[1]: recorded_related_reply('earlier-with-warning')})

        hints = context.split('## Task Hints', 1)[1]
        assert f'**Hint:** {HINTS[1]}' in hints
        assert len(related_note_lines(hints)) == 1
        assert len(related_note_lines(context)) == 1

    async def test_a_foreign_origin_warning_never_renders(self):
        preview = related_warning('foreign-warning')
        assert preview['metadata'] == {'src_project': 'reify', 'project_id': PROJECT}

        context = await related_note_context({QUERIES[0]: recorded_related_reply('foreign-warning')})

        assert related_note_lines(context) == []
        assert preview['content'] not in context
        assert FOREIGN_WARNING_ID not in context
        assert '1 nested memory record(s)' in context

    async def test_a_failed_decoration_says_so_in_its_section(self):
        context = await related_note_context({QUERIES[0]: recorded_related_reply('decoration-failed')})

        notice = MEMORY_RELATED_NOTES_UNAVAILABLE_NOTICE.format(
            section=SECTIONS[0][0].section_title, error_type='RuntimeError',
        )
        assert context.count(notice) == 1
        assert 'Run the schema migration' in context

    async def test_a_failed_decoration_in_a_hint_names_the_hint(self):
        context = await related_note_context({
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

        context = await related_note_context({QUERIES[0]: reply})

        assert warning_spans(related_warning()['content'])[0][0] not in context
        assert 'Run the schema migration' in context
        assert 'contests its parent' in context
        assert len(related_note_lines(context)) == (1 if mutate is _two_hops else 0)

    async def test_a_valid_sibling_of_a_malformed_preview_still_renders(self):
        reply = recorded_related_reply('earlier-with-warning')
        entry = _earlier_entry(reply)
        broken = {**copy.deepcopy(entry['related_notes'][0]), 'label': 'Amendment',
                  'id': '44444444-4444-4444-8444-444444444441'}
        entry['related_notes'].insert(0, broken)

        context = await related_note_context({QUERIES[0]: reply})

        [line] = related_note_lines(context)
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

        context = await related_note_context({QUERIES[0]: reply})

        assert [line.split(' · ')[1] for line in related_note_lines(context)] == [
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

        context = await related_note_context({QUERIES[0]: reply})

        assert len(related_note_lines(context)) == 4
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

        context = await related_note_context({QUERIES[0]: reply})

        lines = context.splitlines()
        [contesting] = [i for i, line in enumerate(lines) if 'contests its parent' in line]
        assert lines[contesting + 1].startswith(f'    - [{LABEL} · {WARNING_ID}')
        assert context.count(contested['content']) == 1


@pytest.mark.asyncio
async def test_the_final_dispatch_prompt_carries_the_warning_once(briefing: BriefingAssembler):
    plan = {'task_id': '14598', 'title': SCOPE.title, 'files': list(SCOPE.files), 'steps': []}

    with memory_transport(answering_by_tool({'search': recorded_related_reply('earlier-with-warning')})):
        prompt = await briefing.build_implementer_prompt(plan)

    assert len(related_note_lines(prompt)) == 1
    for span, _end in warning_spans(related_warning()['content']):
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


_UNPLACED = 'related note(s) had no place in the briefing'


@pytest.mark.asyncio
class TestAWarningThatCannotBePlacedIsLogged:
    """A preview the weave cannot place is never shown, so its loss is logged at WARNING."""

    async def test_an_earlier_record_with_no_bullet_loses_its_warning_loudly(self, caplog):
        reply = recorded_related_reply('earlier-with-warning')
        _earlier_entry(reply)['content'] = ' '

        with caplog.at_level(logging.WARNING, logger=memory_recall.__name__):
            context = await related_note_context({QUERIES[0]: reply})

        assert related_note_lines(context) == []
        [record] = [r for r in caplog.records if _UNPLACED in r.getMessage()]
        assert record.levelno == logging.WARNING
        assert record.getMessage().startswith('MemoryRecall: 1 related note(s)')

    async def test_warnings_past_the_per_record_limit_across_replies_are_counted(self, caplog):
        first = recorded_related_reply('earlier-with-warning')
        second = recorded_related_reply('earlier-with-warning')
        warning = _earlier_entry(first)['related_notes'][0]
        _earlier_entry(first)['related_notes'] = [_sibling(warning, 0), _sibling(warning, 1)]
        _earlier_entry(second)['related_notes'] = [_sibling(warning, 2), _sibling(warning, 3)]

        with caplog.at_level(logging.WARNING, logger=memory_recall.__name__):
            context = await related_note_context({QUERIES[0]: first, QUERIES[1]: second})

        assert len(related_note_lines(context)) == 2
        [record] = [r for r in caplog.records if _UNPLACED in r.getMessage()]
        assert record.getMessage().startswith('MemoryRecall: 2 related note(s)')

    async def test_a_warning_shown_once_from_several_replies_is_not_counted(self, caplog):
        reply = recorded_related_reply('earlier-with-warning')

        with caplog.at_level(logging.WARNING, logger=memory_recall.__name__):
            context = await related_note_context(dict.fromkeys(ALL_QUERIES, reply))

        assert len(related_note_lines(context)) == 1
        assert not [r for r in caplog.records if _UNPLACED in r.getMessage()]


@pytest.mark.asyncio
async def test_a_rendering_fault_degrades_to_no_memory_rather_than_failing_the_prompt(
    monkeypatch: pytest.MonkeyPatch, caplog,
):
    """A renderer fault takes the loop-failure path: the briefing still builds, and the traceback is logged.

    Memory is best effort: one reply the renderer cannot handle must not stop
    every dispatch.
    """
    def broken_weave(*_args, **_kwargs):
        raise RuntimeError('renderer bug')

    monkeypatch.setattr(memory_recall, 'weave_related_notes', broken_weave)

    with caplog.at_level(logging.ERROR, logger=memory_recall.__name__):
        context = await related_note_context({QUERIES[0]: recorded_related_reply('earlier-with-warning')})

    assert MEMORY_OUTAGE_NOTICE.format(reasons='transport') in context
    assert 'Run the schema migration' not in context
    [record] = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert record.exc_info is not None and 'renderer bug' in str(record.exc_info[1])


def _capped_reply(n: int, template: dict, warning: dict) -> dict:
    """A reply of four earlier records, each carrying two previews at the field cap, all ids unique to reply *n*."""
    hits = []
    for record in range(4):
        hit = {**copy.deepcopy(template), 'id': f'77777777-7777-4777-8777-7777777{n}{record}000',
               'content': f'Earlier record {n}.{record}.'}
        del hit['grouped']
        hit['related_notes'] = [
            {**copy.deepcopy(warning), 'id': f'88888888-8888-4888-8888-888888{n}{record}{side}000'}
            for side in range(2)
        ]
        hits.append(hit)
    return {**copy.deepcopy(recorded_related_reply('earlier-with-warning')), 'results': hits}


@pytest.mark.asyncio
async def test_the_previews_of_a_whole_briefing_stay_within_the_named_budget():
    """Every executed hint and section at its per-reply limit, each preview at the field cap.

    The figure bounds the briefing per search fired, as
    ``WORST_CASE_AMENDMENT_LIST_CHARS`` does for amendment bullets.
    """
    hints = tuple(f'related note budget hint {n}' for n in range(HINT_QUERIES_EXECUTED))
    scope = BriefingScope(task_id=SCOPE.task_id, title=SCOPE.title, files=SCOPE.files, hint_queries=hints)
    template = _earlier_entry(recorded_related_reply('earlier-with-warning'))
    warning = related_warning('warning-over-the-cap')
    queries = (*QUERIES, *hints)
    searches = {query: _capped_reply(n, template, warning) for n, query in enumerate(queries)}
    transport = answering_by_query(searches)

    with memory_transport(transport):
        context = await MemoryRecall('http://memory.test', PROJECT).context_block(scope, 'claude-task-14598-test')

    fired = len(_search_arguments(transport))
    assert fired == len(queries) == 5
    assert len(related_note_lines(context)) == fired * related_notes.PER_REPLY_LIMIT
    spent = related_note_chars(context)
    assert spent <= fired * WORST_CASE_RELATED_NOTE_CHARS, spent
    assert spent > fired * (WORST_CASE_RELATED_NOTE_CHARS - 500), 'PREMISE: every preview is at the cap'
