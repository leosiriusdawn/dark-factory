"""What a dispatched agent reads after a live write-triage veto: fused-memory's recorded replies, rendered.

The consumer half of the Reference ↔ reader boundary (PRD
plans/write-triage-shadow-prd.md, leaf ι). Every reply is one
``fused-memory/tests/fixtures/triage_rollout/observations.json`` recorded from
the live path (see that directory's ``PROVENANCE.md``), and every assertion is
on the final text of a prompt. The renderer's own edge cases are in
``test_related_note_briefing.py``. ``scripts/check-triage-rollout.py`` runs this
file and requires a passing test for its rows.
"""

from __future__ import annotations

import io
import json
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from _briefing_helpers import (
    RELATED_NOTE_HINTS,
    RELATED_NOTE_PROJECT,
    RELATED_NOTE_QUERIES,
    RELATED_NOTE_SCOPE,
    RELATED_NOTE_SECTIONS,
    answering_by_query,
    memory_transport,
    related_note_context,
    related_note_lines,
    warning_spans,
)
from _scripts_loader import load_script

from orchestrator.agents import recorded_recall
from orchestrator.agents.briefing import BriefingAssembler

pytestmark = [pytest.mark.whole_tree_guard]

gate = load_script('check-triage-rollout.py', 'check_triage_rollout')

OBSERVATIONS = (
    Path(__file__).resolve().parents[2] / 'fused-memory' / 'tests' / 'fixtures' / 'triage_rollout' / 'observations.json'
)
FIRST_QUERY, *LATER_QUERIES = (*RELATED_NOTE_QUERIES, *RELATED_NOTE_HINTS)


def observed(scenario: str) -> dict:
    return json.loads(OBSERVATIONS.read_text(encoding='utf-8'))[scenario]


#: The one source of ``earlier-alone``, as the store holds it, and its three necessary passages.
SOURCE = observed('source-alone')['results'][0]
CAVEATS = [span for span, _end in warning_spans(SOURCE['content'])]


@pytest.fixture
def evidences(record_property: Callable[[str, object], None]) -> Callable[[object], None]:
    """Record the Reference ↔ reader row, in the given polarity, as this test's evidence."""

    def record(polarity: object) -> None:
        record_property(gate.ROW_PROPERTY, gate.row_id(gate.Boundary.REFERENCE_READER, polarity))

    return record


async def dispatch_prompt(reply: dict, briefing: BriefingAssembler) -> str:
    """An implementer's whole prompt, the first of its memory searches answered by *reply*."""
    plan = {'task_id': '14603', 'title': RELATED_NOTE_SCOPE.title, 'files': list(RELATED_NOTE_SCOPE.files), 'steps': []}
    with memory_transport(answering_by_query({FIRST_QUERY: reply})):
        return await briefing.build_implementer_prompt(plan)


async def task_hint(reply: dict, _briefing: BriefingAssembler) -> str:
    """The context of a dispatch in which only a task hint finds anything."""
    return await related_note_context({RELATED_NOTE_HINTS[0]: reply})


async def recorded_command(reply: dict, _briefing: BriefingAssembler) -> str:
    """The context the audit's renderer command prints for *reply*, serialized, in its first section."""
    spec, query = RELATED_NOTE_SECTIONS[0]
    document = {
        'project_id': RELATED_NOTE_PROJECT,
        'task_id': '14603',
        'sections': [{'title': spec.section_title, 'query': query, 'reply': json.dumps(reply)}],
        'hints': [],
    }
    stdout, stderr = io.StringIO(), io.StringIO()
    code = recorded_recall.main([], stdin=io.StringIO(json.dumps(document)), stdout=stdout, stderr=stderr)
    assert code == 0, stderr.getvalue()
    return json.loads(stdout.getvalue())['context']


Render = Callable[[dict, BriefingAssembler], Awaitable[str]]
every_rendering = pytest.mark.parametrize('render', [dispatch_prompt, task_hint, recorded_command])


def test_the_recorded_source_carries_the_studys_three_passages() -> None:
    assert [end for _span, end in warning_spans(SOURCE['content'])] == [324, 665, 924]


@pytest.mark.asyncio
@every_rendering
async def test_a_reader_of_the_earlier_record_alone_gets_its_warning_once_and_whole(
    briefing: BriefingAssembler, evidences, render: Render,
) -> None:
    evidences(gate.Polarity.POSITIVE)
    text = await render(observed('earlier-alone'), briefing)
    [line] = related_note_lines(text)
    assert SOURCE['id'] in line
    assert [text.count(caveat) for caveat in CAVEATS] == [1, 1, 1]


@pytest.mark.asyncio
async def test_a_reply_that_answers_every_section_and_hint_shows_its_warning_once(evidences) -> None:
    evidences(gate.Polarity.POSITIVE)
    text = await related_note_context(dict.fromkeys((FIRST_QUERY, *LATER_QUERIES), observed('earlier-alone')))
    assert len(related_note_lines(text)) == 1
    assert [text.count(caveat) for caveat in CAVEATS] == [1, 1, 1]


@pytest.mark.asyncio
@every_rendering
@pytest.mark.parametrize('scenario', ['source-alone', 'earlier-then-source', 'source-then-earlier'])
async def test_a_reader_who_already_has_the_source_gets_no_preview(
    briefing: BriefingAssembler, evidences, render: Render, scenario: str,
) -> None:
    evidences(gate.Polarity.POSITIVE)
    text = await render(observed(scenario), briefing)
    assert related_note_lines(text) == []
    assert [text.count(caveat) for caveat in CAVEATS] == [1, 1, 1]


@pytest.mark.asyncio
@pytest.mark.parametrize('later_query', LATER_QUERIES)
async def test_a_later_direct_hit_of_the_source_replaces_its_preview(evidences, later_query: str) -> None:
    evidences(gate.Polarity.POSITIVE)
    text = await related_note_context({
        FIRST_QUERY: observed('earlier-alone'), later_query: observed('source-alone'),
    })
    assert related_note_lines(text) == []
    assert [text.count(caveat) for caveat in CAVEATS] == [1, 1, 1]


@pytest.mark.asyncio
@every_rendering
async def test_a_third_source_is_not_shown(briefing: BriefingAssembler, evidences, render: Render) -> None:
    evidences(gate.Polarity.NEGATIVE)
    reply = observed('three-sources')
    text = await render(reply, briefing)
    shown = [note['id'] for note in reply['results'][0]['related_notes']]
    lines = related_note_lines(text)
    assert len(lines) == len(shown) == 2
    assert all(source in line for source, line in zip(shown, lines, strict=True))


@pytest.mark.asyncio
@every_rendering
@pytest.mark.parametrize('scenario', ['spoofed-reference', 'source-deleted', 'source-edited', 'other-project'])
async def test_a_reference_that_no_longer_holds_reaches_no_reader(
    briefing: BriefingAssembler, evidences, render: Render, scenario: str,
) -> None:
    evidences(gate.Polarity.NEGATIVE)
    reply = observed(scenario)
    text = await render(reply, briefing)
    assert related_note_lines(text) == []
    assert not any(caveat in text for caveat in CAVEATS)
    assert reply['results'][0]['content'] in text


@pytest.mark.asyncio
@every_rendering
async def test_a_cut_warning_says_so_and_never_shows_what_it_hides(
    briefing: BriefingAssembler, evidences, render: Render,
) -> None:
    evidences(gate.Polarity.NEGATIVE)
    reply = observed('caveat-past-the-cap')
    [note] = reply['results'][0]['related_notes']
    [cut] = note['truncation_facts']
    text = await render(reply, briefing)
    assert len(related_note_lines(text)) == 1
    assert [text.count(caveat) for caveat in CAVEATS] == [1, 1, 0]
    assert text.count(f'…[+{cut["elided"]} chars elided]') == 1
