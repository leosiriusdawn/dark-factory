"""``python -m orchestrator.agents.recorded_recall``: serialized replies rendered as a dispatch renders them (PRD write-triage-shadow §3, ε).

The command reads a JSON document of recorded ``search`` replies and prints the
``# Context`` block :class:`orchestrator.agents.memory_recall.MemoryRecall`
would build from them, with the renderer witness. Replies are recorded from the
real producer (``fixtures/related_notes/PROVENANCE.md``).
"""

from __future__ import annotations

import io
import json
import subprocess
import sys
from collections.abc import Mapping

import pytest
from _briefing_helpers import (
    RELATED_NOTE_HINTS,
    RELATED_NOTE_PROJECT,
    RELATED_NOTE_QUERIES,
    RELATED_NOTE_SCOPE,
    RELATED_NOTE_SECTIONS,
    RELATED_WARNING_ID,
    recorded_related_reply,
    related_note_context,
    related_note_lines,
    related_warning,
    warning_spans,
)
from df_pytest_child_env import workspace_child_env

from orchestrator.agents import recorded_recall, related_notes

# Medium: one test runs the command as a module, in a subprocess (docs/test-cost-classes.md).
pytestmark = pytest.mark.medium

QUERIES = RELATED_NOTE_QUERIES
HINTS = RELATED_NOTE_HINTS
EMPTY = json.dumps({'results': []})


def _document(searches: Mapping[str, dict]) -> dict:
    """The command's input for a dispatch about the shared scope whose queries *searches* answers, as serialized replies."""
    return {
        'project_id': RELATED_NOTE_PROJECT,
        'task_id': RELATED_NOTE_SCOPE.task_id,
        'sections': [
            {'title': spec.section_title, 'query': query,
             'reply': json.dumps(searches[query]) if query in searches else EMPTY}
            for spec, query in RELATED_NOTE_SECTIONS
        ],
        'hints': [
            {'query': query, 'reply': json.dumps(searches[query]) if query in searches else EMPTY}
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
        live = await related_note_context(searches)

        code, out, err = _run(_document(searches))

        assert (code, err) == (0, '')
        rendered = json.loads(out)
        assert rendered == {'renderer': {'related_notes': related_notes.RENDERER_VERSION}, 'context': live}

    async def test_the_warning_reaches_the_final_text_once_with_its_source_id(self):
        searches = dict.fromkeys((*QUERIES, *HINTS), recorded_related_reply('earlier-with-warning'))

        code, out, _err = _run(_document(searches))

        context = json.loads(out)['context']
        assert code == 0
        [line] = related_note_lines(context)
        assert RELATED_WARNING_ID in line
        for span, _end in warning_spans(related_warning()['content']):
            assert context.count(span) == 1

    async def test_a_section_without_a_query_is_asked_by_its_title(self):
        document = {'project_id': RELATED_NOTE_PROJECT, 'sections': [{'title': 'Conventions', 'reply': EMPTY}]}

        code, _out, err = _run(document)

        assert (code, err) == (0, '')

    @pytest.mark.parametrize('document', [
        [],
        {'sections': []},
        {'project_id': RELATED_NOTE_PROJECT, 'sections': [{'title': 'Conventions'}]},
        {'project_id': RELATED_NOTE_PROJECT, 'sections': [{'title': 'Conventions', 'reply': {'results': []}}]},
        {'project_id': RELATED_NOTE_PROJECT, 'hints': [{'reply': EMPTY}]},
    ])
    async def test_a_malformed_document_is_refused(self, document):
        code, out, err = _run(document)

        assert code == 2
        assert out == ''
        assert err

    @pytest.mark.parametrize('document, named', [
        ({'project_id': RELATED_NOTE_PROJECT, 'hint': [{'query': 'q', 'reply': EMPTY}]}, "'hint'"),
        ({'project_id': RELATED_NOTE_PROJECT,
          'sections': [{'title': 'Conventions', 'reply': EMPTY, 'entity': {}}]}, "'entity'"),
        ({'project_id': RELATED_NOTE_PROJECT,
          'hints': [{'query': 'q', 'reply': EMPTY, 'replies': EMPTY}]}, "'replies'"),
        ({'project_id': RELATED_NOTE_PROJECT,
          'sections': [{'title': 'Conventions', 'query': 7, 'reply': EMPTY}]}, "'query'"),
    ])
    async def test_an_unknown_key_or_a_non_string_query_is_refused_by_name(self, document, named):
        """A misspelt key must not render less and still exit 0."""
        code, out, err = _run(document)

        assert (code, out) == (2, '')
        assert named in err

    async def test_it_runs_as_a_module(self):
        document = _document({QUERIES[0]: recorded_related_reply('earlier-with-warning')})

        completed = subprocess.run(
            [sys.executable, '-m', 'orchestrator.agents.recorded_recall'],
            input=json.dumps(document), capture_output=True, text=True, check=False,
            env=workspace_child_env(),
        )

        assert completed.returncode == 0, completed.stderr
        assert len(related_note_lines(json.loads(completed.stdout)['context'])) == 1
