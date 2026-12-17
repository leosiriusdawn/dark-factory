"""End-to-end tests for delivering a task's memory hints into a dispatched briefing.

Task 3254. Reconciliation attaches ``metadata.memory_hints.queries`` to some
tasks. The executed prefix (``shared/src/shared/memory_hints.py``) is fired as
extra searches after the templated query table, and what they recall that the
block has not already shown renders under ``## Task Hints``. Every test drives
a public prompt builder and answers the memory service at its one transport
seam, :func:`_briefing_helpers.memory_transport`, so the real recall pipeline
runs.
"""

from __future__ import annotations

import logging
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _briefing_helpers import (
    _grouped_parent,
    _result,
    _search_arguments,
    answering_by_query,
    memory_transport,
)
from shared.briefing_queries import TASK_HINT, TASK_SEMANTIC, BriefingScope, queries_for

from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.agents.memory_recall import (
    MEMORY_EMPTY_NOTICE,
    MEMORY_HINT_FAILURE_NOTICE,
    MEMORY_OUTAGE_NOTICE,
    MEMORY_SECTION_FAILURE_NOTICE,
    MemoryFailure,
)
from orchestrator.agents.related_tasks import RELATED_TASKS_HEADING

_TASK_ID = '3254'
_HINTS = (
    'recall dedup of hint results against the context block',
    'workflow relays hint queries to plan-scoped builders',
    'shared prefix of executed memory hint queries',
    'a fourth hint that is never executed',
)
_HINTS_HEADING = '## Task Hints'
_TASK_CONTEXT_HEADING = f'## {TASK_SEMANTIC.section_title}'
_RAW = 'RAW HINT TEXT {"results": [{"id": "r1", "metadata": {"project_id": "reify"}'
"""A hint reply that is not JSON: prose, then a cut-off result tagged to another project."""
_DROP_NOTE_TAIL = 'were tagged to another project and filtered out'
"""The drop note's wording: asserted present for a foreign hint, so its absence elsewhere is meaningful."""


def _task(hints: tuple[str, ...] | None = _HINTS) -> dict[str, Any]:
    metadata: dict[str, Any] = {'files': ['orchestrator/src/orchestrator/agents/memory_recall.py']}
    if hints is not None:
        metadata['memory_hints'] = {'entities': [f'Task {_TASK_ID}'], 'queries': list(hints)}
    return {
        'id': _TASK_ID,
        'title': 'Deliver memory hints to dispatched agents',
        'description': 'Recon writes hint queries that no agent reads.',
        'metadata': metadata,
    }


def _table_queries(task: dict[str, Any]) -> list[str]:
    return [query for _spec, query in queries_for(BriefingScope.from_task(task))]


def _semantic_query(task: dict[str, Any]) -> str:
    return dict(
        (spec.slug, query) for spec, query in queries_for(BriefingScope.from_task(task))
    )[TASK_SEMANTIC.slug]


def _results(*entries: tuple[str, str]) -> dict:
    return {'results': [_result(id_, content) for id_, content in entries]}


def _label(query: str) -> str:
    return f'**Hint:** {query}'


def _context_block(prompt: str) -> str:
    """The ``# Context`` block, which every builder puts ahead of related tasks and identity."""
    memory_part = prompt.split('\n\n## Agent Identity', 1)[0]
    return memory_part.split(f'\n\n{RELATED_TASKS_HEADING}', 1)[0]


async def _architect_context(
    briefing: BriefingAssembler, task: dict[str, Any], transport: AsyncMock,
) -> str:
    with memory_transport(transport):
        return _context_block(await briefing.build_architect_prompt(task))


@pytest.mark.asyncio
class TestTaskScopedDispatchFiresHints:
    """A task-scoped builder reads the hints off the task row it is handed."""

    async def test_fires_the_executed_prefix_after_the_table_with_attribution(
        self, briefing: BriefingAssembler,
    ):
        task = _task()
        transport = answering_by_query({})

        await _architect_context(briefing, task, transport)

        table = _table_queries(task)
        arguments = _search_arguments(transport)
        assert [args['query'] for args in arguments] == [*table, *_HINTS[:3]]
        for args in arguments[len(table):]:
            # The attribution fused-memory/src/fused_memory/server/tools.py::search
            # journals: each delivered hint execution is a journal row for this task.
            assert args['limit'] == TASK_HINT.limit
            assert args['caller_agent_id'] == f'claude-task-{_TASK_ID}-architect'
            assert args['caller_task_id'] == _TASK_ID
            assert 'stores' not in args and 'categories' not in args

    async def test_renders_each_hint_under_a_task_hints_section_after_task_context(
        self, briefing: BriefingAssembler,
    ):
        task = _task()
        transport = answering_by_query({
            _semantic_query(task): _results(('t1', 'TASK CONTEXT FACT')),
            _HINTS[0]: _results(('h1', 'FIRST HINT FACT')),
            _HINTS[1]: _results(('h2', 'SECOND HINT FACT')),
            _HINTS[2]: _results(('h3', 'THIRD HINT FACT')),
            _HINTS[3]: _results(('h4', 'NEVER FETCHED FACT')),
        })

        context = await _architect_context(briefing, task, transport)

        assert _TASK_CONTEXT_HEADING in context
        assert _HINTS_HEADING in context
        assert context.index(_TASK_CONTEXT_HEADING) < context.index(_HINTS_HEADING)
        hints_section = context[context.index(_HINTS_HEADING):]
        for query, fact in zip(_HINTS[:3], ('FIRST', 'SECOND', 'THIRD'), strict=True):
            assert _label(query) in hints_section
            assert f'{fact} HINT FACT' in hints_section
            # Each fact renders under its own hint's label.
            assert hints_section.index(_label(query)) < hints_section.index(f'{fact} HINT FACT')
        assert _label(_HINTS[3]) not in context
        assert 'NEVER FETCHED FACT' not in context

    async def test_results_already_shown_are_not_repeated(self, briefing: BriefingAssembler):
        task = _task()
        transport = answering_by_query({
            _semantic_query(task): _results(('t1', 'TASK CONTEXT FACT')),
            # A Task Context repeat beside one new fact.
            _HINTS[0]: _results(('t1', 'TASK CONTEXT FACT'), ('h1', 'FIRST HINT FACT')),
            # Only a repeat of the first hint's new fact.
            _HINTS[1]: _results(('h1', 'FIRST HINT FACT')),
            # Only a repeat of Task Context.
            _HINTS[2]: _results(('t1', 'TASK CONTEXT FACT')),
        })

        context = await _architect_context(briefing, task, transport)

        assert context.count('TASK CONTEXT FACT') == 1
        assert context.count('FIRST HINT FACT') == 1
        assert _label(_HINTS[0]) in context
        assert _label(_HINTS[1]) not in context
        assert _label(_HINTS[2]) not in context

    async def test_no_hints_section_when_no_hint_adds_anything(
        self, briefing: BriefingAssembler,
    ):
        task = _task()
        repeat = _results(('t1', 'TASK CONTEXT FACT'))
        transport = answering_by_query({
            _semantic_query(task): repeat,
            _HINTS[0]: repeat,
            _HINTS[1]: repeat,
            _HINTS[2]: {'results': []},
        })

        context = await _architect_context(briefing, task, transport)

        assert 'TASK CONTEXT FACT' in context
        assert _HINTS_HEADING not in context

    async def test_a_task_without_hints_fires_only_the_table(self, briefing: BriefingAssembler):
        task = _task(hints=None)
        transport = answering_by_query({
            _semantic_query(task): _results(('t1', 'TASK CONTEXT FACT')),
        })

        context = await _architect_context(briefing, task, transport)

        assert [args['query'] for args in _search_arguments(transport)] == _table_queries(task)
        assert 'TASK CONTEXT FACT' in context
        assert _HINTS_HEADING not in context

    async def test_a_failed_hint_search_is_named_and_the_rest_still_render(
        self, briefing: BriefingAssembler,
    ):
        task = _task()
        transport = answering_by_query({
            _semantic_query(task): _results(('t1', 'TASK CONTEXT FACT')),
            _HINTS[0]: ConnectionRefusedError('fused-memory is down'),
            _HINTS[1]: _results(('h2', 'SECOND HINT FACT')),
        })

        context = await _architect_context(briefing, task, transport)

        # The notice names the failed hint: the section itself rendered.
        assert MEMORY_HINT_FAILURE_NOTICE.format(
            section=TASK_HINT.section_title, query=_HINTS[0],
            reason=MemoryFailure.TRANSPORT.value,
        ) in context
        assert MEMORY_SECTION_FAILURE_NOTICE.format(
            section=TASK_HINT.section_title, reason=MemoryFailure.TRANSPORT.value,
        ) not in context
        assert 'TASK CONTEXT FACT' in context
        assert _label(_HINTS[1]) in context
        assert 'SECOND HINT FACT' in context
        assert _label(_HINTS[0]) not in context

    async def test_each_failed_hint_gets_its_own_notice(self, briefing: BriefingAssembler):
        task = _task()
        down = ConnectionRefusedError('fused-memory is down')
        transport = answering_by_query({
            _semantic_query(task): _results(('t1', 'TASK CONTEXT FACT')),
            **{query: down for query in _HINTS[:3]},
        })

        context = await _architect_context(briefing, task, transport)

        notices = [
            MEMORY_HINT_FAILURE_NOTICE.format(
                section=TASK_HINT.section_title, query=query,
                reason=MemoryFailure.TRANSPORT.value,
            )
            for query in _HINTS[:3]
        ]
        assert len(set(notices)) == 3
        for notice in notices:
            assert context.count(notice) == 1
        assert _HINTS_HEADING not in context

    async def test_a_hint_answered_with_non_json_text_renders_it_verbatim_under_its_label(
        self, briefing: BriefingAssembler, caplog,
    ):
        """The reply fails open, as orchestrator/src/orchestrator/agents/memory_recall.py::UnparsedReply
        decides: shown as sent, unfiltered."""
        task = _task()
        transport = answering_by_query({
            _semantic_query(task): _results(('t1', 'TASK CONTEXT FACT')),
            _HINTS[0]: _RAW,
        })

        with caplog.at_level(logging.WARNING):
            context = await _architect_context(briefing, task, transport)

        assert f'{_label(_HINTS[0])}\n\n{_RAW}' in context[context.index(_HINTS_HEADING):]
        for failure in MemoryFailure:
            assert MEMORY_HINT_FAILURE_NOTICE.format(
                section=TASK_HINT.section_title, query=_HINTS[0], reason=failure.value,
            ) not in context
        assert _DROP_NOTE_TAIL not in context
        assert any(
            r.levelno == logging.WARNING and _HINTS[0] in r.getMessage() for r in caplog.records
        )

    async def test_a_non_json_hint_reply_does_not_break_dedup_for_the_hints_after_it(
        self, briefing: BriefingAssembler,
    ):
        task = _task()
        transport = answering_by_query({
            _semantic_query(task): _results(('t1', 'TASK CONTEXT FACT')),
            _HINTS[0]: _RAW,
            _HINTS[1]: _results(('t1', 'TASK CONTEXT FACT'), ('h2', 'SECOND HINT FACT')),
            _HINTS[2]: _results(('h2', 'SECOND HINT FACT')),
        })

        context = await _architect_context(briefing, task, transport)

        assert context.count('TASK CONTEXT FACT') == 1
        assert context.count('SECOND HINT FACT') == 1
        hints_section = context[context.index(_HINTS_HEADING):]
        assert f'{_label(_HINTS[0])}\n\n{_RAW}' in hints_section
        assert hints_section.index(_label(_HINTS[1])) < hints_section.index('SECOND HINT FACT')
        assert _label(_HINTS[2]) not in context

    async def test_a_child_shown_nested_is_not_repeated_as_a_later_top_level_hit(
        self, briefing: BriefingAssembler,
    ):
        task = _task()
        parent = _grouped_parent('p1', grouped={
            'amendments': [{
                'id': 'a1', 'content': 'NESTED AMENDMENT FACT', 'created_at': None,
                'kind': 'amendment', 'metadata': {'project_id': 'dark_factory'},
            }],
        })
        transport = answering_by_query({
            _semantic_query(task): {'results': [parent]},
            # The amendment rendered nested under Task Context, now a top-level hit.
            _HINTS[0]: _results(('a1', 'NESTED AMENDMENT FACT'), ('h1', 'FIRST HINT FACT')),
        })

        context = await _architect_context(briefing, task, transport)

        assert context.count('NESTED AMENDMENT FACT') == 1
        assert context.index(_TASK_CONTEXT_HEADING) < context.index('NESTED AMENDMENT FACT')
        assert 'FIRST HINT FACT' in context[context.index(_HINTS_HEADING):]

    async def test_a_textless_result_does_not_hide_a_later_hint_hit(
        self, briefing: BriefingAssembler,
    ):
        """Only what a bullet showed counts as shown: an entry with no text rendered nothing."""
        task = _task()
        textless = _result('t1', '')
        transport = answering_by_query({
            _semantic_query(task): {'results': [textless]},
            _HINTS[0]: _results(('t1', 'NOW WITH TEXT')),
        })

        context = await _architect_context(briefing, task, transport)

        assert 'NOW WITH TEXT' in context[context.index(_HINTS_HEADING):]


@pytest.mark.asyncio
class TestHintsCountTowardTheWholeBlock:
    """Hint searches count toward the outage verdict and the drop note like every other search."""

    async def test_every_query_failing_is_an_outage(self, briefing: BriefingAssembler):
        task = _task()
        transport = answering_by_query({}, default=ConnectionRefusedError('fused-memory is down'))

        context = await _architect_context(briefing, task, transport)

        assert [args['query'] for args in _search_arguments(transport)][-3:] == list(_HINTS[:3])
        assert context.startswith('# Context\n\n' + MEMORY_OUTAGE_NOTICE.format(
            reasons=MemoryFailure.TRANSPORT.value,
        ))

    async def test_empty_hints_beside_a_failed_table_are_an_empty_answer_not_an_outage(
        self, briefing: BriefingAssembler,
    ):
        """A hint that answered, even with nothing, shows the service is up."""
        task = _task()
        down = ConnectionRefusedError('fused-memory is down')
        transport = answering_by_query({query: down for query in _table_queries(task)})

        context = await _architect_context(briefing, task, transport)

        assert context.startswith(f'# Context\n\n{MEMORY_EMPTY_NOTICE}')
        assert MEMORY_OUTAGE_NOTICE.split('{')[0] not in context

    async def test_a_foreign_hint_result_enters_the_drop_note(self, briefing: BriefingAssembler):
        task = _task()
        transport = answering_by_query({
            _semantic_query(task): _results(('t1', 'TASK CONTEXT FACT')),
            _HINTS[0]: {'results': [
                _result('f1', 'FOREIGN HINT FACT', metadata={'project_id': 'reify'}),
            ]},
        })

        context = await _architect_context(briefing, task, transport)

        assert 'FOREIGN HINT FACT' not in context
        queries = len(_table_queries(task)) + 3
        assert f'1 memory result slot(s) across {queries} queries {_DROP_NOTE_TAIL}' in context


_PLAN = {
    'task_id': _TASK_ID,
    'title': 'Deliver memory hints to dispatched agents',
    'files': ['orchestrator/src/orchestrator/agents/memory_recall.py'],
    'steps': [],
}
"""plan.json carries no hints: the workflow relays them as a builder keyword."""

_RELAYED = _HINTS[:2]


async def _implementer(briefing: BriefingAssembler, **kwargs: Any) -> str:
    return await briefing.build_implementer_prompt(_PLAN, task_id=_TASK_ID, **kwargs)


async def _debugger(briefing: BriefingAssembler, **kwargs: Any) -> str:
    return await briefing.build_debugger_prompt('FAILED test_x', _PLAN, task_id=_TASK_ID, **kwargs)


_PLAN_SCOPED = [
    pytest.param(_implementer, 'implementer', id='implementer'),
    pytest.param(_debugger, 'debugger', id='debugger'),
]


@pytest.mark.asyncio
class TestPlanScopedDispatchFiresRelayedHints:
    """A plan-scoped builder never sees the task row, so it fires only the hints it is handed."""

    @pytest.mark.parametrize(('build', 'role'), _PLAN_SCOPED)
    async def test_relayed_hints_fire_with_the_role_attribution_and_render(
        self, briefing: BriefingAssembler, build, role: str,
    ):
        transport = answering_by_query({
            _RELAYED[0]: _results(('h1', 'FIRST HINT FACT')),
            _RELAYED[1]: _results(('h2', 'SECOND HINT FACT')),
        })

        with memory_transport(transport):
            context = _context_block(await build(briefing, hint_queries=_RELAYED))

        table = [query for _spec, query in queries_for(BriefingScope.from_plan(_PLAN))]
        arguments = _search_arguments(transport)
        assert [args['query'] for args in arguments] == [*table, *_RELAYED]
        for args in arguments[len(table):]:
            assert args['caller_agent_id'] == f'claude-task-{_TASK_ID}-{role}'
            assert args['caller_task_id'] == _TASK_ID
            assert args['limit'] == TASK_HINT.limit
        hints_section = context[context.index(_HINTS_HEADING):]
        assert _label(_RELAYED[0]) in hints_section and 'FIRST HINT FACT' in hints_section
        assert _label(_RELAYED[1]) in hints_section and 'SECOND HINT FACT' in hints_section

    @pytest.mark.parametrize(('build', 'role'), _PLAN_SCOPED)
    async def test_without_relayed_hints_the_searches_are_unchanged(
        self, briefing: BriefingAssembler, build, role: str,
    ):
        transport = answering_by_query({})

        with memory_transport(transport):
            context = _context_block(await build(briefing))

        table = [query for _spec, query in queries_for(BriefingScope.from_plan(_PLAN))]
        arguments = _search_arguments(transport)
        assert [args['query'] for args in arguments] == table
        assert {args['caller_agent_id'] for args in arguments} == {f'claude-task-{_TASK_ID}-{role}'}
        assert _HINTS_HEADING not in context
