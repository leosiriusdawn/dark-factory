"""The '# Related tasks' section and the titled dependency line in dispatched briefings (plans/fused-recall-relations-and-routes-prd.md C6).

Every test drives a public prompt builder on the suite's ``briefing``
fixture and answers every fused-memory call, memory and task store alike,
at the one transport seam, by tool name. The reads, parsers and renderers
are tested directly in ``test_related_tasks.py``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from unittest.mock import AsyncMock

import pytest
from _briefing_helpers import _result, answering_by_tool, memory_transport
from _related_tasks_helpers import (
    fact_entry,
    landed_files_reply,
    landed_task,
    similar_hit,
    similar_tasks_reply,
    task_facts_reply,
)
from shared.project_id import normalize_project_id

from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.agents.memory_recall import MEMORY_CONTEXT_CAVEAT
from orchestrator.agents.related_tasks import (
    LANDED_CHANGES_LABEL,
    RELATED_TASKS_HEADING,
    SIMILAR_TASKS_LABEL,
)
from orchestrator.agents.review_briefing import ChangedFile, ReviewChange, ReviewSubject
from orchestrator.agents.steward_digest import EarlierAttempts
from orchestrator.scope_drift import ScopeBoundary, build_scope_drift_report

TASK_STORE_TOOLS = ('get_task_facts', 'search_tasks', 'find_tasks_by_landed_files')
FILES = ['scripts/readout.py']
PLAN = {
    'task_id': '9000', 'title': 'Tidy the readout script', 'analysis': 'A',
    'files': FILES, 'steps': [],
}
TASK = {
    'id': '9000', 'title': 'Tidy the readout script', 'description': 'D',
    'metadata': {'files': FILES},
}
RECALLED_FACT = 'Readout scripts print their sources first.'
COMMIT_8374 = '0a1b2c3d1e' + 'f' * 30
SCOPE_DRIFT = build_scope_drift_report(
    ['x/granted.py'], [], lock_depth=12, boundary=ScopeBoundary.EXECUTE,
    role='implementer', iteration=1, task_id='9000',
)


def _subject(task: dict) -> ReviewSubject:
    return ReviewSubject(
        task=task,
        plan=None,
        plan_absent_reason='no plan in this test',
        change=ReviewChange(
            base_sha='0123456789abcdef0123456789abcdef01234567',
            diff='diff --git a/scripts/readout.py b/scripts/readout.py',
            files=(ChangedFile('scripts/readout.py', 1, 0),),
        ),
        conventions=(),
    )


def _replies(**overrides) -> dict:
    replies = {
        'search': {'results': [_result('1', RECALLED_FACT, source_store='mem0')]},
        'get_entity': {'nodes': [], 'edges': []},
        'search_tasks': similar_tasks_reply(similar_hit(7701, 'Per-lane fault guard', 'cancelled')),
        'find_tasks_by_landed_files': landed_files_reply(landed_task(
            8374, 'Readout script', COMMIT_8374, '2026-12-06T10:00:00.000Z', FILES,
        )),
    }
    replies.update(overrides)
    return replies


def _calls(transport: AsyncMock, tool_name: str) -> list[dict]:
    return [
        call.args[2]['arguments'] for call in transport.await_args_list
        if call.args[2].get('name') == tool_name
    ]


Build = Callable[[BriefingAssembler], Awaitable[str]]

LANDED_BUILDERS: dict[str, tuple[Build, str]] = {
    'implementer': (lambda b: b.build_implementer_prompt(PLAN), 'implementer'),
    'amender': (lambda b: b.build_amender_prompt(PLAN, [], []), 'implementer'),
    'debugger': (lambda b: b.build_debugger_prompt('FAILED', PLAN), 'debugger'),
    'judge': (lambda b: b.build_completion_judge_prompt(PLAN, [], 'DIFF'), 'judge'),
    'scope_follow_up': (lambda b: b.build_scope_drift_followup_prompt(PLAN, SCOPE_DRIFT), 'implementer'),
}
SIMILAR_ONLY_BUILDERS: dict[str, tuple[Build, str]] = {
    'architect': (lambda b: b.build_architect_prompt(TASK), 'architect'),
    'simple_task': (lambda b: b.build_simple_task_prompt(TASK), 'simple_task'),
    'reviewer': (lambda b: b.build_reviewer_prompt('reviewer_comprehensive', 'DIFF', task=TASK), 'reviewer'),
    'context_complete_reviewer': (
        lambda b: b.build_context_complete_reviewer_prompt('reviewer_comprehensive', _subject(TASK)),
        'reviewer',
    ),
    'resume': (lambda b: b.build_resume_prompt(TASK, PLAN, 'ESC', 'RES'), 'implementer'),
}
ALL_BUILDERS = {**LANDED_BUILDERS, **SIMILAR_ONLY_BUILDERS}


async def _prompt(briefing: BriefingAssembler, build: Build, transport: AsyncMock) -> str:
    with memory_transport(transport):
        return await build(briefing)


def _section(prompt: str) -> str:
    """The '# Related tasks' section: from its heading to the next top-level heading or identity block."""
    start = prompt.index(RELATED_TASKS_HEADING)
    rest = prompt[start + len(RELATED_TASKS_HEADING):]
    ends = [index for marker in ('\n## Agent Identity', '\n# ') if (index := rest.find(marker)) >= 0]
    return prompt[start:start + len(RELATED_TASKS_HEADING) + min(ends, default=len(rest))]


class TestRelatedSectionInBriefings:
    @pytest.mark.asyncio
    async def test_implementer_briefing_lists_similar_tasks_and_tasks_that_changed_its_files(self, briefing):
        prompt = await _prompt(briefing, LANDED_BUILDERS['implementer'][0], answering_by_tool(_replies()))
        caveat = MEMORY_CONTEXT_CAVEAT.format(project_id=briefing.project_id)
        context_at = prompt.index('# Context')
        section_at = prompt.index(RELATED_TASKS_HEADING)
        assert prompt[context_at:].startswith(f'# Context\n\n{caveat}')
        assert context_at < prompt.index(RECALLED_FACT) < section_at < prompt.index('## Agent Identity')
        section = _section(prompt)
        assert SIMILAR_TASKS_LABEL in section
        assert '- 7701 "Per-lane fault guard" (cancelled)' in section
        assert LANDED_CHANGES_LABEL in section
        [landed_line] = [line for line in section.splitlines() if line.startswith('- 8374 ')]
        assert landed_line.endswith(': scripts/readout.py')
        assert caveat not in section
        assert not any(part in section for part in caveat.split(' — '))

    @pytest.mark.asyncio
    @pytest.mark.parametrize('name', sorted(LANDED_BUILDERS))
    async def test_plan_briefed_roles_read_tasks_that_landed_on_the_plans_files(self, briefing, name):
        transport = answering_by_tool(_replies())
        await _prompt(briefing, LANDED_BUILDERS[name][0], transport)
        [landed] = _calls(transport, 'find_tasks_by_landed_files')
        assert landed['paths'] == FILES
        assert [call['similar_to'] for call in _calls(transport, 'search_tasks')] == ['9000']

    @pytest.mark.asyncio
    @pytest.mark.parametrize('name', sorted(SIMILAR_ONLY_BUILDERS))
    async def test_task_briefed_roles_read_similar_tasks_only(self, briefing, name):
        transport = answering_by_tool(_replies())
        prompt = await _prompt(briefing, SIMILAR_ONLY_BUILDERS[name][0], transport)
        assert _calls(transport, 'find_tasks_by_landed_files') == []
        assert [call['similar_to'] for call in _calls(transport, 'search_tasks')] == ['9000']
        assert SIMILAR_TASKS_LABEL in _section(prompt)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('name', sorted(ALL_BUILDERS))
    async def test_every_task_store_read_names_the_prompts_own_identity(self, briefing, name):
        build, role = ALL_BUILDERS[name]
        transport = answering_by_tool(_replies())
        await _prompt(briefing, build, transport)
        reads = [call for tool in TASK_STORE_TOOLS for call in _calls(transport, tool)]
        assert reads
        for read in reads:
            assert (read['caller_agent_id'], read['caller_task_id']) == (f'claude-task-9000-{role}', '9000')

    @pytest.mark.asyncio
    async def test_detached_task_store_costs_only_its_own_blocks(self, briefing):
        refused = ConnectionRefusedError(111, 'Connection refused')
        transport = answering_by_tool(_replies(search_tasks=refused, find_tasks_by_landed_files=refused))
        prompt = await _prompt(briefing, LANDED_BUILDERS['implementer'][0], transport)
        assert RECALLED_FACT in prompt
        section = _section(prompt)
        assert f'{SIMILAR_TASKS_LABEL} could not be read: transport' in section
        assert f'{LANDED_CHANGES_LABEL} could not be read: transport' in section

    @pytest.mark.asyncio
    async def test_failed_similar_read_keeps_the_changed_files_block(self, briefing):
        transport = answering_by_tool(_replies(search_tasks=ConnectionRefusedError(111, 'refused')))
        section = _section(await _prompt(briefing, LANDED_BUILDERS['implementer'][0], transport))
        assert f'{SIMILAR_TASKS_LABEL} could not be read: transport' in section
        assert any(line.startswith('- 8374 "Readout script"') for line in section.splitlines())

    @pytest.mark.asyncio
    async def test_taskless_reviewer_and_merger_make_no_task_store_read(self, briefing):
        transport = answering_by_tool(_replies())
        reviewer = await _prompt(
            briefing, lambda b: b.build_reviewer_prompt('reviewer_comprehensive', 'DIFF'), transport,
        )
        assert not any(_calls(transport, tool) for tool in TASK_STORE_TOOLS)
        assert RELATED_TASKS_HEADING not in reviewer

        merger_transport = answering_by_tool(_replies())
        merger = await _prompt(briefing, lambda b: b.build_merger_prompt('CONFLICTS', 'INTENT'), merger_transport)
        assert merger_transport.await_count == 0
        assert RELATED_TASKS_HEADING not in merger

    @pytest.mark.asyncio
    @pytest.mark.parametrize('build', [
        lambda b: b.build_implementer_prompt(PLAN, context=''),
        lambda b: b.build_architect_prompt(TASK, context=''),
        lambda b: b.build_reviewer_prompt('reviewer_comprehensive', 'DIFF', context='', task=TASK),
    ])
    async def test_explicit_context_makes_no_task_store_read(self, briefing, build):
        transport = answering_by_tool(_replies())
        prompt = await _prompt(briefing, build, transport)
        assert transport.await_count == 0
        assert RELATED_TASKS_HEADING not in prompt

    @pytest.mark.asyncio
    async def test_task_store_reads_run_alongside_memory_recall(self, briefing):
        replies = _replies()
        in_flight: list[str] = []
        overlaps: list[frozenset[str]] = []

        async def answer(url, method, params, **kwargs):
            name = params['name']
            in_flight.append(name)
            if len(in_flight) > 1:
                overlaps.append(frozenset(in_flight))
            for _ in range(3):
                await asyncio.sleep(0)
            in_flight.remove(name)
            return {'result': {'content': [{'type': 'text', 'text': json.dumps(replies[name])}]}}

        await _prompt(briefing, LANDED_BUILDERS['implementer'][0], AsyncMock(side_effect=answer))
        assert any('search' in names and names & set(TASK_STORE_TOOLS) for names in overlaps)


DEPENDENT_TASK = {**TASK, 'dependencies': [{'id': '7403'}, '7404']}
TITLED_LINE = '**Dependencies:** 7403 "Short title" (done) · 7404 "Other title" (pending)'
BARE_LINE = '**Dependencies:** 7403, 7404'


def _with_facts(briefing: BriefingAssembler, **overrides) -> dict:
    project = normalize_project_id(briefing.project_id)
    facts = task_facts_reply(
        fact_entry(f'{project}:7403', status='done', title='Short title'),
        fact_entry(f'{project}:7404', status='pending', title='Other title'),
    )
    return _replies(**{'get_task_facts': facts, **overrides})


def _steward(task: dict, worktree) -> Build:
    return lambda b: b.build_steward_initial_prompt(
        task, {'id': 'esc-9000-1', 'category': 'design_concern', 'summary': 'S'}, [], worktree,
        handled=(), earlier_attempts=EarlierAttempts(),
    )


class TestDependencyLineInBriefings:
    @pytest.mark.asyncio
    async def test_architect_task_block_titles_each_dependency_with_its_status(self, briefing):
        transport = answering_by_tool(_with_facts(briefing))
        prompt = await _prompt(briefing, lambda b: b.build_architect_prompt(DEPENDENT_TASK), transport)
        task_block = prompt.split('\n# Task\n', 1)[1]
        assert TITLED_LINE in task_block.splitlines()
        assert BARE_LINE not in prompt.splitlines()
        assert SIMILAR_TASKS_LABEL in prompt
        assert _calls(transport, 'get_task_facts') == [{
            'refs': ['7403', '7404'],
            'project_id': briefing.project_id,
            'caller_agent_id': 'claude-task-9000-architect',
            'caller_task_id': '9000',
        }]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('name', ['simple_task', 'steward', 'context_complete_reviewer'])
    async def test_other_task_block_roles_title_their_dependencies(self, briefing, tmp_path, name):
        build = {
            'simple_task': lambda b: b.build_simple_task_prompt(DEPENDENT_TASK),
            'steward': _steward(DEPENDENT_TASK, tmp_path),
            'context_complete_reviewer': lambda b: b.build_context_complete_reviewer_prompt(
                'reviewer_comprehensive', _subject(DEPENDENT_TASK),
            ),
        }[name]
        transport = answering_by_tool(_with_facts(briefing))
        prompt = await _prompt(briefing, build, transport)
        assert TITLED_LINE in prompt.splitlines()
        assert len(_calls(transport, 'get_task_facts')) == 1

    @pytest.mark.asyncio
    async def test_plan_briefed_roles_have_no_dependency_line(self, briefing):
        transport = answering_by_tool(_with_facts(briefing))
        prompt = await _prompt(briefing, LANDED_BUILDERS['implementer'][0], transport)
        assert _calls(transport, 'get_task_facts') == []
        assert '**Dependencies:**' not in prompt

    @pytest.mark.asyncio
    async def test_failed_dependency_read_keeps_the_ids_and_names_why(self, briefing):
        transport = answering_by_tool(_with_facts(
            briefing, get_task_facts=ConnectionRefusedError(111, 'Connection refused'),
        ))
        prompt = await _prompt(briefing, lambda b: b.build_architect_prompt(DEPENDENT_TASK), transport)
        assert f'{BARE_LINE} (title and status could not be read: transport)' in prompt.splitlines()
        assert RECALLED_FACT in prompt
        assert '- 7701 "Per-lane fault guard" (cancelled)' in prompt

    @pytest.mark.asyncio
    async def test_no_dependencies_make_no_read(self, briefing):
        transport = answering_by_tool(_with_facts(briefing))
        await _prompt(briefing, lambda b: b.build_architect_prompt(TASK), transport)
        assert _calls(transport, 'get_task_facts') == []

    @pytest.mark.asyncio
    async def test_explicit_context_prints_bare_ids_without_a_read(self, briefing):
        transport = answering_by_tool(_with_facts(briefing))
        prompt = await _prompt(briefing, lambda b: b.build_architect_prompt(DEPENDENT_TASK, context=''), transport)
        assert transport.await_count == 0
        assert BARE_LINE in prompt.splitlines()
