"""The LEAF_OWNER briefing composes the shared blocks (task 5372).

Every call passes ``context`` so no memory recall runs: the context block is
the sentinel below. The task record is checked through its own field values,
never through the private task-block renderer. These tests pin the
composition, not the wording of any block.
"""

from __future__ import annotations

import re
from typing import Any

import pytest

from orchestrator.agents.briefing import (
    COMMITTED_WORK_HEADING,
    BriefingAssembler,
    format_committed_work_section,
)
from orchestrator.agents.prompt_digest import ROLE_BRIEFINGS, digest_for_role
from orchestrator.agents.roles import LEAF_OWNER
from orchestrator.escalation_rulings import Ruling, RulingAudience, render_rulings_section

_CONTEXT = '# Context\n\nleaf-owner context sentinel'
_DELIVERED_CHECK_NAME = 'leaf-owner-5372-check'
_COMMITTED = [{'sha': 'a' * 40, 'subject': 's'}]
_RULINGS = (
    Ruling(
        escalation_id='esc-5372-1', level=0, summary='may the leaf widen its files?',
        resolution='Widen through update_plan_metadata', resolved_at='2026-12-17T00:00:00+00:00',
        resolved_by='steward', resolution_action='resume',
    ),
)


def _task(**metadata: Any) -> dict[str, Any]:
    return {
        'id': '5372',
        'title': 'A band leaf',
        'description': 'Own this leaf end to end.',
        'details': 'Run the touched package tests only.',
        'dependencies': ['5225'],
        'metadata': {'execution_path': 'leaf_owner', 'files': ['pkg/a.py', 'pkg/b.py'], **metadata},
    }


async def _leaf_owner(briefing: BriefingAssembler, task: dict[str, Any], **kw: Any) -> str:
    return await briefing.build_leaf_owner_prompt(task, worktree=None, context=_CONTEXT, **kw)


async def _architect(briefing: BriefingAssembler, task: dict[str, Any], **kw: Any) -> str:
    return await briefing.build_architect_prompt(task, worktree=None, context=_CONTEXT, **kw)


@pytest.mark.asyncio
async def test_opens_with_the_context_and_the_leaf_owner_identity(briefing: BriefingAssembler):
    prompt = await _leaf_owner(briefing, _task())

    assert prompt.startswith(_CONTEXT)
    assert '`claude-task-5372-leaf_owner`' in prompt


def _record_fields(task: dict[str, Any]) -> tuple[str, ...]:
    """The task record's own text fields, each of which the task block renders verbatim."""
    return (task['title'], task['description'], task['details'])


@pytest.mark.asyncio
async def test_renders_the_task_record_with_its_files(briefing: BriefingAssembler):
    task = _task()

    prompt = await _leaf_owner(briefing, task)

    for value in (*_record_fields(task), *task['metadata']['files']):
        assert value in prompt


@pytest.mark.asyncio
async def test_renders_the_delivered_checks_the_task_carries(briefing: BriefingAssembler):
    task = _task(delivered_checks=[
        {'name': _DELIVERED_CHECK_NAME, 'kind': 'grep', 'pattern': 'X', 'expect': 'present'},
    ])

    prompt = await _leaf_owner(briefing, task)

    assert _DELIVERED_CHECK_NAME in prompt


@pytest.mark.asyncio
async def test_the_architect_still_omits_the_files_line(briefing: BriefingAssembler):
    task = _task()

    prompt = await _architect(briefing, task)

    for value in _record_fields(task):
        assert value in prompt
    for path in task['metadata']['files']:
        assert path not in prompt


@pytest.mark.asyncio
async def test_committed_work_renders_the_section_the_architect_renders(briefing: BriefingAssembler):
    section = format_committed_work_section(_COMMITTED)
    assert COMMITTED_WORK_HEADING in section
    assert 'a' * 12 in section

    assert section in await _leaf_owner(briefing, _task(), committed_work=_COMMITTED)
    assert section in await _architect(briefing, _task(), committed_work=_COMMITTED)


@pytest.mark.asyncio
@pytest.mark.parametrize('committed_work', [None, []], ids=['none', 'empty'])
async def test_no_committed_work_renders_no_section(briefing: BriefingAssembler, committed_work):
    assert format_committed_work_section(committed_work) == ''
    assert COMMITTED_WORK_HEADING not in await _leaf_owner(briefing, _task(), committed_work=committed_work)
    assert COMMITTED_WORK_HEADING not in await _architect(briefing, _task(), committed_work=committed_work)


@pytest.mark.asyncio
async def test_rulings_render_for_the_plan_and_execute_audience(briefing: BriefingAssembler):
    section = render_rulings_section(_RULINGS, RulingAudience.PLAN_AND_EXECUTE)
    assert section

    assert section in await _leaf_owner(briefing, _task(), rulings=_RULINGS)


@pytest.mark.asyncio
async def test_ends_with_an_action_section(briefing: BriefingAssembler):
    prompt = await _leaf_owner(briefing, _task())

    _, heading, _ = prompt.partition('\n# Action\n')
    assert heading


def test_the_leaf_owner_role_digests_its_briefing():
    assert ROLE_BRIEFINGS['leaf_owner'] == (BriefingAssembler.build_leaf_owner_prompt,)
    assert re.fullmatch(r'[0-9a-f]{64}', digest_for_role('leaf_owner', LEAF_OWNER.system_prompt))
