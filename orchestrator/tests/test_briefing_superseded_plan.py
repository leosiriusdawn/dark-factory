"""The fresh architect is briefed with the plan a replan ruling superseded (task 7708).

The superseded plan is reference only: the architect plans to the ruling, and
the section names the ruling and the archived plan's steps so a step that
still fits can be reused.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _briefing_helpers import memory_transport

from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.artifacts import Plan
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.escalation_rulings import Ruling
from orchestrator.superseded_plan import SUPERSEDED_PLAN_HEADING, SupersededPlan

_TASK = {'id': '9', 'title': 'T', 'description': 'D'}
_RULING = Ruling(
    escalation_id='esc-9-4', level=2, summary='drop the solver wrap',
    resolution='DROP it; plan fresh', resolved_at='2026-12-23T09:00:00+00:00',
    resolved_by='interactive', resolution_action='restart', replan=True,
)
_SUPERSEDED = SupersededPlan(
    ruling=_RULING,
    archived_as=Path('/meta/task-9/superseded-plans/plan.esc-9-4.20261223T090000Z.json'),
    plan=Plan.from_json({
        'task_id': '9', 'title': 'T', 'files': ['src/pkg/wrap.py'], 'prerequisites': [],
        'steps': [{
            'id': 'step-7', 'type': 'impl', 'status': 'pending',
            'description': 'GREEN: keep the solver wrap',
        }],
    }),
)


@pytest.fixture
def briefing(tmp_path: Path) -> Iterator[BriefingAssembler]:
    config = OrchestratorConfig(
        project_root=tmp_path,
        git=GitConfig(
            main_branch='main',
            branch_prefix='task/',
            remote='origin',
            worktree_dir='.worktrees',
        ),
    )
    with memory_transport(AsyncMock(side_effect=ConnectionRefusedError('no memory in tests'))):
        yield BriefingAssembler(config)


@pytest.mark.asyncio
async def test_the_architect_prompt_carries_the_superseded_plan_section(briefing):
    prompt = await briefing.build_architect_prompt(_TASK, context='', superseded_plan=_SUPERSEDED)

    assert SUPERSEDED_PLAN_HEADING in prompt
    assert 'esc-9-4' in prompt
    assert 'step-7' in prompt


@pytest.mark.asyncio
async def test_without_a_superseded_plan_there_is_no_section(briefing):
    prompt = await briefing.build_architect_prompt(_TASK, context='')

    assert 'Superseded Plan' not in prompt
